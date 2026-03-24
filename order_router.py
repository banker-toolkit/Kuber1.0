# -*- coding: utf-8 -*-
"""
execution/order_router.py
==========================
Cross-instance conflict resolution and net order routing to broker.
The broker sees only net positions. Each Instance keeps a virtual ledger.

EXAMPLE:
  Instance A: LONG 500 RELIANCE
  Instance B: SHORT 300 RELIANCE
  Net → BUY 200 to broker
  P&L: Instance A credited LONG 500, Instance B credited SHORT 300.
"""

import uuid
import logging
import threading
from datetime import datetime

from execution.market_data import (place_limit_order, place_market_order,
                                    get_order_status, cancel_order,
                                    handle_partial_fill)
from execution.ws_order_feed import get_order_status as ws_get_status, order_feed_ready

_log    = logging.getLogger("order_router")
_lock   = threading.Lock()

_WS_TO_STATE = {
    "EXECUTED":           "COMPLETE",
    "PARTIALLY_EXECUTED": "PARTIAL",
    "CANCELLED":          "CANCELLED",
    "REJECTED":           "REJECTED",
    "PLACED":             "PENDING",
    "OPEN":               "PENDING",
}


def _get_fill_status(order_id: str) -> dict:
    """
    Unified fill status — checks WS cache first (instant), REST fallback.
    Returns: {"status": str, "filled_qty": int, "avg_price": float}
    """
    if order_feed_ready():
        ws = ws_get_status(order_id)
        if ws:
            raw    = ws.get("order_status", "PENDING")
            state  = _WS_TO_STATE.get(raw, "PENDING")
            return {
                "status":     state,
                "filled_qty": int(ws.get("filled_quantity") or 0),
                "avg_price":  float(ws.get("average_price") or 0),
            }
    # Fallback — REST poll
    return get_order_status(order_id)

# Pending exit tracking: {order_id: {ticker, instance_id, direction, qty, escalated}}
_pending_exits: dict[str, dict] = {}


class OrderRouter:
    """
    Stateless routing helper. AppHub calls route_entry() and route_exit().
    """

    def route_entry(self, ticker: str, direction: str, qty: int,
                     limit_price: float, instance_id: str,
                     atr_15m: float, sector_lag: float,
                     target_lag_mult: float, sl_atr_mult: float,
                     hub=None) -> dict:
        """
        Place a limit entry order. Check for cross-instance conflict first.
        Returns fill result dict.
        """
        # Compute net order after cross-instance netting
        effective_direction = "BUY" if direction in ("BUY", "LONG") else "SELL"
        effective_qty       = qty
        if hub:
            net = hub.compute_net_order(ticker)
            if net is not None:
                # Existing conflicting positions — use net direction/qty
                if net["qty"] == 0:
                    _log.info("[router] Net zero for %s — opposing instances cancel out", ticker)
                    return {"filled": False, "reason": "NET_ZERO_CROSS_INSTANCE"}
                effective_direction = net["direction"]
                effective_qty       = net["qty"]
            # else: no existing positions — route full requested order

        ok, order_id, msg = place_limit_order(
            ticker, effective_direction, effective_qty, limit_price, instance_id
        )
        if not ok:
            _log.warning("[router] Entry rejected %s: %s", ticker, msg)
            return {"filled": False, "reason": msg, "order_id": None}

        _log.info("[router] Entry order placed %s %s %d @₹%.2f → order_id=%s",
                  effective_direction, ticker, effective_qty, limit_price, order_id)

        # Poll for fill (WS-first, REST fallback)
        import time
        from config import ORDER_TTL_CANDLES, CANDLE_3M_SEC
        deadline = time.time() + ORDER_TTL_CANDLES * CANDLE_3M_SEC

        while time.time() < deadline:
            status = _get_fill_status(order_id)
            state  = status.get("status", "UNKNOWN")
            if state in ("COMPLETE", "TRADED"):
                filled_qty = status.get("filled_qty", effective_qty)
                avg_price  = float(status.get("avg_price") or limit_price)
                # Handle partial fill
                if filled_qty < effective_qty:
                    cancel_order(order_id, instance_id)
                    released = (effective_qty - filled_qty) * limit_price
                    _log.info("[router] Partial fill %s %d/%d avg=₹%.2f released=₹%.0f",
                              ticker, filled_qty, effective_qty, avg_price, released)
                    if filled_qty == 0:
                        return {"filled": False, "reason": "ZERO_FILL"}
                    is_long      = effective_direction == "BUY"
                    sl_price     = round(avg_price - sl_atr_mult * atr_15m, 2) if is_long else \
                                   round(avg_price + sl_atr_mult * atr_15m, 2)
                    target_price = round(avg_price + sector_lag * avg_price * target_lag_mult, 2) if is_long else \
                                   round(avg_price - sector_lag * avg_price * target_lag_mult, 2)
                    return {
                        "filled":       True,
                        "order_id":     order_id,
                        "qty":          filled_qty,
                        "avg_price":    avg_price,
                        "sl_price":     sl_price,
                        "target_price": target_price,
                        "partial":      True,
                    }
                return {
                    "filled":    True,
                    "order_id":  order_id,
                    "qty":       filled_qty,
                    "avg_price": avg_price,
                    "partial":   False,
                }
            if state in ("REJECTED", "CANCELLED"):
                return {"filled": False, "reason": f"Order {state}", "order_id": order_id}
            time.sleep(0.5)   # WS pushes fast; 0.5s poll vs 2.5s REST

        # TTL expired — cancel
        cancel_order(order_id, instance_id)
        return {"filled": False, "reason": "TTL_EXPIRED", "order_id": order_id}

    def route_exit(self, ticker: str, direction: str, qty: int,
                    limit_price: float, instance_id: str,
                    hub=None) -> dict:
        """
        Place exit order. Escalates to market if limit TTL expires.
        If market also fails → MANUAL_INTERVENTION_REQUIRED.
        """
        exit_direction = "SELL" if direction in ("BUY", "LONG") else "BUY"

        # Try limit exit first
        ok, order_id, msg = place_limit_order(
            ticker, exit_direction, qty, limit_price, instance_id
        )
        if not ok:
            _log.warning("[router] Limit exit rejected %s — escalating to market", ticker)
            return self._escalate_to_market(ticker, exit_direction, qty,
                                             instance_id, hub, prev_order_id=None)

        # Register in pending exits
        with _lock:
            _pending_exits[order_id] = {
                "ticker":      ticker,
                "instance_id": instance_id,
                "direction":   exit_direction,
                "qty":         qty,
                "placed_at":   datetime.now().isoformat(),
                "escalated":   False,
            }

        # Poll for fill (WS-first, REST fallback)
        import time
        from config import EXIT_ORDER_TTL_CANDLES, CANDLE_3M_SEC
        deadline = time.time() + EXIT_ORDER_TTL_CANDLES * CANDLE_3M_SEC

        while time.time() < deadline:
            status = _get_fill_status(order_id)
            state  = status.get("status", "UNKNOWN")
            if state in ("COMPLETE", "TRADED"):
                with _lock:
                    _pending_exits.pop(order_id, None)
                return {
                    "filled":    True,
                    "order_id":  order_id,
                    "avg_price": float(status.get("avg_price") or limit_price),
                    "qty":       status.get("filled_qty", qty),
                }
            if state in ("REJECTED", "CANCELLED"):
                break
            time.sleep(0.5)   # WS pushes fast; 0.5s poll vs 2.5s REST

        # Limit exit TTL expired — escalate to market
        cancel_order(order_id, instance_id)
        with _lock:
            _pending_exits.pop(order_id, None)
        _log.warning("[router] Exit TTL expired %s — market escalation", ticker)
        return self._escalate_to_market(ticker, exit_direction, qty,
                                         instance_id, hub, prev_order_id=order_id)

    def _escalate_to_market(self, ticker: str, direction: str, qty: int,
                              instance_id: str, hub, prev_order_id: str = None) -> dict:
        ok, order_id, msg = place_market_order(ticker, direction, qty, instance_id)
        if ok:
            _log.warning("[router] Market exit placed %s order_id=%s", ticker, order_id)
            return {"filled": True, "order_id": order_id, "escalated": True}

        # Market order also rejected → MANUAL_INTERVENTION_REQUIRED
        _log.error("[router] MANUAL_INTERVENTION_REQUIRED: %s (%s) — market order rejected",
                   ticker, instance_id)
        if hub:
            hub.flag_manual_required(ticker, instance_id, f"Market order rejected: {msg}")
        # Create a FORCE_BOOKED incident in broker_interactions
        from execution.market_data import _record_interaction
        _record_interaction(
            "/order", "POST", None, 0,
            f"MANUAL_INTERVENTION_REQUIRED for {ticker}",
            0, prev_order_id,
            incident_type="MARKET_ORDER_REJECTED",
            instance_id=instance_id,
        )
        return {
            "filled":     False,
            "reason":     "MANUAL_INTERVENTION_REQUIRED",
            "order_id":   prev_order_id,
            "manual":     True,
        }

    def get_pending_exits(self) -> list:
        with _lock:
            return list(_pending_exits.values())


# Module-level singleton
_router = OrderRouter()

def get_router() -> OrderRouter:
    return _router
