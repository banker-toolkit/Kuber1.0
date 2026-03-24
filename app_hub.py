# -*- coding: utf-8 -*-
"""
engine/app_hub.py
==================
The Hub — App-level orchestrator in the Hub-and-Spoke architecture.
Responsibilities:
  - Instance registry (create / pause / stop / retire)
  - Cross-instance conflict resolution: net position routing to broker
  - Global Elephant freeze (Scenario D)
  - Broker execution queue (all orders flow through here)
  - Broker ledger reconciliation every 30 seconds
  - MANUAL_INTERVENTION_REQUIRED state management
"""

import uuid
import time
import logging
import threading
from datetime import datetime

from engine.instance import Instance
from engine.lifecycle import ElephantGuard
from database.vault import list_instances, upsert_instance

_log = logging.getLogger("app_hub")


class AppHub:
    """
    Singleton — one per process.
    Owns all Instances and the broker execution queue.
    """

    def __init__(self, market_data_module=None):
        self._instances: dict[str, Instance] = {}
        self._lock = threading.RLock()

        # Elephant guard — shared across all instances
        self.elephant = ElephantGuard()
        self._elephant_kill_all_fired = False

        # Broker ledger: net positions across all instances
        # {ticker: {"qty": int, "direction": str, "avg_price": float}}
        self._broker_ledger: dict[str, dict] = {}

        # Pending broker orders: {order_id: {...}}
        self._pending_orders: dict[str, dict] = {}

        # MANUAL_INTERVENTION_REQUIRED positions
        # {ticker: instance_id}
        self._manual_required: dict[str, str] = {}

        # Market data reference (injected to avoid circular imports)
        self._md = market_data_module

        # Reconciliation state
        self._last_reconcile_ts = 0.0

        # Session stats
        self._session_start = datetime.now()

        _log.info("[AppHub] Initialised")

    # ──────────────────────────────────────────────
    # INSTANCE MANAGEMENT
    # ──────────────────────────────────────────────
    def create_instance(self, display_name: str, strategy_version_id: str,
                         allocated_capital: float, per_stock_limit: float,
                         equity_floor: float) -> Instance:
        """Create and register a new Instance."""
        instance_id = f"INST_{str(uuid.uuid4())[:8].upper()}"
        inst = Instance(
            instance_id=instance_id,
            display_name=display_name,
            strategy_version_id=strategy_version_id,
            allocated_capital=allocated_capital,
            per_stock_limit=per_stock_limit,
            equity_floor=equity_floor,
            status="RUNNING",
        )
        with self._lock:
            self._instances[instance_id] = inst
        _log.info("[AppHub] Instance registered: %s (%s)", instance_id, display_name)
        return inst

    def get_instance(self, instance_id: str) -> Instance | None:
        return self._instances.get(instance_id)

    def list_instances(self) -> list:
        with self._lock:
            return [inst.to_dict() for inst in self._instances.values()]

    def set_instance_status(self, instance_id: str, status: str) -> bool:
        inst = self._instances.get(instance_id)
        if not inst:
            return False
        inst.set_status(status)
        return True

    def restore_instances_from_db(self):
        """Reload running instances from DB on startup."""
        records = list_instances()
        for rec in records:
            if rec["status"] in ("STOPPED", "RETIRED"):
                continue
            if rec["instance_id"] in self._instances:
                continue
            try:
                inst = Instance(
                    instance_id=rec["instance_id"],
                    display_name=rec["display_name"],
                    strategy_version_id=rec["strategy_version_id"],
                    allocated_capital=rec["allocated_capital"],
                    per_stock_limit=rec["per_stock_limit"],
                    equity_floor=rec["equity_floor"],
                    status=rec["status"],
                )
                with self._lock:
                    self._instances[rec["instance_id"]] = inst
                _log.info("[AppHub] Restored instance %s from DB", rec["instance_id"])
            except Exception as e:
                _log.error("[AppHub] Failed to restore instance %s: %s", rec["instance_id"], e)

    # ──────────────────────────────────────────────
    # ELEPHANT GUARD — called each engine cycle
    # ──────────────────────────────────────────────
    def check_elephant(self, nifty_price: float, vix: float,
                        vix_open: float) -> bool:
        """Returns True if Elephant freeze is active."""
        is_elephant = self.elephant.update_nifty(nifty_price, vix, vix_open)
        if is_elephant and not self._elephant_kill_all_fired:
            # Check if we should kill all vs just freeze
            status = self.elephant.status()
            if status["elapsed_minutes"] >= status["freeze_minutes"]:
                _log.critical("[AppHub] Elephant freeze expired with elevated Z — KILL ALL")
                self._elephant_kill_all()
            else:
                _log.warning("[AppHub] Elephant freeze active — tightening all SLs")
                self._elephant_tighten_all_sls(nifty_price, vix)
        elif not is_elephant:
            self._elephant_kill_all_fired = False
        return is_elephant

    def _elephant_tighten_all_sls(self, nifty_price: float, vix: float):
        from signals.scout_math import calculate_atr
        with self._lock:
            for inst in self._instances.values():
                if not inst.is_active:
                    continue
                for pos in inst.get_all_positions():
                    atr = float(pos.get("atr_at_entry", 10))
                    new_sl = self.elephant.get_tightened_sl(pos, nifty_price, atr)
                    inst.update_sl(pos["ticker"], new_sl, "D")

    def _elephant_kill_all(self):
        if self._elephant_kill_all_fired:
            return
        self._elephant_kill_all_fired = True
        _log.critical("[AppHub] ELEPHANT KILL ALL — closing every position")
        with self._lock:
            for inst in self._instances.values():
                inst.set_status("PAUSED")

    # ──────────────────────────────────────────────
    # CROSS-INSTANCE CONFLICT RESOLUTION
    # ──────────────────────────────────────────────
    def compute_net_order(self, ticker: str) -> dict | None:
        """
        Compute the net broker order for a ticker across all instances.
        Returns {"direction": str, "qty": int} or None if net is zero.
        """
        net_long = 0
        net_short = 0
        with self._lock:
            for inst in self._instances.values():
                pos = inst.get_position(ticker)
                if not pos:
                    continue
                if pos["direction"] in ("BUY", "LONG"):
                    net_long += pos["qty"]
                else:
                    net_short += pos["qty"]

        net = net_long - net_short
        if net == 0:
            return None
        return {
            "direction": "BUY" if net > 0 else "SELL",
            "qty": abs(net),
        }

    def register_broker_fill(self, ticker: str, direction: str,
                              qty: int, avg_price: float):
        """Update broker ledger after a confirmed fill."""
        with self._lock:
            existing = self._broker_ledger.get(ticker)
            if existing:
                if existing["direction"] == direction:
                    # Same direction: average up
                    total_qty   = existing["qty"] + qty
                    avg         = (existing["avg_price"] * existing["qty"] +
                                   avg_price * qty) / total_qty
                    existing.update({"qty": total_qty, "avg_price": round(avg, 2)})
                else:
                    # Opposite: reduce
                    new_qty = existing["qty"] - qty
                    if new_qty <= 0:
                        del self._broker_ledger[ticker]
                    else:
                        existing["qty"] = new_qty
            else:
                self._broker_ledger[ticker] = {
                    "direction": direction,
                    "qty":       qty,
                    "avg_price": avg_price,
                }

    # ──────────────────────────────────────────────
    # MANUAL INTERVENTION
    # ──────────────────────────────────────────────
    def flag_manual_required(self, ticker: str, instance_id: str, reason: str):
        self._manual_required[ticker] = {
            "instance_id": instance_id,
            "reason":      reason,
            "flagged_at":  datetime.now().isoformat(),
        }
        _log.error("[AppHub] MANUAL_INTERVENTION_REQUIRED: %s (%s) — %s",
                   ticker, instance_id, reason)

    def clear_manual_required(self, ticker: str):
        self._manual_required.pop(ticker, None)

    def get_manual_required(self) -> dict:
        return dict(self._manual_required)

    # ──────────────────────────────────────────────
    # RECONCILIATION
    # ──────────────────────────────────────────────
    def maybe_reconcile(self):
        """Run broker reconciliation if interval has elapsed."""
        from config import RECONCILIATION_INTERVAL_SEC
        now = time.time()
        if now - self._last_reconcile_ts < RECONCILIATION_INTERVAL_SEC:
            return
        self._last_reconcile_ts = now
        self._reconcile()

    def _reconcile(self):
        """
        Compare broker ledger vs sum of all instance positions.
        Logs discrepancies — does not auto-correct (operator must review).
        """
        with self._lock:
            virtual_net: dict[str, dict] = {}
            for inst in self._instances.values():
                for pos in inst.get_all_positions():
                    ticker = pos["ticker"]
                    qty    = pos["qty"]
                    direction = pos["direction"]
                    if ticker not in virtual_net:
                        virtual_net[ticker] = {"long": 0, "short": 0}
                    if direction in ("BUY", "LONG"):
                        virtual_net[ticker]["long"] += qty
                    else:
                        virtual_net[ticker]["short"] += qty

            for ticker, vnpos in virtual_net.items():
                net_virtual = vnpos["long"] - vnpos["short"]
                broker_pos  = self._broker_ledger.get(ticker, {})
                broker_qty  = broker_pos.get("qty", 0)
                broker_dir  = broker_pos.get("direction", "BUY")
                net_broker  = broker_qty if broker_dir == "BUY" else -broker_qty
                if abs(net_virtual - net_broker) > 1:
                    _log.warning(
                        "[AppHub] RECONCILE MISMATCH %s: virtual_net=%d broker_net=%d",
                        ticker, net_virtual, net_broker
                    )

    # ──────────────────────────────────────────────
    # AGGREGATE STATE
    # ──────────────────────────────────────────────
    def get_aggregate_state(self) -> dict:
        with self._lock:
            total_pnl    = sum(i.realized_pnl for i in self._instances.values())
            total_positions = sum(i.get_position_count() for i in self._instances.values())
            return {
                "instance_count":    len(self._instances),
                "total_realized_pnl": round(total_pnl, 2),
                "total_open_positions": total_positions,
                "elephant_status":   self.elephant.status(),
                "manual_required":   len(self._manual_required),
                "broker_ledger_size": len(self._broker_ledger),
            }
