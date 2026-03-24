# -*- coding: utf-8 -*-
"""
execution/ws_order_feed.py
===========================
INDstocks WebSocket Order Updates Feed
  wss://ws-order-updates.indstocks.com

Runs in a background daemon thread.
- Streams real-time order status changes (PLACED, EXECUTED, PARTIALLY_EXECUTED,
  CANCELLED, REJECTED)
- order_router.py can call get_order_status(order_id) to get the latest state
  instead of polling REST /orders/{id}

Integration:
  start_order_feed(token)          — call after token verified, before engine start
  stop_order_feed()
  get_order_status(order_id)       -> dict | None
  get_filled_qty(order_id)         -> int
  is_order_complete(order_id)      -> bool
"""

import json
import logging
import threading
import time
import websocket

_log = logging.getLogger("ws_order_feed")

_WS_URL    = "wss://ws-order-updates.indstocks.com"
_TERMINAL  = {"EXECUTED", "CANCELLED", "REJECTED"}


class _OrderFeed:
    def __init__(self):
        self._ws      = None
        self._thread  = None
        self._running = False
        self._ready   = False
        self._token   = ""
        self._orders  = {}          # {order_id: latest_update_dict}
        self._lock    = threading.Lock()
        self._reconnect_delay = 3

    # ─────────────────────────────────────────
    # Public API
    # ─────────────────────────────────────────
    def start(self, token: str):
        self._token   = token
        self._running = True
        self._reconnect_delay = 3
        _log.info("[WS-ORD] Starting order updates feed")
        self._thread = threading.Thread(target=self._run_loop,
                                        daemon=True, name="ws_order_feed")
        self._thread.start()

    def stop(self):
        self._running = False
        self._ready   = False
        if self._ws:
            try:
                self._ws.close()
            except Exception:
                pass

    def get_order_status(self, order_id: str) -> dict | None:
        with self._lock:
            return dict(self._orders[order_id]) if order_id in self._orders else None

    def get_filled_qty(self, order_id: str) -> int:
        with self._lock:
            u = self._orders.get(order_id, {})
            return int(u.get("filled_quantity") or 0)

    def is_order_complete(self, order_id: str) -> bool:
        with self._lock:
            u = self._orders.get(order_id, {})
            return u.get("order_status", "") in _TERMINAL

    def is_ready(self) -> bool:
        return self._ready

    # ─────────────────────────────────────────
    # Internal
    # ─────────────────────────────────────────
    def _run_loop(self):
        while self._running:
            try:
                self._connect()
            except Exception as e:
                if "404" in str(e):
                    _log.info("[WS-ORD] Endpoint not available — order feed disabled, REST fallback active")
                    self._running = False
                    break
                _log.warning("[WS-ORD] Error: %s — reconnecting in %ds",
                             e, self._reconnect_delay)
            self._ready = False
            if self._running:
                time.sleep(self._reconnect_delay)
                self._reconnect_delay = min(self._reconnect_delay * 2, 60)

    def _connect(self):
        ws = websocket.WebSocketApp(
            _WS_URL,
            header={"Authorization": self._token},
            on_open=self._on_open,
            on_message=self._on_message,
            on_error=self._on_error,
            on_close=self._on_close,
        )
        self._ws = ws
        ws.run_forever(ping_interval=25, ping_timeout=10)

    def _on_open(self, ws):
        self._reconnect_delay = 3
        _log.info("[WS-ORD] Connected — subscribing to order updates")
        ws.send(json.dumps({"action": "subscribe", "mode": "order_updates"}))
        self._ready = True

    def _on_message(self, ws, raw):
        try:
            msg = json.loads(raw)
            if isinstance(msg, str):
                msg = json.loads(msg)
            if not isinstance(msg, dict):
                return
        except Exception:
            return
        if msg.get("type") != "order":
            return
        order_id = msg.get("order_id")
        if not order_id:
            return
        with self._lock:
            self._orders[order_id] = msg
        status = msg.get("order_status", "")
        filled = msg.get("filled_quantity", 0)
        _log.info("[WS-ORD] %s → %s  filled=%s", order_id, status, filled)

        # Evict terminal orders older than 500 to bound memory
        with self._lock:
            if len(self._orders) > 500:
                terminal_ids = [oid for oid, u in self._orders.items()
                                if u.get("order_status", "") in _TERMINAL]
                for oid in terminal_ids[:200]:
                    del self._orders[oid]

    def _on_error(self, ws, error):
        if "404" in str(error):
            _log.info("[WS-ORD] Endpoint not available (404) — disabling, REST fallback active")
            self._running = False
        else:
            _log.warning("[WS-ORD] %s", error)

    def _on_close(self, ws, code, msg):
        self._ready = False
        _log.info("[WS-ORD] Closed — code=%s", code)


# ─────────────────────────────────────────
# Module-level singleton + public helpers
# ─────────────────────────────────────────
_feed = _OrderFeed()


def start_order_feed(token: str):
    _feed.start(token)


def stop_order_feed():
    _feed.stop()


def get_order_status(order_id: str) -> dict | None:
    return _feed.get_order_status(order_id)


def get_filled_qty(order_id: str) -> int:
    return _feed.get_filled_qty(order_id)


def is_order_complete(order_id: str) -> bool:
    return _feed.is_order_complete(order_id)


def order_feed_ready() -> bool:
    return _feed.is_ready()
