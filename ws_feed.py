# -*- coding: utf-8 -*-
"""
execution/ws_feed.py
=====================
INDstocks WebSocket Price Feed
  wss://ws-prices.indstocks.com/api/v1/ws/prices

Runs in a background daemon thread.
- Subscribes to all watchlist instruments (NSE:TOKEN) + NIDX:26000 + BIDX:1
- Each LTP tick is written to the shared price cache AND fed into candle_builder
- NIFTY (NIDX:26000) and Sensex (BIDX:1) stored separately for state updates
- Auto-reconnects with exponential back-off on disconnect

Integration:
  start_price_feed(token, ticker_token_map) — call after forge_token_map()
  stop_price_feed()
  get_ws_prices()  -> dict {ticker: ltp}
  get_ws_nifty()   -> float
  get_ws_sensex()  -> float
  ws_is_ready()    -> bool
"""

import json
import logging
import threading
import time
import websocket

_log = logging.getLogger("ws_feed")

_WS_URL    = "wss://ws-prices.indstocks.com/api/v1/ws/prices"
_NIFTY_TOK = "NIDX_40000001"   # NIDX:26000
_SENSEX_TOK = "NIDX_40000107"      # BIDX:1


class _PriceFeed:
    def __init__(self):
        self._ws              = None
        self._thread          = None
        self._running         = False
        self._ready           = False
        self._token           = ""
        self._subscriptions   = []          # ["NSE:2885", "NIDX:26000", ...]
        self._ticker_by_token = {}          # {"2885": "RELIANCE", ...}
        self._prices          = {}          # {ticker: ltp}
        self._nifty           = 0.0
        self._sensex          = 0.0
        self._lock            = threading.Lock()
        self._reconnect_delay = 3           # seconds, grows to max 60

    # ─────────────────────────────────────────
    # Public API
    # ─────────────────────────────────────────
    def start(self, token: str, ticker_token_map: dict):
        """
        ticker_token_map: {ticker_symbol: exchange_token_str}
        e.g. {"RELIANCE": "2885", "HDFC": "1333", ...}
        """
        self._token = token
        self._ticker_by_token = {str(v): k for k, v in ticker_token_map.items() if v}
        self._subscriptions = (
            [f"NSE:{v}" for v in ticker_token_map.values() if v] +
            ["NIDX_40000001", "NIDX_40000107"]
        )
        _log.info("[WS] Starting price feed — %d instruments", len(self._subscriptions))
        self._running = True
        self._reconnect_delay = 3
        self._thread = threading.Thread(target=self._run_loop,
                                        daemon=True, name="ws_price_feed")
        self._thread.start()

    def stop(self):
        self._running = False
        self._ready   = False
        if self._ws:
            try:
                self._ws.close()
            except Exception:
                pass

    def get_prices(self) -> dict:
        with self._lock:
            return dict(self._prices)

    def get_nifty(self) -> float:
        return self._nifty

    def get_sensex(self) -> float:
        return self._sensex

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
                _log.warning("[WS] Error: %s — reconnecting in %ds", e, self._reconnect_delay)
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
        _log.info("[WS] Connected — subscribing %d instruments", len(self._subscriptions))
        for i in range(0, len(self._subscriptions), 100):
            batch = self._subscriptions[i:i + 100]
            ws.send(json.dumps({
                "action":      "subscribe",
                "mode":        "ltp",
                "instruments": batch,
            }))
        self._ready = True

    def _on_message(self, ws, raw):
        try:
            msg = json.loads(raw)
            if isinstance(msg, str):       # server double-encodes: "\"{ ... }\""
                msg = json.loads(msg)
            if not isinstance(msg, dict):
                return
        except Exception:
            return
        if msg.get("mode") != "ltp":
            return
        raw_inst = str(msg.get("instrument", ""))
        # Server may return "NIDX:26000", "NSE:2885", or bare "2885"
        instrument = raw_inst.split(":")[-1] if ":" in raw_inst else raw_inst
        ltp = float((msg.get("data") or {}).get("ltp") or 0)
        if ltp <= 0:
            return

        if instrument == _NIFTY_TOK:
            self._nifty = ltp
            return
        if instrument == _SENSEX_TOK:
            self._sensex = ltp
            return

        ticker = self._ticker_by_token.get(instrument)
        if not ticker:
            return

        with self._lock:
            self._prices[ticker] = ltp

        # Feed into real-time candle builder (delta volume, not cumulative)
        try:
            from candle_builder import process_tick
            from execution.market_data import get_volume_delta
            process_tick(ticker, ltp, get_volume_delta(ticker))
        except Exception:
            pass

    def _on_error(self, ws, error):
        _log.warning("[WS] %s", error)

    def _on_close(self, ws, code, msg):
        self._ready = False
        _log.info("[WS] Closed — code=%s", code)


# ─────────────────────────────────────────
# Module-level singleton + public helpers
# ─────────────────────────────────────────
_feed = _PriceFeed()


def start_price_feed(token: str, ticker_token_map: dict):
    _feed.start(token, ticker_token_map)


def stop_price_feed():
    _feed.stop()


def get_ws_prices() -> dict:
    return _feed.get_prices()


def get_ws_nifty() -> float:
    return _feed.get_nifty()


def get_ws_sensex() -> float:
    return _feed.get_sensex()


def ws_is_ready() -> bool:
    return _feed.is_ready()
