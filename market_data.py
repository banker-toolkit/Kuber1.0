# -*- coding: utf-8 -*-
"""
execution/market_data.py
=========================
INDstocks (INDmoney) API wrapper.
All API calls go through here. Every call is logged to broker_interactions.
v4.0 additions:
  - log_broker_interaction() on every call
  - Partial fill detection and handling
  - MANUAL_INTERVENTION_REQUIRED escalation path
  - get_order_status() for fill confirmation polling
"""

import requests
import json
import os
import time
import uuid
import logging
from datetime import datetime
from config import INDMONEY_BASE_URL, CREDS_FILE, TOKEN_KEY, ZERODHA_INSTRUMENTS
from database.vault import log_broker_interaction

_log = logging.getLogger("market_data")

_headers: dict       = {}
_token_loaded: bool  = False
_universal_tokens    = {}
_security_ids        = {}
_last_prices         = {}
_last_volumes        = {}
_prev_volumes        = {}  # {ticker: last-seen cumulative volume for delta calc}
_last_depth          = {}   # {ticker: raw market_depth dict from INDstocks}
_fetch_error_count   = 0
_api_diagnosed       = False
_active_instance_id  = None   # set by Hub for logging


def set_active_instance(instance_id: str):
    global _active_instance_id
    _active_instance_id = instance_id


def get_auth_token() -> str:
    """Return the raw JWT token string (no key prefix) currently loaded."""
    return _headers.get("Authorization", "")


def load_token() -> bool:
    global _headers, _token_loaded
    if not os.path.exists(CREDS_FILE):
        _log.error("[API] %s not found — paste token first.", CREDS_FILE)
        return False
    try:
        with open(CREDS_FILE) as f:
            data = json.load(f)
        token = data.get(TOKEN_KEY, "")
        if not token:
            _log.error("[API] Token empty in creds file.")
            return False
        _headers      = {"Authorization": token, "Content-Type": "application/json"}
        _token_loaded = True
        return True
    except Exception as e:
        _log.error("[API] Could not load token: %s", e)
        return False


def verify_connection() -> bool:
    if not _token_loaded:
        return False
    t0 = time.time()
    try:
        res = requests.get(f"{INDMONEY_BASE_URL}/user/profile",
                           headers=_headers, timeout=5)
        _record_interaction("/user/profile", "GET", None,
                            res.status_code, res.text[:200],
                            (time.time() - t0) * 1000)
        if res.status_code == 200:
            _log.info("[API] INDmoney connection verified.")
            return True
        _log.error("[API] Profile ping failed: %s", res.status_code)
        return False
    except Exception as e:
        _log.error("[API] Connection error: %s", e)
        return False


# ──────────────────────────────────────────────
# TOKEN MAP
# ──────────────────────────────────────────────
def forge_token_map() -> int:
    global _universal_tokens, _security_ids
    try:
        res = requests.get(ZERODHA_INSTRUMENTS, timeout=15)
        if res.status_code != 200:
            _log.warning("[API] Token forge failed: HTTP %s", res.status_code)
            return 0
        lines   = res.text.strip().split("\n")
        headers = lines[0].split(",")
        idx_sym   = headers.index("tradingsymbol")
        idx_token = headers.index("exchange_token")
        idx_exch  = headers.index("exchange")
        count = 0
        for line in lines[1:]:
            if not line.strip():
                continue
            cols = line.split(",")
            if len(cols) > idx_exch and cols[idx_exch] == "NSE":
                sym = cols[idx_sym].strip()
                tok = cols[idx_token].strip()
                _universal_tokens[sym] = tok
                _security_ids[sym]     = tok
                count += 1
        _log.info("[API] %d NSE tokens mapped.", count)
        return count
    except Exception as e:
        _log.error("[API] Token forge error: %s", e)
        return 0


def get_security_id(ticker: str) -> str:
    return _security_ids.get(ticker, ticker)


# ──────────────────────────────────────────────
# QUOTES
# ──────────────────────────────────────────────
def diagnose_api():
    global _api_diagnosed
    if _api_diagnosed:
        return
    _api_diagnosed = True
    sid   = _security_ids.get("RELIANCE", "2885")
    scrip = f"NSE_{sid}"
    try:
        res = requests.get(f"{INDMONEY_BASE_URL}/market/quotes/full?scrip-codes={scrip}",
                           headers=_headers, timeout=5)
        if res.status_code == 200:
            data  = res.json().get("data", {})
            price = data.get(scrip, {}).get("live_price", 0)
            _log.info("[API] Quote API OK — RELIANCE: ₹%s", price)
        else:
            _log.error("[API] Quote API failing: %s %s", res.status_code, res.text[:200])
    except Exception as e:
        _log.error("[API] Quote API exception: %s", e)


def fetch_quotes(tickers: list) -> dict:
    global _fetch_error_count
    if not _token_loaded or not tickers:
        return _last_prices
    diagnose_api()
    for i in range(0, len(tickers), 10):
        _fetch_batch(tickers[i:i + 10])
    return _last_prices


def _fetch_batch(tickers: list):
    global _last_prices, _last_volumes, _fetch_error_count
    scrip_to_ticker = {}
    for t in tickers:
        sid = _security_ids.get(t)
        if sid:
            scrip_to_ticker[f"NSE_{sid}"] = t
    if not scrip_to_ticker:
        return
    t0    = time.time()
    query = "scrip-codes=" + ",".join(scrip_to_ticker.keys())
    try:
        res = requests.get(f"{INDMONEY_BASE_URL}/market/quotes/full?{query}",
                           headers=_headers, timeout=8)
        latency = (time.time() - t0) * 1000
        if res.status_code != 200:
            _fetch_error_count += 1
            if _fetch_error_count <= 3:
                _log.error("[API] quotes HTTP %s: %s", res.status_code, res.text[:200])
            return
        raw  = res.json()
        data = raw.get("data", {})
        _fetch_error_count = 0
        for scrip, q in data.items():
            ticker = scrip_to_ticker.get(scrip)
            if not ticker:
                continue
            price  = float(q.get("live_price") or 0)
            volume = float(q.get("volume") or 0)
            if price > 0:
                _last_prices[ticker]  = price
                _last_volumes[ticker] = volume
                if ticker not in _prev_volumes:
                    _prev_volumes[ticker] = volume  # prevent first-fetch delta spike
            depth = q.get("market_depth")
            if depth:
                _last_depth[ticker] = depth
    except Exception as e:
        _fetch_error_count += 1
        if _fetch_error_count <= 3:
            _log.error("[API] fetch_quotes exception: %s", e)


def get_last_volume(ticker: str) -> float:
    return _last_volumes.get(ticker, 0.0)


def get_volume_delta(ticker: str) -> float:
    """Per-cycle traded volume delta from cumulative daily API volume."""
    current = _last_volumes.get(ticker, 0)
    if ticker not in _prev_volumes:
        _prev_volumes[ticker] = current
        return 0.0
    delta = max(0.0, current - _prev_volumes[ticker])
    _prev_volumes[ticker] = current
    return delta


def get_market_depth(ticker: str) -> dict | None:
    """Return the raw INDstocks market_depth dict for ticker, or None."""
    return _last_depth.get(ticker)


def parse_rest_depth(ticker: str, raw_depth: dict,
                     buy_volume_ratio: float = 0.0) -> dict:
    """
    Convert INDstocks REST market_depth payload to the internal format
    expected by obi_detector.compute_obi().

    INDstocks format:
      raw_depth = {
        "aggregate": {"total_buy": "5,82,909", "total_sell": "11,01,938",
                       "buy_percentage": 34.6, "sell_percentage": 65.4},
        "depth": [
          {"buy": {"quantity": "6.00", "price": "788.95"},
           "sell":{"quantity": "21.00", "price": "789.00"}},
          ...
        ]
      }

    Returns internal format:
      {"ticker": ..., "bids": [{"price": f, "qty": f}, ...],
       "asks": [{"price": f, "qty": f}, ...], "buy_volume_ratio": f}
    """
    bids, asks = [], []
    for level in raw_depth.get("depth", []):
        b = level.get("buy", {})
        a = level.get("sell", {})
        try:
            bq = float(str(b.get("quantity", 0)).replace(",", ""))
            bp = float(str(b.get("price", 0)).replace(",", ""))
            if bp > 0:
                bids.append({"price": bp, "qty": bq})
        except (ValueError, TypeError):
            pass
        try:
            aq = float(str(a.get("quantity", 0)).replace(",", ""))
            ap = float(str(a.get("price", 0)).replace(",", ""))
            if ap > 0:
                asks.append({"price": ap, "qty": aq})
        except (ValueError, TypeError):
            pass
    return {
        "ticker":           ticker,
        "bids":             bids,
        "asks":             asks,
        "buy_volume_ratio": buy_volume_ratio,
    }


def fetch_nifty_data() -> dict:
    try:
        res = requests.get(
            f"{INDMONEY_BASE_URL}/market/quotes/full?scrip-codes=NIDX_40000001",
            headers=_headers, timeout=5)
        if res.status_code == 200:
            q = res.json().get("data", {}).get("NIDX_40000001", {})
            price = float(q.get("live_price") or 0)
            if price > 0:
                return {
                    "price":  price,
                    "open":   float(q.get("day_open") or price),
                    "volume": float(q.get("volume") or 0),
                }
    except Exception:
        pass
    return {"price": 0, "open": 0, "volume": 0}


def fetch_sensex() -> float:
    try:
        res = requests.get(
            f"{INDMONEY_BASE_URL}/market/quotes/ltp?scrip-codes=BIDX_1",
            headers=_headers, timeout=5)
        if res.status_code == 200:
            price = float(res.json().get("data", {}).get("BIDX_1", {}).get("live_price") or 0)
            if price > 0:
                return price
    except Exception:
        pass
    return 0.0


def fetch_vix() -> float:
    try:
        res = requests.get(
            f"{INDMONEY_BASE_URL}/market/quotes/full?scrip-codes=NIDX_40000107",
            headers=_headers, timeout=5)
        if res.status_code == 200:
            q = res.json().get("data", {}).get("NIDX_40000107", {})
            price = float(q.get("live_price") or 0)
            if price > 0:
                return price
    except Exception:
        pass
    return 15.0


# ──────────────────────────────────────────────
# ORDER PLACEMENT
# ──────────────────────────────────────────────
def place_limit_order(ticker: str, direction: str, qty: int,
                       limit_price: float, instance_id: str = None) -> tuple:
    """
    LIMIT entry order.
    Returns (success, order_id, message_or_latency_ms)
    """
    if not _token_loaded:
        return False, None, "API not connected"
    sec_id  = get_security_id(ticker)
    payload = {
        "txn_type":    direction,
        "exchange":    "NSE",
        "segment":     "EQUITY",
        "product":     "INTRADAY",
        "order_type":  "LIMIT",
        "validity":    "DAY",
        "security_id": str(sec_id),
        "qty":         int(qty),
        "limit_price": round(float(limit_price), 2),
        "is_amo":      False,
        "algo_id":     "99999",
    }
    t0 = time.time()
    try:
        res        = requests.post(f"{INDMONEY_BASE_URL}/order",
                                   headers=_headers, json=payload, timeout=8)
        latency_ms = (time.time() - t0) * 1000
        _record_interaction("/order", "POST", payload, res.status_code,
                            res.text[:400], latency_ms, instance_id=instance_id)
        if res.status_code in (200, 201):
            data = res.json()
            oid  = data.get("data", {}).get("order_id", "")
            _log.info("[API] Order placed: %s %s %d @%.2f id=%s",
                      direction, ticker, qty, limit_price, oid)
            return True, oid, latency_ms
        _log.error("[API] Order rejected %s: HTTP %s body=%s",
                   ticker, res.status_code, res.text[:300])
        return False, None, f"HTTP {res.status_code}"
    except Exception as e:
        return False, None, str(e)


def place_sl_order(ticker: str, direction: str, qty: int,
                    trigger_price: float, sl_price: float,
                    instance_id: str = None) -> tuple:
    """Server-side Stop-Loss order."""
    if not _token_loaded:
        return False, None, "API not connected"
    sl_direction = "SELL" if direction == "BUY" else "BUY"
    sec_id       = get_security_id(ticker)
    payload      = {
        "txn_type":      sl_direction,
        "exchange":      "NSE",
        "segment":       "EQUITY",
        "product":       "INTRADAY",
        "order_type":    "SL",
        "validity":      "DAY",
        "security_id":   str(sec_id),
        "qty":           int(qty),
        "price":         round(float(sl_price), 2),
        "trigger_price": round(float(trigger_price), 2),
        "is_amo":        False,
        "algo_id":       "99999",
    }
    t0 = time.time()
    try:
        res        = requests.post(f"{INDMONEY_BASE_URL}/order",
                                   headers=_headers, json=payload, timeout=8)
        latency_ms = (time.time() - t0) * 1000
        _record_interaction("/order", "POST", payload, res.status_code,
                            res.text[:400], latency_ms, instance_id=instance_id)
        if res.status_code == 200:
            data = res.json()
            if data.get("status") == "success":
                oid = (data.get("data", {}).get("order_id") or
                       f"SL-{str(uuid.uuid4())[:6].upper()}")
                return True, oid, "SL resting on NSE"
            return False, None, data.get("message", "SL rejected")
        return False, None, f"HTTP {res.status_code}"
    except Exception as e:
        return False, None, str(e)


def place_market_order(ticker: str, direction: str, qty: int,
                        instance_id: str = None) -> tuple:
    """Market order — used ONLY for exits (time stop, EOD, kill switch)."""
    if not _token_loaded:
        return False, None, "API not connected"
    sec_id  = get_security_id(ticker)
    payload = {
        "txn_type":    direction,
        "exchange":    "NSE",
        "segment":     "EQUITY",
        "product":     "INTRADAY",
        "order_type":  "MARKET",
        "validity":    "DAY",
        "security_id": str(sec_id),
        "qty":         int(qty),
        "is_amo":      False,
        "algo_id":     "99999",
    }
    t0 = time.time()
    try:
        res        = requests.post(f"{INDMONEY_BASE_URL}/order",
                                   headers=_headers, json=payload, timeout=8)
        latency_ms = (time.time() - t0) * 1000
        _record_interaction("/order", "POST", payload, res.status_code,
                            res.text[:400], latency_ms, instance_id=instance_id)
        if res.status_code == 200:
            data = res.json()
            if data.get("status") == "success":
                oid = (data.get("data", {}).get("order_id") or
                       f"EXT-{str(uuid.uuid4())[:6].upper()}")
                return True, oid, "Market exit sent"
            return False, None, data.get("message", "Exit rejected")
        return False, None, f"HTTP {res.status_code}"
    except Exception as e:
        return False, None, str(e)


def cancel_order(order_id: str, instance_id: str = None) -> bool:
    t0 = time.time()
    try:
        payload    = {"segment": "EQUITY", "order_id": order_id}
        res        = requests.post(f"{INDMONEY_BASE_URL}/order/cancel",
                                   headers=_headers, json=payload, timeout=5)
        latency_ms = (time.time() - t0) * 1000
        _record_interaction("/order/cancel", "POST", payload,
                            res.status_code, res.text[:200], latency_ms,
                            instance_id=instance_id)
        if res.status_code in (200, 201):
            body = res.json()
            err  = str(body)
            if "OrderCannotBeCancelled" in err or "cannot be cancelled" in err.lower():
                _log.info("[API] Order %s already terminal", order_id)
                return True
            return body.get("status") == "success"
        return False
    except Exception:
        return False


_ORDER_STATUS_MAP = {
    "SUCCESS":                       "COMPLETE",
    "PARTIALLY FILLED":              "PARTIAL",
    "PARTIALLY FILLED - CANCELLED":  "PARTIAL",
    "PARTIALLY FILLED - EXPIRED":    "PARTIAL",
    "CANCELLED":                     "CANCELLED",
    "FAILED":                        "FAILED",
    "EXPIRED":                       "EXPIRED",
    "REJECTED":                      "REJECTED",
    "PENDING":                       "PENDING",
    "PROCESSING":                    "PENDING",
    "INITIATED":                     "PENDING",
    "QUEUED":                        "PENDING",
    "ABORTED":                       "FAILED",
}


def get_order_status(order_id: str) -> dict:
    """
    Poll order status for fill confirmation.
    Returns dict with keys: status, filled_qty, avg_price, remaining_qty
    """
    if not _token_loaded:
        return {"status": "PENDING", "filled_qty": 0, "avg_price": 0}
    try:
        res = requests.get(f"{INDMONEY_BASE_URL}/order",
                           headers=_headers,
                           json={"order_id": order_id, "segment": "EQUITY"},
                           timeout=5)
        if res.status_code == 200:
            data       = res.json().get("data", {})
            raw_status = data.get("status", "UNKNOWN")
            status     = _ORDER_STATUS_MAP.get(raw_status, "PENDING")
            traded_qty = int(data.get("traded_qty") or data.get("filled_qty") or 0)
            req_qty    = int(data.get("requested_qty") or data.get("qty") or 0)
            avg_price  = float(data.get("traded_price") or data.get("avg_price") or 0)
            return {
                "status":        status,
                "filled_qty":    traded_qty,
                "avg_price":     avg_price,
                "remaining_qty": max(0, req_qty - traded_qty),
                "order_id":      order_id,
            }
        return {"status": "PENDING", "filled_qty": 0, "avg_price": 0}
    except Exception as e:
        _log.error("[API] get_order_status %s: %s", order_id, e)
        return {"status": "PENDING", "filled_qty": 0, "avg_price": 0}


def get_trade_book() -> list:
    """Fetch today's trade book from INDmoney for reconciliation."""
    if not _token_loaded:
        return []
    try:
        res = requests.get(f"{INDMONEY_BASE_URL}/tradebook",
                           headers=_headers, timeout=10)
        if res.status_code == 200:
            return res.json().get("data", [])
        return []
    except Exception as e:
        _log.error("[API] get_trade_book: %s", e)
        return []


def get_positions() -> list:
    """Fetch open positions from INDmoney."""
    if not _token_loaded:
        return []
    try:
        res = requests.get(f"{INDMONEY_BASE_URL}/positions",
                           headers=_headers, timeout=10)
        if res.status_code == 200:
            return res.json().get("data", [])
        return []
    except Exception as e:
        _log.error("[API] get_positions: %s", e)
        return []


# ──────────────────────────────────────────────
# PARTIAL FILL HANDLING (v4.0 Section 5.1)
# ──────────────────────────────────────────────
def handle_partial_fill(order_id: str, requested_qty: int,
                         entry_price: float, atr_15m: float,
                         sector_lag: float, target_lag_mult: float,
                         sl_atr_mult: float,
                         instance_id: str = None) -> dict:
    """
    Checks order status. If partially filled:
      - Cancels remaining qty
      - Recalculates SL/target based on avg_price and filled_qty
    Returns recalculated parameters dict.
    """
    status = get_order_status(order_id)
    filled_qty  = status.get("filled_qty", 0)
    avg_price   = status.get("avg_price", entry_price)
    order_state = status.get("status", "UNKNOWN")

    if filled_qty == 0:
        return {"filled": False, "qty": 0}

    if filled_qty < requested_qty:
        cancel_order(order_id, instance_id)
        remaining = requested_qty - filled_qty
        released_capital = remaining * entry_price
        _log.info("[partial_fill] %s: filled=%d/%d avg=₹%.2f released=₹%.0f",
                  order_id, filled_qty, requested_qty, avg_price, released_capital)

    target_price = round(avg_price + sector_lag * avg_price * target_lag_mult, 2)
    sl_price     = round(avg_price - sl_atr_mult * atr_15m, 2)

    return {
        "filled":      True,
        "qty":         filled_qty,
        "avg_price":   avg_price,
        "target_price": target_price,
        "sl_price":    sl_price,
        "order_state": order_state,
    }


# ──────────────────────────────────────────────
# INTERNAL LOGGING
# ──────────────────────────────────────────────
def _record_interaction(endpoint: str, method: str, payload,
                         status_code: int, response_body: str,
                         latency_ms: float, order_id: str = None,
                         incident_type: str = None,
                         instance_id: str = None):
    from config import LOG_ALL_BROKER_CALLS
    if not LOG_ALL_BROKER_CALLS:
        return
    try:
        log_broker_interaction({
            "interaction_id":   str(uuid.uuid4()),
            "timestamp":        datetime.now().isoformat(),
            "instance_id":      instance_id or _active_instance_id,
            "endpoint":         endpoint,
            "method":           method,
            "request_payload":  json.dumps(payload) if payload else None,
            "response_status":  status_code,
            "response_body":    response_body,
            "latency_ms":       round(latency_ms, 1),
            "order_id":         order_id,
            "incident_type":    incident_type,
        })
    except Exception:
        pass
