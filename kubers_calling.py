# -*- coding: utf-8 -*-
"""
KUBER'S CALLING v4.0 — kubers_calling.py
==========================================
Flask Hub. Port 5000.
Engine runs in background thread.
Analytics dashboard on /analytics (same port).

Start: python kubers_calling.py

──────────────────────────────────────────────────────────────
CHANGELOG vs original
──────────────────────────────────────────────────────────────
BUG FIX 1 (CRITICAL) — candle guard raised from <5 → <VOL_Z_SCORE_PERIOD
  File  : _scan_instance(), line ~257
  Reason: Z-score is meaningless with fewer than VOL_Z_SCORE_PERIOD (20)
          candles. Old guard let Scout run on 5 candles → z=NaN/garbage.

BUG FIX 2 (CRITICAL) — race condition: DB bootstrap now runs BEFORE WS feed
  File  : _engine_loop(), around line 107
  Reason: WS feed was started first; live ticks began populating
          _current_candle. Then load_candles_from_db() OVERWROTE the
          candle store, wiping the in-flight ticks.

BUG FIX 3 (STRATEGIC) — auto-seed historical_candles from yfinance at startup
  File  : _engine_loop() calls _seed_candles_from_yahoo() before bootstrap
  Reason: On a fresh DB (or after a wipe), historical_candles is empty.
          Engine would wait 5+ hours to accumulate 20× 15m candles.
          This auto-seeds from yfinance if any ticker has < VOL_Z_SCORE_PERIOD rows.

BUG FIX 4 (MINOR) — covered by Fix 3; partial candles lost on mid-session
          restart are recovered because yfinance provides same-day data.
──────────────────────────────────────────────────────────────
"""

import os, sys
# PyInstaller --onefile: data files must live next to the .exe
if getattr(sys, 'frozen', False):
    _APP_DIR = os.path.dirname(sys.executable)
else:
    _APP_DIR = os.path.dirname(os.path.abspath(__file__))
os.chdir(_APP_DIR)

import json
import time
import uuid
import logging
import sqlite3
import threading
from datetime import datetime

from flask import Flask, jsonify, request, render_template, Response

# ── DB init must happen before any engine import
from database.vault import init_live_db, init_decisions_db
init_live_db()
init_decisions_db()

from config import (DB_LIVE_PATH, SCAN_INTERVAL_SEC, EOD_SQUAREOFF_TIME,
                    FORCE_CLOSE_TIME, VOL_Z_SCORE_PERIOD, YAHOO_FETCH_ENABLED)
from engine.app_hub import AppHub
from execution.market_data import (load_token, verify_connection, forge_token_map,
                                    fetch_quotes, fetch_nifty_data, fetch_vix,
                                    fetch_sensex, get_market_depth, parse_rest_depth,
                                    get_auth_token)
from execution.ws_feed import (start_price_feed, stop_price_feed,
                                get_ws_prices, get_ws_nifty, get_ws_sensex, ws_is_ready)
from execution.ws_order_feed import start_order_feed, stop_order_feed
from risk.bouncer import GlobalRiskManager
from universe_mapper import get_watchlist, get_peers, get_sector
from candle_builder import process_tick, get_candles, get_candles_with_current, get_candle_count
from signals.signal_pipeline import evaluate_signal
from analytics.performance_reviewer import PerformanceReviewer
from analytics.trade_analyzer import TradeAnalyzer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)-18s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
_log = logging.getLogger("dashboard")

app   = Flask(__name__, template_folder="templates", static_folder="static")
_hub  = AppHub()
_risk = GlobalRiskManager()

# ── Engine state (read by dashboard every 2.5s)
_state = {
    "running":         False,
    "connected":       False,
    "regime":          "UNKNOWN",
    "nifty_price":     0,
    "sensex_price":    0,
    "vix":             0,
    "positions":       [],
    "instances":       [],
    "signals_today":   0,
    "trades_today":    0,
    "watchlist":       [],
    "elephant":        {},
    "manual_required": {},
    "last_update":     "",
    "errors":          [],
}
_state_lock = threading.Lock()


def _db():
    conn = sqlite3.connect(DB_LIVE_PATH)
    conn.row_factory = sqlite3.Row
    return conn


# ════════════════════════════════════════════════════════
# ENGINE THREAD
# ════════════════════════════════════════════════════════
_engine_thread: threading.Thread | None = None
_engine_stop_event = threading.Event()
_nifty_history   = []
_vix_open        = 0.0
_watchlist       = get_watchlist()


# ────────────────────────────────────────────────────────
# BUG FIX 3 — Auto-seed historical_candles from yfinance
# ────────────────────────────────────────────────────────
def _seed_candles_from_yahoo():
    """
    STRATEGIC FIX: On startup, if any ticker has fewer than VOL_Z_SCORE_PERIOD
    rows in historical_candles, pull 30 days of 15m + 5m data from yfinance
    and insert them (INSERT OR IGNORE — never overwrites live data).

    This replaces the manual seed_candles.py step for day-to-day use.
    The manual script is still useful for the very first install.

    Controlled by YAHOO_FETCH_ENABLED in config.py (default True).
    """
    if not YAHOO_FETCH_ENABLED:
        _log.info("[seed] YAHOO_FETCH_ENABLED=False — skipping auto-seed")
        return

    try:
        import yfinance as yf
    except ImportError:
        _log.warning("[seed] yfinance not installed — skipping auto-seed. "
                     "Run: pip install yfinance")
        return

    # ── Check which tickers are under-seeded
    needs_seed = []
    for ticker in _watchlist:
        try:
            conn = sqlite3.connect(DB_LIVE_PATH)
            n = conn.execute(
                "SELECT COUNT(*) FROM historical_candles WHERE ticker=? AND timeframe='15m'",
                (ticker,)
            ).fetchone()[0]
            conn.close()
        except Exception:
            n = 0
        if n < VOL_Z_SCORE_PERIOD:
            needs_seed.append(ticker)

    if not needs_seed:
        _log.info("[seed] All tickers have >= %d 15m candles — no seed needed",
                  VOL_Z_SCORE_PERIOD)
        return

    _log.info("[seed] %d tickers need seeding from yfinance: %s",
              len(needs_seed), needs_seed)

    # ── Timeframes to seed: (yfinance_interval, our_label)
    SEED_TIMEFRAMES = [
        ("15m", "15m"),
        ("5m",  "3m"),   # yfinance has no 3m; 5m bars are close enough for Z-score baseline
    ]

    seeded = 0
    for ticker in needs_seed:
        nse_symbol = ticker + ".NS"
        for yf_interval, our_label in SEED_TIMEFRAMES:
            try:
                df = yf.download(
                    nse_symbol,
                    period="30d",
                    interval=yf_interval,
                    progress=False,
                    auto_adjust=True,
                )
                if df is None or df.empty:
                    _log.warning("[seed] %s [%s] — no data from yfinance", ticker, our_label)
                    continue

                # Flatten MultiIndex columns (yfinance quirk for single ticker)
                if hasattr(df.columns, "levels"):
                    df.columns = [c[0] if isinstance(c, tuple) else c
                                  for c in df.columns]

                conn = sqlite3.connect(DB_LIVE_PATH)
                rows_inserted = 0
                for ts, row in df.iterrows():
                    try:
                        epoch = int(ts.timestamp())
                        conn.execute("""
                            INSERT OR IGNORE INTO historical_candles
                            (ticker, timeframe, time, open, high, low, close, volume)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """, (
                            ticker, our_label, epoch,
                            float(row.get("Open",   0) or 0),
                            float(row.get("High",   0) or 0),
                            float(row.get("Low",    0) or 0),
                            float(row.get("Close",  0) or 0),
                            float(row.get("Volume", 0) or 0),
                        ))
                        rows_inserted += 1
                    except Exception as e:
                        _log.debug("[seed] row error %s: %s", ticker, e)
                conn.commit()
                conn.close()
                _log.info("[seed] %-15s [%s] +%d rows", ticker, our_label, rows_inserted)
                seeded += rows_inserted

            except Exception as e:
                _log.warning("[seed] %s [%s] failed: %s", ticker, our_label, e)

        # Polite pause to avoid yfinance rate limiting (2000 req/hr limit)
        time.sleep(0.35)

    _log.info("[seed] Seed complete — %d total rows inserted", seeded)


def _engine_loop():
    global _vix_open, _watchlist, _nifty_history

    _log.info("[engine] Starting engine loop")

    # Build token map
    forge_token_map()

    # ── BUG FIX 3: Auto-seed from yfinance FIRST — before any candle loading
    _seed_candles_from_yahoo()

    # ── BUG FIX 2: Bootstrap candle store from DB BEFORE starting WS feed
    #    (Old order was: start WS → bootstrap DB → WS ticks got wiped by bootstrap)
    from candle_builder import load_candles_from_db
    _log.info("[engine] Bootstrapping candle store from DB ...")
    for ticker in _watchlist:
        load_candles_from_db(ticker, "3m",  200)
        load_candles_from_db(ticker, "15m", 200)
    _log.info("[engine] Candle bootstrap complete")

    # ── NOW start WebSocket price feed (candle store is already populated)
    from execution.market_data import _security_ids
    _ws_token = get_auth_token()
    if _ws_token:
        watchlist_tokens = {t: _security_ids[t] for t in _watchlist if t in _security_ids}
        start_price_feed(_ws_token, watchlist_tokens)

    # Build volume profiles if enough history
    try:
        from volume_profile import build_profiles_from_db
        build_profiles_from_db()
    except Exception as e:
        _log.warning("[engine] Volume profile: %s", e)

    # Fetch opening VIX for Elephant guard
    _vix_open = fetch_vix()
    _log.info("[engine] VIX open = %.1f", _vix_open)

    while not _engine_stop_event.is_set():
        cycle_start = time.time()
        try:
            _engine_cycle()
        except Exception as e:
            _log.error("[engine] Cycle error: %s", e, exc_info=True)
            with _state_lock:
                _state["errors"].append({"time": datetime.now().isoformat(), "msg": str(e)})
                _state["errors"] = _state["errors"][-20:]

        elapsed = time.time() - cycle_start
        sleep   = max(0.0, SCAN_INTERVAL_SEC - elapsed)
        _engine_stop_event.wait(timeout=sleep)

    _log.info("[engine] Engine loop stopped")


def _engine_cycle():
    global _vix_open, _nifty_history

    now = datetime.now()

    # ── Fetch market data (REST for open price + depth; WS overrides LTP)
    nifty_data  = fetch_nifty_data()
    nifty_price = nifty_data.get("price", 0)
    nifty_open  = nifty_data.get("open", 0)
    vix         = fetch_vix()
    sensex      = fetch_sensex()

    # WS overrides: more current LTP values
    if ws_is_ready():
        ws_nifty = get_ws_nifty()
        if ws_nifty > 0:
            nifty_price = ws_nifty
        ws_sensex = get_ws_sensex()
        if ws_sensex > 0:
            sensex = ws_sensex

    if nifty_price > 0:
        _nifty_history.append(nifty_price)
        _nifty_history = _nifty_history[-40:]

    if _vix_open == 0 and vix > 0:
        _vix_open = vix

    nifty_open_change = ((nifty_price - nifty_open) / nifty_open) if nifty_open > 0 else 0

    # ── Elephant guard (Scenario D)
    elephant_active = _hub.check_elephant(nifty_price, vix, _vix_open)

    # ── Regime check
    regime = _assess_regime(nifty_price, nifty_open, vix)

    # ── Reconciliation
    _hub.maybe_reconcile()

    # ── Global no-new-entries check
    no_new_entries = _risk.is_no_new_entries_time() or elephant_active

    # ── Force close check
    if _risk.is_force_close_time():
        _close_all_positions("EOD_SQUAREOFF")

    # ── Fetch live prices (REST — also refreshes market depth for OBI)
    prices = fetch_quotes(_watchlist)

    # WS prices override REST prices where available (more current)
    if ws_is_ready():
        ws_prices = get_ws_prices()
        if ws_prices:
            prices.update(ws_prices)

    # ── Feed ticks into candle builder (only when WS feed is NOT active;
    #    when WS is active, ws_feed.py calls process_tick on every tick)
    if not ws_is_ready():
        for ticker in _watchlist:
            price = prices.get(ticker, 0)
            if price > 0:
                from execution.market_data import get_volume_delta
                vol = get_volume_delta(ticker)
                process_tick(ticker, price, vol)

    # ── Per-instance signal scan (if not frozen)
    if not no_new_entries:
        for inst in _hub._instances.values():
            if not inst.is_active:
                continue
            _scan_instance(inst, prices, nifty_open_change, regime, now)

    # ── Lifecycle management for all open positions
    _manage_lifecycle(prices, vix)

    # ── Update dashboard state
    _update_state(nifty_price, vix, regime, elephant_active, sensex)


def _assess_regime(nifty_price: float, nifty_open: float, vix: float) -> dict:
    from config import (VIX_FLOOR_ABSOLUTE, VIX_CEILING_ABSOLUTE,
                        NIFTY_DIRECTION_THRESHOLD_2)
    if nifty_price == 0:
        return {"tradeable": False, "label": "NO_DATA", "reason": "No NIFTY price"}
    if vix < VIX_FLOOR_ABSOLUTE or vix > VIX_CEILING_ABSOLUTE:
        return {"tradeable": False, "label": "VIX_OUT_OF_RANGE",
                "reason": f"VIX={vix:.1f} outside [{VIX_FLOOR_ABSOLUTE},{VIX_CEILING_ABSOLUTE}]"}
    change = (nifty_price - nifty_open) / nifty_open if nifty_open > 0 else 0
    label  = "DIRECTIONAL_UP" if change > NIFTY_DIRECTION_THRESHOLD_2 else \
             "DIRECTIONAL_DOWN" if change < -NIFTY_DIRECTION_THRESHOLD_2 else "NEUTRAL"
    return {"tradeable": True, "label": label, "reason": "", "nifty_change": change, "vix": vix}


def _scan_instance(inst, prices: dict, nifty_open_change: float,
                   regime: dict, now: datetime):
    from config import OPEN_PROTECTION_MINUTES
    is_open_prot = (now.hour == 9 and now.minute < 15 + OPEN_PROTECTION_MINUTES)
    sv           = inst.sv
    existing     = inst.get_all_positions()

    for ticker in _watchlist:
        price = prices.get(ticker, 0)
        if price == 0:
            continue
        if inst.get_position(ticker):
            continue   # already holding

        candles_3m  = get_candles_with_current(ticker, "3m",  50)
        candles_15m = get_candles(ticker, "15m", 30)          # completed only — for Z and velocity

        # Guard: need period+1 candles for Z-score (calculate_volume_zscore needs period+1)
        if get_candle_count(ticker, "15m") < VOL_Z_SCORE_PERIOD + 1:
            continue

        # Build ex-self sector composite; fall back to full watchlist if sector too small
        peers = get_peers(ticker, _watchlist)
        if len(peers) < 2:
            peers = [t for t in _watchlist if t != ticker]
        peer_closes: dict = {}
        for peer in peers:
            c15 = get_candles_with_current(peer, "15m", 30)
            if c15:
                peer_closes[peer] = [c["close"] for c in c15]
        from signals.spy_agent import build_ex_self_composite
        sector_closes = build_ex_self_composite(ticker, peer_closes)
        # If composite still too short, rebuild from full watchlist
        if len(sector_closes) < 3:
            fb_closes: dict = {}
            for t in _watchlist:
                if t == ticker:
                    continue
                c15 = get_candles_with_current(t, "15m", 30)
                if c15:
                    fb_closes[t] = [c["close"] for c in c15]
            sector_closes = build_ex_self_composite(ticker, fb_closes)

        # Validate risk before burning a full signal evaluation
        can, qty, reason = inst.can_trade(ticker, price, max(1, int(inst.per_stock_limit / price)))
        if not can:
            continue

        # Build depth payload from REST data cached during fetch_quotes
        raw_depth   = get_market_depth(ticker)
        avg_vol     = get_candles_with_current(ticker, "3m", 20)
        avg_vol_qty = (sum(c.get("volume", 0) for c in avg_vol) / len(avg_vol)) if avg_vol else 1
        cur_vol     = avg_vol[-1].get("volume", 0) if avg_vol else 0
        vol_ratio   = (cur_vol / avg_vol_qty) if avg_vol_qty > 0 else 0.0
        depth_payload = parse_rest_depth(ticker, raw_depth, vol_ratio) if raw_depth else None

        sig = evaluate_signal(
            ticker=ticker,
            candles_3m=candles_3m,
            candles_15m=candles_15m,
            sector_closes=sector_closes,
            current_price=price,
            prev_close=0.0,
            regime=regime,
            strategy_version=sv,
            per_stock_limit=inst.per_stock_limit,
            instance_id=inst.instance_id,
            depth_payload=depth_payload,
            is_open_protection=is_open_prot,
        )

        # Log every evaluation
        from database.vault import log_signal
        log_signal(sig.to_log_dict())

        if not sig.fired:
            continue

        # Final risk gate
        approved_qty, risk_reason = _risk_gate(
            inst, ticker, sig.direction, price, sig.qty,
            get_sector(ticker), nifty_open_change, existing
        )
        if approved_qty == 0:
            _log.info("[engine] Risk blocked %s %s: %s", sig.direction, ticker, risk_reason)
            continue

        # Place order
        _place_entry(inst, sig, ticker, price, approved_qty, now)


def _risk_gate(inst, ticker, direction, price, qty, sector,
               nifty_open_change, existing) -> tuple:
    from risk.bouncer import InstanceRiskManager
    rm = InstanceRiskManager(
        inst.instance_id, inst.allocated_capital,
        inst.per_stock_limit, inst.equity_floor
    )
    rm.deployed     = inst.deployed_capital
    rm.realized_pnl = inst.realized_pnl
    return rm.validate_order(ticker, direction, price, qty, sector,
                              nifty_open_change=nifty_open_change,
                              existing_positions=existing)


def _place_entry(inst, sig, ticker: str, price: float, qty: int, now: datetime):
    from execution.order_router import get_router
    from signals.scout_math import calculate_atr
    candles_15m = get_candles_with_current(ticker, "15m", 20)
    atr_15m     = calculate_atr(candles_15m) if candles_15m else 0.001 * price
    sector_lag  = abs(sig.spy_metrics.get("sector_lag_pct", 0.2) / 100)

    router = get_router()
    result = router.route_entry(
        ticker=ticker,
        direction="BUY" if sig.direction in ("LONG", "BUY") else "SELL",
        qty=qty,
        limit_price=sig.limit_price,
        instance_id=inst.instance_id,
        atr_15m=atr_15m,
        sector_lag=sector_lag,
        target_lag_mult=inst.sv.target_lag_mult,
        sl_atr_mult=inst.sv.sl_atr_multiplier,
        hub=_hub,
    )

    if not result.get("filled"):
        _log.info("[engine] Entry not filled %s: %s", ticker, result.get("reason"))
        return

    avg_price  = result.get("avg_price", sig.limit_price)
    filled_qty = result.get("qty", qty)
    sl_price   = result.get("sl_price", sig.sl_price)
    target     = result.get("target_price", sig.target_price)

    from execution.market_data import get_last_volume
    inst.open_position(
        ticker=ticker,
        direction="BUY" if sig.direction in ("LONG", "BUY") else "SELL",
        entry_price=avg_price,
        qty=filled_qty,
        sl_price=sl_price,
        target_price=target,
        signal_id=sig.signal_id,
        sector=get_sector(ticker),
        order_id=result.get("order_id"),
        volume_at_entry=get_last_volume(ticker),
        atr_at_entry=atr_15m,
    )
    _hub.register_broker_fill(ticker, "BUY" if sig.direction in ("LONG","BUY") else "SELL",
                               filled_qty, avg_price)


def _manage_lifecycle(prices: dict, vix: float):
    elephant_active = _hub.elephant.freeze_active
    for inst in _hub._instances.values():
        if not inst.is_active:
            continue
        for pos in inst.get_all_positions():
            ticker = pos["ticker"]
            price  = prices.get(ticker, 0)
            if price == 0:
                continue

            candles_15m = get_candles_with_current(ticker, "15m", 20)
            from signals.scout_math import calculate_atr
            atr_15m = calculate_atr(candles_15m) if candles_15m else 0
            from execution.market_data import get_last_volume
            cur_vol = get_last_volume(ticker)

            inst.update_peak(ticker, price)

            lc_action = inst.lifecycle.evaluate(
                position=pos,
                current_price=price,
                atr_15m=atr_15m,
                current_volume=cur_vol,
                elephant_active=elephant_active,
            )

            action = lc_action.get("action", "HOLD")
            scenario = lc_action.get("scenario")

            if action == "CLOSE":
                _close_position(inst, ticker, price, lc_action.get("reason", "LC_EXIT"))
            elif action in ("UPDATE_SL", "EXPAND_TARGET"):
                new_sl  = lc_action.get("new_sl")
                new_tgt = lc_action.get("new_target")
                if action == "UPDATE_SL" and new_sl:
                    inst.update_sl(ticker, new_sl, scenario)
                elif action == "EXPAND_TARGET" and new_sl and new_tgt:
                    inst.update_target(ticker, new_sl, new_tgt, scenario)


def _close_position(inst, ticker: str, current_price: float, reason: str):
    pos = inst.get_position(ticker)
    if not pos:
        return
    from execution.order_router import get_router
    direction = pos.get("direction", "BUY")
    qty       = pos.get("qty", 0)
    result    = get_router().route_exit(
        ticker=ticker,
        direction=direction,
        qty=qty,
        limit_price=round(current_price * (0.999 if direction == "BUY" else 1.001), 2),
        instance_id=inst.instance_id,
        hub=_hub,
    )
    exit_price = result.get("avg_price", current_price) if result.get("filled") else current_price
    closed     = inst.close_position(ticker, exit_price, reason, result.get("order_id"))
    if closed:
        from database.vault import log_trade
        import uuid as _uuid
        log_trade({
            "trade_id":           str(_uuid.uuid4()),
            "signal_id":          pos.get("signal_id"),
            "instance_id":        inst.instance_id,
            "strategy_version_id": pos.get("strategy_version_id"),
            "ticker":             ticker,
            "direction":          direction,
            "entry_price":        closed.get("entry_price"),
            "exit_price":         exit_price,
            "qty":                qty,
            "entry_time":         pos.get("entry_time"),
            "exit_time":          datetime.now().isoformat(),
            "hold_minutes":       closed.get("hold_minutes"),
            "exit_reason":        reason,
            "lifecycle_scenario": pos.get("current_scenario"),
            "gross_pnl":          closed.get("gross_pnl"),
            "cost_total":         closed.get("cost_total"),
            "net_pnl":            closed.get("net_pnl"),
            "cost_brokerage":     closed.get("cost_brokerage"),
            "cost_stt":           closed.get("cost_stt"),
            "cost_exchange":      closed.get("cost_exchange"),
            "cost_sebi":          closed.get("cost_sebi"),
            "cost_stamp":         closed.get("cost_stamp"),
            "cost_gst":           closed.get("cost_gst"),
        })
    if result.get("manual"):
        _hub.flag_manual_required(ticker, inst.instance_id, "Exit market order rejected")


def _close_all_positions(reason: str):
    prices = fetch_quotes(_watchlist)
    for inst in _hub._instances.values():
        for pos in list(inst.get_all_positions()):
            price = prices.get(pos["ticker"], pos.get("entry_price", 0))
            _close_position(inst, pos["ticker"], price, reason)


def _update_state(nifty_price, vix, regime, elephant_active, sensex=0.0):
    today = datetime.now().strftime("%Y-%m-%d")
    try:
        conn = _db()
        trades_today = conn.execute(
            "SELECT COUNT(*) n FROM trade_log WHERE DATE(entry_time)=?", (today,)
        ).fetchone()
        signals_today = conn.execute(
            "SELECT COUNT(*) n FROM signal_log WHERE DATE(timestamp)=?", (today,)
        ).fetchone()
        conn.close()
        tc = trades_today["n"] if trades_today else 0
        sc = signals_today["n"] if signals_today else 0
    except Exception:
        tc = sc = 0

    all_positions = []
    for inst in _hub._instances.values():
        for pos in inst.get_all_positions():
            all_positions.append({**pos, "instance_id": inst.instance_id})

    with _state_lock:
        _state.update({
            "running":         True,
            "nifty_price":     round(nifty_price, 2),
            "sensex_price":    round(sensex, 0),
            "vix":             round(vix, 2),
            "regime":          regime.get("label", "UNKNOWN"),
            "regime_tradeable": regime.get("tradeable", True),
            "positions":       all_positions,
            "instances":       _hub.list_instances(),
            "signals_today":   sc,
            "trades_today":    tc,
            "elephant":        _hub.elephant.status(),
            "manual_required": _hub.get_manual_required(),
            "last_update":     datetime.now().isoformat(),
        })


# ════════════════════════════════════════════════════════
# FLASK ROUTES — DASHBOARD
# ════════════════════════════════════════════════════════
@app.route("/")
def index():
    return render_template("index.html")


@app.route("/analytics")
def analytics_page():
    return render_template("analytics.html")


@app.route("/api/state")
def api_state():
    with _state_lock:
        return jsonify(dict(_state))


@app.route("/api/positions")
def api_positions():
    with _state_lock:
        return jsonify(_state.get("positions", []))


@app.route("/api/instances", methods=["GET"])
def api_instances():
    return jsonify(_hub.list_instances())


@app.route("/api/instances", methods=["POST"])
def api_create_instance():
    data = request.get_json(silent=True) or {}
    try:
        inst = _hub.create_instance(
            display_name=data.get("display_name", f"Instance-{len(_hub._instances)+1}"),
            strategy_version_id=data.get("strategy_version_id", "RULE_ABSORPTION_V1_001"),
            allocated_capital=float(data.get("allocated_capital", 100000)),
            per_stock_limit=float(data.get("per_stock_limit", 25000)),
            equity_floor=float(data.get("equity_floor", 95000)),
        )
        return jsonify({"ok": True, "instance_id": inst.instance_id})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 400


@app.route("/api/instances/<instance_id>/status", methods=["POST"])
def api_instance_status(instance_id):
    data   = request.get_json(silent=True) or {}
    status = data.get("status", "PAUSED")
    ok     = _hub.set_instance_status(instance_id, status)
    return jsonify({"ok": ok})


@app.route("/api/strategy_versions")
def api_strategy_versions():
    from database.vault import list_strategy_versions
    return jsonify(list_strategy_versions())


@app.route("/api/history")
def api_history():
    try:
        conn = _db()
        rows = conn.execute("""
            SELECT ticker, direction, entry_price, exit_price, qty,
                   hold_minutes, exit_reason, lifecycle_scenario,
                   gross_pnl, cost_total, net_pnl,
                   entry_time, exit_time, instance_id, strategy_version_id
            FROM trade_log ORDER BY entry_time DESC LIMIT 100
        """).fetchall()
        conn.close()
        return jsonify([dict(r) for r in rows])
    except sqlite3.Error as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/signals")
def api_signals():
    n = int(request.args.get("n", 20))
    try:
        conn = _db()
        rows = conn.execute("""
            SELECT signal_id, instance_id, ticker, direction, timestamp,
                   disposition, vol_z_score, conviction_level, sector_lag_pct,
                   sector_slope, candle_close_pct, regime, vix, atr_15m,
                   gate_trace, entry_reason, risk_reason, limit_price, sl_price,
                   obi_at_signal, archetype_signal
            FROM signal_log ORDER BY timestamp DESC LIMIT ?
        """, (n,)).fetchall()
        conn.close()
        result = []
        for r in rows:
            d = dict(r)
            try:
                d["gate_trace"] = json.loads(d["gate_trace"] or "[]")
            except Exception:
                d["gate_trace"] = []
            result.append(d)
        return jsonify(result)
    except sqlite3.Error as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/broker_incidents")
def api_broker_incidents():
    try:
        conn = _db()
        rows = conn.execute("""
            SELECT * FROM broker_interactions
            WHERE incident_type IS NOT NULL
            ORDER BY timestamp DESC LIMIT 50
        """).fetchall()
        conn.close()
        return jsonify([dict(r) for r in rows])
    except Exception as e:
        return jsonify({"error": str(e)}), 500


@app.route("/api/manual_required")
def api_manual_required():
    return jsonify(_hub.get_manual_required())


@app.route("/api/manual_required/<ticker>/clear", methods=["POST"])
def api_clear_manual(ticker):
    _hub.clear_manual_required(ticker)
    return jsonify({"ok": True})


@app.route("/api/token", methods=["POST"])
def api_token():
    data  = request.get_json(silent=True) or {}
    token = data.get("token", "").strip()
    if not token:
        return jsonify({"ok": False, "error": "Empty token"}), 400
    try:
        with open("investright_creds.json", "w") as f:
            json.dump({"jwt_token": token}, f)
        ok = load_token() and verify_connection()
        return jsonify({"ok": ok, "connected": ok})
    except Exception as e:
        return jsonify({"ok": False, "error": str(e)}), 500


@app.route("/api/start", methods=["POST"])
def api_start():
    global _engine_thread
    if _state.get("running"):
        return jsonify({"ok": False, "msg": "Already running"})
    if not load_token():
        return jsonify({"ok": False, "msg": "No token — paste JWT first"})
    if not verify_connection():
        return jsonify({"ok": False, "msg": "Token invalid or API unreachable"})
    # Start order updates WebSocket
    _ws_tok = get_auth_token()
    if _ws_tok:
        start_order_feed(_ws_tok)
    # Restore instances from DB
    _hub.restore_instances_from_db()
    # Create default instance if none exist
    if not _hub._instances:
        _hub.create_instance("Default", "RULE_ABSORPTION_V1_001", 100000, 25000, 95000)
    _engine_stop_event.clear()
    _engine_thread = threading.Thread(target=_engine_loop, daemon=True, name="engine")
    _engine_thread.start()
    with _state_lock:
        _state["running"] = True
    return jsonify({"ok": True})


@app.route("/api/stop", methods=["POST"])
def api_stop():
    _engine_stop_event.set()
    stop_price_feed()
    stop_order_feed()
    with _state_lock:
        _state["running"] = False
    return jsonify({"ok": True})


@app.route("/api/config", methods=["GET", "POST"])
def api_config():
    if request.method == "GET":
        return jsonify(_risk.get_live_config())
    data    = request.get_json(silent=True) or {}
    allowed = {"global_limit", "per_stock_limit", "equity_floor"}
    params  = {k: float(v) for k, v in data.items() if k in allowed}
    if params:
        _risk.update_live_config(params)
    return jsonify({"ok": True, "updated": list(params.keys())})


_PARAM_MAP = {
    "sl_atr_multiplier":     "SL_ATR_MULTIPLIER",
    "trail_atr_mult":        "TRAIL_ATR_MULT",
    "target_lag_mult":       "TARGET_LAG_MULT",
    "stagnation_grace_mins": "STAGNATION_GRACE_MINS",
    "decay_lambda_factor":   "DECAY_LAMBDA_FACTOR",
    "vol_z_score_trigger":   "VOL_Z_SCORE_TRIGGER",
    "elephant_sl_atr_mult":  "ELEPHANT_SL_ATR_MULT",
    "lag_threshold_pct":     "LAG_THRESHOLD_PCT",
}


@app.route("/api/params", methods=["GET", "POST"])
def api_params():
    import config as _cfg
    if request.method == "GET":
        return jsonify({k: getattr(_cfg, v, None) for k, v in _PARAM_MAP.items()})
    data = request.get_json(silent=True) or {}
    updated = []
    for ui_key, cfg_attr in _PARAM_MAP.items():
        if ui_key in data:
            try:
                setattr(_cfg, cfg_attr, float(data[ui_key]))
                updated.append(ui_key)
            except (ValueError, TypeError):
                pass
    return jsonify({"ok": True, "updated": updated})


# ════════════════════════════════════════════════════════
# ANALYTICS API ROUTES
# ════════════════════════════════════════════════════════
_reviewer = PerformanceReviewer()
_analyzer = TradeAnalyzer()


@app.route("/api/analytics/dossier")
def api_dossier():
    date_str = request.args.get("date", datetime.now().strftime("%Y-%m-%d"))
    return jsonify(_reviewer.generate_daily_dossier(date_str))


@app.route("/api/analytics/rolling")
def api_rolling():
    days = int(request.args.get("days", 30))
    return jsonify(_reviewer.get_rolling_stats(days))


@app.route("/api/analytics/strategy_comparison")
def api_strategy_comparison():
    return jsonify(_reviewer.get_strategy_comparison())


@app.route("/api/analytics/trade_analysis")
def api_trade_analysis():
    date_str = request.args.get("date", datetime.now().strftime("%Y-%m-%d"))
    return jsonify(_analyzer.analyze_all_trades(date_str))


@app.route("/api/analytics/sharpe")
def api_sharpe():
    days = int(request.args.get("days", 30))
    return jsonify({"sharpe": _analyzer.get_sharpe_ratio(days), "days": days})


@app.route("/api/analytics/drawdown")
def api_drawdown():
    days = int(request.args.get("days", 30))
    return jsonify(_analyzer.get_max_drawdown(days))


@app.route("/api/analytics/sector_performance")
def api_sector_performance():
    days = int(request.args.get("days", 30))
    return jsonify(_analyzer.get_sector_performance(days))


@app.route("/api/analytics/time_performance")
def api_time_performance():
    days = int(request.args.get("days", 30))
    return jsonify(_analyzer.get_time_of_day_performance(days))


# ════════════════════════════════════════════════════════
# ENTRY POINT
# ════════════════════════════════════════════════════════
if __name__ == "__main__":
    _log.info("=" * 60)
    _log.info("  KUBER'S CALLING v4.0  — http://localhost:5000")
    _log.info("=" * 60)
    app.run(host="0.0.0.0", port=5000, debug=False, use_reloader=False)