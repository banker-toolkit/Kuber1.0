# -*- coding: utf-8 -*-
"""
signals/signal_pipeline.py
============================
Combined statistical + microstructure signal pipeline.
Statistical path (Scout + Spy) is always active.
Microstructure path (OBI) activates when L2 data is available.
Both paths converge into a single ConvictionScore that drives execution.
"""

import uuid
import logging
from datetime import datetime

from signals.scout_math import scout_trigger_evaluation, get_time_bucket
from signals.spy_agent import spy_absorption_protocol
from signals.obi_detector import (compute_obi, get_neutral_context,
                                   compute_conviction_level,
                                   position_size_from_conviction,
                                   limit_offset_from_conviction)
from config import (VOL_Z_SCORE_TRIGGER, OPEN_Z_SCORE_MULTIPLIER,
                    OPEN_PROTECTION_MINUTES, MIN_ATR_PCT, MAX_ENTRY_PRICE,
                    HIGH_CONVICTION_Z, L2_ENABLED)

_log = logging.getLogger("signal_pipeline")


class SignalResult:
    """Output of the full pipeline for one ticker evaluation."""
    __slots__ = ("signal_id", "ticker", "direction", "conviction", "z_score",
                 "atr_15m", "velocity_ratio", "spy_metrics", "obi_ctx",
                 "entry_price", "sl_price", "target_price", "qty",
                 "limit_price", "gate_trace", "reject_reason",
                 "instance_id", "strategy_version_id", "fired")

    def __init__(self):
        self.signal_id          = str(uuid.uuid4())
        self.ticker             = ""
        self.direction          = "PASS"
        self.conviction         = "WEAK"
        self.z_score            = 0.0
        self.atr_15m            = 0.0
        self.velocity_ratio     = 0.0
        self.spy_metrics        = {}
        self.obi_ctx            = None
        self.entry_price        = 0.0
        self.sl_price           = 0.0
        self.target_price       = 0.0
        self.qty                = 0
        self.limit_price        = 0.0
        self.gate_trace         = []
        self.reject_reason      = ""
        self.instance_id        = None
        self.strategy_version_id= None
        self.fired              = False   # True if LONG or SHORT with qty > 0

    def to_log_dict(self) -> dict:
        return {
            "signal_id":          self.signal_id,
            "instance_id":        self.instance_id,
            "strategy_version_id": self.strategy_version_id,
            "strategy_name":      "RULE_ABSORPTION",
            "strategy_version":   self.strategy_version_id or "V1",
            "timestamp":          datetime.now().isoformat(),
            "ticker":             self.ticker,
            "disposition":        self.direction,
            "vol_z_score":        round(self.z_score, 4),
            "velocity_ratio":     round(self.velocity_ratio, 4),
            "atr_15m":            round(self.atr_15m, 4),
            "sector_lag_pct":     round(self.spy_metrics.get("sector_lag_pct", 0), 4),
            "sector_slope":       round(self.spy_metrics.get("sector_slope", 0), 6),
            "candle_close_pct":   round(self.spy_metrics.get("candle_close_pct", 0), 4),
            "gap_to_target":      round(self.spy_metrics.get("gap_to_target", 0), 4),
            "direction":          self.direction,
            "limit_price":        round(self.limit_price, 2),
            "sl_price":           round(self.sl_price, 2),
            "conviction_level":   self.conviction,
            "obi_at_signal":      round(self.obi_ctx.obi, 4) if self.obi_ctx else None,
            "archetype_signal":   self.obi_ctx.archetype_signal if self.obi_ctx else None,
            "gate_trace":         self.gate_trace,
            "entry_reason":       self.reject_reason or f"{self.direction} conviction={self.conviction}",
            "risk_reason":        self.reject_reason,
            "time_bucket":        get_time_bucket(datetime.now().strftime("%H:%M")),
            "day_of_week":        datetime.now().weekday(),
        }


def evaluate_signal(ticker: str,
                    candles_3m: list,
                    candles_15m: list,
                    sector_closes: list,
                    current_price: float,
                    prev_close: float,
                    regime: dict,
                    strategy_version,
                    per_stock_limit: float,
                    instance_id: str = None,
                    depth_payload: dict = None,
                    is_open_protection: bool = False) -> SignalResult:
    """
    Run the full two-path signal pipeline for one ticker.

    Parameters:
      ticker          : NSE ticker symbol
      candles_3m      : list of 3-min OHLCV dicts
      candles_15m     : list of 15-min OHLCV dicts
      sector_closes   : list of sector composite close prices
      current_price   : latest live price
      prev_close      : previous day's close (for news filter)
      regime          : dict from RegimeChecker
      strategy_version: StrategyVersion object
      per_stock_limit : capital limit for this instance
      instance_id     : Instance ID for logging
      depth_payload   : L2 order book payload (None if L2 not available)
      is_open_protection: True if in 09:15-09:30 window
    """
    result = SignalResult()
    result.ticker             = ticker
    result.instance_id        = instance_id
    result.strategy_version_id = strategy_version.version_id if strategy_version else None
    trace = []

    sv = strategy_version

    # ── Gate 0: Price ceiling
    if current_price > MAX_ENTRY_PRICE:
        result.reject_reason = f"Price ₹{current_price} > MAX ₹{MAX_ENTRY_PRICE}"
        trace.append({"gate": "PRICE_CEIL", "pass": False, "detail": result.reject_reason})
        result.gate_trace = trace
        return result
    trace.append({"gate": "PRICE_CEIL", "pass": True})

    # ── Gate 1: Regime check
    if not regime.get("tradeable", True):
        result.reject_reason = f"Regime blocked: {regime.get('reason', '')}"
        trace.append({"gate": "REGIME", "pass": False, "detail": result.reject_reason})
        result.gate_trace = trace
        return result
    trace.append({"gate": "REGIME", "pass": True})

    # ── Gate 2: Scout (Z-score + velocity)
    z_threshold = VOL_Z_SCORE_TRIGGER
    if is_open_protection:
        z_threshold = VOL_Z_SCORE_TRIGGER * OPEN_Z_SCORE_MULTIPLIER

    scout_passed, z_score, atr_15m, vel_ratio = scout_trigger_evaluation(
        candles_3m, candles_15m, z_threshold, ticker
    )
    result.z_score       = z_score
    result.atr_15m       = atr_15m
    result.velocity_ratio = vel_ratio

    if not scout_passed:
        result.reject_reason = f"Scout FAIL z={z_score:.2f} vel={vel_ratio:.2f}"
        trace.append({"gate": "SCOUT", "pass": False,
                      "detail": f"z={z_score:.2f} threshold={z_threshold:.1f} vel={vel_ratio:.2f}"})
        result.gate_trace = trace
        return result
    trace.append({"gate": "SCOUT", "pass": True,
                  "detail": f"z={z_score:.2f} vel={vel_ratio:.2f}"})

    # ── Gate 3: ATR% (cost coverage)
    if current_price > 0 and (atr_15m / current_price) < MIN_ATR_PCT:
        result.reject_reason = f"ATR% {atr_15m/current_price:.4f} < MIN {MIN_ATR_PCT}"
        trace.append({"gate": "ATR_PCT", "pass": False, "detail": result.reject_reason})
        result.gate_trace = trace
        return result
    trace.append({"gate": "ATR_PCT", "pass": True})

    # ── Gate 4: Spy (sector lag, candle structure, news filter)
    direction, spy_metrics = spy_absorption_protocol(
        candles_3m, sector_closes, atr_15m, prev_close
    )
    result.spy_metrics = spy_metrics

    if direction == "PASS":
        result.reject_reason = spy_metrics.get("reject_reason", "Spy PASS")
        trace.append({"gate": "SPY", "pass": False, "detail": result.reject_reason})
        result.gate_trace = trace
        return result
    trace.append({"gate": "SPY", "pass": True, "detail": f"direction={direction}"})

    # ── Gate 5: Open protection — no shorts
    from config import OPEN_NO_SHORTS
    if is_open_protection and OPEN_NO_SHORTS and direction == "SHORT":
        result.reject_reason = "Open protection: no shorts 09:15-09:30"
        trace.append({"gate": "OPEN_PROT", "pass": False, "detail": result.reject_reason})
        result.gate_trace = trace
        return result
    trace.append({"gate": "OPEN_PROT", "pass": True})

    # ── Gate 6: OBI / Microstructure (optional)
    if depth_payload and L2_ENABLED:
        depth_payload["ticker"]            = ticker
        depth_payload["obi_lion_threshold"] = sv.obi_lion_threshold
        obi_ctx = compute_obi(depth_payload)
    else:
        obi_ctx = get_neutral_context(ticker)
    result.obi_ctx = obi_ctx

    # If Trapper detected → block entry (Scenario C in-flight, but also block new entries)
    if obi_ctx.trapper_detected:
        result.reject_reason = "OBI: Trapper detected — blocked entry"
        trace.append({"gate": "OBI_TRAPPER", "pass": False, "detail": result.reject_reason})
        result.gate_trace = trace
        return result
    trace.append({"gate": "OBI", "pass": True,
                  "detail": f"obi={obi_ctx.obi:.3f} signal={obi_ctx.archetype_signal}"})

    # ── Conviction scoring
    conviction = compute_conviction_level(z_score, obi_ctx)
    result.conviction = conviction

    if conviction == "WEAK":
        result.reject_reason = f"WEAK conviction z={z_score:.2f}"
        trace.append({"gate": "CONVICTION", "pass": False, "detail": result.reject_reason})
        result.gate_trace = trace
        return result
    trace.append({"gate": "CONVICTION", "pass": True, "detail": conviction})

    # ── Compute execution parameters
    result.direction = direction
    is_long          = (direction == "LONG" or direction == "BUY")

    # SL: entry ± sl_atr_mult × ATR
    sl_mult = sv.sl_atr_multiplier
    if is_long:
        result.sl_price    = round(current_price - sl_mult * atr_15m, 2)
        result.target_price = round(current_price + sv.target_lag_mult *
                                    abs(spy_metrics.get("gap_to_target", atr_15m)), 2)
    else:
        result.sl_price    = round(current_price + sl_mult * atr_15m, 2)
        result.target_price = round(current_price - sv.target_lag_mult *
                                    abs(spy_metrics.get("gap_to_target", atr_15m)), 2)

    result.entry_price  = current_price
    result.limit_price  = limit_offset_from_conviction(conviction, current_price, direction)

    # Apply open protection position size reduction
    effective_limit = per_stock_limit
    if is_open_protection:
        from config import OPEN_POSITION_SIZE_PCT
        effective_limit = per_stock_limit * OPEN_POSITION_SIZE_PCT

    result.qty = position_size_from_conviction(conviction, effective_limit, current_price)

    if result.qty == 0:
        result.reject_reason = "Qty=0 after conviction sizing"
        result.direction     = "PASS"
        result.gate_trace    = trace
        return result

    result.gate_trace = trace
    result.fired      = True

    _log.info("[pipeline] SIGNAL %s %s @₹%.2f z=%.2f conviction=%s qty=%d sl=₹%.2f",
              direction, ticker, current_price, z_score, conviction, result.qty, result.sl_price)

    return result
