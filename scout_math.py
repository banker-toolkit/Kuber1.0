# -*- coding: utf-8 -*-
"""
signals/scout_math.py
======================
ATR, volume Z-score, velocity calculations.
Operates on genuine OHLCV candle lists — not tick snapshots.
Z-score is TIME-OF-DAY NORMALISED via volume_profile.py.
Falls back to rolling Z if profile not yet built.
No numpy dependency — pure Python.
"""
import math
import logging
from config import (VOL_Z_SCORE_PERIOD, VOL_Z_SCORE_TRIGGER,
                    SCOUT_ATR_PERIOD, SCOUT_K_MULTIPLIER,
                    MIN_CANDLES_3M, MIN_CANDLES_15M, MAX_Z_SCORE)

_log = logging.getLogger("scout_math")


def calculate_atr(candles: list, period: int = SCOUT_ATR_PERIOD) -> float:
    if len(candles) < 2:
        return 0.0
    trs = []
    for i in range(1, len(candles)):
        h  = candles[i]["high"]
        l  = candles[i]["low"]
        pc = candles[i - 1]["close"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    if len(trs) < period:
        return float(sum(trs) / len(trs)) if trs else 0.0
    return float(sum(trs[-period:]) / period)


def calculate_atr_5m(candles_3m: list) -> float:
    if len(candles_3m) < 4:
        return calculate_atr(candles_3m)
    merged = []
    for i in range(0, len(candles_3m) - 1, 2):
        a, b = candles_3m[i], candles_3m[i + 1]
        merged.append({
            "open":   a["open"],
            "high":   max(a["high"], b["high"]),
            "low":    min(a["low"], b["low"]),
            "close":  b["close"],
            "volume": a["volume"] + b["volume"],
        })
    return calculate_atr(merged, period=min(10, len(merged)))


def calculate_volume_zscore(candles: list,
                             period: int = VOL_Z_SCORE_PERIOD) -> tuple:
    """
    Rolling Z-score fallback (non-time-adjusted).
    Returns (is_anomaly: bool, z_score: float).
    Uses sample std (n-1 denominator).
    """
    if len(candles) < period + 1:
        return False, 0.0
    vols        = [c["volume"] for c in candles[-(period + 1):-1]]
    current_vol = candles[-1]["volume"]
    mean_v      = sum(vols) / len(vols)
    variance    = sum((x - mean_v) ** 2 for x in vols) / max(len(vols) - 1, 1)
    std_v       = math.sqrt(variance) if variance > 0 else 1e-9
    z_score     = (current_vol - mean_v) / std_v
    if abs(z_score) > 20:
        _log.warning("[scout] High Z (spike?): z=%.1f vol=%.0f mean=%.0f", z_score, current_vol, mean_v)
    z_score = min(MAX_Z_SCORE, max(-MAX_Z_SCORE, z_score))
    return z_score > VOL_Z_SCORE_TRIGGER, float(z_score)


def get_volume_zscore(ticker: str, candles_3m: list, current_volume: float) -> float:
    """
    Time-of-day normalised Z if profile built, else rolling Z.
    Single entry point for Z-scores across the engine.
    """
    try:
        from volume_profile import get_volume_z, is_profile_built
        if is_profile_built():
            z = get_volume_z(ticker, current_volume)
            if not math.isnan(z):
                if abs(z) > 20:
                    _log.warning("[scout] High TOD Z: %s z=%.1f", ticker, z)
                return z
    except ImportError:
        pass
    _, z = calculate_volume_zscore(candles_3m)
    return z


def scout_trigger_evaluation(candles_3m: list, candles_15m: list,
                              z_threshold: float = VOL_Z_SCORE_TRIGGER,
                              ticker: str = "") -> tuple:
    """
    Full Scout evaluation.
    Returns (passed: bool, z_score: float, atr_15m: float, velocity_ratio: float)
    """
    if len(candles_3m) < MIN_CANDLES_3M or len(candles_15m) < MIN_CANDLES_15M:
        return False, float("nan"), 0.0, 0.0

    atr_15m = calculate_atr(candles_15m)
    if atr_15m <= 0:
        return False, float("nan"), 0.0, 0.0

    # Z and velocity use last COMPLETED 15m candles (apples-to-apples with profile)
    if len(candles_15m) < 2:
        return False, 0.0, float(atr_15m), 0.0
    current_vol = candles_15m[-1].get("volume", 0)
    z_score     = get_volume_zscore(ticker, candles_15m, current_vol)
    is_vol_anomaly = (not math.isnan(z_score)) and (z_score > z_threshold)

    # Velocity: last completed 15m vs second-to-last completed 15m
    velocity_ratio = 1.0
    prev_vol = candles_15m[-2].get("volume", 0)
    velocity_ratio = (current_vol / prev_vol) if prev_vol > 0 else 1.0

    velocity_ok = velocity_ratio >= SCOUT_K_MULTIPLIER
    passed = is_vol_anomaly and velocity_ok

    return (passed,
            float(z_score) if not math.isnan(z_score) else 0.0,
            float(atr_15m),
            float(velocity_ratio))


def get_time_bucket(time_str: str) -> str:
    if not time_str:
        return "UNKNOWN"
    try:
        parts = time_str.split(":")
        h, m  = int(parts[0]), int(parts[1])
        if   h == 9  and m >= 15: return "09:15-10:00"
        elif h == 10:             return "10:00-11:00"
        elif h == 11:             return "11:00-12:00"
        elif h == 12:             return "12:00-13:00"
        elif h == 13:             return "13:00-14:00"
        elif h == 14:             return "14:00-15:00"
        elif h == 15 and m < 20:  return "15:00-15:20"
        else:                     return "15:20+"
    except Exception:
        return "UNKNOWN"
