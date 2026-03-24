# -*- coding: utf-8 -*-
"""
signals/obi_detector.py
========================
Order Book Imbalance (OBI) detection — microstructure layer.
Phase 3: activates when L2 data is available from INDstocks WebSocket.
Graceful fallback: if L2 unavailable, all methods return neutral values
so the rest of the pipeline continues using statistical signals only.

OBI formula: (bid_depth - ask_depth) / (bid_depth + ask_depth)
  > +0.45 → Lion confirmed on bid
  < -0.60 → Trapper (when buy volume also high)
  NIFTY Z > 3.5σ → Elephant (computed separately in ElephantGuard)
"""

import uuid
import logging
from datetime import datetime
from config import (OBI_LION_THRESHOLD, OBI_TRAPPER_IMBALANCE,
                    ICEBERG_REPLENISH_RATIO, L2_ENABLED)
from database.vault import log_obi_event

_log = logging.getLogger("obi_detector")


class OBIContext:
    """
    Snapshot of current L2 order book state for one ticker.
    Built from a market depth payload each engine cycle.
    """
    __slots__ = ("ticker", "obi", "lion_detected", "trapper_detected",
                 "archetype_signal", "iceberg_replenish_ratio",
                 "l2_available", "ask_depth_history", "current_ask_depth")

    def __init__(self):
        self.ticker                = ""
        self.obi                   = 0.0
        self.lion_detected         = False
        self.trapper_detected      = False
        self.archetype_signal      = None
        self.iceberg_replenish_ratio = 0.0
        self.l2_available          = False
        self.ask_depth_history     = []     # rolling last 3 snapshots
        self.current_ask_depth     = 0.0

    def to_dict(self) -> dict:
        return {
            "l2_available":          self.l2_available,
            "obi":                   round(self.obi, 4),
            "lion_detected":         self.lion_detected,
            "trapper_detected":      self.trapper_detected,
            "archetype_signal":      self.archetype_signal,
            "iceberg_replenish_ratio": round(self.iceberg_replenish_ratio, 2),
        }


# Module-level cache: {ticker: [ask_depth_t-2, t-1, t]}
_ask_depth_cache: dict[str, list] = {}


def compute_obi(depth_payload: dict) -> OBIContext:
    """
    Compute OBI from a Level 2 depth payload.

    Expected payload format (INDstocks L2 when available):
    {
      "ticker": "RELIANCE",
      "bids": [{"price": 2840.0, "qty": 500}, ...],
      "asks": [{"price": 2840.5, "qty": 300}, ...],
      "buy_volume_ratio": 1.8   # current volume / avg volume
    }
    Returns an OBIContext with all signals computed.
    """
    ctx = OBIContext()
    ctx.ticker = depth_payload.get("ticker", "")

    if not L2_ENABLED or not depth_payload.get("bids") or not depth_payload.get("asks"):
        ctx.l2_available = False
        return ctx

    ctx.l2_available = True

    bids = depth_payload.get("bids", [])
    asks = depth_payload.get("asks", [])

    total_bid = sum(float(b.get("qty", 0)) for b in bids)
    total_ask = sum(float(a.get("qty", 0)) for a in asks)
    total     = total_bid + total_ask

    if total <= 0:
        return ctx

    ctx.obi = (total_bid - total_ask) / total

    # Lion detection
    lion_threshold = depth_payload.get("obi_lion_threshold", OBI_LION_THRESHOLD)
    ctx.lion_detected = ctx.obi > lion_threshold

    # Trapper / Iceberg detection
    buy_vol_ratio = float(depth_payload.get("buy_volume_ratio", 0.0))
    ctx.current_ask_depth = total_ask

    # Update rolling ask depth cache (last 3 cycles)
    ticker = ctx.ticker
    if ticker not in _ask_depth_cache:
        _ask_depth_cache[ticker] = []
    _ask_depth_cache[ticker].append(total_ask)
    if len(_ask_depth_cache[ticker]) > 3:
        _ask_depth_cache[ticker] = _ask_depth_cache[ticker][-3:]

    if (len(_ask_depth_cache[ticker]) == 3 and
            buy_vol_ratio >= 1.5 and ctx.obi < OBI_TRAPPER_IMBALANCE):
        oldest_ask = _ask_depth_cache[ticker][0]
        if oldest_ask > 0:
            iceberg_ratio = total_ask / oldest_ask
            ctx.iceberg_replenish_ratio = iceberg_ratio
            if iceberg_ratio >= ICEBERG_REPLENISH_RATIO:
                ctx.trapper_detected = True

    # Determine archetype signal
    if ctx.trapper_detected:
        ctx.archetype_signal = "TRAPPER"
    elif ctx.lion_detected:
        ctx.archetype_signal = "LION"
    elif ctx.obi < -0.3:
        ctx.archetype_signal = "BEAR_PRESSURE"
    else:
        ctx.archetype_signal = "NEUTRAL"

    # Log to DB if meaningful
    if ctx.lion_detected or ctx.trapper_detected:
        log_obi_event({
            "obi_id":            str(uuid.uuid4()),
            "timestamp":         datetime.now().isoformat(),
            "ticker":            ctx.ticker,
            "obi_value":         ctx.obi,
            "trapper_detected":  int(ctx.trapper_detected),
            "archetype_signal":  ctx.archetype_signal,
            "l2_depth_snapshot": {
                "total_bid": total_bid, "total_ask": total_ask,
                "buy_vol_ratio": buy_vol_ratio,
                "iceberg_ratio": ctx.iceberg_replenish_ratio,
            },
        })

    return ctx


def get_neutral_context(ticker: str = "") -> OBIContext:
    """Returns a neutral OBIContext when L2 is not available."""
    ctx = OBIContext()
    ctx.ticker        = ticker
    ctx.l2_available  = False
    ctx.archetype_signal = "STATISTICAL_ONLY"
    return ctx


def compute_conviction_level(z_score: float, obi_ctx: OBIContext) -> str:
    """
    Combined conviction scoring from v4.0 Section 3.3.
    Returns: HIGH / ELEVATED / NORMAL / WEAK
    """
    from config import (HIGH_CONVICTION_Z, NORMAL_CONVICTION_Z,
                        HIGH_CONVICTION_OBI)
    z = z_score

    if obi_ctx.l2_available:
        obi = obi_ctx.obi
        if z >= HIGH_CONVICTION_Z and obi > HIGH_CONVICTION_OBI:
            return "HIGH"
        if z >= HIGH_CONVICTION_Z or obi > HIGH_CONVICTION_OBI:
            return "ELEVATED"
        if z >= NORMAL_CONVICTION_Z and 0.0 <= obi <= HIGH_CONVICTION_OBI:
            return "NORMAL"
        if z >= NORMAL_CONVICTION_Z and obi < 0.0:
            return "WEAK"
        return "WEAK"
    else:
        # Statistical-only path
        if z >= HIGH_CONVICTION_Z:
            return "ELEVATED"
        if z >= NORMAL_CONVICTION_Z:
            return "NORMAL"
        return "WEAK"


def position_size_from_conviction(conviction: str, per_stock_limit: float,
                                   price: float) -> int:
    """
    Map conviction level to qty, applying position size multiplier.
    """
    from config import (POSITION_SIZE_HIGH, POSITION_SIZE_ELEVATED,
                        POSITION_SIZE_NORMAL)
    mult_map = {
        "HIGH":     POSITION_SIZE_HIGH,
        "ELEVATED": POSITION_SIZE_ELEVATED,
        "NORMAL":   POSITION_SIZE_NORMAL,
        "WEAK":     0.0,
    }
    mult = mult_map.get(conviction, 0.0)
    if mult == 0.0 or price <= 0:
        return 0
    capital = per_stock_limit * mult
    return max(1, int(capital / price))


def limit_offset_from_conviction(conviction: str, price: float,
                                  direction: str) -> float:
    """Apply limit order offset based on conviction level."""
    from config import (LIMIT_OFFSET_HIGH, LIMIT_OFFSET_ELEVATED,
                        LIMIT_OFFSET_NORMAL)
    offset_map = {
        "HIGH":     LIMIT_OFFSET_HIGH,
        "ELEVATED": LIMIT_OFFSET_ELEVATED,
        "NORMAL":   LIMIT_OFFSET_NORMAL,
    }
    offset_pct = offset_map.get(conviction, LIMIT_OFFSET_NORMAL)
    if direction in ("BUY", "LONG"):
        return round(price * (1 + offset_pct), 2)
    return round(price * (1 - offset_pct), 2)
