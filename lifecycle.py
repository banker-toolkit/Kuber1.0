# -*- coding: utf-8 -*-
"""
engine/lifecycle.py
====================
Dynamic Lifecycle Manager — evaluates Scenarios A-D every 2.5 seconds
for every open position in an Instance.

Priority order (first match wins):
  1. Scenario D — Elephant (global freeze, evaluated at App level)
  2. SL_HIT     — broker-side breach
  3. EOD        — 15:00 wall
  4. Scenario C — Iceberg Trap (requires L2)
  5. Scenario B — Runaway Trend
  6. Scenario A — Stagnation Decay
  7. TIME_STOP  — hard 30-min limit
  8. CONTRARIAN — 0.5×ATR counter-move
"""

import time
import math
import logging
from datetime import datetime

_log = logging.getLogger("lifecycle")


class LifecycleManager:
    """
    Manages post-entry position state for one Instance.
    Called every SCAN_INTERVAL_SEC with the current market snapshot.
    Returns an Action dict for each position.
    """

    def __init__(self, strategy_version):
        self.sv = strategy_version

    # ──────────────────────────────────────────────
    # PUBLIC — called each engine cycle
    # ──────────────────────────────────────────────
    def evaluate(self, position: dict, current_price: float,
                 atr_15m: float, current_volume: float,
                 sector_lag_closing: bool = False,
                 l2_context: dict = None,
                 elephant_active: bool = False) -> dict:
        """
        Evaluate all lifecycle scenarios for a single position.
        Returns action dict:
          { action: HOLD|CLOSE|UPDATE_SL|EXPAND_TARGET,
            new_sl: float|None, new_target: float|None,
            scenario: str, reason: str }
        """
        action = {
            "action":     "HOLD",
            "new_sl":     None,
            "new_target": None,
            "scenario":   None,
            "reason":     "",
        }

        direction   = position.get("direction", "BUY")
        entry_price = float(position.get("entry_price", current_price))
        sl_price    = float(position.get("sl_price", 0))
        target      = float(position.get("target_price", 0))
        peak_price  = float(position.get("peak_price", current_price))
        entry_time_str = position.get("entry_time", "")
        vol_at_entry   = float(position.get("volume_at_entry", current_volume or 1))
        stag_timer     = position.get("stagnation_timer_start")

        hold_minutes = self._hold_minutes(entry_time_str)
        is_long      = (direction in ("BUY", "LONG"))

        # Update peak
        if is_long:
            peak_price = max(peak_price, current_price)
        else:
            peak_price = min(peak_price, current_price)

        # ── Priority 2: SL_HIT (price has crossed SL)
        if sl_price > 0:
            if is_long and current_price <= sl_price:
                return self._act("CLOSE", None, None, "SL_HIT", "SL breach", action)
            if not is_long and current_price >= sl_price:
                return self._act("CLOSE", None, None, "SL_HIT", "SL breach", action)

        # ── Priority 3: EOD squareoff
        now = datetime.now()
        eod_hour, eod_min = 15, 0
        if now.hour > eod_hour or (now.hour == eod_hour and now.minute >= eod_min):
            return self._act("CLOSE", None, None, "EOD_SQUAREOFF", "15:00 EOD wall", action)

        # ── Priority 4: Scenario C — Iceberg Trap (requires L2)
        if l2_context and l2_context.get("l2_available"):
            c_action = self._scenario_c(position, current_price, atr_15m,
                                         current_volume, vol_at_entry, l2_context, is_long)
            if c_action["action"] != "HOLD":
                return c_action

        # ── Priority 5: Scenario B — Runaway Trend
        b_action = self._scenario_b(position, current_price, atr_15m,
                                     current_volume, vol_at_entry, target,
                                     peak_price, is_long, sector_lag_closing)
        if b_action["action"] != "HOLD":
            return b_action

        # ── Priority 6: Scenario A — Stagnation Decay
        a_action = self._scenario_a(position, current_price, atr_15m,
                                     current_volume, vol_at_entry, sl_price,
                                     peak_price, hold_minutes, stag_timer, is_long)
        if a_action["action"] != "HOLD":
            return a_action

        # ── Priority 7: Time stop (hard)
        if hold_minutes >= self.sv.time_stop_hard_min:
            return self._act("CLOSE", None, None, "TIME_STOP_HARD",
                             f"Hold {hold_minutes:.0f}m ≥ {self.sv.time_stop_hard_min}m hard limit", action)

        # ── Priority 8: Contrarian check
        atr_move = abs(current_price - entry_price) / atr_15m if atr_15m > 0 else 0
        if is_long and current_price < entry_price and atr_move >= self.sv.contrarian_atr_mult:
            return self._act("CLOSE", None, None, "CONTRARIAN",
                             f"Price moved {atr_move:.2f}×ATR against LONG", action)
        if not is_long and current_price > entry_price and atr_move >= self.sv.contrarian_atr_mult:
            return self._act("CLOSE", None, None, "CONTRARIAN",
                             f"Price moved {atr_move:.2f}×ATR against SHORT", action)

        # ── Update peak in position (returned as UPDATE_SL if trail tightened)
        new_trail_sl = self._compute_trail_sl(current_price, peak_price, atr_15m, is_long)
        if new_trail_sl is not None:
            if is_long and new_trail_sl > sl_price:
                return self._act("UPDATE_SL", new_trail_sl, None, "TRAIL", "Trail SL update", action)
            if not is_long and sl_price > 0 and new_trail_sl < sl_price:
                return self._act("UPDATE_SL", new_trail_sl, None, "TRAIL", "Trail SL update", action)

        return action

    # ──────────────────────────────────────────────
    # SCENARIO A — Stagnation Decay
    # ──────────────────────────────────────────────
    def _scenario_a(self, position: dict, current_price: float, atr_15m: float,
                     current_volume: float, vol_at_entry: float, sl_price: float,
                     peak_price: float, hold_minutes: float, stag_timer,
                     is_long: bool) -> dict:
        action = {"action": "HOLD", "new_sl": None, "new_target": None, "scenario": "A", "reason": ""}

        entry_price = float(position.get("entry_price", current_price))

        # No new high/low since entry
        no_progress = (is_long and current_price <= entry_price) or \
                      (not is_long and current_price >= entry_price)

        vol_ratio = (current_volume / vol_at_entry) if vol_at_entry > 0 else 1.0

        if hold_minutes < self.sv.stagnation_grace_mins:
            return action

        lion_left = (vol_ratio < 0.5)
        if not (no_progress and lion_left):
            return action

        # Start stagnation timer
        now_ts = time.time()
        if stag_timer is None:
            return self._act("UPDATE_SL", sl_price, None, "A",
                             "Stagnation detected — decay begins next cycle", action)

        elapsed_cycles = (now_ts - float(stag_timer)) / 2.5
        if elapsed_cycles < 1:
            return action

        # Logarithmic SL creep: sl = sl + λ × (price - sl)
        lam = getattr(self.sv, 'decay_lambda_factor', 0.05)
        if is_long:
            new_sl = sl_price + lam * (current_price - sl_price)
        else:
            new_sl = sl_price - lam * (sl_price - current_price)

        return self._act("UPDATE_SL", round(new_sl, 2), None, "A",
                         f"Stagnation decay λ={lam} cycle={elapsed_cycles:.0f}", action)

    # ──────────────────────────────────────────────
    # SCENARIO B — Runaway Trend
    # ──────────────────────────────────────────────
    def _scenario_b(self, position: dict, current_price: float, atr_15m: float,
                     current_volume: float, vol_at_entry: float, target: float,
                     peak_price: float, is_long: bool,
                     sector_lag_closing: bool) -> dict:
        action = {"action": "HOLD", "new_sl": None, "new_target": None, "scenario": "B", "reason": ""}

        from config import RUNAWAY_VOLUME_RATIO_MIN
        vol_ratio = (current_volume / vol_at_entry) if vol_at_entry > 0 else 0
        if vol_ratio < RUNAWAY_VOLUME_RATIO_MIN:
            return action

        # Check close in top/bottom 15%
        # NOTE: We approximate by checking if price moved > 0.85×ATR toward target
        on_target_move = False
        if atr_15m > 0:
            move = (current_price - float(position.get("entry_price", current_price)))
            if is_long and move >= 0.85 * atr_15m:
                on_target_move = True
            if not is_long and move <= -0.85 * atr_15m:
                on_target_move = True

        if not on_target_move:
            return action
        if vol_ratio < 1.2:
            return action
        if sector_lag_closing:
            return action  # Hyenas taking over — Scenario B doesn't apply

        # Expand target exponentially
        k = self.sv.velocity_expansion_k
        new_target = target * (1 + k) if target > 0 else current_price * (1 + k)

        # Update trail SL at 1.2×ATR from peak
        if is_long:
            new_sl = peak_price - 1.2 * atr_15m
        else:
            new_sl = peak_price + 1.2 * atr_15m

        return self._act("EXPAND_TARGET", round(new_sl, 2), round(new_target, 2), "B",
                         f"Runaway trend k={k} target→{new_target:.2f}", action)

    # ──────────────────────────────────────────────
    # SCENARIO C — Iceberg Trap (requires L2)
    # ──────────────────────────────────────────────
    def _scenario_c(self, position: dict, current_price: float, atr_15m: float,
                     current_volume: float, vol_at_entry: float,
                     l2_context: dict, is_long: bool) -> dict:
        action = {"action": "HOLD", "new_sl": None, "new_target": None, "scenario": "C", "reason": ""}

        vol_ratio = (current_volume / vol_at_entry) if vol_at_entry > 0 else 0
        if vol_ratio < 1.5:
            return action

        iceberg_ratio = l2_context.get("iceberg_replenish_ratio", 0)
        if iceberg_ratio < self.sv.iceberg_replenish:
            return action

        # Chandelier reversion stop: clamp SL to 0.2×ATR from current
        tightener = self.sv.reversion_atr_tightener
        if is_long:
            new_sl = current_price - (tightener * atr_15m)
        else:
            new_sl = current_price + (tightener * atr_15m)

        return self._act("UPDATE_SL", round(new_sl, 2), None, "C",
                         f"Iceberg trap: replenish_ratio={iceberg_ratio:.2f} chandelier_sl={new_sl:.2f}", action)

    # ──────────────────────────────────────────────
    # TRAIL SL (standard, used when no scenario fires)
    # ──────────────────────────────────────────────
    def _compute_trail_sl(self, current_price: float, peak_price: float,
                           atr_15m: float, is_long: bool) -> float | None:
        if atr_15m <= 0:
            return None
        if is_long:
            trail = peak_price - (self.sv.trail_atr_mult * atr_15m)
            return round(trail, 2) if trail > 0 else None
        else:
            trail = peak_price + (self.sv.trail_atr_mult * atr_15m)
            return round(trail, 2) if trail > 0 else None

    # ──────────────────────────────────────────────
    # HELPERS
    # ──────────────────────────────────────────────
    @staticmethod
    def _hold_minutes(entry_time_str: str) -> float:
        if not entry_time_str:
            return 0.0
        try:
            entry_dt = datetime.fromisoformat(entry_time_str)
            return (datetime.now() - entry_dt).total_seconds() / 60.0
        except Exception:
            return 0.0

    @staticmethod
    def _act(action: str, new_sl, new_target, scenario: str, reason: str, base: dict) -> dict:
        base["action"]     = action
        base["new_sl"]     = new_sl
        base["new_target"] = new_target
        base["scenario"]   = scenario
        base["reason"]     = reason
        return base


# ──────────────────────────────────────────────
# ELEPHANT GUARD — evaluated at App/Hub level
# ──────────────────────────────────────────────
class ElephantGuard:
    """
    Scenario D: NIFTY macro shock detection.
    App-level singleton — affects ALL instances simultaneously.
    Cannot be overridden by instance logic or ML models.
    """

    def __init__(self):
        self.freeze_active      = False
        self.freeze_start_time  = None
        self.freeze_minutes     = 15
        self.nifty_z_window     = []   # rolling Z-score window (3-min)
        self._nifty_history     = []   # NIFTY close prices
        _log.info("[ElephantGuard] Initialised")

    def update_nifty(self, nifty_price: float, vix: float,
                     vix_open: float, strategy_version=None) -> bool:
        """
        Feed latest NIFTY price. Returns True if Elephant condition met.
        """
        freeze_mins = 15
        if strategy_version:
            freeze_mins = getattr(strategy_version, "elephant_freeze_mins", 15)

        self.freeze_minutes = freeze_mins
        self._nifty_history.append(nifty_price)
        if len(self._nifty_history) > 40:
            self._nifty_history = self._nifty_history[-40:]

        # VIX spike check
        if vix_open > 0:
            vix_spike = (vix - vix_open) / vix_open
            if vix_spike >= 0.30:
                _log.warning("[ElephantGuard] VIX spike %.1f%% → ELEPHANT FREEZE", vix_spike * 100)
                self._trigger_freeze()
                return True

        # NIFTY Z-score check (3-min window = ~8 candles at 2.5s)
        window = self._nifty_history[-8:]
        if len(window) < 4:
            return self.freeze_active

        mean_n = sum(window) / len(window)
        var_n  = sum((x - mean_n) ** 2 for x in window) / max(len(window) - 1, 1)
        std_n  = math.sqrt(var_n) if var_n > 0 else 1e-9
        z      = (nifty_price - mean_n) / std_n

        threshold = 3.5
        if strategy_version:
            threshold = getattr(strategy_version, "obi_elephant_z", 3.5)

        if abs(z) >= threshold:
            _log.warning("[ElephantGuard] NIFTY Z=%.2f ≥ %.1f → ELEPHANT FREEZE", z, threshold)
            self._trigger_freeze()
            return True

        # Check if freeze should lift
        if self.freeze_active and self.freeze_start_time:
            elapsed = (time.time() - self.freeze_start_time) / 60.0
            if elapsed >= self.freeze_minutes:
                if abs(z) < threshold:
                    _log.info("[ElephantGuard] Freeze lifted after %.0f min (Z=%.2f normalised)", elapsed, z)
                    self.freeze_active = False
                    self.freeze_start_time = None
                else:
                    _log.warning("[ElephantGuard] Freeze duration elapsed but Z still elevated (%.2f) — kill all positions", z)
                    return True   # Caller must kill all positions and suspend

        return self.freeze_active

    def _trigger_freeze(self):
        if not self.freeze_active:
            self.freeze_active     = True
            self.freeze_start_time = time.time()

    def get_tightened_sl(self, position: dict, current_price: float, atr_15m: float) -> float:
        """Returns tight SL = current_price ± 0.5×ATR for Elephant freeze."""
        is_long = position.get("direction", "BUY") in ("BUY", "LONG")
        if is_long:
            return round(current_price - 0.5 * atr_15m, 2)
        return round(current_price + 0.5 * atr_15m, 2)

    def status(self) -> dict:
        elapsed = 0.0
        if self.freeze_active and self.freeze_start_time:
            elapsed = (time.time() - self.freeze_start_time) / 60.0
        return {
            "freeze_active":   self.freeze_active,
            "elapsed_minutes": round(elapsed, 1),
            "freeze_minutes":  self.freeze_minutes,
        }
