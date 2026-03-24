# -*- coding: utf-8 -*-
"""
risk/bouncer.py
================
Risk management — per-Instance and global limits.
v4.0: each Instance has its own RiskManager. AppHub holds a GlobalRiskManager.
Kill switch, open protection, sector concentration, direction limits.
"""

import json
import os
import time
import logging
from datetime import datetime
from config import (
    STARTING_EQUITY, DEFAULT_EQUITY_FLOOR, DEFAULT_GLOBAL_LIMIT,
    DEFAULT_PER_STOCK_LIMIT, MAX_SECTOR_POSITIONS,
    NIFTY_DIRECTION_THRESHOLD_1, NIFTY_DIRECTION_THRESHOLD_2,
    MAX_LONGS_IN_DOWN_MARKET, MAX_SHORTS_IN_UP_MARKET,
    OPEN_PROTECTION_MINUTES, OPEN_Z_SCORE_MULTIPLIER,
    OPEN_POSITION_SIZE_PCT, OPEN_NO_SHORTS, VOL_Z_SCORE_TRIGGER,
    MIN_ORDER_VALUE, MAX_ENTRY_PRICE, SL_COOLDOWN_MIN,
    ENABLE_VELOCITY_CAP, VELOCITY_CAP_MAX_ENTRIES, VELOCITY_CAP_WINDOW_SEC,
)

_log = logging.getLogger("bouncer")
CONFIG_FILE = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                            "live_config.json")


class InstanceRiskManager:
    """
    Per-Instance risk guard. Validates every trade before the order is placed.
    """

    def __init__(self, instance_id: str, allocated_capital: float,
                 per_stock_limit: float, equity_floor: float):
        self.instance_id      = instance_id
        self.allocated_capital = allocated_capital
        self.per_stock_limit  = per_stock_limit
        self.equity_floor     = equity_floor
        self.realized_pnl     = 0.0
        self.deployed         = 0.0
        self.kill_switch_fired = False
        self._entry_timestamps: list = []   # for velocity cap

    @property
    def current_equity(self) -> float:
        return self.allocated_capital + self.realized_pnl

    def add_realized(self, pnl: float):
        self.realized_pnl += pnl

    def check_kill_switch(self) -> bool:
        if not self.kill_switch_fired:
            if self.current_equity < self.equity_floor:
                self.kill_switch_fired = True
                _log.warning("[bouncer:%s] KILL SWITCH: equity ₹%.0f < floor ₹%.0f",
                             self.instance_id, self.current_equity, self.equity_floor)
        return self.kill_switch_fired

    def validate_order(self, ticker: str, signal: str, price: float,
                       qty_requested: int, sector: str,
                       vol_z_score: float = 0.0,
                       nifty_open_change: float = 0.0,
                       existing_positions: list = None) -> tuple:
        """
        Full pre-trade validation for one Instance.
        Returns (approved_qty: int, reason: str). approved_qty=0 → REJECTED.
        """
        existing = existing_positions or []

        if self.kill_switch_fired or self.check_kill_switch():
            return 0, f"[{self.instance_id}] KILL SWITCH active"

        # Min order value check
        cost = price * qty_requested
        if cost < MIN_ORDER_VALUE:
            return 0, f"Order ₹{cost:.0f} < MIN ₹{MIN_ORDER_VALUE}"

        # Price ceiling
        if price > MAX_ENTRY_PRICE:
            return 0, f"Price ₹{price} > MAX ₹{MAX_ENTRY_PRICE}"

        # Already holding this ticker
        if any(p.get("ticker") == ticker for p in existing):
            return 0, f"Already holding {ticker}"

        # Per-stock limit
        if cost > self.per_stock_limit:
            qty_requested = max(1, int(self.per_stock_limit / price))
            cost = price * qty_requested

        # Capital limit
        remaining = self.allocated_capital - self.deployed
        if cost > remaining:
            qty_requested = max(0, int(remaining / price))
            if qty_requested == 0:
                return 0, "No capital remaining in instance"
            cost = price * qty_requested

        # Re-check MIN_ORDER_VALUE after qty reduction
        if cost < MIN_ORDER_VALUE:
            return 0, f"Post-reduction order ₹{cost:.0f} < MIN ₹{MIN_ORDER_VALUE}"

        # Sector concentration
        if sector:
            sector_count = sum(1 for p in existing if p.get("sector") == sector)
            if sector_count >= MAX_SECTOR_POSITIONS:
                return 0, f"Sector {sector} at max ({MAX_SECTOR_POSITIONS})"

        # Direction limits in trending market
        is_long = signal in ("BUY", "LONG")
        if not is_long and nifty_open_change > NIFTY_DIRECTION_THRESHOLD_2:
            return 0, "Hard directional: no shorts in strong up market"
        if is_long and nifty_open_change < -NIFTY_DIRECTION_THRESHOLD_2:
            return 0, "Hard directional: no longs in strong down market"

        longs  = sum(1 for p in existing if p.get("direction") in ("BUY", "LONG"))
        shorts = sum(1 for p in existing if p.get("direction") in ("SELL", "SHORT"))
        if is_long and nifty_open_change < -NIFTY_DIRECTION_THRESHOLD_1:
            if longs >= MAX_LONGS_IN_DOWN_MARKET:
                return 0, f"Down market: max longs ({MAX_LONGS_IN_DOWN_MARKET}) reached"
        if not is_long and nifty_open_change > NIFTY_DIRECTION_THRESHOLD_1:
            if shorts >= MAX_SHORTS_IN_UP_MARKET:
                return 0, f"Up market: max shorts ({MAX_SHORTS_IN_UP_MARKET}) reached"

        # Velocity cap
        if ENABLE_VELOCITY_CAP:
            now   = time.time()
            cutoff = now - VELOCITY_CAP_WINDOW_SEC
            self._entry_timestamps = [t for t in self._entry_timestamps if t > cutoff]
            if len(self._entry_timestamps) >= VELOCITY_CAP_MAX_ENTRIES:
                return 0, f"Velocity cap: {VELOCITY_CAP_MAX_ENTRIES} entries in {VELOCITY_CAP_WINDOW_SEC}s"

        return qty_requested, "OK"

    def on_entry(self, cost: float):
        self.deployed += cost
        if ENABLE_VELOCITY_CAP:
            self._entry_timestamps.append(time.time())

    def on_exit(self, cost: float, pnl: float):
        self.deployed = max(0.0, self.deployed - cost)
        self.add_realized(pnl)


class GlobalRiskManager:
    """
    App-level risk guard. Applies across all instances.
    Reads live_config.json for dashboard-adjustable limits.
    """

    def __init__(self):
        self._global_kill_fired = False
        self._reload_config()

    def _reload_config(self):
        defaults = {
            "global_limit":    DEFAULT_GLOBAL_LIMIT,
            "per_stock_limit": DEFAULT_PER_STOCK_LIMIT,
            "equity_floor":    DEFAULT_EQUITY_FLOOR,
        }
        try:
            if os.path.exists(CONFIG_FILE):
                with open(CONFIG_FILE) as f:
                    cfg = json.load(f)
                self.global_limit    = float(cfg.get("global_limit",    defaults["global_limit"]))
                self.per_stock_limit = float(cfg.get("per_stock_limit", defaults["per_stock_limit"]))
                self.equity_floor    = float(cfg.get("equity_floor",    defaults["equity_floor"]))
            else:
                self.global_limit    = defaults["global_limit"]
                self.per_stock_limit = defaults["per_stock_limit"]
                self.equity_floor    = defaults["equity_floor"]
        except Exception:
            self.global_limit    = defaults["global_limit"]
            self.per_stock_limit = defaults["per_stock_limit"]
            self.equity_floor    = defaults["equity_floor"]

    def is_open_protection_window(self) -> bool:
        now         = datetime.now()
        market_open = now.replace(hour=9, minute=15, second=0, microsecond=0)
        elapsed_min = (now - market_open).total_seconds() / 60
        return 0 <= elapsed_min <= OPEN_PROTECTION_MINUTES

    def is_no_new_entries_time(self) -> bool:
        from config import NO_NEW_ENTRIES_CUTOFF
        now   = datetime.now()
        parts = NO_NEW_ENTRIES_CUTOFF.split(":")
        cutoff = now.replace(hour=int(parts[0]), minute=int(parts[1]),
                              second=0, microsecond=0)
        return now >= cutoff

    def is_force_close_time(self) -> bool:
        from config import FORCE_CLOSE_TIME
        now   = datetime.now()
        parts = FORCE_CLOSE_TIME.split(":")
        close = now.replace(hour=int(parts[0]), minute=int(parts[1]),
                             second=0, microsecond=0)
        return now >= close

    def validate_global(self, signal: str, total_deployed: float) -> tuple:
        """Quick global checks independent of Instance."""
        self._reload_config()

        if self._global_kill_fired:
            return False, "GLOBAL KILL SWITCH"
        if self.is_no_new_entries_time():
            return False, f"No new entries after {self.get_config('NO_NEW_ENTRIES_CUTOFF', '14:20')}"
        if total_deployed >= self.global_limit:
            return False, f"Global limit ₹{self.global_limit:.0f} reached"
        return True, "OK"

    def fire_global_kill(self):
        self._global_kill_fired = True
        _log.critical("[GlobalRisk] GLOBAL KILL SWITCH FIRED")

    def reset_global_kill(self):
        self._global_kill_fired = False

    @staticmethod
    def get_config(key: str, default):
        try:
            if os.path.exists(CONFIG_FILE):
                with open(CONFIG_FILE) as f:
                    return json.load(f).get(key, default)
        except Exception:
            pass
        return default

    def get_live_config(self) -> dict:
        self._reload_config()
        return {
            "global_limit":    self.global_limit,
            "per_stock_limit": self.per_stock_limit,
            "equity_floor":    self.equity_floor,
        }

    def update_live_config(self, params: dict):
        cfg = self.get_live_config()
        cfg.update(params)
        try:
            with open(CONFIG_FILE, "w") as f:
                json.dump(cfg, f, indent=2)
            self._reload_config()
        except Exception as e:
            _log.error("[GlobalRisk] update_live_config: %s", e)
