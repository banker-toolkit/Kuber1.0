# -*- coding: utf-8 -*-
"""
engine/instance.py
===================
An Instance is an isolated execution container.
Each Instance has:
  - Its own capital allocation
  - Its own strategy_version (locked at creation)
  - Its own position book and virtual P&L ledger
  - Its own signal evaluation loop (driven by the Hub)

Instances never share positions. The Hub resolves cross-instance
conflicts before sending net orders to the broker.
"""

import uuid
import time
import logging
from datetime import datetime

from engine.strategy_version import StrategyVersion
from engine.lifecycle import LifecycleManager
from database.vault import (
    upsert_instance, get_open_positions, upsert_position,
    delete_position, log_signal
)

_log = logging.getLogger("instance")


class Instance:
    """
    One isolated strategy execution unit (the 'Spoke' in Hub-and-Spoke).
    """

    VALID_STATUSES = ("RUNNING", "PAUSED", "STOPPED", "RETIRED")

    def __init__(self, instance_id: str, display_name: str,
                 strategy_version_id: str, allocated_capital: float,
                 per_stock_limit: float, equity_floor: float,
                 status: str = "RUNNING"):

        self.instance_id         = instance_id
        self.display_name        = display_name
        self.strategy_version_id = strategy_version_id
        self.allocated_capital   = allocated_capital
        self.per_stock_limit     = per_stock_limit
        self.equity_floor        = equity_floor
        self._status             = status

        # Load strategy — immutable after creation
        self.sv = StrategyVersion(strategy_version_id)

        # Lifecycle manager for this instance
        self.lifecycle = LifecycleManager(self.sv)

        # Virtual P&L ledger (gross — not net broker)
        self.realized_pnl   = 0.0
        self.unrealized_pnl = 0.0
        self.deployed_capital = 0.0

        # In-flight positions: {ticker: position_dict}
        self._positions: dict[str, dict] = {}

        # Stagnation timer tracking: {ticker: start_time}
        self._stagnation_timers: dict[str, float] = {}

        # Cooldown tracking: {ticker: last_sl_hit_time}
        self._sl_cooldowns: dict[str, float] = {}

        self._created_at = datetime.now().isoformat()

        # Persist to DB
        upsert_instance(
            instance_id, display_name, strategy_version_id,
            allocated_capital, per_stock_limit, equity_floor, status
        )
        _log.info("[Instance] Created %s (%s) strategy=%s capital=₹%.0f",
                  instance_id, display_name, strategy_version_id, allocated_capital)

    # ──────────────────────────────────────────────
    # STATUS MANAGEMENT
    # ──────────────────────────────────────────────
    @property
    def status(self) -> str:
        return self._status

    def set_status(self, new_status: str):
        if new_status not in self.VALID_STATUSES:
            raise ValueError(f"Invalid status: {new_status}")
        old = self._status
        self._status = new_status
        upsert_instance(
            self.instance_id, self.display_name, self.strategy_version_id,
            self.allocated_capital, self.per_stock_limit, self.equity_floor,
            new_status
        )
        _log.info("[Instance] %s status: %s → %s", self.instance_id, old, new_status)

    @property
    def is_active(self) -> bool:
        return self._status == "RUNNING"

    # ──────────────────────────────────────────────
    # CAPITAL CHECKS
    # ──────────────────────────────────────────────
    @property
    def current_equity(self) -> float:
        return self.allocated_capital + self.realized_pnl

    @property
    def available_capital(self) -> float:
        return max(0.0, self.allocated_capital - self.deployed_capital)

    def can_trade(self, ticker: str, price: float, qty: int) -> tuple:
        """Returns (approved: bool, qty: int, reason: str)"""
        if not self.is_active:
            return False, 0, f"Instance {self._status}"
        if self.current_equity < self.equity_floor:
            self.set_status("PAUSED")
            return False, 0, f"Equity ₹{self.current_equity:.0f} below floor ₹{self.equity_floor:.0f}"
        cost = price * qty
        if cost > self.per_stock_limit:
            qty = max(1, int(self.per_stock_limit / price))
            cost = price * qty
        if self.deployed_capital + cost > self.allocated_capital:
            remaining = self.allocated_capital - self.deployed_capital
            qty = max(0, int(remaining / price))
            if qty == 0:
                return False, 0, "No capital remaining in instance"
        if ticker in self._positions:
            return False, 0, f"Already holding {ticker}"
        if ticker in self._sl_cooldowns:
            elapsed_min = (time.time() - self._sl_cooldowns[ticker]) / 60.0
            from config import SL_COOLDOWN_MIN
            if elapsed_min < SL_COOLDOWN_MIN:
                return False, 0, f"SL cooldown: {SL_COOLDOWN_MIN - elapsed_min:.0f}m remaining"
        return True, qty, "OK"

    # ──────────────────────────────────────────────
    # POSITION LIFECYCLE
    # ──────────────────────────────────────────────
    def open_position(self, ticker: str, direction: str, entry_price: float,
                      qty: int, sl_price: float, target_price: float,
                      signal_id: str, sector: str = "",
                      order_id: str = None, volume_at_entry: float = 0,
                      atr_at_entry: float = 0) -> dict:
        """Register a confirmed fill as an open position."""
        pos = {
            "ticker":               ticker,
            "instance_id":          self.instance_id,
            "direction":            direction,
            "entry_price":          entry_price,
            "qty":                  qty,
            "sl_price":             sl_price,
            "target_price":         target_price,
            "peak_price":           entry_price,
            "entry_time":           datetime.now().isoformat(),
            "order_id":             order_id,
            "signal_id":            signal_id,
            "strategy_version_id":  self.strategy_version_id,
            "sector":               sector,
            "strategy_name":        self.sv.strategy_family,
            "position_type":        "LIVE",
            "current_scenario":     None,
            "stagnation_timer_start": None,
            "volume_at_entry":      volume_at_entry,
            "atr_at_entry":         atr_at_entry,
        }
        self._positions[ticker] = pos
        self.deployed_capital += entry_price * qty
        upsert_position(pos)
        _log.info("[Instance:%s] OPEN %s %s qty=%d @₹%.2f sl=₹%.2f tgt=₹%.2f",
                  self.instance_id, direction, ticker, qty, entry_price, sl_price, target_price)
        return pos

    def close_position(self, ticker: str, exit_price: float,
                       exit_reason: str, exit_order_id: str = None) -> dict | None:
        """Close a position, compute P&L, update ledger."""
        pos = self._positions.pop(ticker, None)
        if not pos:
            _log.warning("[Instance:%s] close_position: %s not found", self.instance_id, ticker)
            return None

        direction   = pos["direction"]
        entry_price = pos["entry_price"]
        qty         = pos["qty"]
        is_long     = direction in ("BUY", "LONG")

        gross_pnl = (exit_price - entry_price) * qty if is_long else \
                    (entry_price - exit_price) * qty

        from config import compute_trade_cost
        costs = compute_trade_cost(entry_price, exit_price, qty,
                                   "BUY" if is_long else "SELL")
        net_pnl = round(gross_pnl - costs["total"], 2)

        self.realized_pnl   += net_pnl
        self.deployed_capital = max(0.0, self.deployed_capital - entry_price * qty)

        if exit_reason == "SL_HIT":
            self._sl_cooldowns[ticker] = time.time()

        delete_position(ticker, self.instance_id)

        result = {
            **pos,
            "exit_price":    exit_price,
            "exit_reason":   exit_reason,
            "exit_order_id": exit_order_id,
            "gross_pnl":     round(gross_pnl, 2),
            "net_pnl":       net_pnl,
            "cost_total":    costs["total"],
            "hold_minutes":  self._hold_minutes(pos.get("entry_time", "")),
            **{f"cost_{k}": v for k, v in costs.items() if k != "total"},
        }
        _log.info("[Instance:%s] CLOSE %s @₹%.2f reason=%s net_pnl=₹%.2f",
                  self.instance_id, ticker, exit_price, exit_reason, net_pnl)
        return result

    def update_sl(self, ticker: str, new_sl: float, scenario: str = None):
        """Update stop-loss in-memory and DB."""
        pos = self._positions.get(ticker)
        if not pos:
            return
        pos["sl_price"] = new_sl
        if scenario:
            pos["current_scenario"] = scenario
        # Update stagnation timer if Scenario A
        if scenario == "A" and ticker not in self._stagnation_timers:
            self._stagnation_timers[ticker] = time.time()
            pos["stagnation_timer_start"] = self._stagnation_timers[ticker]
        upsert_position(pos)

    def update_target(self, ticker: str, new_sl: float, new_target: float, scenario: str = None):
        """Update SL and target (Scenario B expansion)."""
        pos = self._positions.get(ticker)
        if not pos:
            return
        pos["sl_price"]      = new_sl
        pos["target_price"]  = new_target
        pos["target_expanded"] = True
        if scenario:
            pos["current_scenario"] = scenario
        upsert_position(pos)

    def update_peak(self, ticker: str, current_price: float):
        pos = self._positions.get(ticker)
        if not pos:
            return
        is_long = pos.get("direction", "BUY") in ("BUY", "LONG")
        old_peak = pos.get("peak_price", current_price)
        new_peak = max(old_peak, current_price) if is_long else min(old_peak, current_price)
        if new_peak != old_peak:
            pos["peak_price"] = new_peak

    # ──────────────────────────────────────────────
    # QUERIES
    # ──────────────────────────────────────────────
    def get_position(self, ticker: str) -> dict | None:
        return self._positions.get(ticker)

    def get_all_positions(self) -> list:
        return list(self._positions.values())

    def get_position_count(self) -> int:
        return len(self._positions)

    # ──────────────────────────────────────────────
    # SERIALISE
    # ──────────────────────────────────────────────
    def to_dict(self) -> dict:
        return {
            "instance_id":         self.instance_id,
            "display_name":        self.display_name,
            "strategy_version_id": self.strategy_version_id,
            "strategy_family":     self.sv.strategy_family,
            "allocated_capital":   self.allocated_capital,
            "per_stock_limit":     self.per_stock_limit,
            "equity_floor":        self.equity_floor,
            "status":              self._status,
            "current_equity":      round(self.current_equity, 2),
            "deployed_capital":    round(self.deployed_capital, 2),
            "available_capital":   round(self.available_capital, 2),
            "realized_pnl":        round(self.realized_pnl, 2),
            "position_count":      self.get_position_count(),
            "positions":           self.get_all_positions(),
            "created_at":          self._created_at,
        }

    @staticmethod
    def _hold_minutes(entry_time_str: str) -> float:
        if not entry_time_str:
            return 0.0
        try:
            return (datetime.now() - datetime.fromisoformat(entry_time_str)).total_seconds() / 60.0
        except Exception:
            return 0.0
