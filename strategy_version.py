# -*- coding: utf-8 -*-
"""
engine/strategy_version.py
============================
StrategyVersion loader — reads a version_id from DB and exposes
typed parameter accessors. A strategy version is pure data; it
executes nothing. Injected into an Instance at creation time.
"""

import json
import logging
from database.vault import get_strategy_version

_log = logging.getLogger("strategy_version")


class StrategyVersion:
    """
    Immutable container for a strategy_versions record.
    Params are loaded once at Instance creation; never mutated in flight.
    To change parameters: create a new Instance with a new version_id.
    """

    def __init__(self, version_id: str):
        rec = get_strategy_version(version_id)
        if not rec:
            raise ValueError(f"[StrategyVersion] Unknown version_id: {version_id}")

        self.version_id       = rec["version_id"]
        self.strategy_family  = rec["strategy_family"]
        self.parameter_source = rec["parameter_source"]
        self.status           = rec["status"]
        self.model_id_type_a  = rec.get("model_id_type_a")
        self.model_id_type_b  = rec.get("model_id_type_b")

        # Sub-dicts — already parsed by vault
        arch = rec.get("archetype_sensitivity", {})
        exec_b = rec.get("execution_base", {})
        dyn = rec.get("dynamic_lifecycle", {})

        if isinstance(arch, str):
            arch = json.loads(arch)
        if isinstance(exec_b, str):
            exec_b = json.loads(exec_b)
        if isinstance(dyn, str):
            dyn = json.loads(dyn)

        # ── Archetype / microstructure thresholds
        self.obi_lion_threshold    = float(arch.get("obi_lion_threshold", 0.45))
        self.obi_trapper_imbalance = float(arch.get("obi_trapper_imbalance", -0.60))
        self.iceberg_replenish     = float(arch.get("iceberg_replenish_ratio", 2.5))
        self.obi_elephant_z        = float(arch.get("obi_elephant_z", 3.5))
        self.elephant_freeze_mins  = int(arch.get("elephant_freeze_minutes", 15))

        # ── Execution base (ML Type A overrides at order time)
        self.sl_atr_multiplier      = float(exec_b.get("sl_atr_multiplier", 1.0))
        self.target_lag_mult        = float(exec_b.get("target_lag_mult", 1.5))
        self.position_size_pct      = float(exec_b.get("position_size_pct", 1.0))
        self.limit_order_offset_pct = float(exec_b.get("limit_order_offset_pct", 0.001))
        self.contrarian_atr_mult    = float(exec_b.get("contrarian_atr_mult", 0.5))

        # ── Dynamic lifecycle (ML Type B overrides in-flight)
        self.stagnation_grace_mins  = float(dyn.get("stagnation_grace_mins", 15))
        self.decay_lambda_factor    = float(dyn.get("decay_lambda_factor", 0.05))
        self.velocity_expansion_k   = float(dyn.get("velocity_expansion_k", 0.10))
        self.reversion_atr_tightener= float(dyn.get("reversion_atr_tightener", 0.20))
        self.time_stop_hard_min     = float(dyn.get("time_stop_hard_min", 30))
        self.trail_atr_mult         = float(dyn.get("trail_atr_mult", 0.80))

        _log.info("[StrategyVersion] Loaded %s (%s)", self.version_id, self.strategy_family)

    def to_dict(self) -> dict:
        return {
            "version_id":             self.version_id,
            "strategy_family":        self.strategy_family,
            "parameter_source":       self.parameter_source,
            "status":                 self.status,
            "sl_atr_multiplier":      self.sl_atr_multiplier,
            "target_lag_mult":        self.target_lag_mult,
            "position_size_pct":      self.position_size_pct,
            "limit_order_offset_pct": self.limit_order_offset_pct,
            "stagnation_grace_mins":  self.stagnation_grace_mins,
            "decay_lambda_factor":    self.decay_lambda_factor,
            "velocity_expansion_k":   self.velocity_expansion_k,
            "reversion_atr_tightener":self.reversion_atr_tightener,
            "time_stop_hard_min":     self.time_stop_hard_min,
            "trail_atr_mult":         self.trail_atr_mult,
            "obi_lion_threshold":     self.obi_lion_threshold,
            "iceberg_replenish":      self.iceberg_replenish,
            "elephant_freeze_mins":   self.elephant_freeze_mins,
        }
