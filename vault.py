# -*- coding: utf-8 -*-
"""
KUBER'S CALLING v4.0 — database/vault.py
==========================================
SQLite schema and all write/read operations.

v4.0 additions:
  - instances table (multi-instance hub-and-spoke)
  - strategy_versions table (JSON-parameterised strategies)
  - obi_log table (microstructure data when L2 available)
  - broker_interactions table (every INDstocks API call logged)
  - strategy_performance table (per-instance daily P&L rollup)
  - 4-ID lineage: signal_id, strategy_version_id, instance_id, model_id
  - signal_log: instance_id, obi_at_signal, archetype_signal, conviction_level
  - trade_log: instance_id, lifecycle_scenario, sl_decay_applied, target_expanded
  - positions: instance_id, current_scenario, stagnation_timer_start
"""

import sqlite3
import os
import sys
import json
import logging
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config import DB_LIVE_PATH, DB_ARCHIVE_PATH, DB_DECISIONS_PATH

os.makedirs(os.path.dirname(DB_LIVE_PATH), exist_ok=True)

_log = logging.getLogger("vault")

# ===================================================================
# SCHEMA — kubers_live.db
# ===================================================================
_LIVE_SCHEMA = """
CREATE TABLE IF NOT EXISTS instances (
    instance_id         TEXT PRIMARY KEY,
    display_name        TEXT NOT NULL,
    strategy_version_id TEXT NOT NULL,
    allocated_capital   REAL NOT NULL,
    per_stock_limit     REAL NOT NULL,
    equity_floor        REAL NOT NULL,
    status              TEXT NOT NULL DEFAULT 'RUNNING',
    created_at          TEXT DEFAULT (datetime('now')),
    updated_at          TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS strategy_versions (
    version_id              TEXT PRIMARY KEY,
    strategy_family         TEXT NOT NULL,
    archetype_sensitivity   TEXT NOT NULL,
    execution_base          TEXT NOT NULL,
    dynamic_lifecycle       TEXT NOT NULL,
    parameter_source        TEXT NOT NULL DEFAULT 'STATIC',
    model_id_type_a         TEXT,
    model_id_type_b         TEXT,
    status                  TEXT NOT NULL DEFAULT 'CANDIDATE',
    promoted_by_notes       TEXT,
    created_at              TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS strategy_performance (
    perf_id             TEXT PRIMARY KEY,
    date                TEXT NOT NULL,
    instance_id         TEXT NOT NULL,
    version_id          TEXT NOT NULL,
    trade_count         INTEGER DEFAULT 0,
    win_count           INTEGER DEFAULT 0,
    gross_pnl           REAL DEFAULT 0,
    cost_total          REAL DEFAULT 0,
    net_pnl             REAL DEFAULT 0,
    max_drawdown        REAL DEFAULT 0,
    created_at          TEXT DEFAULT (datetime('now')),
    UNIQUE(date, instance_id, version_id)
);

CREATE TABLE IF NOT EXISTS historical_candles (
    ticker      TEXT    NOT NULL,
    timeframe   TEXT    NOT NULL,
    time        INTEGER NOT NULL,
    open        REAL    NOT NULL,
    high        REAL    NOT NULL,
    low         REAL    NOT NULL,
    close       REAL    NOT NULL,
    volume      REAL    NOT NULL,
    PRIMARY KEY (ticker, timeframe, time)
);
CREATE INDEX IF NOT EXISTS idx_hc_ticker_tf ON historical_candles(ticker, timeframe);

CREATE TABLE IF NOT EXISTS signal_log (
    signal_id               TEXT PRIMARY KEY,
    instance_id             TEXT,
    strategy_name           TEXT NOT NULL,
    strategy_version        TEXT NOT NULL,
    strategy_version_id     TEXT,
    timestamp               TEXT NOT NULL,
    ticker                  TEXT NOT NULL,
    sector                  TEXT,
    adv_tier                TEXT,
    disposition             TEXT NOT NULL,
    vol_z_score             REAL,
    velocity_ratio          REAL,
    atr_15m                 REAL,
    candle_count_3m         INTEGER,
    candle_count_15m        INTEGER,
    sector_lag_pct          REAL,
    sector_slope            REAL,
    candle_close_pct        REAL,
    gap_to_target           REAL,
    news_filter_fired       INTEGER DEFAULT 0,
    regime                  TEXT,
    nifty_open_change       REAL,
    nifty_atr               REAL,
    vix                     REAL,
    time_bucket             TEXT,
    day_of_week             INTEGER,
    is_open_protection      INTEGER DEFAULT 0,
    is_gap_day              INTEGER DEFAULT 0,
    signal_density          INTEGER,
    direction               TEXT,
    limit_price             REAL,
    confidence              REAL DEFAULT 1.0,
    conviction_level        TEXT,
    sl_price                REAL,
    gate_trace              TEXT,
    entry_reason            TEXT,
    risk_reason             TEXT,
    cost_breakdown          TEXT,
    outcome_pnl             REAL,
    exit_reason             TEXT,
    hold_minutes            REAL,
    mfe_5m                  REAL,
    mfe_10m                 REAL,
    mfe_20m                 REAL,
    mae_5m                  REAL,
    mae_10m                 REAL,
    slippage_pct            REAL,
    order_id                TEXT,
    obi_at_signal           REAL,
    archetype_signal        TEXT,
    created_at              TEXT DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_sl_ticker    ON signal_log(ticker);
CREATE INDEX IF NOT EXISTS idx_sl_strategy  ON signal_log(strategy_name);
CREATE INDEX IF NOT EXISTS idx_sl_ts        ON signal_log(timestamp);
CREATE INDEX IF NOT EXISTS idx_sl_instance  ON signal_log(instance_id);

CREATE TABLE IF NOT EXISTS trade_log (
    trade_id            TEXT PRIMARY KEY,
    signal_id           TEXT REFERENCES signal_log(signal_id),
    instance_id         TEXT,
    strategy_version_id TEXT,
    model_id            TEXT,
    ticker              TEXT NOT NULL,
    direction           TEXT NOT NULL,
    entry_price         REAL,
    exit_price          REAL,
    qty                 INTEGER,
    entry_time          TEXT,
    exit_time           TEXT,
    hold_minutes        REAL,
    exit_reason         TEXT,
    lifecycle_scenario  TEXT,
    sl_decay_applied    INTEGER DEFAULT 0,
    target_expanded     INTEGER DEFAULT 0,
    gross_pnl           REAL,
    slippage_rs         REAL,
    cost_brokerage      REAL,
    cost_stt            REAL,
    cost_exchange       REAL,
    cost_sebi           REAL,
    cost_stamp          REAL,
    cost_gst            REAL,
    cost_total          REAL,
    net_pnl             REAL,
    entry_narrative     TEXT,
    exit_narrative      TEXT,
    order_id            TEXT,
    exit_order_id       TEXT,
    residual_id         TEXT,
    position_type       TEXT DEFAULT 'NORMAL',
    mfe_5m              REAL,
    mfe_10m             REAL,
    mfe_20m             REAL,
    mae_5m              REAL,
    mae_10m             REAL,
    created_at          TEXT DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_tl_ticker     ON trade_log(ticker);
CREATE INDEX IF NOT EXISTS idx_tl_ts         ON trade_log(entry_time);
CREATE INDEX IF NOT EXISTS idx_tl_order_id   ON trade_log(order_id);
CREATE INDEX IF NOT EXISTS idx_tl_instance   ON trade_log(instance_id);

CREATE TABLE IF NOT EXISTS positions (
    ticker                  TEXT NOT NULL,
    instance_id             TEXT NOT NULL DEFAULT 'DEFAULT',
    direction               TEXT NOT NULL,
    entry_price             REAL NOT NULL,
    qty                     INTEGER NOT NULL,
    sl_price                REAL,
    target_price            REAL,
    peak_price              REAL,
    entry_time              TEXT,
    order_id                TEXT,
    exit_order_id           TEXT,
    residual_id             TEXT,
    signal_id               TEXT,
    strategy_version_id     TEXT,
    model_id                TEXT,
    sector                  TEXT,
    strategy_name           TEXT,
    position_type           TEXT DEFAULT 'LIVE',
    current_scenario        TEXT,
    stagnation_timer_start  REAL,
    volume_at_entry         REAL,
    atr_at_entry            REAL,
    PRIMARY KEY (ticker, instance_id)
);

CREATE TABLE IF NOT EXISTS shadow_log (
    shadow_id               TEXT PRIMARY KEY,
    strategy_name           TEXT NOT NULL,
    strategy_version        TEXT NOT NULL,
    signal_id               TEXT REFERENCES signal_log(signal_id),
    instance_id             TEXT,
    ticker                  TEXT NOT NULL,
    direction               TEXT,
    simulated_entry         REAL,
    simulated_exit          REAL,
    simulated_pnl           REAL,
    fill_simulated          INTEGER DEFAULT 0,
    fill_latency_candles    INTEGER,
    exit_reason             TEXT,
    hold_minutes            REAL,
    slippage_pct            REAL,
    created_at              TEXT DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_shd_strategy ON shadow_log(strategy_name);

CREATE TABLE IF NOT EXISTS obi_log (
    obi_id              TEXT PRIMARY KEY,
    timestamp           TEXT NOT NULL,
    ticker              TEXT NOT NULL,
    obi_value           REAL,
    trapper_detected    INTEGER DEFAULT 0,
    archetype_signal    TEXT,
    l2_depth_snapshot   TEXT,
    created_at          TEXT DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_obi_ticker ON obi_log(ticker);
CREATE INDEX IF NOT EXISTS idx_obi_ts     ON obi_log(timestamp);

CREATE TABLE IF NOT EXISTS broker_interactions (
    interaction_id      TEXT PRIMARY KEY,
    timestamp           TEXT NOT NULL,
    instance_id         TEXT,
    endpoint            TEXT NOT NULL,
    method              TEXT NOT NULL,
    request_payload     TEXT,
    response_status     INTEGER,
    response_body       TEXT,
    latency_ms          REAL,
    order_id            TEXT,
    incident_type       TEXT,
    created_at          TEXT DEFAULT (datetime('now'))
);
CREATE INDEX IF NOT EXISTS idx_bi_ts        ON broker_interactions(timestamp);
CREATE INDEX IF NOT EXISTS idx_bi_incident  ON broker_interactions(incident_type);

CREATE TABLE IF NOT EXISTS daily_dossier (
    date                    TEXT PRIMARY KEY,
    live_pnl                REAL,
    shadow_pnl              REAL,
    live_trade_count        INTEGER,
    shadow_trade_count      INTEGER,
    best_shadow_strategy    TEXT,
    best_shadow_pnl         REAL,
    regime_breakdown        TEXT,
    time_breakdown          TEXT,
    sector_breakdown        TEXT,
    instance_breakdown      TEXT,
    lifecycle_breakdown     TEXT,
    elephant_events         INTEGER DEFAULT 0,
    notes                   TEXT,
    created_at              TEXT DEFAULT (datetime('now'))
);
"""

# ===================================================================
# SCHEMA — kubers_decisions.db
# ===================================================================
_DECISIONS_SCHEMA = """
CREATE TABLE IF NOT EXISTS model_registry (
    model_id         TEXT PRIMARY KEY,
    model_name       TEXT NOT NULL,
    model_type       TEXT NOT NULL,
    model_file       TEXT,
    trained_at       TEXT,
    data_start       TEXT,
    data_end         TEXT,
    trade_count      INTEGER,
    validation_score REAL,
    win_rate         REAL,
    sharpe           REAL,
    status           TEXT DEFAULT 'CANDIDATE',
    pushed_at        TEXT,
    notes            TEXT,
    created_at       TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS deployment_decisions (
    decision_id          TEXT PRIMARY KEY,
    decision_date        TEXT NOT NULL,
    models_reviewed      TEXT,
    model_chosen         TEXT,
    models_rejected      TEXT,
    owner_reasoning      TEXT NOT NULL,
    live_strategy_before TEXT,
    live_strategy_after  TEXT,
    performance_30d      REAL,
    performance_60d      REAL,
    created_at           TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS session_notes (
    session_id              TEXT PRIMARY KEY,
    session_date            TEXT NOT NULL,
    data_range_start        TEXT,
    data_range_end          TEXT,
    total_trades_analysed   INTEGER,
    key_findings            TEXT,
    action_taken            TEXT,
    created_at              TEXT DEFAULT (datetime('now'))
);
"""

# ===================================================================
# HELPERS
# ===================================================================
def _connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path, timeout=10)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.row_factory = sqlite3.Row
    return conn


def init_live_db():
    conn = _connect(DB_LIVE_PATH)
    try:
        conn.executescript(_LIVE_SCHEMA)
    except Exception as e:
        _log.warning("init_live_db schema error (may be existing DB): %s", e)
    conn.commit()
    conn.close()
    _migrate_live_db()
    _seed_default_strategy()


def _migrate_live_db():
    """Additive migration — never drops data. Safe to call on every startup."""
    migrations = [
        ("positions",   "instance_id",            "TEXT NOT NULL DEFAULT 'DEFAULT'"),
        ("positions",   "strategy_version_id",     "TEXT"),
        ("positions",   "model_id",                "TEXT"),
        ("positions",   "current_scenario",        "TEXT"),
        ("positions",   "stagnation_timer_start",  "REAL"),
        ("positions",   "volume_at_entry",         "REAL"),
        ("positions",   "atr_at_entry",            "REAL"),
        ("positions",   "peak_price",              "REAL"),
        ("trade_log",   "instance_id",             "TEXT"),
        ("trade_log",   "strategy_version_id",     "TEXT"),
        ("trade_log",   "model_id",                "TEXT"),
        ("trade_log",   "lifecycle_scenario",      "TEXT"),
        ("trade_log",   "sl_decay_applied",        "INTEGER DEFAULT 0"),
        ("trade_log",   "target_expanded",         "INTEGER DEFAULT 0"),
        ("trade_log",   "mfe_5m",                  "REAL"),
        ("trade_log",   "mfe_10m",                 "REAL"),
        ("trade_log",   "mfe_20m",                 "REAL"),
        ("trade_log",   "mae_5m",                  "REAL"),
        ("trade_log",   "mae_10m",                 "REAL"),
        ("signal_log",  "instance_id",             "TEXT"),
        ("signal_log",  "strategy_version_id",     "TEXT"),
        ("signal_log",  "conviction_level",        "TEXT"),
        ("signal_log",  "obi_at_signal",           "REAL"),
        ("signal_log",  "archetype_signal",        "TEXT"),
        ("signal_log",  "atr_15m",                 "REAL"),
        ("signal_log",  "risk_reason",             "TEXT"),
        ("signal_log",  "gate_trace",              "TEXT"),
        ("daily_dossier", "instance_breakdown",    "TEXT"),
        ("daily_dossier", "lifecycle_breakdown",   "TEXT"),
        ("daily_dossier", "elephant_events",       "INTEGER DEFAULT 0"),
    ]
    try:
        conn = _connect(DB_LIVE_PATH)
        for table, col, col_type in migrations:
            try:
                existing = {r[1] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
                if col not in existing:
                    conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {col_type}")
                    conn.commit()
            except Exception:
                pass
        conn.close()
    except Exception as e:
        _log.debug("_migrate_live_db: %s", e)


def _seed_default_strategy():
    """Inserts RULE_ABSORPTION_V1_001 if no strategies exist."""
    from config import (SL_ATR_MULTIPLIER, TARGET_LAG_MULT, LIMIT_ORDER_OFFSET_PCT,
                        STAGNATION_GRACE_MINS, DECAY_LAMBDA_FACTOR,
                        VELOCITY_EXPANSION_K, REVERSION_ATR_TIGHTENER,
                        OBI_LION_THRESHOLD, OBI_TRAPPER_IMBALANCE,
                        ICEBERG_REPLENISH_RATIO, ELEPHANT_NIFTY_Z_THRESHOLD,
                        ELEPHANT_FREEZE_MINUTES, TIME_STOP_HARD_MIN, TRAIL_ATR_MULT)
    default_version = {
        "version_id": "RULE_ABSORPTION_V1_001",
        "strategy_family": "RULE_ABSORPTION",
        "archetype_sensitivity": json.dumps({
            "obi_lion_threshold": OBI_LION_THRESHOLD,
            "obi_trapper_imbalance": OBI_TRAPPER_IMBALANCE,
            "iceberg_replenish_ratio": ICEBERG_REPLENISH_RATIO,
            "obi_elephant_z": ELEPHANT_NIFTY_Z_THRESHOLD,
            "elephant_freeze_minutes": ELEPHANT_FREEZE_MINUTES,
        }),
        "execution_base": json.dumps({
            "sl_atr_multiplier": SL_ATR_MULTIPLIER,
            "target_lag_mult": TARGET_LAG_MULT,
            "position_size_pct": 1.0,
            "limit_order_offset_pct": LIMIT_ORDER_OFFSET_PCT,
            "contrarian_atr_mult": 0.5,
        }),
        "dynamic_lifecycle": json.dumps({
            "stagnation_grace_mins": STAGNATION_GRACE_MINS,
            "decay_lambda_factor": DECAY_LAMBDA_FACTOR,
            "velocity_expansion_k": VELOCITY_EXPANSION_K,
            "reversion_atr_tightener": REVERSION_ATR_TIGHTENER,
            "time_stop_hard_min": TIME_STOP_HARD_MIN,
            "trail_atr_mult": TRAIL_ATR_MULT,
        }),
        "parameter_source": "STATIC",
        "status": "LIVE",
        "promoted_by_notes": "Seed strategy — canonical v4.0 base version",
    }
    try:
        conn = _connect(DB_LIVE_PATH)
        exists = conn.execute(
            "SELECT 1 FROM strategy_versions WHERE version_id=?",
            (default_version["version_id"],)
        ).fetchone()
        if not exists:
            conn.execute("""
                INSERT INTO strategy_versions
                (version_id, strategy_family, archetype_sensitivity,
                 execution_base, dynamic_lifecycle, parameter_source, status, promoted_by_notes)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                default_version["version_id"], default_version["strategy_family"],
                default_version["archetype_sensitivity"], default_version["execution_base"],
                default_version["dynamic_lifecycle"], default_version["parameter_source"],
                default_version["status"], default_version["promoted_by_notes"],
            ))
            conn.commit()
            _log.info("[vault] Seeded RULE_ABSORPTION_V1_001")
        conn.close()
    except Exception as e:
        _log.warning("[vault] _seed_default_strategy: %s", e)


def init_decisions_db():
    os.makedirs(os.path.dirname(DB_DECISIONS_PATH), exist_ok=True)
    conn = _connect(DB_DECISIONS_PATH)
    conn.executescript(_DECISIONS_SCHEMA)
    conn.commit()
    conn.close()


def get_live_conn() -> sqlite3.Connection:
    return _connect(DB_LIVE_PATH)

def get_decisions_conn() -> sqlite3.Connection:
    return _connect(DB_DECISIONS_PATH)

def get_archive_conn() -> sqlite3.Connection:
    os.makedirs(os.path.dirname(DB_ARCHIVE_PATH), exist_ok=True)
    return _connect(DB_ARCHIVE_PATH)

# ===================================================================
# STRATEGY VERSIONS
# ===================================================================
def get_strategy_version(version_id: str) -> dict | None:
    try:
        conn = _connect(DB_LIVE_PATH)
        row = conn.execute(
            "SELECT * FROM strategy_versions WHERE version_id=?", (version_id,)
        ).fetchone()
        conn.close()
        if row:
            d = dict(row)
            for field in ("archetype_sensitivity", "execution_base", "dynamic_lifecycle"):
                try:
                    d[field] = json.loads(d[field])
                except Exception:
                    pass
            return d
        return None
    except Exception as e:
        _log.error("[vault] get_strategy_version: %s", e)
        return None


def list_strategy_versions(status: str = None) -> list:
    try:
        conn = _connect(DB_LIVE_PATH)
        if status:
            rows = conn.execute(
                "SELECT * FROM strategy_versions WHERE status=? ORDER BY created_at DESC",
                (status,)
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM strategy_versions ORDER BY created_at DESC"
            ).fetchall()
        conn.close()
        result = []
        for row in rows:
            d = dict(row)
            for field in ("archetype_sensitivity", "execution_base", "dynamic_lifecycle"):
                try:
                    d[field] = json.loads(d[field])
                except Exception:
                    pass
            result.append(d)
        return result
    except Exception as e:
        _log.error("[vault] list_strategy_versions: %s", e)
        return []

# ===================================================================
# INSTANCES
# ===================================================================
def upsert_instance(instance_id: str, display_name: str, strategy_version_id: str,
                    allocated_capital: float, per_stock_limit: float,
                    equity_floor: float, status: str = "RUNNING") -> bool:
    try:
        conn = _connect(DB_LIVE_PATH)
        conn.execute("""
            INSERT INTO instances
            (instance_id, display_name, strategy_version_id, allocated_capital,
             per_stock_limit, equity_floor, status, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, datetime('now'))
            ON CONFLICT(instance_id) DO UPDATE SET
              display_name=excluded.display_name,
              strategy_version_id=excluded.strategy_version_id,
              allocated_capital=excluded.allocated_capital,
              per_stock_limit=excluded.per_stock_limit,
              equity_floor=excluded.equity_floor,
              status=excluded.status,
              updated_at=datetime('now')
        """, (instance_id, display_name, strategy_version_id,
              allocated_capital, per_stock_limit, equity_floor, status))
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        _log.error("[vault] upsert_instance: %s", e)
        return False


def get_instance(instance_id: str) -> dict | None:
    try:
        conn = _connect(DB_LIVE_PATH)
        row = conn.execute(
            "SELECT * FROM instances WHERE instance_id=?", (instance_id,)
        ).fetchone()
        conn.close()
        return dict(row) if row else None
    except Exception as e:
        _log.error("[vault] get_instance: %s", e)
        return None


def list_instances(status: str = None) -> list:
    try:
        conn = _connect(DB_LIVE_PATH)
        if status:
            rows = conn.execute(
                "SELECT * FROM instances WHERE status=? ORDER BY created_at",
                (status,)
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM instances ORDER BY created_at"
            ).fetchall()
        conn.close()
        return [dict(r) for r in rows]
    except Exception as e:
        _log.error("[vault] list_instances: %s", e)
        return []

# ===================================================================
# SIGNAL LOG
# ===================================================================
def log_signal(signal: dict) -> bool:
    cols = list(signal.keys())
    placeholders = ",".join("?" * len(cols))
    values = []
    for v in signal.values():
        if isinstance(v, (dict, list)):
            values.append(json.dumps(v))
        else:
            values.append(v)
    sql = f"INSERT OR IGNORE INTO signal_log ({','.join(cols)}) VALUES ({placeholders})"
    try:
        conn = _connect(DB_LIVE_PATH)
        conn.execute(sql, values)
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        _log.error("[vault] log_signal: %s", e)
        return False

# ===================================================================
# TRADE LOG
# ===================================================================
def log_trade(trade: dict) -> bool:
    cols = list(trade.keys())
    placeholders = ",".join("?" * len(cols))
    values = [json.dumps(v) if isinstance(v, (dict, list)) else v for v in trade.values()]
    sql = f"INSERT OR REPLACE INTO trade_log ({','.join(cols)}) VALUES ({placeholders})"
    try:
        conn = _connect(DB_LIVE_PATH)
        conn.execute(sql, values)
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        _log.error("[vault] log_trade: %s", e)
        return False

# ===================================================================
# POSITIONS
# ===================================================================
def upsert_position(pos: dict) -> bool:
    cols = list(pos.keys())
    placeholders = ",".join("?" * len(cols))
    values = [json.dumps(v) if isinstance(v, (dict, list)) else v for v in pos.values()]
    updates = ", ".join(f"{c}=excluded.{c}" for c in cols if c not in ("ticker", "instance_id"))
    sql = f"""
        INSERT INTO positions ({','.join(cols)}) VALUES ({placeholders})
        ON CONFLICT(ticker, instance_id) DO UPDATE SET {updates}
    """
    try:
        conn = _connect(DB_LIVE_PATH)
        conn.execute(sql, values)
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        _log.error("[vault] upsert_position: %s", e)
        return False


def delete_position(ticker: str, instance_id: str = "DEFAULT") -> bool:
    try:
        conn = _connect(DB_LIVE_PATH)
        conn.execute(
            "DELETE FROM positions WHERE ticker=? AND instance_id=?",
            (ticker, instance_id)
        )
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        _log.error("[vault] delete_position: %s", e)
        return False


def get_open_positions(position_type: str = "LIVE", instance_id: str = None) -> list:
    try:
        conn = _connect(DB_LIVE_PATH)
        if instance_id:
            rows = conn.execute(
                "SELECT * FROM positions WHERE position_type=? AND instance_id=?",
                (position_type, instance_id)
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM positions WHERE position_type=?",
                (position_type,)
            ).fetchall()
        conn.close()
        return [dict(r) for r in rows]
    except Exception as e:
        _log.error("[vault] get_open_positions: %s", e)
        return []


def get_sector_position_count(sector: str, position_type: str = "LIVE") -> int:
    try:
        conn = _connect(DB_LIVE_PATH)
        row = conn.execute(
            "SELECT COUNT(*) n FROM positions WHERE sector=? AND position_type=?",
            (sector, position_type)
        ).fetchone()
        conn.close()
        return row["n"] if row else 0
    except Exception:
        return 0

# ===================================================================
# OBI LOG
# ===================================================================
def log_obi_event(obi: dict) -> bool:
    try:
        conn = _connect(DB_LIVE_PATH)
        conn.execute("""
            INSERT OR IGNORE INTO obi_log
            (obi_id, timestamp, ticker, obi_value, trapper_detected, archetype_signal, l2_depth_snapshot)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (
            obi.get("obi_id"), obi.get("timestamp"), obi.get("ticker"),
            obi.get("obi_value"), int(obi.get("trapper_detected", 0)),
            obi.get("archetype_signal"), json.dumps(obi.get("l2_depth_snapshot", {}))
        ))
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        _log.error("[vault] log_obi_event: %s", e)
        return False

# ===================================================================
# BROKER INTERACTIONS
# ===================================================================
def log_broker_interaction(record: dict) -> bool:
    try:
        conn = _connect(DB_LIVE_PATH)
        conn.execute("""
            INSERT OR IGNORE INTO broker_interactions
            (interaction_id, timestamp, instance_id, endpoint, method,
             request_payload, response_status, response_body, latency_ms,
             order_id, incident_type)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, (
            record.get("interaction_id"), record.get("timestamp"),
            record.get("instance_id"), record.get("endpoint"),
            record.get("method"), record.get("request_payload"),
            record.get("response_status"), record.get("response_body"),
            record.get("latency_ms"), record.get("order_id"),
            record.get("incident_type"),
        ))
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        _log.error("[vault] log_broker_interaction: %s", e)
        return False

# ===================================================================
# SHADOW LOG
# ===================================================================
def log_shadow(shadow: dict) -> bool:
    cols = list(shadow.keys())
    placeholders = ",".join("?" * len(cols))
    values = [v for v in shadow.values()]
    sql = f"INSERT OR IGNORE INTO shadow_log ({','.join(cols)}) VALUES ({placeholders})"
    try:
        conn = _connect(DB_LIVE_PATH)
        conn.execute(sql, values)
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        _log.error("[vault] log_shadow: %s", e)
        return False

# ===================================================================
# DAILY DOSSIER
# ===================================================================
def get_today_dossier() -> dict | None:
    today = datetime.now().strftime("%Y-%m-%d")
    try:
        conn = _connect(DB_LIVE_PATH)
        row = conn.execute(
            "SELECT * FROM daily_dossier WHERE date=?", (today,)
        ).fetchone()
        conn.close()
        return dict(row) if row else None
    except Exception:
        return None


def upsert_daily_dossier(dossier: dict) -> bool:
    cols = list(dossier.keys())
    placeholders = ",".join("?" * len(cols))
    values = [json.dumps(v) if isinstance(v, (dict, list)) else v for v in dossier.values()]
    updates = ", ".join(f"{c}=excluded.{c}" for c in cols if c != "date")
    sql = f"""
        INSERT INTO daily_dossier ({','.join(cols)}) VALUES ({placeholders})
        ON CONFLICT(date) DO UPDATE SET {updates}
    """
    try:
        conn = _connect(DB_LIVE_PATH)
        conn.execute(sql, values)
        conn.commit()
        conn.close()
        return True
    except Exception as e:
        _log.error("[vault] upsert_daily_dossier: %s", e)
        return False
