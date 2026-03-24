# -*- coding: utf-8 -*-
"""
KUBER'S CALLING v4.0 — config.py
==================================
Single source of truth for every parameter in the system.
v4.0 additions:
  - Multi-instance architecture parameters
  - Dynamic Lifecycle Scenarios A-D parameters
  - OBI / microstructure detection thresholds
  - Elephant freeze parameters
  - Broker interaction logging settings
  - Performance reviewer / analytics settings
"""

import os, sys
# PyInstaller --onefile: resolve paths relative to the exe, not the temp extraction dir
if getattr(sys, 'frozen', False):
    _BASE = os.path.dirname(sys.executable)
else:
    _BASE = os.path.dirname(os.path.abspath(__file__))

# ===================================================================
# PATHS
# ===================================================================
CREDS_FILE           = os.path.join(_BASE, "investright_creds.json")
TOKEN_KEY            = "jwt_token"
DB_DIR               = os.path.join(_BASE, "database")
DB_LIVE_PATH         = os.path.join(_BASE, "database", "kubers_live.db")
DB_ARCHIVE_PATH      = os.path.join(_BASE, "database", "kubers_archive.db")
DB_DECISIONS_PATH    = os.path.join(_BASE, "database", "kubers_decisions.db")
MODEL_STORE_PATH     = os.path.join(_BASE, "model_registry", "models")
DB_NAME              = "kubers_live.db"
DB_PATH              = DB_LIVE_PATH

# ===================================================================
# API ENDPOINTS
# ===================================================================
INDMONEY_BASE_URL      = "https://api.indstocks.com"
ZERODHA_INSTRUMENTS    = "https://api.kite.trade/instruments"
TOKEN_MAP_MIN_EXPECTED = 1000
SCRIP_NIFTY50          = "NIDX_40000001"
SCRIP_INDIA_VIX        = "NIDX_40000107"

# WebSocket — real-time order updates (primary fill confirmation)
# NOTE: wss endpoint returned 404 in live testing March 2026 — polling fallback active
WS_ORDER_UPDATES_URL   = "wss://ws-order-updates.indstocks.com"
WS_L2_DEPTH_URL        = "wss://ws-market-depth.indstocks.com"   # L2 — unconfirmed availability

# ===================================================================
# ENGINE TIMING
# ===================================================================
SCAN_INTERVAL_SEC        = 2.5
CANDLE_3M_SEC            = 180
CANDLE_15M_SEC           = 900
LIFECYCLE_CHECK_SEC      = 2.5      # Scenario A-D evaluation interval (v4.0)
RECONCILIATION_SEC       = 30       # Cross-instance broker reconciliation
LIVE_DB_RETENTION_DAYS   = 60
HISTORY_DAYS_FOR_PROFILE = 30
DOSSIER_TIME             = "16:30"
SESSION_START            = "09:15"
NO_NEW_ENTRIES_CUTOFF    = "14:40"
FORCE_CLOSE_TIME         = "15:10"
EOD_SQUAREOFF_TIME       = "15:15"
RECONCILIATION_INTERVAL_SEC = 300

# ===================================================================
# UNIVERSE FILTERS
# ===================================================================
MIN_ADV_CRORE        = 50.0
MIN_ADV_CRORE_FLOOR  = 10.0
MIN_DAILY_VOLUME     = 500000
MIN_MARKET_CAP_CRORE = 1000.0

# ===================================================================
# SCOUT — VOLUME Z-SCORE & VELOCITY (Statistical Layer)
# ===================================================================
VOL_Z_SCORE_TRIGGER  = 2.0
VOL_Z_SCORE_PERIOD   = 20
HIGH_CONVICTION_Z    = 3.0
SCOUT_ATR_PERIOD     = 10
SCOUT_K_MULTIPLIER   = 1.0
MIN_CANDLES_3M       = 5
MIN_CANDLES_15M      = 5
MAX_Z_SCORE          = 999.0
HIGH_VOL_EVENT_Z     = HIGH_CONVICTION_Z

# ===================================================================
# SPY — SECTOR LAG & CANDLE STRUCTURE
# ===================================================================
LAG_THRESHOLD_PCT       = 0.2
CANDLE_TOP_PCT          = 0.75
CANDLE_BOTTOM_PCT       = 0.25
SECTOR_SLOPE_PERIOD     = 10
MIN_SECTOR_SLOPE_LONG   = 0.0
MAX_SECTOR_SLOPE_SHORT  = 0.0
GAP_VIABILITY_ATR_MULT  = 0.5
TARGET_LAG_MULT         = 1.5

# ===================================================================
# NEWS FILTER
# ===================================================================
NEWS_FILTER_ABSOLUTE_DROP    = 1.5
NEWS_FILTER_SECTOR_MOVE_MIN  = 0.3

# ===================================================================
# REGIME — VIX & NIFTY ATR
# ===================================================================
VIX_FLOOR_ABSOLUTE           = 11.0
VIX_CEILING_ABSOLUTE         = 28.0
NIFTY_ATR_FLOOR_ABSOLUTE     = 15.0
DYNAMIC_REGIME_WINDOW        = 20
DYNAMIC_VIX_MULT             = 0.65
DYNAMIC_ATR_MULT             = 0.60
NIFTY_VOLUME_MULT            = 0.60
NIFTY_DIRECTIONAL_THRESHOLD  = 0.008
NIFTY_HARD_DIRECTIONAL_THRESHOLD = 0.015
REGIME_VOL_PERIOD            = 20
MIN_VIX                      = VIX_FLOOR_ABSOLUTE
MAX_VIX                      = VIX_CEILING_ABSOLUTE
MIN_NIFTY_ATR_15M            = NIFTY_ATR_FLOOR_ABSOLUTE
NIFTY_DIRECTION_THRESHOLD_1  = NIFTY_DIRECTIONAL_THRESHOLD
NIFTY_DIRECTION_THRESHOLD_2  = NIFTY_HARD_DIRECTIONAL_THRESHOLD

# ===================================================================
# OPEN PROTECTION (09:15-09:30)
# ===================================================================
OPEN_PROTECTION_END      = "09:30"
OPEN_Z_MULTIPLIER        = 1.5
OPEN_POSITION_SIZE_PCT   = 0.5
OPEN_NO_SHORTS           = True
OPEN_PROTECTION_MINUTES  = 15
OPEN_Z_SCORE_MULTIPLIER  = OPEN_Z_MULTIPLIER
GAP_DAY_NIFTY_THRESHOLD  = 0.01
GAP_DAY_PROTECTION_END   = "10:00"

# ===================================================================
# CAPITAL & RISK (Default per-Instance values — overridable at creation)
# ===================================================================
DEFAULT_GLOBAL_LIMIT      = 100000
DEFAULT_PER_STOCK_LIMIT   = 25000
DEFAULT_EQUITY_FLOOR      = 95000
STARTING_EQUITY           = 100000
MAX_SECTOR_POSITIONS      = 1
MAX_OPEN_POSITIONS        = 5
SLOT_SIZE                 = 20000
MAX_LONGS_IN_DOWN_MARKET  = 2
MAX_SHORTS_IN_UP_MARKET   = 2
MIN_ORDER_VALUE           = 15000
MAX_ENTRY_PRICE           = 8000
MAX_ORDER_VALUE           = 45000
SL_COOLDOWN_MIN           = 30
ENTRY_CANCEL_AFTER_FIRST_FILL = True

# ===================================================================
# VELOCITY CAP
# ===================================================================
ENABLE_VELOCITY_CAP      = False
VELOCITY_CAP_MAX_ENTRIES = 3
VELOCITY_CAP_WINDOW_SEC  = 300

# ===================================================================
# EXECUTION
# ===================================================================
LIMIT_ORDER_OFFSET_PCT   = 0.001
ORDER_TTL_CANDLES        = 1
SL_ATR_MULTIPLIER        = 1.0
ATR_STOP_MULTIPLIER      = SL_ATR_MULTIPLIER
ENABLE_PARTIAL_FILL_CHECK= True
EXIT_ORDER_TTL_CANDLES   = 3
EXIT_MARKET_ESCALATE     = True

# ===================================================================
# TIME STOP & POSITION LIFECYCLE (Phase 2 rules — superseded by Scenarios in Phase 5)
# ===================================================================
TIME_STOP_CHECK_MIN              = 20
TIME_STOP_PROGRESS_THRESHOLD     = 0.30
TIME_STOP_EXTENSION_THRESHOLD    = 0.50
TIME_STOP_EXTENSION_MIN          = 10
TIME_STOP_HARD_MIN               = 30
CONTRARIAN_THRESHOLD_PCT         = 0.003
CONTRARIAN_ATR_MULT              = 0.5
TIME_STOP_MIN_PROGRESS           = TIME_STOP_PROGRESS_THRESHOLD
TIME_STOP_EXTENSION_PCT          = TIME_STOP_EXTENSION_THRESHOLD
TRAILING_PROFIT_PCT              = 0.10
ENABLE_TRAILING_PROFIT           = True
MIN_ATR_PCT                      = 0.003

# ===================================================================
# DYNAMIC LIFECYCLE — SCENARIO A: STAGNATION DECAY (v4.0)
# ===================================================================
STAGNATION_GRACE_MINS   = 15       # Minutes before decay begins
DECAY_LAMBDA_FACTOR     = 0.05     # λ: SL creep rate per 2.5s cycle
STAGNATION_VOLUME_RATIO = 0.5      # Volume ratio below which Lion has left

# ===================================================================
# DYNAMIC LIFECYCLE — SCENARIO B: RUNAWAY TREND (v4.0)
# ===================================================================
RUNAWAY_CANDLE_TOP_PCT     = 0.85    # Close in top/bottom 15% for expansion
RUNAWAY_VOLUME_RATIO_MIN   = 1.2     # Volume must be ≥ 1.2× entry volume
VELOCITY_EXPANSION_K       = 0.10    # Exponential target expansion rate
TRAIL_ATR_MULT             = 0.80    # ATR multiplier for trailing SL

# ===================================================================
# DYNAMIC LIFECYCLE — SCENARIO C: ICEBERG TRAP (v4.0, requires L2)
# ===================================================================
ICEBERG_REPLENISH_RATIO     = 2.5    # Ask regeneration ratio trigger
ICEBERG_VOLUME_RATIO_MIN    = 1.5    # Buy volume ratio that triggers check
REVERSION_ATR_TIGHTENER     = 0.20   # Chandelier clamp: 0.2 ATR from current
FALLBACK_TRAIL_ATR_NO_L2    = 0.40   # Fallback tightener when no L2

# ===================================================================
# DYNAMIC LIFECYCLE — SCENARIO D: ELEPHANT FREEZE (v4.0)
# ===================================================================
ELEPHANT_NIFTY_Z_THRESHOLD  = 3.5    # NIFTY 50 Z-score threshold (3-min window)
ELEPHANT_VIX_SPIKE_PCT      = 0.30   # VIX spike > 30% from open
ELEPHANT_FREEZE_MINUTES     = 15     # No-new-entries duration
ELEPHANT_SL_ATR_MULT        = 0.5    # Tight SL during freeze
ELEPHANT_Z_WINDOW_MIN       = 3      # Z-score window for Elephant detection

# ===================================================================
# OBI — MICROSTRUCTURE DETECTION (v4.0 Phase 3 — requires L2)
# ===================================================================
OBI_LION_THRESHOLD          = 0.45   # OBI > 0.45 → Lion confirmed on bid
OBI_TRAPPER_IMBALANCE       = -0.60  # OBI < -0.60 while buy volume high → Trapper
OBI_ELEPHANT_Z              = 3.5    # NIFTY OBI Z-score → Elephant
L2_ENABLED                  = True   # REST depth from /market/quotes/full (no WebSocket needed)

# ===================================================================
# COMBINED SIGNAL CONVICTION SCORING (v4.0)
# ===================================================================
HIGH_CONVICTION_OBI         = 0.45   # Both Z ≥ 3.0 AND OBI > 0.45 → HIGH
ELEVATED_CONVICTION_Z       = 3.0    # Z ≥ 3.0 OR OBI > 0.45 → ELEVATED
NORMAL_CONVICTION_Z         = 2.0    # Z ≥ 2.0, OBI not available → NORMAL
POSITION_SIZE_HIGH          = 1.0    # 100% of per_stock_limit
POSITION_SIZE_ELEVATED      = 0.8    # 80%
POSITION_SIZE_NORMAL        = 0.6    # 60%
LIMIT_OFFSET_HIGH           = 0.0
LIMIT_OFFSET_ELEVATED       = 0.0005
LIMIT_OFFSET_NORMAL         = 0.001

# ===================================================================
# MULTI-INSTANCE (v4.0)
# ===================================================================
MAX_INSTANCES_SOFT_CAP     = 10     # Soft cap — not enforced, just warned
INSTANCE_RECONCILE_SEC     = 30     # Interval for cross-instance reconciliation

# ===================================================================
# BROKER INTERACTION LOGGING (v4.0)
# ===================================================================
LOG_ALL_BROKER_CALLS       = True   # Write every API call to broker_interactions
BROKER_INCIDENT_WINDOW_SEC = 60     # Window for incident rate calculation

# ===================================================================
# TRANSACTION COSTS (INDmoney v8 verified)
# ===================================================================
BROKERAGE_PER_ORDER_RS   = 5.0        # ₹5 flat per order/leg
STT_SELL_PCT             = 0.00025    # 0.025% sell side only
EXCHANGE_CHARGE_PCT      = 0.0000297  # NSE both sides
SEBI_LEVY_PCT            = 0.000001   # both sides
STAMP_DUTY_PCT           = 0.00003    # buy side only
GST_PCT                  = 0.18       # on brokerage ONLY
DP_CHARGES_RS            = 0.0        # intraday: zero

# ===================================================================
# ML (Phase 4+)
# ===================================================================
ENABLE_ML_STRATEGY       = False
ENABLE_MIDDAY_BLACKOUT   = False
MIDDAY_BLACKOUT_START    = "11:30"
MIDDAY_BLACKOUT_END      = "13:15"
ENABLE_GAP_DAY_EXTENSION = True
TTEST_BLACKOUT_DAYS      = 60
TTEST_BASELINE_MIN       = 200
TTEST_RECENT_WINDOW      = 30
ML_DEPLOY_MIN_DAYS       = 60
SLIPPAGE_FLOOR_NORMAL    = 0.0003
SLIPPAGE_MID_NORMAL      = 0.0008
SLIPPAGE_LARGE_NORMAL    = 0.0015
SLIPPAGE_FLOOR_EVENT     = 0.0008
SLIPPAGE_MID_EVENT       = 0.0015
SLIPPAGE_LARGE_EVENT     = 0.0025
OUTCOME_HORIZONS         = [5, 10, 20, 30]

# ===================================================================
# ANALYTICS / PERFORMANCE REVIEWER (v4.0)
# ===================================================================
ANALYTICS_LOOKBACK_DAYS     = 30     # Days of history to analyse
YAHOO_FETCH_ENABLED         = True   # Fetch NSE data from yfinance for cross-check
ANALYTICS_PORT              = 5001   # Separate port for analytics dashboard (optional)
INDMONEY_RECONCILE_ENABLED  = True   # Compare Kuber trades vs INDmoney trade book


def compute_trade_cost(entry_price: float, exit_price: float,
                       qty: int, side_entry: str = "BUY") -> dict:
    """
    Compute full statutory + brokerage cost for one intraday round-trip.
    v8 corrections:
      - Brokerage: flat ₹5 per order leg
      - GST: 18% on brokerage only
    Returns dict with itemised breakdown and total.
    """
    entry_turn = entry_price * qty
    exit_turn  = exit_price  * qty

    brokerage = round(BROKERAGE_PER_ORDER_RS * 2, 4)

    sell_turn = exit_turn if side_entry == "BUY" else entry_turn
    stt       = round(sell_turn * STT_SELL_PCT, 4)

    exchange  = round((entry_turn + exit_turn) * EXCHANGE_CHARGE_PCT, 4)
    sebi      = round((entry_turn + exit_turn) * SEBI_LEVY_PCT, 4)

    buy_turn  = entry_turn if side_entry == "BUY" else exit_turn
    stamp     = round(buy_turn * STAMP_DUTY_PCT, 4)

    gst       = round(brokerage * GST_PCT, 4)
    dp        = DP_CHARGES_RS
    total     = round(brokerage + stt + exchange + sebi + stamp + gst + dp, 2)

    return {
        'brokerage':  brokerage,
        'stt':        stt,
        'exchange':   exchange,
        'sebi':       sebi,
        'stamp_duty': stamp,
        'gst':        gst,
        'dp':         dp,
        'total':      total,
    }


def compute_trade_cost_total(entry_price: float, exit_price: float,
                              qty: int, side_entry: str = "BUY") -> float:
    return compute_trade_cost(entry_price, exit_price, qty, side_entry)['total']
