# -*- coding: utf-8 -*-
"""
seed_universe.py
=================
Seeds historical_candles (15m + 5m→3m) for a configurable NSE stock universe.

Supports:
  - Nifty 50  (top 50 by market cap)
  - Nifty 100 (top 100)
  - Nifty 200 (top 200)
  - Your current watchlist only
  - A custom list you provide at the command line

Ticker list source (in priority order):
  1. Live NSE API  (https://www.nseindia.com/api/equity-stockIndices)
  2. Hardcoded fallback list (Nifty 200 as of March 2026)

Usage:
  python seed_universe.py                    # seeds Nifty 200 (default)
  python seed_universe.py --index nifty50    # seeds Nifty 50
  python seed_universe.py --index nifty100   # seeds Nifty 100
  python seed_universe.py --index watchlist  # seeds your current watchlist only
  python seed_universe.py --index custom --tickers RELIANCE,HDFCBANK,INFY

Options:
  --days    N      How many days of history to pull (default: 30)
  --force          Re-seed even if ticker already has enough rows
  --dry-run        Print what would be seeded, don't actually download

After seeding, restart the engine:
  python kubers_calling.py
"""

import os
import sys
import time
import logging
import sqlite3
import argparse

_BASE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _BASE)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
_log = logging.getLogger("seed_universe")


# ════════════════════════════════════════════════════════
# NIFTY 200 HARDCODED FALLBACK (March 2026)
# Used if NSE API is unreachable.
# ════════════════════════════════════════════════════════

NIFTY_50 = [
    "RELIANCE", "HDFCBANK", "ICICIBANK", "INFY", "TCS",
    "HINDUNILVR", "ITC", "SBIN", "BHARTIARTL", "KOTAKBANK",
    "LT", "AXISBANK", "BAJFINANCE", "ASIANPAINT", "MARUTI",
    "TITAN", "SUNPHARMA", "WIPRO", "ULTRACEMCO", "NESTLEIND",
    "TECHM", "HCLTECH", "ADANIENT", "POWERGRID", "NTPC",
    "TATAMOTORS", "BAJAJFINSV", "ONGC", "JSWSTEEL", "TATASTEEL",
    "COALINDIA", "GRASIM", "HDFCLIFE", "SBILIFE", "DIVISLAB",
    "CIPLA", "DRREDDY", "EICHERMOT", "HEROMOTOCO", "BAJAJ-AUTO",
    "APOLLOHOSP", "TATACONSUM", "BPCL", "ADANIPORTS", "BRITANNIA",
    "SHRIRAMFIN", "HINDALCO", "VEDL", "M&M", "INDUSINDBK",
]

NIFTY_100_EXTRA = [
    "PIDILITIND", "DABUR", "BERGEPAINT", "GODREJCP", "MARICO",
    "HAVELLS", "SIEMENS", "ABB", "COLPAL", "MUTHOOTFIN",
    "CHOLAFIN", "BAJAJHLDNG", "ICICIPRULI", "HDFCAMC", "BANDHANBNK",
    "FEDERALBNK", "IDFCFIRSTB", "PNB", "BANKBARODA", "CANBK",
    "RECLTD", "PFC", "IRFC", "HAL", "BEL",
    "DLF", "GODREJPROP", "PRESTIGE", "OBEROIRLTY", "PHOENIXLTD",
    "TRENT", "NYKAA", "DMART", "ZOMATO", "PAYTM",
    "INDIGO", "IRCTC", "CONCOR", "GMRINFRA", "ADANIGREEN",
    "ADANITRANS", "ADANIPOWER", "TATAPOWER", "TORNTPOWER", "CESC",
    "MFSL", "SUNDARMFIN", "LICHSGFIN", "PNBHOUSING", "ICICIGI",
]

NIFTY_200_EXTRA = [
    "AUROPHARMA", "BIOCON", "LUPIN", "ALKEM", "TORNTPHARM",
    "ABBOTINDIA", "PFIZER", "GLAXO", "SANOFI", "IPCA",
    "NHPC", "SJVN", "THERMAX", "BHEL", "NBCC",
    "RVNL", "IRCON", "TIINDIA", "CUMMINSIND", "GRINDWELL",
    "ASTRAL", "SUPREMEIND", "POLYCAB", "KPRMILL", "RELAXO",
    "PAGEIND", "WHIRLPOOL", "VOLTAS", "BLUESTARCO", "CROMPTON",
    "ORIENTCEM", "JKCEMENT", "RAMCOCEM", "HEIDELBERG", "BIRLACORPN",
    "NATIONALUM", "HINDZINC", "WELCORP", "SAILSTEEL", "MOIL",
    "OFSS", "MPHASIS", "COFORGE", "PERSISTENT", "LTTS",
    "MINDTREE", "HEXAWARE", "SONACOMS", "ZEEL", "PVRINOX",
    "METROPOLIS", "LALPATHLAB", "THYROCARE", "KRBL", "VARUNBEV",
    "RADICO", "UNITEDSPIRITS", "GUJGASLTD", "IGL", "MGL",
    "ATGL", "PETRONET", "GAIL", "OIL", "MRPL",
    "CASTROLIND", "GULFOILLUB", "AEGISCHEM", "DEEPAKNTR", "PIIND",
    "RALLIS", "SUMICHEM", "BALAMINES", "TATACHEM", "GNFC",
    "CHAMBLFERT", "COROMANDEL", "JSWENERGY", "GREENPANEL", "CENTURYPLY",
    "GREENLAM", "EDELWEISS", "360ONE", "ANGELONE", "MCX",
    "CDSL", "BSE", "CAMS", "KFINTECH", "NUVOCO",
    "STARHEALTH", "MAXHEALTH", "FORTIS", "HCG", "SUVENPHAR",
    "FINEORG", "VINATIORGA", "AARTIIND", "LXCHEM", "FLUOROCHEM",
    "SAPPHIRE", "RATEGAIN", "DELHIVERY", "XPRO", "SBFC",
]

# Combined universes
NIFTY_100  = NIFTY_50 + NIFTY_100_EXTRA
NIFTY_200  = NIFTY_100 + NIFTY_200_EXTRA

INDEX_MAP = {
    "nifty50":   (NIFTY_50,  "NIFTY50"),
    "nifty100":  (NIFTY_100, "NIFTY100"),
    "nifty200":  (NIFTY_200, "NIFTY200"),
}

# NSE API index name mapping (used for live fetch)
NSE_INDEX_NAME = {
    "nifty50":  "NIFTY 50",
    "nifty100": "NIFTY 100",
    "nifty200": "NIFTY 200",
}


# ════════════════════════════════════════════════════════
# LIVE FETCH FROM NSE
# ════════════════════════════════════════════════════════

def _fetch_nse_constituents(index_key: str) -> list[str] | None:
    """
    Try to pull live index constituents from NSE API.
    Returns list of ticker symbols or None on failure.
    """
    try:
        import requests

        index_name = NSE_INDEX_NAME.get(index_key, "NIFTY 200")
        url = "https://www.nseindia.com/api/equity-stockIndices"

        session = requests.Session()
        # NSE requires a browser-like session cookie — get it first
        session.get(
            "https://www.nseindia.com",
            headers={
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/122.0.0.0 Safari/537.36"
                ),
                "Accept-Language": "en-US,en;q=0.9",
            },
            timeout=10,
        )
        time.sleep(1)

        resp = session.get(
            url,
            params={"index": index_name},
            headers={
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/122.0.0.0 Safari/537.36"
                ),
                "Referer":        "https://www.nseindia.com/market-data/live-equity-market",
                "Accept":         "application/json, text/plain, */*",
                "Accept-Language":"en-US,en;q=0.9",
            },
            timeout=15,
        )
        resp.raise_for_status()
        data = resp.json()

        # NSE response: {"data": [{"symbol": "RELIANCE", ...}, ...]}
        symbols = [
            row["symbol"].strip()
            for row in data.get("data", [])
            if row.get("symbol") and row["symbol"] != index_name
        ]
        if len(symbols) < 10:
            _log.warning("[nse] Suspiciously short symbol list (%d) — using fallback",
                         len(symbols))
            return None

        _log.info("[nse] Live fetch: %d symbols for %s", len(symbols), index_name)
        return symbols

    except Exception as e:
        _log.warning("[nse] Live fetch failed (%s) — using hardcoded fallback", e)
        return None


# ════════════════════════════════════════════════════════
# DB HELPERS
# ════════════════════════════════════════════════════════

def _get_db_path() -> str:
    try:
        from config import DB_LIVE_PATH
        return DB_LIVE_PATH
    except Exception:
        return os.path.join(_BASE, "database", "kubers_live.db")


def _get_min_period() -> int:
    try:
        from config import VOL_Z_SCORE_PERIOD
        return VOL_Z_SCORE_PERIOD
    except Exception:
        return 20


def _count_rows(ticker: str, timeframe: str, db_path: str) -> int:
    try:
        conn = sqlite3.connect(db_path)
        n = conn.execute(
            "SELECT COUNT(*) FROM historical_candles WHERE ticker=? AND timeframe=?",
            (ticker, timeframe)
        ).fetchone()[0]
        conn.close()
        return n
    except Exception:
        return 0


def _ensure_table(db_path: str):
    conn = sqlite3.connect(db_path)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS historical_candles (
            ticker    TEXT NOT NULL,
            timeframe TEXT NOT NULL,
            time      INTEGER NOT NULL,
            open      REAL,
            high      REAL,
            low       REAL,
            close     REAL,
            volume    REAL,
            PRIMARY KEY (ticker, timeframe, time)
        )
    """)
    conn.commit()
    conn.close()


# ════════════════════════════════════════════════════════
# CORE SEED FUNCTION
# ════════════════════════════════════════════════════════

def seed_ticker(ticker: str, yf_interval: str, our_label: str,
                db_path: str, days: str,
                min_rows: int, force: bool = False,
                dry_run: bool = False) -> tuple[int, str]:
    """
    Download one ticker / one timeframe from yfinance and INSERT OR IGNORE.

    Returns (rows_after, status) where status in ("seeded", "skipped", "warn", "error").
    """
    existing = _count_rows(ticker, our_label, db_path)

    if existing >= min_rows and not force:
        return existing, "skipped"

    if dry_run:
        _log.info("  [DRY] %-15s [%s] would seed (has %d rows)", ticker, our_label, existing)
        return existing, "dry"

    try:
        import yfinance as yf
        df = yf.download(
            ticker + ".NS",
            period=days,
            interval=yf_interval,
            progress=False,
            auto_adjust=True,
        )
    except Exception as e:
        _log.warning("  %-15s [%s] yfinance error: %s", ticker, our_label, e)
        return existing, "error"

    if df is None or df.empty:
        _log.warning("  %-15s [%s] no data", ticker, our_label)
        return existing, "warn"

    # Flatten MultiIndex columns (yfinance quirk for single ticker)
    if hasattr(df.columns, "levels"):
        df.columns = [c[0] if isinstance(c, tuple) else c for c in df.columns]

    conn = sqlite3.connect(db_path)
    inserted = 0
    for ts, row in df.iterrows():
        try:
            conn.execute("""
                INSERT OR IGNORE INTO historical_candles
                (ticker, timeframe, time, open, high, low, close, volume)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                ticker, our_label, int(ts.timestamp()),
                float(row.get("Open",   0) or 0),
                float(row.get("High",   0) or 0),
                float(row.get("Low",    0) or 0),
                float(row.get("Close",  0) or 0),
                float(row.get("Volume", 0) or 0),
            ))
            inserted += 1
        except Exception:
            pass
    conn.commit()
    conn.close()

    total = _count_rows(ticker, our_label, db_path)
    status = "seeded" if total >= min_rows else "warn"
    return total, status


# ════════════════════════════════════════════════════════
# MAIN
# ════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(
        description="Seed historical_candles from yfinance for NSE stocks"
    )
    parser.add_argument(
        "--index",
        choices=["nifty50", "nifty100", "nifty200", "watchlist", "custom"],
        default="nifty200",
        help="Which stock universe to seed (default: nifty200)",
    )
    parser.add_argument(
        "--tickers",
        type=str,
        default="",
        help="Comma-separated list of tickers (only used with --index custom)",
    )
    parser.add_argument(
        "--days",
        type=str,
        default="30d",
        help="History period to pull from yfinance e.g. 30d, 60d (default: 30d)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-seed even if ticker already has enough rows",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print plan without downloading anything",
    )
    args = parser.parse_args()

    # ── Validate yfinance installed
    try:
        import yfinance  # noqa
    except ImportError:
        _log.error("yfinance not installed. Run:  pip install yfinance")
        sys.exit(1)

    # ── Resolve ticker list
    if args.index == "watchlist":
        try:
            from universe_mapper import get_watchlist
            tickers = get_watchlist()
            _log.info("[universe] Using watchlist: %d tickers", len(tickers))
        except Exception as e:
            _log.error("Could not load watchlist: %s", e)
            sys.exit(1)

    elif args.index == "custom":
        if not args.tickers:
            _log.error("--tickers is required with --index custom")
            sys.exit(1)
        tickers = [t.strip().upper() for t in args.tickers.split(",") if t.strip()]
        _log.info("[universe] Custom list: %d tickers", len(tickers))

    else:
        # Try live NSE fetch first, fall back to hardcoded list
        live = _fetch_nse_constituents(args.index)
        if live:
            tickers = live
        else:
            tickers, label = INDEX_MAP[args.index]
            _log.info("[universe] Fallback hardcoded %s: %d tickers", label, len(tickers))

    # ── Deduplicate preserving order
    seen = set()
    tickers = [t for t in tickers if not (t in seen or seen.add(t))]

    # ── DB setup
    db_path  = _get_db_path()
    min_rows = _get_min_period()
    _ensure_table(db_path)

    # ── Timeframes to seed
    TIMEFRAMES = [
        ("15m", "15m"),  # primary — used by Scout Z-score
        ("5m",  "3m"),   # proxy for 3m — used by candle structure checks
    ]

    _log.info("=" * 65)
    _log.info("  SEED UNIVERSE — %d tickers | index=%s | days=%s | force=%s",
              len(tickers), args.index, args.days, args.force)
    _log.info("  DB: %s", db_path)
    _log.info("=" * 65)

    if args.dry_run:
        _log.info("  DRY RUN — nothing will be downloaded")

    counters = {"seeded": 0, "skipped": 0, "warn": 0, "error": 0, "dry": 0}
    ticker_results = []

    for i, ticker in enumerate(tickers, 1):
        row_results = {}
        for yf_interval, our_label in TIMEFRAMES:
            total, status = seed_ticker(
                ticker, yf_interval, our_label,
                db_path, args.days, min_rows,
                force=args.force, dry_run=args.dry_run,
            )
            row_results[our_label] = (total, status)
            counters[status] = counters.get(status, 0) + 1

        # Print one line per ticker
        r15 = row_results.get("15m", (0, "?"))
        r3  = row_results.get("3m",  (0, "?"))
        status_icon = {
            "seeded":  "✓",
            "skipped": "–",
            "warn":    "⚠",
            "error":   "✗",
            "dry":     "○",
        }.get(r15[1], "?")

        _log.info(
            "  [%3d/%3d] %s %-15s  15m=%-4d  3m=%-4d  [%s]",
            i, len(tickers), status_icon, ticker,
            r15[0], r3[0], r15[1],
        )
        ticker_results.append((ticker, r15[0], r3[0], r15[1]))

        # Polite pause — yfinance rate limits at ~2000 req/hr
        if not args.dry_run:
            time.sleep(0.4)

    # ── Summary
    _log.info("=" * 65)
    _log.info("  SUMMARY: seeded=%d  skipped=%d  warn=%d  error=%d",
              counters["seeded"], counters["skipped"],
              counters["warn"],   counters["error"])

    # Warn about any tickers still under threshold
    under = [(t, r15) for t, r15, r3, st in ticker_results if r15 < min_rows]
    if under:
        _log.warning("  %d tickers still below %d rows (likely delisted or no NSE data):",
                     len(under), min_rows)
        for t, r in under[:20]:
            _log.warning("    %-15s  15m=%d rows", t, r)

    if not args.dry_run:
        _log.info("  Seed complete. Start engine:  python kubers_calling.py")
    _log.info("=" * 65)


if __name__ == "__main__":
    main()