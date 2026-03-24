# -*- coding: utf-8 -*-
"""
universe_mapper.py
===================
Maps NSE tickers to sectors and manages the watchlist universe.
Sectors are used for ex-self composite calculation (Spy agent)
and for sector concentration risk (Bouncer).
"""

import logging

_log = logging.getLogger("universe_mapper")

# ──────────────────────────────────────────────
# SECTOR MAP — NSE equity universe
# ──────────────────────────────────────────────
SECTOR_MAP: dict[str, str] = {
    # BANKING & FINANCE
    "HDFCBANK": "BANKING", "ICICIBANK": "BANKING", "KOTAKBANK": "BANKING",
    "AXISBANK": "BANKING", "SBIN": "BANKING", "INDUSINDBK": "BANKING",
    "BANDHANBNK": "BANKING", "FEDERALBNK": "BANKING", "IDFCFIRSTB": "BANKING",
    "PNB": "BANKING", "BANKBARODA": "BANKING", "CANBK": "BANKING",
    "BAJFINANCE": "NBFC", "BAJAJFINSV": "NBFC", "MUTHOOTFIN": "NBFC",
    "CHOLAFIN": "NBFC", "M&MFIN": "NBFC", "SHRIRAMFIN": "NBFC",
    "HDFC": "NBFC", "LICHSGFIN": "NBFC",
    # IT
    "TCS": "IT", "INFY": "IT", "WIPRO": "IT", "HCLTECH": "IT",
    "TECHM": "IT", "LTIM": "IT", "MPHASIS": "IT", "COFORGE": "IT",
    "PERSISTENT": "IT", "OFSS": "IT",
    # ENERGY & OIL
    "RELIANCE": "ENERGY", "ONGC": "ENERGY", "IOC": "ENERGY",
    "BPCL": "ENERGY", "HINDPETRO": "ENERGY", "GAIL": "ENERGY",
    "POWERGRID": "ENERGY", "NTPC": "ENERGY", "TATAPOWER": "ENERGY",
    "ADANIGREEN": "ENERGY", "ADANIPOWER": "ENERGY",
    # METALS & MINING
    "TATASTEEL": "METALS", "JSWSTEEL": "METALS", "HINDALCO": "METALS",
    "SAIL": "METALS", "VEDL": "METALS", "NMDC": "METALS",
    "NATIONALUM": "METALS", "HINDCOPPER": "METALS",
    # PHARMA
    "SUNPHARMA": "PHARMA", "DRREDDY": "PHARMA", "CIPLA": "PHARMA",
    "DIVISLAB": "PHARMA", "AUROPHARMA": "PHARMA", "BIOCON": "PHARMA",
    "LUPIN": "PHARMA", "TORNTPHARM": "PHARMA", "ALKEM": "PHARMA",
    # AUTO
    "TATAMOTORS": "AUTO", "MARUTI": "AUTO", "M&M": "AUTO",
    "BAJAJ-AUTO": "AUTO", "EICHERMOT": "AUTO", "HEROMOTOCO": "AUTO",
    "TVSMOTOR": "AUTO", "ASHOKLEY": "AUTO",
    # FMCG
    "HINDUNILVR": "FMCG", "ITC": "FMCG", "NESTLEIND": "FMCG",
    "BRITANNIA": "FMCG", "DABUR": "FMCG", "MARICO": "FMCG",
    "GODREJCP": "FMCG", "COLPAL": "FMCG",
    # INFRA & CEMENT
    "ULTRACEMCO": "CEMENT", "GRASIM": "CEMENT", "SHREECEM": "CEMENT",
    "AMBUJACEM": "CEMENT", "ACC": "CEMENT",
    "LT": "INFRA", "ADANIENT": "INFRA",
    # TELECOM
    "BHARTIARTL": "TELECOM", "IDEA": "TELECOM",
    # CONSUMER DURABLES
    "TITAN": "CONSUMER", "HAVELLS": "CONSUMER", "VOLTAS": "CONSUMER",
    "WHIRLPOOL": "CONSUMER",
    # INDEX / OTHER
    "NIFTY50": "INDEX", "BANKNIFTY": "INDEX",
}

# Default watchlist (NIFTY 50 + active midcap names)
DEFAULT_WATCHLIST = [
    "RELIANCE", "TCS", "HDFCBANK", "INFY", "ICICIBANK",
    "KOTAKBANK", "HINDUNILVR", "AXISBANK", "BAJFINANCE", "BHARTIARTL",
    "WIPRO", "MARUTI", "ULTRACEMCO", "SUNPHARMA", "TATAMOTORS",
    "NTPC", "POWERGRID", "ONGC", "SBIN", "LT",
    "TECHM", "HCLTECH", "BAJAJ-AUTO", "M&M", "TITAN",
    "ADANIENT", "NESTLEIND", "ITC", "DRREDDY", "DIVISLAB",
    "TATASTEEL", "JSWSTEEL", "HINDALCO", "VEDL", "CIPLA",
    "EICHERMOT", "HEROMOTOCO", "TVSMOTOR", "BAJAJFINSV", "SHRIRAMFIN",
]


def get_sector(ticker: str) -> str:
    return SECTOR_MAP.get(ticker, "OTHER")


def get_peers(ticker: str, watchlist: list = None) -> list:
    """
    Returns all tickers in the same sector (excluding the target ticker).
    Used to build the ex-self sector composite for the Spy agent.
    """
    sector  = get_sector(ticker)
    universe = watchlist or DEFAULT_WATCHLIST
    if sector == "OTHER":
        return [t for t in universe if t != ticker]
    return [t for t in universe if get_sector(t) == sector and t != ticker]


def get_watchlist() -> list:
    """Returns the active trading watchlist."""
    return list(DEFAULT_WATCHLIST)


def expand_watchlist(extra_tickers: list) -> list:
    """Merge extra tickers into the watchlist (de-duped)."""
    combined = list(DEFAULT_WATCHLIST)
    for t in extra_tickers:
        if t not in combined:
            combined.append(t)
    return combined


def sector_breakdown(tickers: list) -> dict:
    """Returns {sector: [tickers]} mapping for a list of tickers."""
    result: dict[str, list] = {}
    for t in tickers:
        s = get_sector(t)
        result.setdefault(s, []).append(t)
    return result
