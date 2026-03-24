# -*- coding: utf-8 -*-
"""
analytics/trade_analyzer.py
=============================
Deep trade analysis using NSE / Yahoo Finance data.
For each completed trade: reconstructs what happened, checks if
a better entry/exit was possible, identifies the archetype regime.
Also provides multi-day rolling analytics for the BI dashboard.
"""

import logging
import math
from datetime import datetime, timedelta

_log = logging.getLogger("trade_analyzer")


class TradeAnalyzer:

    def __init__(self, db_path: str = None):
        from config import DB_LIVE_PATH
        self.db_path = db_path or DB_LIVE_PATH

    # ──────────────────────────────────────────────
    # SINGLE TRADE ANALYSIS
    # ──────────────────────────────────────────────
    def analyze_trade(self, trade: dict) -> dict:
        """
        Deep-dive one trade. Fetches intraday bar data and computes:
         - MFE (Max Favourable Excursion)
         - MAE (Max Adverse Excursion)
         - Optimal exit vs actual exit
         - Whether the signal archetype (Lion/Hyena) was correct
         - Suggested parameter adjustments
        """
        ticker     = trade.get("ticker", "")
        direction  = trade.get("direction", "BUY")
        entry_time = trade.get("entry_time", "")
        exit_time  = trade.get("exit_time", "")
        entry_px   = float(trade.get("entry_price") or 0)
        exit_px    = float(trade.get("exit_price") or 0)
        sl_price   = float(trade.get("sl_price") or 0)
        target     = float(trade.get("target_price") or 0)
        net_pnl    = float(trade.get("net_pnl") or 0)
        is_long    = direction in ("BUY", "LONG")

        # Fetch intraday bars from Yahoo Finance
        bars = self._fetch_intraday_bars(ticker, entry_time, exit_time)

        if not bars:
            return {
                "trade_id":   trade.get("trade_id"),
                "ticker":     ticker,
                "data_available": False,
                "reason":     "No intraday data fetched",
            }

        # MFE / MAE
        mfe = 0.0
        mae = 0.0
        optimal_exit_px  = exit_px
        optimal_exit_pnl = net_pnl

        for bar in bars:
            high  = float(bar.get("High", 0))
            low   = float(bar.get("Low", 0))
            close = float(bar.get("Close", 0))
            if is_long:
                excursion_fav = (high - entry_px) / entry_px * 100 if entry_px > 0 else 0
                excursion_adv = (entry_px - low) / entry_px * 100 if entry_px > 0 else 0
                if excursion_fav > mfe:
                    mfe = excursion_fav
                    optimal_exit_px  = high
                if excursion_adv > mae:
                    mae = excursion_adv
            else:
                excursion_fav = (entry_px - low) / entry_px * 100 if entry_px > 0 else 0
                excursion_adv = (high - entry_px) / entry_px * 100 if entry_px > 0 else 0
                if excursion_fav > mfe:
                    mfe = excursion_fav
                    optimal_exit_px = low
                if excursion_adv > mae:
                    mae = excursion_adv

        qty = trade.get("qty", 0) or 0
        optimal_gross = (optimal_exit_px - entry_px) * qty if is_long else \
                        (entry_px - optimal_exit_px) * qty
        left_on_table = round(optimal_gross - (exit_px - entry_px) * qty
                              if is_long else
                              optimal_gross - (entry_px - exit_px) * qty, 2)

        # Exit quality score (0-100)
        if mfe > 0:
            actual_gain = ((exit_px - entry_px) / entry_px * 100 if is_long
                           else (entry_px - exit_px) / entry_px * 100)
            exit_quality = min(100, max(0, int(actual_gain / mfe * 100)))
        else:
            exit_quality = 100 if net_pnl >= 0 else 0

        # Suggestions
        suggestions = self._generate_suggestions(
            trade, mfe, mae, exit_quality, bars
        )

        return {
            "trade_id":          trade.get("trade_id"),
            "ticker":            ticker,
            "direction":         direction,
            "entry_price":       entry_px,
            "exit_price":        exit_px,
            "sl_price":          sl_price,
            "target":            target,
            "net_pnl":           round(net_pnl, 2),
            "mfe_pct":           round(mfe, 3),
            "mae_pct":           round(mae, 3),
            "optimal_exit_px":   round(optimal_exit_px, 2),
            "left_on_table":     left_on_table,
            "exit_quality_score": exit_quality,
            "exit_reason":       trade.get("exit_reason"),
            "lifecycle_scenario": trade.get("lifecycle_scenario"),
            "suggestions":       suggestions,
            "data_available":    True,
            "bar_count":         len(bars),
        }

    def _generate_suggestions(self, trade: dict, mfe: float, mae: float,
                               exit_quality: int, bars: list) -> list:
        suggestions = []
        exit_reason = trade.get("exit_reason", "")

        if exit_reason == "SL_HIT" and mfe > mae:
            suggestions.append({
                "type":   "SL_TOO_TIGHT",
                "detail": f"SL hit but MFE={mfe:.2f}% > MAE={mae:.2f}% — consider wider SL (1.2-1.5×ATR)",
                "param":  "sl_atr_multiplier",
                "suggestion": "increase",
            })
        if "TIME_STOP" in exit_reason and mfe > 0.5:
            suggestions.append({
                "type":   "TIME_STOP_PREMATURE",
                "detail": f"Time-stopped with MFE={mfe:.2f}% available — trade had momentum",
                "param":  "time_stop_hard_min or stagnation_grace_mins",
                "suggestion": "extend",
            })
        if exit_quality < 40 and mfe > 1.0:
            suggestions.append({
                "type":   "POOR_EXIT_TIMING",
                "detail": f"Exit quality {exit_quality}% — captured only {exit_quality}% of max move",
                "param":  "target_lag_mult or velocity_expansion_k",
                "suggestion": "increase target_lag_mult for better capture",
            })
        if mae > 0.8 and exit_reason == "SL_HIT":
            suggestions.append({
                "type":   "ENTRY_TIMING",
                "detail": f"High MAE={mae:.2f}% before SL hit — possible late entry or directional issue",
                "param":  "limit_order_offset_pct or z_score_threshold",
                "suggestion": "tighten entry or raise Z threshold",
            })
        return suggestions

    # ──────────────────────────────────────────────
    # BATCH ANALYSIS
    # ──────────────────────────────────────────────
    def analyze_all_trades(self, date_str: str = None) -> list:
        """Analyze all trades for a given date."""
        trades = self._get_trades(date_str or datetime.now().strftime("%Y-%m-%d"))
        results = []
        for t in trades:
            try:
                results.append(self.analyze_trade(t))
            except Exception as e:
                _log.warning("[trade_analyzer] analyze_trade %s: %s", t.get("ticker"), e)
        return results

    # ──────────────────────────────────────────────
    # NSE / YAHOO DATA FETCH
    # ──────────────────────────────────────────────
    def _fetch_intraday_bars(self, ticker: str, entry_time_str: str,
                              exit_time_str: str) -> list:
        """Fetch 5-min bars for the trade window from yfinance."""
        from config import YAHOO_FETCH_ENABLED
        if not YAHOO_FETCH_ENABLED or not entry_time_str:
            return []
        try:
            import yfinance as yf
            from datetime import datetime as dt
            entry_dt = dt.fromisoformat(entry_time_str)
            date_str = entry_dt.strftime("%Y-%m-%d")

            yf_ticker = f"{ticker}.NS"
            hist      = yf.download(
                yf_ticker, period="1d", interval="5m",
                start=date_str, progress=False, auto_adjust=True
            )
            if hist.empty:
                return []

            # Slice to trade window
            bars = []
            exit_dt = dt.fromisoformat(exit_time_str) if exit_time_str else None
            for ts, row in hist.iterrows():
                bar_time = ts.to_pydatetime().replace(tzinfo=None)
                if bar_time < entry_dt:
                    continue
                if exit_dt and bar_time > exit_dt:
                    break
                bars.append({
                    "Time":  bar_time.isoformat(),
                    "Open":  float(row["Open"]),
                    "High":  float(row["High"]),
                    "Low":   float(row["Low"]),
                    "Close": float(row["Close"]),
                    "Volume": float(row["Volume"]),
                })
            return bars
        except Exception as e:
            _log.debug("[trade_analyzer] _fetch_intraday_bars %s: %s", ticker, e)
            return []

    # ──────────────────────────────────────────────
    # ROLLING PERFORMANCE METRICS
    # ──────────────────────────────────────────────
    def get_sharpe_ratio(self, days: int = 30) -> float:
        """Approximate annualised Sharpe ratio from daily P&L series."""
        try:
            conn   = self._conn()
            cutoff = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
            rows   = conn.execute("""
                SELECT date(entry_time) d, SUM(net_pnl) daily_pnl
                FROM trade_log WHERE date(entry_time) >= ?
                GROUP BY d ORDER BY d
            """, (cutoff,)).fetchall()
            conn.close()
            pnls = [r["daily_pnl"] or 0 for r in rows]
            if len(pnls) < 5:
                return 0.0
            mean_pnl = sum(pnls) / len(pnls)
            var_pnl  = sum((p - mean_pnl) ** 2 for p in pnls) / max(len(pnls) - 1, 1)
            std_pnl  = math.sqrt(var_pnl) if var_pnl > 0 else 1e-9
            return round(mean_pnl / std_pnl * math.sqrt(252), 2)
        except Exception:
            return 0.0

    def get_max_drawdown(self, days: int = 30) -> dict:
        """Peak-to-trough drawdown over the window."""
        try:
            conn   = self._conn()
            cutoff = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
            rows   = conn.execute("""
                SELECT date(entry_time) d, SUM(net_pnl) daily_pnl
                FROM trade_log WHERE date(entry_time) >= ?
                GROUP BY d ORDER BY d
            """, (cutoff,)).fetchall()
            conn.close()
            pnls   = [r["daily_pnl"] or 0 for r in rows]
            cumsum = []
            running = 0
            for p in pnls:
                running += p
                cumsum.append(running)
            if not cumsum:
                return {"max_drawdown": 0, "peak": 0, "trough": 0}
            peak   = max(cumsum)
            trough = min(cumsum[cumsum.index(peak):]) if peak > 0 else min(cumsum)
            dd     = peak - trough
            return {"max_drawdown": round(dd, 2), "peak": round(peak, 2), "trough": round(trough, 2)}
        except Exception:
            return {"max_drawdown": 0, "peak": 0, "trough": 0}

    def get_sector_performance(self, days: int = 30) -> list:
        """P&L breakdown by sector."""
        try:
            conn   = self._conn()
            cutoff = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
            rows   = conn.execute("""
                SELECT p.sector,
                       COUNT(*) trades,
                       SUM(CASE WHEN t.net_pnl > 0 THEN 1 ELSE 0 END) wins,
                       SUM(t.net_pnl) net_pnl
                FROM trade_log t
                LEFT JOIN signal_log p ON t.signal_id = p.signal_id
                WHERE date(t.entry_time) >= ?
                GROUP BY p.sector ORDER BY net_pnl DESC
            """, (cutoff,)).fetchall()
            conn.close()
            result = []
            for r in rows:
                d = dict(r)
                d["win_rate"] = round(d["wins"] / max(d["trades"], 1) * 100, 1)
                result.append(d)
            return result
        except Exception:
            return []

    def get_time_of_day_performance(self, days: int = 30) -> list:
        """P&L by 15-min time bucket."""
        try:
            conn   = self._conn()
            cutoff = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
            rows   = conn.execute("""
                SELECT strftime('%H:%M', entry_time) t,
                       COUNT(*) trades,
                       SUM(net_pnl) net_pnl,
                       SUM(CASE WHEN net_pnl > 0 THEN 1 ELSE 0 END) wins
                FROM trade_log WHERE date(entry_time) >= ?
                GROUP BY strftime('%H', entry_time), (strftime('%M', entry_time) / 15)
                ORDER BY t
            """, (cutoff,)).fetchall()
            conn.close()
            return [dict(r) for r in rows]
        except Exception:
            return []

    # ──────────────────────────────────────────────
    # HELPERS
    # ──────────────────────────────────────────────
    def _get_trades(self, date_str: str) -> list:
        try:
            conn = self._conn()
            rows = conn.execute(
                "SELECT * FROM trade_log WHERE date(entry_time)=? ORDER BY entry_time",
                (date_str,)
            ).fetchall()
            conn.close()
            return [dict(r) for r in rows]
        except Exception:
            return []

    def _conn(self):
        import sqlite3
        conn = sqlite3.connect(self.db_path, timeout=5)
        conn.row_factory = sqlite3.Row
        return conn
