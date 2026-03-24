# -*- coding: utf-8 -*-
"""
analytics/performance_reviewer.py
===================================
Automated Performance Reviewer — runs EOD and on-demand.
Produces a structured dossier covering:
  1. Day Summary — P&L, win rate, trade count per instance
  2. INDmoney Reconciliation — Kuber trades vs broker trade book
  3. Lifecycle Scenario Breakdown — which Scenario A/B/C/D governed exits
  4. Signal Quality Analysis — which gates fired, conviction distribution
  5. Slippage & Execution Analysis — limit vs actual fill, latency
  6. Missed Opportunity Report — fired signals that didn't convert
  7. Alternative Strategy Suggestions — cross-validated with NSE/Yahoo data
"""

import logging
from datetime import datetime, timedelta

_log = logging.getLogger("performance_reviewer")


class PerformanceReviewer:

    def __init__(self, db_path: str = None):
        from config import DB_LIVE_PATH
        self.db_path = db_path or DB_LIVE_PATH

    # ──────────────────────────────────────────────────────
    # MAIN ENTRY POINT
    # ──────────────────────────────────────────────────────
    def generate_daily_dossier(self, date_str: str = None) -> dict:
        """
        Generate the full daily dossier for a given date (default: today).
        Returns a rich dict ready for the analytics dashboard.
        """
        if not date_str:
            date_str = datetime.now().strftime("%Y-%m-%d")

        _log.info("[reviewer] Generating dossier for %s", date_str)

        dossier = {
            "date":           date_str,
            "generated_at":   datetime.now().isoformat(),
            "day_summary":    self._day_summary(date_str),
            "instance_breakdown": self._instance_breakdown(date_str),
            "lifecycle_breakdown": self._lifecycle_breakdown(date_str),
            "signal_analysis":    self._signal_analysis(date_str),
            "execution_quality":  self._execution_quality(date_str),
            "indmoney_reconciliation": self._indmoney_reconcile(date_str),
            "missed_opportunities":    self._missed_opportunities(date_str),
            "broker_incidents":       self._broker_incidents(date_str),
            "elephant_events":        self._elephant_events(date_str),
        }

        # Persist to DB
        from database.vault import upsert_daily_dossier
        import json
        upsert_daily_dossier({
            "date":               date_str,
            "live_pnl":           dossier["day_summary"].get("net_pnl", 0),
            "live_trade_count":   dossier["day_summary"].get("trade_count", 0),
            "instance_breakdown": json.dumps(dossier["instance_breakdown"]),
            "lifecycle_breakdown": json.dumps(dossier["lifecycle_breakdown"]),
            "elephant_events":    len(dossier["elephant_events"]),
            "notes":              dossier["day_summary"].get("notes", ""),
        })

        return dossier

    # ──────────────────────────────────────────────────────
    # 1. DAY SUMMARY
    # ──────────────────────────────────────────────────────
    def _day_summary(self, date_str: str) -> dict:
        trades = self._get_trades(date_str)
        if not trades:
            return {"trade_count": 0, "net_pnl": 0, "gross_pnl": 0,
                    "win_rate": 0, "wins": 0, "losses": 0, "notes": "No trades today"}

        wins      = [t for t in trades if (t.get("net_pnl") or 0) > 0]
        losses    = [t for t in trades if (t.get("net_pnl") or 0) <= 0]
        gross_pnl = sum(t.get("gross_pnl") or 0 for t in trades)
        net_pnl   = sum(t.get("net_pnl") or 0 for t in trades)
        total_cost= sum(t.get("cost_total") or 0 for t in trades)
        best_trade= max(trades, key=lambda t: t.get("net_pnl") or 0, default={})
        worst_trade=min(trades, key=lambda t: t.get("net_pnl") or 0, default={})

        avg_hold  = (sum(t.get("hold_minutes") or 0 for t in trades) / len(trades)
                     if trades else 0)

        # Exit reason breakdown
        exit_reasons = {}
        for t in trades:
            r = t.get("exit_reason", "UNKNOWN")
            exit_reasons[r] = exit_reasons.get(r, 0) + 1

        return {
            "trade_count":   len(trades),
            "wins":          len(wins),
            "losses":        len(losses),
            "win_rate":      round(len(wins) / len(trades) * 100, 1) if trades else 0,
            "gross_pnl":     round(gross_pnl, 2),
            "total_cost":    round(total_cost, 2),
            "net_pnl":       round(net_pnl, 2),
            "avg_hold_mins": round(avg_hold, 1),
            "best_trade":    {"ticker": best_trade.get("ticker"), "pnl": round(best_trade.get("net_pnl") or 0, 2)},
            "worst_trade":   {"ticker": worst_trade.get("ticker"), "pnl": round(worst_trade.get("net_pnl") or 0, 2)},
            "exit_reasons":  exit_reasons,
            "notes":         self._auto_notes(trades, net_pnl),
        }

    def _auto_notes(self, trades: list, net_pnl: float) -> str:
        notes = []
        sl_hits = sum(1 for t in trades if t.get("exit_reason") == "SL_HIT")
        if sl_hits > len(trades) * 0.5:
            notes.append(f"High SL hit rate ({sl_hits}/{len(trades)}) — review Z threshold or ATR mult")
        if net_pnl < 0:
            notes.append("Net negative day — check regime filter and sector lag thresholds")
        time_stops = sum(1 for t in trades if "TIME_STOP" in str(t.get("exit_reason", "")))
        if time_stops > 2:
            notes.append(f"{time_stops} time-stopped trades — positions not resolving; consider reducing stagnation_grace_mins")
        return " | ".join(notes) if notes else "Session within normal parameters"

    # ──────────────────────────────────────────────────────
    # 2. INSTANCE BREAKDOWN
    # ──────────────────────────────────────────────────────
    def _instance_breakdown(self, date_str: str) -> list:
        trades = self._get_trades(date_str)
        by_instance = {}
        for t in trades:
            iid = t.get("instance_id") or "DEFAULT"
            if iid not in by_instance:
                by_instance[iid] = {"instance_id": iid, "trades": [], "net_pnl": 0}
            by_instance[iid]["trades"].append(t)
            by_instance[iid]["net_pnl"] += t.get("net_pnl") or 0

        result = []
        for iid, data in by_instance.items():
            trades_i = data["trades"]
            wins     = sum(1 for t in trades_i if (t.get("net_pnl") or 0) > 0)
            result.append({
                "instance_id": iid,
                "trade_count": len(trades_i),
                "wins":        wins,
                "win_rate":    round(wins / len(trades_i) * 100, 1) if trades_i else 0,
                "net_pnl":     round(data["net_pnl"], 2),
            })
        return sorted(result, key=lambda x: x["net_pnl"], reverse=True)

    # ──────────────────────────────────────────────────────
    # 3. LIFECYCLE SCENARIO BREAKDOWN
    # ──────────────────────────────────────────────────────
    def _lifecycle_breakdown(self, date_str: str) -> dict:
        trades    = self._get_trades(date_str)
        scenarios = {"A": [], "B": [], "C": [], "D": [], "OTHER": []}
        for t in trades:
            sc = t.get("lifecycle_scenario") or "OTHER"
            key = sc if sc in scenarios else "OTHER"
            scenarios[key].append(t.get("net_pnl") or 0)

        result = {}
        labels = {
            "A": "Stagnation Decay",
            "B": "Runaway Trend",
            "C": "Iceberg Trap",
            "D": "Elephant Freeze",
            "OTHER": "Standard / No Scenario",
        }
        for sc, pnls in scenarios.items():
            result[sc] = {
                "label":       labels.get(sc, sc),
                "count":       len(pnls),
                "total_pnl":   round(sum(pnls), 2),
                "avg_pnl":     round(sum(pnls) / len(pnls), 2) if pnls else 0,
            }
        return result

    # ──────────────────────────────────────────────────────
    # 4. SIGNAL QUALITY ANALYSIS
    # ──────────────────────────────────────────────────────
    def _signal_analysis(self, date_str: str) -> dict:
        try:
            conn = self._conn()
            rows = conn.execute("""
                SELECT disposition, conviction_level, vol_z_score,
                       sector_lag_pct, archetype_signal, obi_at_signal,
                       gate_trace, news_filter_fired, time_bucket
                FROM signal_log WHERE date(timestamp)=?
            """, (date_str,)).fetchall()
            conn.close()
        except Exception:
            return {}

        total    = len(rows)
        fired    = [r for r in rows if r["disposition"] in ("LONG", "SHORT", "BUY", "SELL")]
        rejected = [r for r in rows if r["disposition"] == "PASS"]

        conviction_dist = {}
        for r in fired:
            cv = r["conviction_level"] or "UNKNOWN"
            conviction_dist[cv] = conviction_dist.get(cv, 0) + 1

        time_dist = {}
        for r in rows:
            tb = r["time_bucket"] or "UNKNOWN"
            time_dist[tb] = time_dist.get(tb, 0) + 1

        avg_z = (sum(r["vol_z_score"] or 0 for r in fired) / len(fired)
                 if fired else 0)

        news_blocks = sum(1 for r in rows if r["news_filter_fired"])

        return {
            "total_evaluated":  total,
            "signals_fired":    len(fired),
            "signals_rejected": len(rejected),
            "conversion_rate":  round(len(fired) / total * 100, 1) if total else 0,
            "conviction_distribution": conviction_dist,
            "time_bucket_distribution": time_dist,
            "avg_z_score_on_fired": round(avg_z, 2),
            "news_filter_blocks": news_blocks,
        }

    # ──────────────────────────────────────────────────────
    # 5. EXECUTION QUALITY
    # ──────────────────────────────────────────────────────
    def _execution_quality(self, date_str: str) -> dict:
        try:
            conn = self._conn()
            rows = conn.execute("""
                SELECT latency_ms, response_status, incident_type, endpoint
                FROM broker_interactions WHERE date(timestamp)=?
            """, (date_str,)).fetchall()
            conn.close()
        except Exception:
            return {}

        if not rows:
            return {"api_calls": 0}

        latencies = [r["latency_ms"] or 0 for r in rows if r["latency_ms"]]
        errors    = [r for r in rows if r["response_status"] and r["response_status"] >= 400]
        incidents = [r for r in rows if r["incident_type"]]

        avg_lat  = sum(latencies) / len(latencies) if latencies else 0
        p95_lat  = sorted(latencies)[int(len(latencies) * 0.95)] if latencies else 0

        return {
            "api_calls":          len(rows),
            "error_count":        len(errors),
            "incident_count":     len(incidents),
            "avg_latency_ms":     round(avg_lat, 1),
            "p95_latency_ms":     round(p95_lat, 1),
            "incidents":          [{"type": r["incident_type"], "endpoint": r["endpoint"]}
                                   for r in incidents],
        }

    # ──────────────────────────────────────────────────────
    # 6. INDMONEY RECONCILIATION
    # ──────────────────────────────────────────────────────
    def _indmoney_reconcile(self, date_str: str) -> dict:
        """
        Compare Kuber trade_log vs INDmoney trade book.
        Highlights: missing trades, price mismatches, qty mismatches.
        """
        kuber_trades  = self._get_trades(date_str)
        broker_trades = self._fetch_broker_tradebook()

        discrepancies = []
        kuber_order_ids = {t.get("order_id"): t for t in kuber_trades if t.get("order_id")}

        for bt in broker_trades:
            oid  = bt.get("order_id") or bt.get("orderId", "")
            side = bt.get("transaction_type", bt.get("txn_type", ""))
            qty  = int(bt.get("quantity", bt.get("qty", 0)) or 0)
            price= float(bt.get("average_price", bt.get("avg_price", 0)) or 0)
            sym  = bt.get("trading_symbol", bt.get("symbol", ""))

            kt = kuber_order_ids.get(oid)
            if not kt:
                discrepancies.append({
                    "type":    "MISSING_IN_KUBER",
                    "ticker":  sym,
                    "order_id": oid,
                    "detail":  f"Broker has {side} {qty}@{price} but Kuber has no record",
                })
            else:
                k_qty   = kt.get("qty", 0)
                k_entry = kt.get("entry_price", 0)
                if abs(qty - k_qty) > 1:
                    discrepancies.append({
                        "type":    "QTY_MISMATCH",
                        "ticker":  sym,
                        "order_id": oid,
                        "detail":  f"Kuber qty={k_qty} broker qty={qty}",
                    })
                if k_entry > 0 and price > 0 and abs(k_entry - price) / price > 0.001:
                    discrepancies.append({
                        "type":    "PRICE_MISMATCH",
                        "ticker":  sym,
                        "order_id": oid,
                        "detail":  f"Kuber entry=₹{k_entry:.2f} broker avg=₹{price:.2f}",
                    })

        # Check for Kuber trades missing from broker
        broker_order_ids = {
            bt.get("order_id") or bt.get("orderId", "") for bt in broker_trades
        }
        for kt in kuber_trades:
            oid = kt.get("order_id", "")
            if oid and oid not in broker_order_ids:
                discrepancies.append({
                    "type":    "MISSING_IN_BROKER",
                    "ticker":  kt.get("ticker"),
                    "order_id": oid,
                    "detail":  f"Kuber recorded {kt.get('direction')} {kt.get('qty')} but not in broker book",
                })

        return {
            "kuber_trade_count":  len(kuber_trades),
            "broker_trade_count": len(broker_trades),
            "discrepancy_count":  len(discrepancies),
            "discrepancies":      discrepancies,
            "status":             "CLEAN" if not discrepancies else "REVIEW_REQUIRED",
        }

    def _fetch_broker_tradebook(self) -> list:
        try:
            from execution.market_data import get_trade_book
            return get_trade_book()
        except Exception:
            return []

    # ──────────────────────────────────────────────────────
    # 7. MISSED OPPORTUNITIES
    # ──────────────────────────────────────────────────────
    def _missed_opportunities(self, date_str: str) -> list:
        """
        Signals that fired (disposition=LONG/SHORT) but were rejected by
        risk/bouncer or had zero fill. Cross-validates against Yahoo Finance
        to estimate what the outcome would have been.
        """
        try:
            conn = self._conn()
            rows = conn.execute("""
                SELECT ticker, direction, timestamp, limit_price, sl_price,
                       vol_z_score, conviction_level, risk_reason, gate_trace
                FROM signal_log
                WHERE date(timestamp)=? AND risk_reason IS NOT NULL AND risk_reason != ''
                  AND disposition IN ('LONG', 'SHORT', 'BUY', 'SELL')
                ORDER BY timestamp
            """, (date_str,)).fetchall()
            conn.close()
        except Exception:
            return []

        missed = []
        for r in rows:
            outcome = self._estimate_outcome_yahoo(
                r["ticker"], r["timestamp"], r["direction"],
                r["limit_price"], r["sl_price"]
            )
            missed.append({
                "ticker":       r["ticker"],
                "direction":    r["direction"],
                "time":         r["timestamp"],
                "limit_price":  r["limit_price"],
                "reject_reason": r["risk_reason"],
                "z_score":      r["vol_z_score"],
                "conviction":   r["conviction_level"],
                "estimated_outcome": outcome,
            })
        return missed

    def _estimate_outcome_yahoo(self, ticker: str, signal_time: str,
                                  direction: str, entry_price: float,
                                  sl_price: float) -> dict:
        """
        Use yfinance to get intraday data and estimate if the trade would have worked.
        """
        from config import YAHOO_FETCH_ENABLED
        if not YAHOO_FETCH_ENABLED or not entry_price:
            return {"available": False}
        try:
            import yfinance as yf
            from datetime import datetime as dt
            sig_dt    = dt.fromisoformat(signal_time)
            yf_ticker = f"{ticker}.NS"
            hist      = yf.download(yf_ticker, period="1d", interval="5m",
                                    start=sig_dt.strftime("%Y-%m-%d"),
                                    progress=False, auto_adjust=True)
            if hist.empty:
                return {"available": False}

            # Find bars after signal time
            is_long   = direction in ("LONG", "BUY")
            max_gain  = 0.0
            hit_sl    = False
            for ts, row in hist.iterrows():
                bar_time = ts.to_pydatetime().replace(tzinfo=None)
                if bar_time <= sig_dt:
                    continue
                high  = float(row["High"])
                low   = float(row["Low"])
                close = float(row["Close"])

                if is_long:
                    if sl_price and low <= sl_price:
                        hit_sl = True
                        break
                    gain = (high - entry_price) / entry_price * 100
                else:
                    if sl_price and high >= sl_price:
                        hit_sl = True
                        break
                    gain = (entry_price - low) / entry_price * 100
                max_gain = max(max_gain, gain)

            return {
                "available":     True,
                "would_have_hit_sl": hit_sl,
                "max_gain_pct":  round(max_gain, 2),
                "verdict":       "WOULD_HAVE_WORKED" if (max_gain > 0.3 and not hit_sl)
                                 else ("SL_HIT" if hit_sl else "UNCLEAR"),
            }
        except Exception as e:
            return {"available": False, "error": str(e)}

    # ──────────────────────────────────────────────────────
    # 8. BROKER INCIDENTS
    # ──────────────────────────────────────────────────────
    def _broker_incidents(self, date_str: str) -> list:
        try:
            conn = self._conn()
            rows = conn.execute("""
                SELECT incident_type, ticker, timestamp, response_status, response_body
                FROM broker_interactions
                WHERE date(timestamp)=? AND incident_type IS NOT NULL
                ORDER BY timestamp DESC
            """, (date_str,)).fetchall()
            conn.close()
            return [dict(r) for r in rows]
        except Exception:
            return []

    # ──────────────────────────────────────────────────────
    # 9. ELEPHANT EVENTS
    # ──────────────────────────────────────────────────────
    def _elephant_events(self, date_str: str) -> list:
        try:
            conn = self._conn()
            rows = conn.execute("""
                SELECT obi_id, timestamp, ticker, obi_value, archetype_signal
                FROM obi_log
                WHERE date(timestamp)=? AND archetype_signal LIKE '%ELEPHANT%'
                ORDER BY timestamp DESC
            """, (date_str,)).fetchall()
            conn.close()
            return [dict(r) for r in rows]
        except Exception:
            return []

    # ──────────────────────────────────────────────────────
    # MULTI-DAY TREND REPORT
    # ──────────────────────────────────────────────────────
    def get_rolling_stats(self, days: int = 30) -> dict:
        """
        Rolling N-day performance summary across all instances.
        Used by the analytics dashboard for trend charts.
        """
        try:
            conn  = self._conn()
            cutoff = (datetime.now() - timedelta(days=days)).strftime("%Y-%m-%d")
            rows  = conn.execute("""
                SELECT date(entry_time) d,
                       COUNT(*) trades,
                       SUM(CASE WHEN net_pnl > 0 THEN 1 ELSE 0 END) wins,
                       SUM(net_pnl) net_pnl,
                       SUM(cost_total) cost_total,
                       AVG(hold_minutes) avg_hold
                FROM trade_log WHERE date(entry_time) >= ?
                GROUP BY d ORDER BY d
            """, (cutoff,)).fetchall()
            conn.close()
            return {
                "days":    days,
                "series":  [dict(r) for r in rows],
                "totals": {
                    "trade_count": sum(r["trades"] for r in rows),
                    "net_pnl":     round(sum(r["net_pnl"] or 0 for r in rows), 2),
                    "win_rate":    round(
                        sum(r["wins"] for r in rows) /
                        max(sum(r["trades"] for r in rows), 1) * 100, 1
                    ),
                },
            }
        except Exception as e:
            _log.error("[reviewer] get_rolling_stats: %s", e)
            return {"days": days, "series": [], "totals": {}}

    def get_strategy_comparison(self) -> list:
        """Compare P&L across strategy versions."""
        try:
            conn = self._conn()
            rows = conn.execute("""
                SELECT strategy_version_id, instance_id,
                       COUNT(*) trades,
                       SUM(CASE WHEN net_pnl > 0 THEN 1 ELSE 0 END) wins,
                       SUM(net_pnl) net_pnl,
                       AVG(hold_minutes) avg_hold
                FROM trade_log
                WHERE strategy_version_id IS NOT NULL
                GROUP BY strategy_version_id, instance_id
                ORDER BY net_pnl DESC
            """).fetchall()
            conn.close()
            result = []
            for r in rows:
                d = dict(r)
                d["win_rate"] = round(d["wins"] / max(d["trades"], 1) * 100, 1)
                result.append(d)
            return result
        except Exception as e:
            _log.error("[reviewer] get_strategy_comparison: %s", e)
            return []

    # ──────────────────────────────────────────────────────
    # HELPERS
    # ──────────────────────────────────────────────────────
    def _get_trades(self, date_str: str) -> list:
        try:
            conn = self._conn()
            rows = conn.execute("""
                SELECT * FROM trade_log WHERE date(entry_time)=?
                ORDER BY entry_time
            """, (date_str,)).fetchall()
            conn.close()
            return [dict(r) for r in rows]
        except Exception as e:
            _log.error("[reviewer] _get_trades: %s", e)
            return []

    def _conn(self):
        import sqlite3
        conn = sqlite3.connect(self.db_path, timeout=5)
        conn.row_factory = sqlite3.Row
        return conn
