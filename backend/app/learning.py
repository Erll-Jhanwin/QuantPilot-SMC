"""Deterministic, explainable trade learning over verified Paper round trips."""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timezone
import math

import pandas as pd

from .strategy import enrich

FEATURE_SCHEMA = "quantpilot-context-v1"


def build_context(df: pd.DataFrame | None, signal: dict | None = None) -> dict:
    signal = signal or {}
    features: dict = {}
    regime = "UNKNOWN"
    candle_time = None
    if df is not None and len(df) >= 3:
        enriched = enrich(df)
        row = enriched.iloc[-2]
        candle_time = int(row.time) if pd.notna(row.get("time")) else None
        close = float(row.close)
        atr_pct = float(row.atr / close * 100) if close and pd.notna(row.atr) else None
        ema50, ema200 = row.ema50, row.ema200
        ema_slope = (float(row.ema50 - enriched.iloc[-7].ema50) / close * 100) if len(df) >= 8 else 0.0
        atr_history = (enriched.atr / enriched.close.replace(0, float("nan")) * 100).iloc[-102:-2].dropna()
        volatility_floor = max(0.15, float(atr_history.median()) * 1.5) if not atr_history.empty else 0.15
        if atr_pct is not None and atr_pct >= volatility_floor:
            regime = "HIGH_VOLATILITY"
        elif ema50 > ema200 and ema_slope > 0.03:
            regime = "BULL_TREND"
        elif ema50 < ema200 and ema_slope < -0.03:
            regime = "BEAR_TREND"
        else:
            regime = "RANGE"
        features = {
            "close": close,
            "atr_pct": atr_pct,
            "ema50_distance_pct": (float(ema50) / close - 1) * 100,
            "ema200_distance_pct": (float(ema200) / close - 1) * 100,
            "ema50_slope_pct": ema_slope,
            "rsi14": float(row.rsi14) if pd.notna(row.rsi14) else None,
            "macd_hist_pct": float(row.macd_hist / close * 100) if pd.notna(row.macd_hist) else None,
            "volume_ratio20": float(row.volume / row.vol_sma20) if pd.notna(row.vol_sma20) and row.vol_sma20 else None,
            "swing_high_distance_pct": (float(row.swing_high) / close - 1) * 100 if pd.notna(row.swing_high) else None,
            "swing_low_distance_pct": (float(row.swing_low) / close - 1) * 100 if pd.notna(row.swing_low) else None,
        }
    return {
        "schema": FEATURE_SCHEMA,
        "candle_time": candle_time,
        "regime": regime,
        "features": features,
        "score": int(signal.get("score") or 0),
        "setup": str(signal.get("premium_discount") or "UNKNOWN"),
        "signal": str(signal.get("signal") or signal.get("candidate") or "UNKNOWN"),
        "market_bias": str(signal.get("market_bias") or "UNKNOWN"),
        "votes": signal.get("votes") if isinstance(signal.get("votes"), dict) else {},
        "entry_quality": signal.get("entry_quality") if isinstance(signal.get("entry_quality"), dict) else {},
        "supply_demand": signal.get("supply_demand") if isinstance(signal.get("supply_demand"), dict) else {},
        "market_context": signal.get("market_context") if isinstance(signal.get("market_context"), dict) else {},
        "reason": str(signal.get("reason") or "")[:300],
        "captured_at": datetime.now(timezone.utc).isoformat(),
    }


def analyze_closed_trade(trade: dict, entry: dict, exit_context: dict, history: list[dict]) -> dict:
    pnl = float(trade.get("net_pnl") or 0)
    outcome = "WIN" if pnl > 0 else "LOSS"
    regime = str(entry.get("regime") or "UNKNOWN")
    score = int(entry.get("score") or 0)
    setup = str(entry.get("setup") or "UNKNOWN")
    environment = str(trade.get("environment") or "PAPER")
    key = f"{environment}|{trade.get('side', 'UNKNOWN')}|{regime}|{setup}|{score}"
    peers = [r for r in history if r.get("pattern_key") == key]
    if outcome == "WIN":
        finding = "Profitable outcome recorded; retained as evidence for this entry pattern."
        lesson = "Preserve the entry context and continue gathering repeated examples before changing strategy parameters."
    else:
        finding = "Loss recorded; one outcome does not establish a strategy failure."
        lesson = "Compare repeated losses in this market regime before changing entry rules."
    if len(peers) >= 7:
        peer_wins = sum(1 for p in peers if p.get("outcome") == "WIN")
        same_environment = [p for p in history if p.get("environment", "PAPER") == environment]
        baseline = sum(1 for p in same_environment if p.get("outcome") == "WIN") / max(1, len(same_environment))
        subgroup = peer_wins / len(peers)
        if subgroup > baseline and outcome == "WIN":
            finding = f"Profitable pattern observed in {len(peers) + 1} completed examples; validation is observational."
            lesson = "Keep the setup under observation; require out-of-sample and Paper shadow evidence before activation."
        elif subgroup < baseline and outcome == "LOSS":
            finding = f"Potential recurring weakness observed in {len(peers) + 1} examples; not yet a validated strategy defect."
            lesson = "Review repeated entries in this regime; do not increase risk or alter protective levels."
    reason = str(trade.get("reason") or "UNKNOWN")
    if reason == "STOP_LOSS" and outcome == "LOSS":
        lesson += " Protective stop executed as configured."
    return {
        "outcome": outcome,
        "finding": finding,
        "lesson": lesson,
        "evidence_count": len(peers) + 1,
        "pattern_key": key,
        "exit_reason": reason,
        "entry_score": score,
        "entry_regime": regime,
        "pnl_pct_of_risk": pnl / float(trade.get("risk_amount") or 1) * 100,
        "exit_regime": str(exit_context.get("regime") or "UNKNOWN"),
    }


def _group_summary(rows: list[dict]) -> list[dict]:
    groups: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        groups[str(row.get("pattern_key") or "UNKNOWN")].append(row)
    overall_win_rate = sum(r.get("outcome") == "WIN" for r in rows) / len(rows) if rows else 0
    result = []
    for key, group in groups.items():
        if len(group) < 5:
            continue
        wins = sum(r.get("outcome") == "WIN" for r in group)
        win_rate = wins / len(group)
        expectancy = sum(float(r.get("net_pnl") or 0) for r in group) / len(group)
        low = key.split("|")
        if win_rate > overall_win_rate and expectancy > 0:
            kind = "profitable_pattern"
            title = "Profitable pattern observed"
        elif win_rate < overall_win_rate and expectancy < 0:
            kind = "recurring_weakness"
            title = "Recurring loss pattern observed"
        else:
            continue
        # Wilson interval communicates sample uncertainty; it never authorizes activation.
        z = 1.96
        den = 1 + z*z/len(group)
        center = (win_rate + z*z/(2*len(group))) / den
        margin = z * math.sqrt(win_rate*(1-win_rate)/len(group) + z*z/(4*len(group)**2)) / den
        result.append({"key": key, "kind": kind, "title": title, "environment": low[0] if low else "UNKNOWN",
                       "side": low[1] if len(low) > 1 else "UNKNOWN", "regime": low[2] if len(low) > 2 else "UNKNOWN", "sample_count": len(group),
                       "wins": wins, "losses": len(group)-wins, "win_rate": win_rate*100,
                       "expectancy": expectancy, "win_rate_95_ci": [max(0, center-margin)*100, min(1, center+margin)*100],
                       "confidence": "exploratory", "activation_eligible": False})
    return sorted(result, key=lambda p: (p["sample_count"], abs(p["expectancy"])), reverse=True)[:30]


def summarize(records: list[dict], optimization_history: list[dict] | None = None) -> dict:
    rows = list(reversed(records))
    paper_rows = [r for r in rows if r.get("environment") == "PAPER"]
    environment_counts = {name: sum(r.get("environment") == name for r in rows) for name in ("PAPER", "DEMO", "LIVE")}
    wins = sum(1 for r in rows if r.get("outcome") == "WIN")
    losses = len(rows) - wins
    pnl = [float(r.get("net_pnl") or 0) for r in rows]
    cumulative = 0.0
    trend = []
    for row in paper_rows:
        cumulative += float(row.get("net_pnl") or 0)
        trend.append({"created_at": row.get("created_at"), "net_pnl": row.get("net_pnl"), "cumulative_pnl": cumulative,
                      "win": row.get("outcome") == "WIN"})
    regimes: dict[tuple[str, str], list[dict]] = defaultdict(list)
    for row in rows:
        regimes[(str(row.get("environment") or "UNKNOWN"), str(row.get("regime") or "UNKNOWN"))].append(row)
    return {
        "total_analyzed": len(rows), "wins": wins, "losses": losses,
        "win_rate": wins / len(rows) * 100 if rows else 0,
        "net_pnl": sum(pnl), "expectancy": sum(pnl) / len(pnl) if pnl else 0,
        "environment_counts": environment_counts,
        "paper_performance": {"trades": len(paper_rows),
            "wins": sum(r.get("outcome") == "WIN" for r in paper_rows),
            "losses": sum(r.get("outcome") == "LOSS" for r in paper_rows),
            "win_rate": sum(r.get("outcome") == "WIN" for r in paper_rows) / len(paper_rows) * 100 if paper_rows else 0,
            "net_pnl": sum(float(r.get("net_pnl") or 0) for r in paper_rows),
            "expectancy": sum(float(r.get("net_pnl") or 0) for r in paper_rows) / len(paper_rows) if paper_rows else 0},
        "patterns": _group_summary(rows),
        "regime_performance": [{"environment": key[0], "regime": key[1], "trades": len(group),
             "wins": sum(r.get("outcome") == "WIN" for r in group),
             "losses": sum(r.get("outcome") == "LOSS" for r in group),
             "win_rate": sum(r.get("outcome") == "WIN" for r in group) / len(group) * 100,
             "expectancy": sum(float(r.get("net_pnl") or 0) for r in group) / len(group)} for key, group in sorted(regimes.items())],
        "trend": trend[-200:], "optimization_history": optimization_history or [],
        "strategy_status": {"baseline": "Current SMC strategy", "optimized": "No validated optimization active",
                            "live_authorized": False},
        "learning_progress": min(100, len(rows)),
    }
