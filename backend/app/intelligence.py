"""Timestamp-aware news and token fundamentals advisory feeds."""
from __future__ import annotations

import asyncio
import email.utils
import logging
import re
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

import httpx
from .config import settings

logger = logging.getLogger(__name__)
NEWS_URL = "https://www.coindesk.com/arc/outboundfeeds/rss/"
COINGECKO_URL = "https://api.coingecko.com/api/v3"
POSITIVE = {"adoption", "approve", "approved", "bullish", "partnership", "launch", "record", "growth", "upgrade", "surge", "wins"}
NEGATIVE = {"ban", "bearish", "exploit", "hack", "lawsuit", "probe", "reject", "crash", "drop", "fraud", "breach", "outage"}
IDS = {"BTC": "bitcoin", "ETH": "ethereum", "SOL": "solana", "XRP": "ripple", "BNB": "binancecoin", "DOGE": "dogecoin", "ADA": "cardano", "AVAX": "avalanche-2", "LINK": "chainlink", "DOT": "polkadot", "LTC": "litecoin", "BCH": "bitcoin-cash", "TRX": "tron", "SUI": "sui", "APT": "aptos", "NEAR": "near", "ARB": "arbitrum", "OP": "optimism", "ATOM": "cosmos", "FIL": "filecoin"}
_cache: dict[str, tuple[float, dict]] = {}
_TTL = 300
_MAX_AGE = 1800


def _parse_timestamp(value: str) -> float:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def _sentiment(text: str) -> tuple[str, float]:
    words = set(re.findall(r"[a-z]+", text.lower().replace("-", " ")))
    score = len(words & POSITIVE) - len(words & NEGATIVE)
    label = "positive" if score > 0 else "negative" if score < 0 else "neutral"
    return label, max(-1.0, min(1.0, score / 3.0))


def _symbol_match(title: str, symbol: str) -> bool:
    base = symbol.split("-", 1)[0].lower()
    title = title.lower()
    return bool(re.search(rf"(?<![a-z0-9]){re.escape(base)}(?![a-z0-9])", title) or
                (IDS.get(base.upper()) and re.search(rf"(?<![a-z0-9]){re.escape(IDS[base.upper()])}(?![a-z0-9])", title)))


async def fetch_intelligence(symbol: str) -> dict:
    """Fetch cached public data. Any partial failure is explicitly unavailable."""
    now = time.time()
    cached = _cache.get(symbol)
    if cached and now - cached[0] <= _TTL:
        return dict(cached[1])
    result = {"symbol": symbol, "observed_at": int(now * 1000), "news": {"available": False, "sentiment": "unavailable", "score": None, "items": []}, "fundamentals": {"available": False, "fresh": False, "reason": "api_key_not_configured"}}
    base = symbol.split("-", 1)[0].upper()
    try:
        headers = {"User-Agent": "QuantPilot/2.2"}
        api_key = settings.coingecko_api_key.get_secret_value().strip()
        if api_key: headers["x-cg-demo-api-key"] = api_key
        async with httpx.AsyncClient(timeout=8, headers=headers) as client:
            news_task = client.get(NEWS_URL)
            coin_id = IDS.get(base)
            fundamentals_task = client.get(f"{COINGECKO_URL}/coins/{coin_id}", params={"localization": "false", "tickers": "false", "market_data": "true", "community_data": "false", "developer_data": "false"}) if coin_id and api_key else None
            tasks = [news_task] + ([fundamentals_task] if fundamentals_task else [])
            responses = await asyncio.gather(*tasks, return_exceptions=True)
        news_response = responses[0]
        if not isinstance(news_response, Exception):
            try:
                news_response.raise_for_status()
                root = ET.fromstring(news_response.content)
                items = []
                for item in root.findall(".//item"):
                    title = (item.findtext("title") or "").strip()
                    if not title or not _symbol_match(title, symbol): continue
                    published = email.utils.parsedate_to_datetime(item.findtext("pubDate") or "")
                    if published.tzinfo is None: published = published.replace(tzinfo=timezone.utc)
                    published_ms = int(published.timestamp() * 1000)
                    if published_ms > int(now * 1000) or now - published.timestamp() > _MAX_AGE: continue
                    label, score = _sentiment(title)
                    items.append({"title": title[:300], "published_at": published_ms, "sentiment": label, "score": score})
                score = sum(x["score"] for x in items) / len(items) if items else 0.0
                result["news"] = {"available": True, "sentiment": "positive" if score > 0 else "negative" if score < 0 else "neutral", "score": round(score, 3), "items": items, "source": "CoinDesk RSS", "fresh": True}
            except (httpx.HTTPError, ET.ParseError, ValueError, TypeError) as exc:
                result["news"]["reason"] = type(exc).__name__
        if len(responses) > 1 and not isinstance(responses[1], Exception):
            try:
                responses[1].raise_for_status()
                data = responses[1].json()
                md = data.get("market_data") or {}
                updated = data.get("last_updated") or md.get("last_updated")
                observed = _parse_timestamp(updated) if updated else 0
                fresh = 0 < now - observed <= 3600
                status_updates = []
                for update in (data.get("status_updates") or [])[:20]:
                    created = update.get("created_at")
                    if not created: continue
                    created_ms = int(_parse_timestamp(created) * 1000)
                    label, score = _sentiment(update.get("description") or "")
                    status_updates.append({"published_at": created_ms, "category": update.get("category"), "score": score, "sentiment": label})
                result["fundamentals"] = {"available": fresh, "fresh": fresh, "source": "CoinGecko", "observed_at": int(observed * 1000) if observed else None, "market_cap_rank": data.get("market_cap_rank"), "categories": data.get("categories") or [], "project_has_homepage": bool((data.get("links") or {}).get("homepage", [None])[0]), "repository_count": sum(bool(items) for items in ((data.get("links") or {}).get("repos_url") or {}).values()), "status_updates": status_updates, "market_cap_usd": (md.get("market_cap") or {}).get("usd"), "volume_24h_usd": (md.get("total_volume") or {}).get("usd"), "volume_to_market_cap": ((md.get("total_volume") or {}).get("usd", 0) / (md.get("market_cap") or {}).get("usd", 1)) if (md.get("market_cap") or {}).get("usd") else None, "price_change_24h_pct": md.get("price_change_percentage_24h"), "price_change_7d_pct": md.get("price_change_percentage_7d"), "circulating_supply": md.get("circulating_supply"), "total_supply": md.get("total_supply"), "max_supply": md.get("max_supply"), "ath_change_pct": md.get("ath_change_percentage", {}).get("usd")}
            except (httpx.HTTPError, ValueError, TypeError, KeyError, IndexError) as exc:
                result["fundamentals"]["reason"] = type(exc).__name__
        _cache[symbol] = (now, result)
        return dict(result)
    except (httpx.HTTPError, ET.ParseError, ValueError, TypeError, KeyError) as exc:
        logger.warning("News/fundamental feed unavailable symbol=%s error=%s", symbol, type(exc).__name__)
        result["error"] = type(exc).__name__
        return result


def apply_filters(signal: dict, intelligence: dict, news_enabled: bool, fundamentals_enabled: bool) -> dict:
    """Conservative veto-only integration; never upgrades a signal."""
    out = dict(signal)
    details = {"news_enabled": bool(news_enabled), "fundamentals_enabled": bool(fundamentals_enabled), "news": intelligence.get("news", {}), "fundamentals": intelligence.get("fundamentals", {}), "applied": []}
    side = out.get("signal")
    news = details["news"]
    fundamentals = details["fundamentals"]
    if side in ("LONG", "SHORT") and news_enabled and news.get("available") and news.get("fresh"):
        score = news.get("score")
        if isinstance(score, (int, float)) and ((side == "LONG" and score <= -0.5) or (side == "SHORT" and score >= 0.5)):
            out.update(signal="HOLD", reason=f"News sentiment veto: {news.get('sentiment')} ({score})")
            details["applied"].append("news_veto")
    if out.get("signal") in ("LONG", "SHORT") and fundamentals_enabled and fundamentals.get("available") and fundamentals.get("fresh"):
        change = fundamentals.get("price_change_24h_pct")
        updates = fundamentals.get("status_updates") or []
        adverse_update = any(item.get("sentiment") == "negative" for item in updates if item.get("published_at", 0) >= int(time.time() * 1000) - 7 * 86400_000)
        volume_ratio = fundamentals.get("volume_to_market_cap")
        weak_market_activity = isinstance(volume_ratio, (int, float)) and volume_ratio < 0.005
        extreme_move = isinstance(change, (int, float)) and ((out["signal"] == "LONG" and change <= -15) or (out["signal"] == "SHORT" and change >= 15))
        if extreme_move or adverse_update or weak_market_activity:
            reason = "recent adverse project update" if adverse_update else "thin 24h market activity" if weak_market_activity else f"24h move {change:.1f}%"
            out.update(signal="HOLD", reason=f"Fundamental veto: {reason}")
            details["applied"].append("fundamental_veto")
    details["shadow_signal"] = out.get("signal")
    out["intelligence"] = details
    return out


def shadow_decision(signal: dict, intelligence: dict, news_enabled: bool, fundamentals_enabled: bool) -> dict:
    """Attach counterfactual filter output while preserving the execution signal."""
    candidate = apply_filters(signal, intelligence, news_enabled, fundamentals_enabled)
    return {**signal, "intelligence": candidate["intelligence"]}


def point_in_time_record(record: dict, decision_ms: int) -> bool:
    """Require both observation and every item publication to precede decision."""
    observed = record.get("observed_at")
    if not isinstance(observed, int) or observed > decision_ms:
        return False
    fundamentals_observed = record.get("fundamentals", {}).get("observed_at")
    if isinstance(fundamentals_observed, int) and fundamentals_observed > decision_ms:
        return False
    if not all(isinstance(item.get("published_at"), int) and item["published_at"] <= decision_ms for item in (record.get("news", {}).get("items") or [])):
        return False
    return all(isinstance(item.get("published_at"), int) and item["published_at"] <= decision_ms for item in (record.get("fundamentals", {}).get("status_updates") or []))


def archive_record(record: dict, records: list[dict], limit: int = 2000) -> list[dict]:
    """Append one closed-candle decision snapshot; deduplicate symbol/candle."""
    key = (record.get("symbol"), record.get("candle_time"))
    if not record.get("candle_time") or any((r.get("symbol"), r.get("candle_time")) == key for r in records[-200:]):
        return records
    if not point_in_time_record(record.get("intelligence") or {}, int(record.get("decision_ms", 0))):
        record = {**record, "intelligence": {"news": {"available": False, "items": []}, "fundamentals": {"available": False}, "observed_at": None}}
    return (records + [record])[-limit:]


def replay(records: list[dict], news_enabled: bool = True, fundamentals_enabled: bool = True, fee_rate: float = 0.0005, risk_pct: float = 0.01, leverage: float = 5.0, starting_balance: float = 100.0, max_open_positions: int = 5, max_trades_per_day: int = 10, daily_loss_limit: float = 0.02) -> dict:
    """Replay archived closed candles in time order with baseline/filter variants."""
    rows = sorted(records, key=lambda r: (int(r.get("candle_time", 0)), str(r.get("symbol"))))
    variants = {"baseline": {}, "news": {}, "fundamentals": {}, "combined": {}}
    paths = {name: {"balance": float(starting_balance), "peak": float(starting_balance), "max_dd": 0.0, "trades": [], "open": {}, "day": None, "trades_today": 0, "realized_today": 0.0} for name in variants}
    for row in rows:
        symbol = row.get("symbol")
        valid = bool(row.get("point_in_time_valid", False)) and point_in_time_record(row.get("intelligence") or {}, int(row.get("decision_ms", 0)))
        if not symbol:
            continue
        for name, cfg in (("baseline", (False, False)), ("news", (news_enabled, False)), ("fundamentals", (False, fundamentals_enabled)), ("combined", (news_enabled, fundamentals_enabled))):
            p = paths[name]
            candle = int(row.get("candle_time", 0))
            day = datetime.fromtimestamp(candle / 1000, tz=timezone.utc).date().isoformat()
            if p["day"] != day:
                p["day"], p["trades_today"], p["realized_today"] = day, 0, 0.0
            high, low = row.get("high"), row.get("low")
            pos = p["open"].get(symbol)
            if pos and candle > pos["candle_time"] and isinstance(high, (int, float)) and isinstance(low, (int, float)):
                hit = (low <= pos["sl"] or high >= pos["tp"]) if pos["side"] == "LONG" else (high >= pos["sl"] or low <= pos["tp"])
                if hit:
                    stop_hit = low <= pos["sl"] if pos["side"] == "LONG" else high >= pos["sl"]
                    exit_price = pos["sl"] if stop_hit else pos["tp"]
                    gross = (exit_price - pos["entry"]) * pos["qty"] * (1 if pos["side"] == "LONG" else -1)
                    net = gross - exit_price * pos["qty"] * fee_rate - pos["entry_fee"]
                    p["balance"] += gross - exit_price * pos["qty"] * fee_rate
                    p["realized_today"] += net
                    p["trades"].append({"symbol": symbol, "side": pos["side"], "net_pnl": net, "reason": "STOP_LOSS" if stop_hit else "TAKE_PROFIT", "opened_at": pos["candle_time"], "closed_at": candle})
                    del p["open"][symbol]
            if not valid:
                replay_intelligence = {"news": {"available": False, "items": []}, "fundamentals": {"available": False}}
            else:
                replay_intelligence = row.get("intelligence") or {}
            if symbol in p["open"] or len(p["open"]) >= max_open_positions or p["trades_today"] >= max_trades_per_day or p["realized_today"] <= -(starting_balance * daily_loss_limit):
                continue
            base = row.get("baseline") or {}
            # Filter each variant from the exact same frozen SMC decision and data snapshot.
            sig = apply_filters(base, replay_intelligence, *cfg)
            if sig.get("signal") not in ("LONG", "SHORT"):
                continue
            entry, sl, tp = (sig.get(k) for k in ("price", "stop_loss", "take_profit"))
            if not all(isinstance(x, (int, float)) and x > 0 for x in (entry, sl, tp)):
                continue
            stop_distance = abs(entry - sl)
            qty = min((p["balance"] * risk_pct) / max(stop_distance + fee_rate * (entry + sl), 1e-12), p["balance"] * leverage / entry)
            entry_fee = entry * qty * fee_rate
            p["balance"] -= entry_fee
            p["trades_today"] += 1
            p["open"][symbol] = {"side": sig["signal"], "entry": entry, "sl": sl, "tp": tp, "qty": qty, "entry_fee": entry_fee, "candle_time": candle}
    reports = {}
    for name, p in paths.items():
        trades = p["trades"]
        wins = sum(t["net_pnl"] > 0 for t in trades)
        gp = sum(t["net_pnl"] for t in trades if t["net_pnl"] > 0)
        gl = abs(sum(t["net_pnl"] for t in trades if t["net_pnl"] < 0))
        equity = float(starting_balance)
        peak = equity
        max_dd = 0.0
        for trade in trades:
            equity += trade["net_pnl"]
            peak = max(peak, equity)
            max_dd = max(max_dd, (peak - equity) / peak if peak else 0)
        returns = [t["net_pnl"] / float(starting_balance) for t in trades]
        mean = sum(returns) / len(returns) if returns else 0
        variance = sum((x - mean) ** 2 for x in returns) / (len(returns) - 1) if len(returns) > 1 else 0
        stop_exits = sum(t["reason"] == "STOP_LOSS" for t in trades)
        reports[name] = {"closed_trades": len(trades), "open_trades": len(p["open"]), "wins": wins, "win_rate_pct": wins / len(trades) * 100 if trades else None, "net_pnl": sum(t["net_pnl"] for t in trades), "profit_factor": gp / gl if gl else None, "max_drawdown_pct": max_dd * 100, "sharpe_per_trade": mean / variance ** 0.5 if variance else None, "stop_loss_exits": stop_exits, "false_signal_proxy_stop_loss_exits": stop_exits, "trades": trades}
    valid_rows = [r for r in rows if r.get("point_in_time_valid") and point_in_time_record(r.get("intelligence") or {}, int(r.get("decision_ms", 0)))]
    days = ((max((int(r.get("decision_ms", 0)) for r in valid_rows), default=0) - min((int(r.get("decision_ms", 0)) for r in valid_rows), default=0)) / 86_400_000) if valid_rows else 0
    baseline, combined = reports["baseline"], reports["combined"]
    sample_ok = baseline["closed_trades"] >= 100 and combined["closed_trades"] >= 100 and days >= 30
    pf_ok = combined["profit_factor"] is not None and (baseline["profit_factor"] is None or combined["profit_factor"] >= baseline["profit_factor"])
    performance_ok = combined["net_pnl"] > baseline["net_pnl"] and pf_ok and combined["max_drawdown_pct"] <= baseline["max_drawdown_pct"]
    passed = bool(sample_ok and performance_ok)
    criteria = {"minimum_history_days": 30, "minimum_closed_trades_per_baseline_and_combined": 100, "combined_net_pnl_exceeds_baseline": combined["net_pnl"] > baseline["net_pnl"], "combined_profit_factor_not_lower": pf_ok, "combined_max_drawdown_not_higher": combined["max_drawdown_pct"] <= baseline["max_drawdown_pct"], "history_days": round(days, 2), "sample_size_passed": sample_ok, "performance_passed": performance_ok}
    recommendation = "Validation criteria passed for review; this does not enable live filters." if passed else ("Insufficient history or closed trades; keep live filters disabled." if not sample_ok else "Filters did not meet all performance criteria; keep live filters disabled.")
    return {"status": "OK" if valid_rows else "INSUFFICIENT_ARCHIVED_DATA", "point_in_time_records": len(valid_rows), "variants": reports, "validation_criteria": criteria, "validation_passed": passed, "recommendation": recommendation}
