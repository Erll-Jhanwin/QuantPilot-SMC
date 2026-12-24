"""Cached, rate-limited server-side CoinGecko Demo API client."""
from __future__ import annotations

import asyncio
import copy
import logging
import re
import time
from collections import defaultdict, deque
from dataclasses import dataclass
from typing import Any

import httpx

from .config import settings

logger = logging.getLogger(__name__)
BASE_URL = "https://api.coingecko.com/api/v3"
COIN_IDS = {
    "BTC": "bitcoin", "ETH": "ethereum", "SOL": "solana", "XRP": "ripple",
    "BNB": "binancecoin", "DOGE": "dogecoin", "ADA": "cardano", "AVAX": "avalanche-2",
    "LINK": "chainlink", "DOT": "polkadot", "LTC": "litecoin", "BCH": "bitcoin-cash",
    "TRX": "tron", "SUI": "sui", "APT": "aptos", "NEAR": "near", "ARB": "arbitrum",
    "OP": "optimism", "ATOM": "cosmos", "FIL": "filecoin",
}
_ID_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")
_MARKET_TTL = 60
MARKET_REFRESH_SECONDS = _MARKET_TTL
_SEARCH_TTL = 300
_DETAIL_TTL = 900
_HISTORY_TTL = 300
_STALE_LIMIT = 1800
_MAX_CALLS_PER_MINUTE = 80


class CoinGeckoError(RuntimeError):
    def __init__(self, message: str, status_code: int = 502, retry_after: int | None = None):
        super().__init__(message)
        self.status_code = status_code
        self.retry_after = retry_after


@dataclass
class _CacheEntry:
    value: Any
    fetched_at: float
    ttl: int


_cache: dict[str, _CacheEntry] = {}
_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
_request_gate = asyncio.Lock()
_request_times: deque[float] = deque()
_cooldown_until = 0.0


def configured() -> bool:
    return bool(settings.coingecko_api_key.get_secret_value().strip())


async def _throttle() -> None:
    """Cap outbound calls below the Demo plan's documented per-minute ceiling."""
    while True:
        async with _request_gate:
            now = time.monotonic()
            while _request_times and now - _request_times[0] >= 60:
                _request_times.popleft()
            delay = max(0.0, _cooldown_until - now)
            if not delay and len(_request_times) < _MAX_CALLS_PER_MINUTE:
                _request_times.append(now)
                return
            if not delay:
                delay = max(0.05, 60 - (now - _request_times[0]))
        await asyncio.sleep(delay)


async def _get_json(path: str, params: dict[str, Any], ttl: int) -> tuple[Any, dict[str, Any]]:
    global _cooldown_until
    api_key = settings.coingecko_api_key.get_secret_value().strip()
    if not api_key:
        raise CoinGeckoError("CoinGecko API key is not configured on the backend", 503)
    key = f"{path}?" + "&".join(f"{name}={params[name]}" for name in sorted(params))
    lock = _locks[key]
    async with lock:
        now = time.monotonic()
        cached = _cache.get(key)
        if cached and now - cached.fetched_at < cached.ttl:
            return copy.deepcopy(cached.value), {"cached": True, "stale": False, "fetched_at": int(time.time() - (now - cached.fetched_at))}
        if now < _cooldown_until:
            if cached and now - cached.fetched_at <= _STALE_LIMIT:
                return copy.deepcopy(cached.value), {"cached": True, "stale": True, "fetched_at": int(time.time() - (now - cached.fetched_at))}
            raise CoinGeckoError("CoinGecko rate limit cooldown is active", 429, max(1, int(_cooldown_until - now)))
        await _throttle()
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(10, connect=4), headers={"x-cg-demo-api-key": api_key, "User-Agent": "QuantPilot/2.2"}) as client:
                response = await client.get(f"{BASE_URL}{path}", params=params)
            if response.status_code == 429:
                retry_after = min(300, max(1, int(response.headers.get("retry-after", "60"))))
                _cooldown_until = time.monotonic() + retry_after
                raise CoinGeckoError("CoinGecko rate limit reached", 429, retry_after)
            if response.status_code in (401, 403):
                raise CoinGeckoError("CoinGecko rejected the configured API key or plan", 502)
            response.raise_for_status()
            value = response.json()
            if not isinstance(value, (dict, list)):
                raise CoinGeckoError("CoinGecko returned an invalid response", 502)
            fetched_at = time.monotonic()
            _cache[key] = _CacheEntry(copy.deepcopy(value), fetched_at, ttl)
            return value, {"cached": False, "stale": False, "fetched_at": int(time.time())}
        except CoinGeckoError:
            if cached and time.monotonic() - cached.fetched_at <= _STALE_LIMIT:
                return copy.deepcopy(cached.value), {"cached": True, "stale": True, "fetched_at": int(time.time() - (time.monotonic() - cached.fetched_at))}
            raise
        except (httpx.HTTPError, ValueError) as exc:
            logger.warning("CoinGecko request failed endpoint=%s error=%s", path, type(exc).__name__)
            if cached and time.monotonic() - cached.fetched_at <= _STALE_LIMIT:
                return copy.deepcopy(cached.value), {"cached": True, "stale": True, "fetched_at": int(time.time() - (time.monotonic() - cached.fetched_at))}
            raise CoinGeckoError("CoinGecko is temporarily unavailable", 502) from None


def _normalize_market(row: dict[str, Any]) -> dict[str, Any]:
    market = {
        "id": row.get("id"), "symbol": row.get("symbol"), "name": row.get("name"), "image": row.get("image"),
        "current_price": row.get("current_price"), "market_cap": row.get("market_cap"),
        "market_cap_rank": row.get("market_cap_rank"), "fully_diluted_valuation": row.get("fully_diluted_valuation"),
        "total_volume": row.get("total_volume"), "high_24h": row.get("high_24h"), "low_24h": row.get("low_24h"),
        "price_change_24h": row.get("price_change_24h"), "price_change_percentage_24h": row.get("price_change_percentage_24h"),
        "price_change_percentage_7d": row.get("price_change_percentage_7d_in_currency"),
        "price_change_percentage_30d": row.get("price_change_percentage_30d_in_currency"),
        "circulating_supply": row.get("circulating_supply"), "total_supply": row.get("total_supply"), "max_supply": row.get("max_supply"),
        "ath": row.get("ath"), "ath_change_percentage": row.get("ath_change_percentage"), "atl": row.get("atl"),
        "last_updated": row.get("last_updated"),
    }
    return market


async def markets(page: int = 1, per_page: int = 100, query: str | None = None) -> dict[str, Any]:
    params: dict[str, Any] = {
        "vs_currency": "usd", "order": "market_cap_desc", "per_page": per_page, "page": page,
        "sparkline": "false", "price_change_percentage": "24h,7d,30d",
    }
    if query:
        ids = sorted({coin_id for symbol, coin_id in COIN_IDS.items() if query.upper() in symbol or query.lower() in coin_id})
        if not ids:
            return {"data": [], "meta": {"cached": False, "stale": False, "fetched_at": int(time.time())}}
        params["ids"] = ",".join(ids)
    value, meta = await _get_json("/coins/markets", params, _MARKET_TTL)
    if not isinstance(value, list):
        raise CoinGeckoError("CoinGecko returned invalid market data", 502)
    return {"data": [_normalize_market(row) for row in value if isinstance(row, dict)], "meta": meta}


async def search(query: str) -> dict[str, Any]:
    value, meta = await _get_json("/search", {"query": query}, _SEARCH_TTL)
    coins = value.get("coins") if isinstance(value, dict) else None
    if not isinstance(coins, list):
        raise CoinGeckoError("CoinGecko returned invalid search data", 502)
    rows = [{"id": row.get("id"), "name": row.get("name"), "symbol": row.get("symbol"), "market_cap_rank": row.get("market_cap_rank"), "thumb": row.get("thumb")} for row in coins[:20] if isinstance(row, dict)]
    return {"data": rows, "meta": meta}


def validate_coin_id(coin_id: str) -> str:
    if not _ID_RE.fullmatch(coin_id):
        raise CoinGeckoError("Invalid CoinGecko coin ID", 400)
    return coin_id


async def coin_detail(coin_id: str) -> dict[str, Any]:
    validate_coin_id(coin_id)
    value, meta = await _get_json(f"/coins/{coin_id}", {"localization": "false", "tickers": "false", "market_data": "true", "community_data": "true", "developer_data": "true", "sparkline": "false"}, _DETAIL_TTL)
    if not isinstance(value, dict) or not isinstance(value.get("id"), str):
        raise CoinGeckoError("CoinGecko returned invalid coin details", 502)
    return {"data": value, "meta": meta}


async def history(coin_id: str, days: int = 30) -> dict[str, Any]:
    validate_coin_id(coin_id)
    if days not in (1, 7, 30, 90, 365):
        raise CoinGeckoError("History days must be one of 1, 7, 30, 90, or 365", 400)
    value, meta = await _get_json(f"/coins/{coin_id}/market_chart", {"vs_currency": "usd", "days": days}, _HISTORY_TTL)
    if not isinstance(value, dict) or not isinstance(value.get("prices"), list):
        raise CoinGeckoError("CoinGecko returned invalid historical data", 502)
    rows = [{"timestamp": point[0], "price": point[1]} for point in value["prices"] if isinstance(point, list) and len(point) >= 2 and all(isinstance(x, (int, float)) for x in point[:2])]
    volumes = value.get("total_volumes") if isinstance(value.get("total_volumes"), list) else []
    market_caps = value.get("market_caps") if isinstance(value.get("market_caps"), list) else []
    for index, row in enumerate(rows):
        if index < len(volumes) and isinstance(volumes[index], list) and len(volumes[index]) > 1:
            row["volume"] = volumes[index][1]
        if index < len(market_caps) and isinstance(market_caps[index], list) and len(market_caps[index]) > 1:
            row["market_cap"] = market_caps[index][1]
    return {"data": rows, "meta": {**meta, "days": days}}


async def supported_market_snapshot() -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    params = {
        "vs_currency": "usd", "ids": ",".join(sorted(COIN_IDS.values())),
        "order": "market_cap_desc", "per_page": len(COIN_IDS), "page": 1,
        "sparkline": "false", "price_change_percentage": "24h,7d,30d",
    }
    value, meta = await _get_json("/coins/markets", params, _MARKET_TTL)
    if not isinstance(value, list):
        raise CoinGeckoError("CoinGecko returned invalid supported-market data", 502)
    by_id = {row.get("id"): _normalize_market(row) for row in value if isinstance(row, dict)}
    snapshots = {}
    for symbol, coin_id in COIN_IDS.items():
        item = by_id.get(coin_id)
        if item:
            snapshots[symbol] = item
    return snapshots, meta
