import asyncio
import random
import time
from weakref import WeakKeyDictionary

import httpx
import pandas as pd

BASE_URL = "https://open-api.bingx.com"
HEADERS = {"X-SOURCE-KEY": "BX-AI-SKILL"}

RETRYABLE_BINGX_CODES = {"100410", "100419", "80001", "-1"}
RETRYABLE_HTTP_STATUS = {429, 500, 502, 503, 504}
CACHE_TTL_BY_INTERVAL = {"1m": 5.0, "5m": 8.0, "15m": 20.0, "1h": 45.0}
DEFAULT_CACHE_TTL = 10.0
STALE_FALLBACK_SECONDS = 120.0
MAX_CONCURRENT_REQUESTS = 3
MAX_ATTEMPTS = 4

_cache: dict[tuple, tuple[float, pd.DataFrame]] = {}
_clients: WeakKeyDictionary[asyncio.AbstractEventLoop, httpx.AsyncClient] = WeakKeyDictionary()
_semaphores: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = WeakKeyDictionary()
_inflight: WeakKeyDictionary[asyncio.AbstractEventLoop, dict[tuple, asyncio.Task]] = WeakKeyDictionary()
_context_cache: dict[tuple, tuple[float, dict]] = {}
_open_interest_previous: dict[tuple, float] = {}
_sentiment_cache: tuple[float, dict] | None = None
_sentiment_locks: WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Lock] = WeakKeyDictionary()
MARKET_CONTEXT_TTL = 20.0


class _RetryableMarketError(RuntimeError):
    def __init__(self, message: str, retry_after: float | None = None):
        super().__init__(message)
        self.retry_after = retry_after


def _get_loop_client(loop: asyncio.AbstractEventLoop) -> httpx.AsyncClient:
    client = _clients.get(loop)
    if client is None or client.is_closed:
        client = httpx.AsyncClient(timeout=15)
        _clients[loop] = client
    return client


def _get_loop_semaphore(loop: asyncio.AbstractEventLoop) -> asyncio.Semaphore:
    sem = _semaphores.get(loop)
    if sem is None:
        sem = asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)
        _semaphores[loop] = sem
    return sem


def _get_loop_inflight(loop: asyncio.AbstractEventLoop) -> dict[tuple, asyncio.Task]:
    inflight = _inflight.get(loop)
    if inflight is None:
        inflight = {}
        _inflight[loop] = inflight
    return inflight


async def close_client() -> None:
    loop = asyncio.get_running_loop()
    client = _clients.pop(loop, None)
    if client is not None and not client.is_closed:
        await client.aclose()


def clear_cache() -> None:
    _cache.clear()


def _parse_klines_payload(symbol: str, payload: dict) -> pd.DataFrame:
    code = payload.get("code")
    if code not in (0, "0", None):
        msg = payload.get("msg", payload)
        err_msg = f"BingX API error {code}: {msg}"
        if str(code) in RETRYABLE_BINGX_CODES:
            raise _RetryableMarketError(err_msg)
        raise RuntimeError(err_msg)

    rows = payload.get("data", [])
    if not rows:
        raise RuntimeError(f"No candle data returned for {symbol}")
    if isinstance(rows[0], dict):
        df = pd.DataFrame(rows)
        aliases = {
            "open": "open",
            "high": "high",
            "low": "low",
            "close": "close",
            "volume": "volume",
            "time": "time",
            "timestamp": "time",
        }
        df = df.rename(columns={k: v for k, v in aliases.items() if k in df.columns})
    else:
        df = pd.DataFrame(rows)
        if df.shape[1] < 6:
            raise RuntimeError("Unexpected BingX candle response format")
        df = df.iloc[:, :6]
        df.columns = ["time", "open", "high", "low", "close", "volume"]
    for col in ["open", "high", "low", "close", "volume"]:
        if col not in df.columns:
            raise RuntimeError(f"Missing candle field: {col}")
        df[col] = pd.to_numeric(df[col], errors="coerce")
    if "time" in df.columns:
        df["time"] = pd.to_numeric(df["time"], errors="coerce")
    else:
        df["time"] = range(len(df))
    df = df.dropna(subset=["open", "high", "low", "close", "volume"]).sort_values("time").drop_duplicates("time")
    return df.reset_index(drop=True)


def _retry_delay(attempt: int, retry_after: float | None = None) -> float:
    base = 0.35 * (2**attempt)
    jitter = random.uniform(0.05, 0.25)
    delay = base + jitter
    if retry_after is not None:
        delay = max(delay, min(retry_after, 5.0))
    return delay


async def _fetch_once(client: httpx.AsyncClient, symbol: str, interval: str, limit: int, base_url: str) -> pd.DataFrame:
    url = f"{base_url.rstrip('/')}/openApi/swap/v3/quote/klines"
    response = await client.get(
        url,
        params={"symbol": symbol, "interval": interval, "limit": limit},
        headers=HEADERS,
    )
    if response.status_code in RETRYABLE_HTTP_STATUS:
        raw_after = response.headers.get("Retry-After")
        retry_after = None
        if raw_after:
            try:
                retry_after = float(raw_after)
            except ValueError:
                retry_after = None
        raise _RetryableMarketError(f"BingX HTTP {response.status_code}", retry_after=retry_after)
    response.raise_for_status()
    payload = response.json()
    return _parse_klines_payload(symbol, payload)


async def _fetch_with_retry(loop: asyncio.AbstractEventLoop, symbol: str, interval: str, limit: int, base_url: str) -> pd.DataFrame:
    key = (symbol, interval, limit) if base_url.rstrip('/') == BASE_URL else (base_url.rstrip('/'), symbol, interval, limit)
    client = _get_loop_client(loop)
    sem = _get_loop_semaphore(loop)
    last_exc: Exception | None = None

    for attempt in range(MAX_ATTEMPTS):
        try:
            async with sem:
                df = await _fetch_once(client, symbol, interval, limit, base_url)
            _cache[key] = (time.monotonic(), df)
            return df
        except (_RetryableMarketError, httpx.TimeoutException, httpx.TransportError) as exc:
            last_exc = exc
            if attempt < MAX_ATTEMPTS - 1:
                retry_after = exc.retry_after if isinstance(exc, _RetryableMarketError) else None
                await asyncio.sleep(_retry_delay(attempt, retry_after))
                continue

    cached = _cache.get(key)
    if cached is not None and (time.monotonic() - cached[0]) <= STALE_FALLBACK_SECONDS:
        return cached[1]
    assert last_exc is not None
    raise RuntimeError(str(last_exc)) from last_exc


async def fetch_klines(symbol: str, interval: str = "15m", limit: int = 300, base_url: str = BASE_URL) -> pd.DataFrame:
    base_url = base_url.rstrip("/")
    key = (symbol, interval, limit) if base_url == BASE_URL else (base_url, symbol, interval, limit)
    ttl = CACHE_TTL_BY_INTERVAL.get(interval, DEFAULT_CACHE_TTL)
    cached = _cache.get(key)
    if cached is not None and (time.monotonic() - cached[0]) <= ttl:
        return cached[1].copy()

    loop = asyncio.get_running_loop()
    inflight = _get_loop_inflight(loop)
    task = inflight.get(key)
    created = False
    if task is None:
        task = asyncio.create_task(_fetch_with_retry(loop, symbol, interval, limit, base_url))
        inflight[key] = task
        created = True
    try:
        df = await task
        return df.copy()
    finally:
        if created and inflight.get(key) is task:
            inflight.pop(key, None)


async def fetch_market_context(symbol: str, base_url: str = BASE_URL) -> dict:
    """Fetch cached public microstructure and perpetual positioning context."""
    base_url = base_url.rstrip("/")
    key = (base_url, symbol)
    cached = _context_cache.get(key)
    now = time.monotonic()
    if cached is not None and now - cached[0] <= MARKET_CONTEXT_TTL:
        return dict(cached[1])

    client = _get_loop_client(asyncio.get_running_loop())
    semaphore = _get_loop_semaphore(asyncio.get_running_loop())

    async def get(path: str, params: dict) -> dict:
        async with semaphore:
            response = await client.get(f"{base_url}{path}", params=params, headers=HEADERS)
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or payload.get("code") not in (0, "0", None):
            raise RuntimeError("Market context endpoint returned an invalid response")
        return payload.get("data")

    loop = asyncio.get_running_loop()
    sentiment_lock = _sentiment_locks.get(loop)
    if sentiment_lock is None:
        sentiment_lock = asyncio.Lock()
        _sentiment_locks[loop] = sentiment_lock

    async def fetch_sentiment() -> dict:
        global _sentiment_cache
        async with sentiment_lock:
            cached_sentiment = _sentiment_cache
            if cached_sentiment is not None and time.monotonic() - cached_sentiment[0] < 900:
                return dict(cached_sentiment[1])
            try:
                response = await client.get("https://api.alternative.me/fng/", params={"limit": 1}, timeout=8)
                response.raise_for_status()
                rows = response.json().get("data", [])
                row = rows[0] if rows else {}
                value = int(row["value"])
                observed = int(row["timestamp"])
                result = {"source": "Alternative.me Crypto Fear & Greed Index", "value": value,
                          "classification": str(row.get("value_classification", "Unknown")),
                          "observed_at": observed * 1000,
                          "fresh": 0 <= int(time.time()) - observed <= 36 * 3600}
                _sentiment_cache = (time.monotonic(), result)
                return dict(result)
            except (httpx.HTTPError, ValueError, TypeError, KeyError, IndexError, AttributeError):
                return {"source": "Alternative.me Crypto Fear & Greed Index", "value": None,
                        "classification": "Unavailable", "observed_at": None, "fresh": False}

    try:
        depth, trades, premium, interest = await asyncio.gather(
            get("/openApi/swap/v2/quote/depth", {"symbol": symbol, "limit": 20}),
            get("/openApi/swap/v2/quote/trades", {"symbol": symbol, "limit": 100}),
            get("/openApi/swap/v2/quote/premiumIndex", {"symbol": symbol}),
            get("/openApi/swap/v2/quote/openInterest", {"symbol": symbol}),
        )
        sentiment = await fetch_sentiment()
        if not isinstance(depth, dict) or not isinstance(trades, list) or not isinstance(interest, dict):
            raise RuntimeError("Market context response was incomplete")
        current_ms = int(time.time() * 1000)
        depth_time = int(depth.get("T", 0) or 0)
        if not depth_time or abs(current_ms - depth_time) > 30_000:
            raise RuntimeError("Order book snapshot is stale")
        bid_qty = sum(float(level[1]) for level in depth.get("bids", []) if len(level) >= 2)
        ask_qty = sum(float(level[1]) for level in depth.get("asks", []) if len(level) >= 2)
        book_total = bid_qty + ask_qty
        book_imbalance = (bid_qty - ask_qty) / book_total if book_total > 0 else 0.0
        buy_qty = sell_qty = 0.0
        cutoff_ms = int(time.time() * 1000) - 5 * 60 * 1000
        recent_trades = [trade for trade in trades if int(trade.get("time", trade.get("ts", 0)) or 0) >= cutoff_ms]
        if len(recent_trades) < 20:
            raise RuntimeError("Recent trade sample is too small")
        latest_trade_ms = max(int(trade.get("time", trade.get("ts", 0)) or 0) for trade in recent_trades)
        if current_ms - latest_trade_ms > 60_000:
            raise RuntimeError("Recent trade sample is stale")
        for trade in recent_trades:
            try:
                # isBuyerMaker means the aggressive side was the seller.
                qty = float(trade.get("qty", 0))
                if trade.get("isBuyerMaker") is True:
                    sell_qty += qty
                elif trade.get("isBuyerMaker") is False:
                    buy_qty += qty
            except (TypeError, ValueError):
                continue
        trade_total = buy_qty + sell_qty
        trade_imbalance = (buy_qty - sell_qty) / trade_total if trade_total > 0 else 0.0
        imbalance = 0.5 * book_imbalance + 0.5 * trade_imbalance
        oi = float(interest.get("openInterest"))
        previous = _open_interest_previous.get(key)
        oi_change = ((oi / previous) - 1.0) * 100 if previous and previous > 0 else None
        _open_interest_previous[key] = oi
        if isinstance(premium, list):
            premium = next((item for item in premium if item.get("symbol") == symbol), {})
        premium = premium if isinstance(premium, dict) else {}
        snapshot = {
            "fresh": True,
            "observed_at": int(time.time() * 1000),
            "order_flow": {"imbalance": imbalance, "book_imbalance": book_imbalance,
                           "trade_imbalance": trade_imbalance, "sample_count": len(recent_trades)},
            "derivatives": {"funding_rate": float(premium["lastFundingRate"]) if premium.get("lastFundingRate") is not None else None,
                            "open_interest": oi, "open_interest_change_pct": oi_change},
            "global_sentiment": sentiment,
        }
        _context_cache[key] = (now, snapshot)
        return dict(snapshot)
    except (httpx.HTTPError, RuntimeError, TypeError, ValueError, KeyError):
        if cached is not None and now - cached[0] <= MARKET_CONTEXT_TTL * 3:
            stale = dict(cached[1])
            stale["fresh"] = False
            return stale
        return {"fresh": False, "observed_at": None, "order_flow": {}, "derivatives": {}}
