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
