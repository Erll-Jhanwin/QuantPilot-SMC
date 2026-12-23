import asyncio
import time
import httpx
import pytest

from app import market


def _kline_rows(count: int = 5):
    return [
        {
            "time": 1700000000000 + i * 300000,
            "open": 50000.0 + i,
            "high": 50010.0 + i,
            "low": 49990.0 + i,
            "close": 50005.0 + i,
            "volume": 100.0 + i,
        }
        for i in range(count)
    ]


def test_fetch_klines_retries_on_100410_and_succeeds(monkeypatch):
    market.clear_cache()
    calls = 0

    async def fake_sleep(_):
        return None

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls < 3:
            return httpx.Response(200, json={"code": 100410, "msg": "请稍后重试"})
        return httpx.Response(200, json={"code": 0, "data": _kline_rows(5)})

    monkeypatch.setattr(market.asyncio, "sleep", fake_sleep)

    async def run():
        loop = asyncio.get_running_loop()
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        market._clients[loop] = client
        try:
            df = await market.fetch_klines("BTC-USDT", "5m", 500)
            assert len(df) == 5
            assert calls == 3
        finally:
            await market.close_client()

    asyncio.run(run())


def test_fetch_klines_coalesces_concurrent_calls_and_uses_ttl_cache():
    market.clear_cache()
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"code": 0, "data": _kline_rows(4)})

    async def run():
        loop = asyncio.get_running_loop()
        market._clients[loop] = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        try:
            d1, d2, d3 = await asyncio.gather(
                market.fetch_klines("ETH-USDT", "5m", 500),
                market.fetch_klines("ETH-USDT", "5m", 500),
                market.fetch_klines("ETH-USDT", "5m", 500),
            )
            assert len(d1) == len(d2) == len(d3) == 4
            assert calls == 1
            # Subsequent call within TTL hits cache without an HTTP request
            d4 = await market.fetch_klines("ETH-USDT", "5m", 500)
            assert len(d4) == 4
            assert calls == 1
        finally:
            await market.close_client()

    asyncio.run(run())


def test_fetch_klines_falls_back_to_recent_cache_when_100410_persists(monkeypatch):
    market.clear_cache()
    calls = 0

    async def fake_sleep(_):
        return None

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(200, json={"code": 0, "data": _kline_rows(6)})
        return httpx.Response(200, json={"code": 100410, "msg": "请稍后重试"})

    monkeypatch.setattr(market.asyncio, "sleep", fake_sleep)

    async def run():
        loop = asyncio.get_running_loop()
        market._clients[loop] = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        try:
            fresh = await market.fetch_klines("SOL-USDT", "5m", 500)
            assert len(fresh) == 6
            # Expire fresh TTL while keeping entry within STALE_FALLBACK_SECONDS
            key = ("SOL-USDT", "5m", 500)
            ts, df = market._cache[key]
            market._cache[key] = (ts - 20.0, df)

            fallback = await market.fetch_klines("SOL-USDT", "5m", 500)
            assert len(fallback) == 6
            assert calls == 1 + market.MAX_ATTEMPTS
        finally:
            await market.close_client()

    asyncio.run(run())


def test_fetch_klines_raises_immediately_on_non_retryable_error():
    market.clear_cache()
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200, json={"code": 100001, "msg": "Invalid symbol"})

    async def run():
        loop = asyncio.get_running_loop()
        market._clients[loop] = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        try:
            with pytest.raises(RuntimeError, match="100001"):
                await market.fetch_klines("BAD-USDT", "5m", 500)
            assert calls == 1
        finally:
            await market.close_client()

    asyncio.run(run())


def test_market_cache_is_isolated_by_bingx_environment():
    market.clear_cache()
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.host)
        rows = _kline_rows(2)
        if request.url.host == "open-api-vst.bingx.com":
            rows[-1]["close"] = 123.0
        return httpx.Response(200, json={"code": 0, "data": rows})

    async def run():
        loop = asyncio.get_running_loop()
        market._clients[loop] = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        try:
            live = await market.fetch_klines("BTC-USDT", "1m", 2, "https://open-api.bingx.com")
            demo = await market.fetch_klines("BTC-USDT", "1m", 2, "https://open-api-vst.bingx.com")
            assert float(live.iloc[-1].close) != float(demo.iloc[-1].close)
            assert calls == ["open-api.bingx.com", "open-api-vst.bingx.com"]
        finally:
            await market.close_client()

    asyncio.run(run())


@pytest.mark.parametrize("symbol", ["FILL-USDT", "ATOM-USDT", "OP-USDT", "ARB-USDT"])
def test_fetch_market_context_caches_sentiment_without_scope_error(symbol):
    market._context_cache.clear()
    market._sentiment_cache = None
    now_ms = int(time.time() * 1000)
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request.url.path)
        symbol = request.url.params.get("symbol", "BTC-USDT")
        if request.url.path.endswith("/depth"):
            data = {"T": now_ms, "bids": [["100", "10"]], "asks": [["101", "5"]]}
        elif request.url.path.endswith("/trades"):
            data = [{"time": now_ms - i * 1000, "qty": "1", "isBuyerMaker": i % 2 == 0}
                    for i in range(30)]
        elif request.url.path.endswith("/premiumIndex"):
            data = {"symbol": symbol, "lastFundingRate": "0.0001"}
        elif request.url.path.endswith("/openInterest"):
            data = {"symbol": symbol, "openInterest": "100"}
        elif request.url.host == "api.alternative.me":
            return httpx.Response(200, json={"data": [{"value": "50", "value_classification": "Neutral",
                                                       "timestamp": str(int(time.time()))}]})
        else:
            return httpx.Response(404)
        return httpx.Response(200, json={"code": 0, "data": data})

    async def run():
        loop = asyncio.get_running_loop()
        market._clients[loop] = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        try:
            context = await market.fetch_market_context(symbol)
            assert context["fresh"] is True
            assert context["global_sentiment"]["value"] == 50
            assert context["order_flow"]["sample_count"] == 30
            assert calls.count("/fng/") == 1
        finally:
            await market.close_client()

    asyncio.run(run())


@pytest.mark.parametrize("failure", ["missing_depth", "stale_depth", "stale_trades", "invalid_interest"])
def test_fetch_market_context_returns_unavailable_for_bad_market_data(failure):
    market._context_cache.clear()
    market._sentiment_cache = None
    now_ms = int(time.time() * 1000)

    def handler(request: httpx.Request) -> httpx.Response:
        symbol = request.url.params.get("symbol", "BTC-USDT")
        if request.url.host == "api.alternative.me":
            return httpx.Response(200, json={"data": [{"value": "50", "timestamp": str(int(time.time()))}]})
        if request.url.path.endswith("/depth"):
            if failure == "missing_depth":
                data = None
            else:
                data = {"T": now_ms - (120_000 if failure == "stale_depth" else 0),
                        "bids": [["100", "10"]], "asks": [["101", "5"]]}
        elif request.url.path.endswith("/trades"):
            age = 10 * 60 * 1000 if failure == "stale_trades" else 1000
            data = [{"time": now_ms - age - i * 1000, "qty": "1", "isBuyerMaker": i % 2 == 0}
                    for i in range(30)]
        elif request.url.path.endswith("/premiumIndex"):
            data = {"symbol": symbol, "lastFundingRate": "0.0001"}
        elif request.url.path.endswith("/openInterest"):
            data = {"symbol": symbol, "openInterest": "not-a-number" if failure == "invalid_interest" else "100"}
        else:
            return httpx.Response(404)
        return httpx.Response(200, json={"code": 0, "data": data})

    async def run():
        loop = asyncio.get_running_loop()
        market._clients[loop] = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        try:
            context = await market.fetch_market_context("ATOM-USDT")
            assert context["fresh"] is False
        finally:
            await market.close_client()

    asyncio.run(run())
