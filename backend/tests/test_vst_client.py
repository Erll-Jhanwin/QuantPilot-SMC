import asyncio
import hashlib
import hmac
from urllib.parse import parse_qsl

import pytest
from fastapi import HTTPException
import httpx
from pydantic import ValidationError

from app import main
from app.vst import BingXAPIError, BingXClient

_ORIGINAL_SYNC_SERVER_TIME = BingXClient.sync_server_time


@pytest.fixture(autouse=True)
def mock_server_time_sync(monkeypatch):
    async def use_cached_offset(self, force=False):
        return self._server_time_offset_ms
    monkeypatch.setattr(BingXClient, "sync_server_time", use_cached_offset)


def test_signing_uses_raw_sorted_values_before_url_encoding(monkeypatch):
    monkeypatch.setattr("app.vst.time.time_ns", lambda: 1_234_000_000)
    client = BingXClient("key-is-private", "secret-is-private", "https://open-api-vst.bingx.com", "BingX VST")
    client._server_time_offset_ms = 345
    query = client._signed_query({
        "symbol": "BTC-USDT",
        "stopLoss": '{"type":"STOP_MARKET","stopPrice":46500.0}',
        "recvWindow": 4000,
    })
    values = dict(parse_qsl(query))
    canonical = 'recvWindow=4000&stopLoss={"type":"STOP_MARKET","stopPrice":46500.0}&symbol=BTC-USDT&timestamp=1579'
    expected = hmac.new(b"secret-is-private", canonical.encode(), hashlib.sha256).hexdigest()
    assert values["signature"] == expected
    assert values["stopLoss"] == '{"type":"STOP_MARKET","stopPrice":46500.0}'
    assert "key-is-private" not in query
    assert "secret-is-private" not in query


@pytest.mark.parametrize(("base_url","environment"),[
    ("https://open-api-vst.bingx.com","BingX VST"),
    ("https://open-api.bingx.com","BingX live"),
])
def test_server_time_sync_compensates_for_local_clock_offset(monkeypatch,base_url,environment):
    times=iter([1_000_000_000_000,1_000_010_000_000])
    monkeypatch.setattr("app.vst.time.time_ns",lambda:next(times))
    class FakeResponse:
        status_code=200
        is_error=False
        def json(self):return {"code":0,"data":{"serverTime":1_000_505}}
    class FakeClient:
        async def __aenter__(self):return self
        async def __aexit__(self,*_args):return False
        async def get(self,url):
            assert url==base_url+"/openApi/swap/v2/server/time"
            return FakeResponse()
    monkeypatch.setattr("app.vst.httpx.AsyncClient",lambda **_kwargs:FakeClient())
    client=BingXClient("test-key","test-secret",base_url,environment)
    monkeypatch.setattr(client,"sync_server_time",_ORIGINAL_SYNC_SERVER_TIME.__get__(client,BingXClient))
    assert asyncio.run(client.sync_server_time(force=True))==500
    # Server time 1,000,505 vs midpoint local time 1,000,005.
    assert client._server_time_offset_ms==500
    monkeypatch.setattr("app.vst.time.time_ns",lambda:1_000_020_000_000)
    assert dict(parse_qsl(client._signed_query({"symbol":"BTC-USDT"})))['timestamp']=="1000520"


@pytest.mark.parametrize("recv_window",[0,5001,"5000.0",True])
def test_signed_query_rejects_invalid_recv_window(recv_window):
    client=BingXClient("key","secret","https://open-api.bingx.com","BingX live")
    with pytest.raises(BingXAPIError,match="recvWindow"):
        client._signed_query({"symbol":"BTC-USDT","recvWindow":recv_window})


def test_missing_credentials_fail_closed_without_network():
    client = BingXClient("", "", "https://open-api-vst.bingx.com", "BingX VST")
    with pytest.raises(BingXAPIError, match="credentials are not configured"):
        asyncio.run(client.account_balance())


def test_timeout_is_sanitized(monkeypatch):
    class FakeClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def request(self, *_args, **_kwargs):
            raise httpx.TimeoutException("private request details")

    monkeypatch.setattr("app.vst.httpx.AsyncClient", lambda **_kwargs: FakeClient())
    client = BingXClient("private-key", "private-secret", "https://open-api-vst.bingx.com", "BingX VST")
    with pytest.raises(BingXAPIError, match="request timed out") as error:
        asyncio.run(client.account_balance())
    assert "private" not in str(error.value)


def test_read_109500_uses_bounded_exponential_retries(monkeypatch):
    calls=[];delays=[]
    class FakeResponse:
        status_code=200
        is_error=False
        def json(self):return {"code":109500,"msg":"Internal server error"}
    class FakeClient:
        async def __aenter__(self):return self
        async def __aexit__(self,*_args):return False
        async def request(self,*_args,**_kwargs):calls.append(1);return FakeResponse()
    async def fake_sleep(seconds):delays.append(seconds)
    monkeypatch.setattr("app.vst.httpx.AsyncClient",lambda **_kwargs:FakeClient())
    monkeypatch.setattr("app.vst.asyncio.sleep",fake_sleep)
    client=BingXClient("test-key","test-secret","https://open-api-vst.bingx.com","BingX VST")
    with pytest.raises(BingXAPIError,match="109500") as error:
        asyncio.run(client.positions())
    assert error.value.code=="109500"
    assert len(calls)==3
    assert delays==[0.25,0.5]


def test_all_orders_cache_coalesces_repeated_reads_and_reports_verified_sync(monkeypatch):
    calls=[]
    class FakeResponse:
        status_code=200
        is_error=False
        def json(self):return {"code":0,"data":[{"orderId":"cached-1"}]}
    class FakeClient:
        async def __aenter__(self):return self
        async def __aexit__(self,*_args):return False
        async def request(self,*_args,**_kwargs):calls.append(1);return FakeResponse()
    monkeypatch.setattr("app.vst.httpx.AsyncClient",lambda **_kwargs:FakeClient())
    client=BingXClient("test-key","test-secret","https://open-api-vst.bingx.com","BingX VST")
    async def read_twice():
        first,second=await asyncio.gather(client.order_history(),client.order_history())
        return first,second
    first,second=asyncio.run(read_twice())
    assert first==second==[{"orderId":"cached-1"}]
    assert len(calls)==1
    assert client.order_history_status["status"]=="SYNCED"
    assert client.order_history_status["verified"] is True


def test_all_orders_opens_circuit_after_bounded_transient_failures(monkeypatch):
    calls=[]
    class FakeResponse:
        status_code=200
        is_error=False
        def json(self):return {"code":109500,"msg":"Internal server error"}
    class FakeClient:
        async def __aenter__(self):return self
        async def __aexit__(self,*_args):return False
        async def request(self,*_args,**_kwargs):calls.append(1);return FakeResponse()
    async def no_wait(_seconds):pass
    monkeypatch.setattr("app.vst.httpx.AsyncClient",lambda **_kwargs:FakeClient())
    monkeypatch.setattr("app.vst.asyncio.sleep",no_wait)
    client=BingXClient("test-key","test-secret","https://open-api-vst.bingx.com","BingX VST")
    async def fail_three_times():
        for _ in range(3):
            with pytest.raises(BingXAPIError,match="109500"):
                await client.order_history()
        with pytest.raises(BingXAPIError,match="circuit is open"):
            await client.order_history()
    asyncio.run(fail_three_times())
    assert len(calls)==9
    assert client.order_history_status["circuit_open"] is True
    assert client.order_history_status["verified"] is False


def test_stale_order_history_is_visible_but_unverified_and_pauses_new_entries(monkeypatch):
    now=[100.0]
    monkeypatch.setattr("app.vst.time.monotonic",lambda:now[0])
    client=BingXClient("test-key","test-secret","https://open-api-vst.bingx.com","BingX VST")
    client._order_history_cache[(None,500,None,None)]=(100.0,[{"orderId":"old"}])
    client._order_history_state="RECOVERING"
    now[0]=131.0
    status=client.order_history_status
    assert status["verified"] is False
    monkeypatch.setattr(main,"environment_client",lambda _mode:client)
    monkeypatch.setitem(main.state,"mode","DEMO")
    monkeypatch.setitem(main.state["risk_data_status"],"DEMO",{"status":"VERIFIED","verified":True,"last_success":None,"last_error":None})
    monkeypatch.setattr(main.storage,"get_setting",lambda _key,default=None:default)
    payload=main.bot_status_payload()
    assert payload["execution_paused"] is False
    assert payload["order_history"]["status"]=="RECOVERING"


def test_order_history_outage_keeps_valid_account_snapshot_available(monkeypatch):
    class FakeClient:
        order_history_status={"status":"UNAVAILABLE","verified":False,"last_error":"BingX returned 109500"}
        def _safe_exchange_message(self,error):return "BingX returned 109500"
        async def account_balance(self):return [{"asset":"VST","balance":"1000","equity":"1000","availableMargin":"900"}]
        async def positions(self):return []
        async def order_history(self,**_kwargs):raise BingXAPIError("BingX returned 109500",109500)
        async def open_orders(self):return []
        async def fill_history(self,*_args):raise BingXAPIError("BingX returned 109500",109500)
    client=FakeClient()
    monkeypatch.setattr(main,"environment_client",lambda _mode:client)
    monkeypatch.setattr(main.storage,"get_setting",lambda _key,default=None:default)
    monkeypatch.setattr(main.storage,"set_setting",lambda *_args,**_kwargs:None)
    main.exchange_cache.pop("DEMO",None)
    account=asyncio.run(main.exchange_snapshot("DEMO",force=True))
    assert account["balance"]==1000
    assert account["positions"]==[]
    assert account["history_verified"] is False
    assert account["risk_data_verified"] is False
    assert account["order_history"]["status"]=="UNAVAILABLE"
    assert main.state["connection_status"]["DEMO"]["status"]=="RECOVERING"


def test_verified_fills_and_current_orders_allow_recovery_when_all_orders_is_down(monkeypatch):
    today=int(main.datetime.now(main.timezone.utc).replace(hour=0,minute=0,second=0,microsecond=0).timestamp()*1000)+1000
    class FakeClient:
        order_history_status={"status":"UNAVAILABLE","verified":False,"last_error":"BingX returned 109500"}
        def _safe_exchange_message(self,error):return "BingX returned 109500"
        async def account_balance(self):return [{"asset":"VST","balance":"1000","equity":"1000","availableMargin":"900"}]
        async def positions(self):return []
        async def order_history(self,**_kwargs):raise BingXAPIError("BingX returned 109500",109500)
        async def open_orders(self):return []
        async def fill_history(self,*_args):return [{"orderId":"entry-1","tradeId":"fill-1","time":today}]
    client=FakeClient()
    monkeypatch.setattr(main,"environment_client",lambda _mode:client)
    monkeypatch.setattr(main.storage,"get_setting",lambda _key,default=None:default)
    monkeypatch.setattr(main.storage,"set_setting",lambda *_args,**_kwargs:None)
    main.exchange_cache.pop("DEMO",None)
    account=asyncio.run(main.exchange_snapshot("DEMO",force=True))
    assert account["history_verified"] is False
    assert account["fills_verified"] is True
    assert account["risk_data_verified"] is True
    assert account["outstanding_orders_verified"] is True
    assert main.exchange_trades_today(account)==1
    assert main.state["risk_data_status"]["DEMO"]["verified"] is True


def test_manual_risk_guard_fails_closed_when_daily_trade_activity_is_unverified():
    body=main.VSTOrder(symbol="BTC-USDT",side="LONG",quantity=0.001,stop_loss=99,take_profit=103,confirm_demo_order=True)
    account={"history_verified":False,"risk_data_verified":False,"equity":1000,"available_margin":1000,"positions":[],"orders":[]}
    with pytest.raises(HTTPException,match="daily trade activity is not verified") as error:
        main.external_risk_guard("DEMO",account,100,body)
    assert error.value.status_code==503


def test_fill_history_substitutes_for_failed_display_history_without_weakening_trade_limit(monkeypatch):
    monkeypatch.setattr(main.storage,"get_setting",lambda _key,default=None:default)
    monkeypatch.setattr(main.storage,"set_setting",lambda *_args,**_kwargs:None)
    today=int(main.datetime.now(main.timezone.utc).replace(hour=0,minute=0,second=0,microsecond=0).timestamp()*1000)+1000
    fills=[{"orderId":"entry-1","tradeId":"fill-1","time":today},{"orderId":"entry-1","tradeId":"fill-2","time":today+1}]
    account={"orders":[],"orders_verified":False,"fills":fills,"fills_verified":True,"risk_data_verified":True,
        "equity":1000,"available_margin":1000,"positions":[]}
    assert main.exchange_trades_today(account)==1
    assert main.exchange_trades_today({**account,"orders_verified":True})==0
    body=main.VSTOrder(symbol="BTC-USDT",side="LONG",quantity=0.001,stop_loss=99,take_profit=103,confirm_demo_order=True)
    main.external_risk_guard("DEMO",account,100,body)
    capped={**account,"fills":[{"orderId":str(i),"time":today} for i in range(10)]}
    with pytest.raises(HTTPException,match="daily trade limit"):
        main.external_risk_guard("DEMO",capped,100,body)


def test_timestamp_failure_resynchronizes_and_rebuilds_read_signature(monkeypatch):
    requests=[];sync_calls=[];ticks=iter([1_800_000_000_000_000_000,1_800_000_001_000_000_000])
    class FakeResponse:
        status_code=200
        is_error=False
        def __init__(self,payload):self.payload=payload
        def json(self):return self.payload
    class FakeClient:
        async def __aenter__(self):return self
        async def __aexit__(self,*_args):return False
        async def request(self,_method,url,**_kwargs):
            requests.append(dict(parse_qsl(url.split("?",1)[1])))
            if len(requests)==1:return FakeResponse({"code":109400,"msg":"timestamp is invalid"})
            return FakeResponse({"code":0,"data":{"orders":[]}})
    async def sync(force=False):
        sync_calls.append(force)
        client._server_time_offset_ms += 10 if force else 0
        return client._server_time_offset_ms
    monkeypatch.setattr("app.vst.time.time_ns",lambda:next(ticks))
    monkeypatch.setattr("app.vst.httpx.AsyncClient",lambda **_kwargs:FakeClient())
    client=BingXClient("key","secret","https://open-api-vst.bingx.com","BingX VST")
    monkeypatch.setattr(client,"sync_server_time",sync)
    result=asyncio.run(client.order_history())
    assert result=={"orders":[]}
    assert sync_calls==[False,True,False]
    assert len(requests)==2
    assert int(requests[1]["timestamp"])>int(requests[0]["timestamp"])
    assert requests[0]["signature"]!=requests[1]["signature"]


def test_order_history_validates_and_passes_seven_day_range():
    class CaptureClient(BingXClient):
        async def request(self,method,path,params=None):
            self.captured=(method,path,params)
            return []
    client=CaptureClient("key","secret","https://open-api-vst.bingx.com","BingX VST")
    start=1_800_000_000_000
    assert asyncio.run(client.order_history("BTC-USDT",1000,start,start+7*24*60*60*1000))==[]
    assert client.captured==("GET","/openApi/swap/v2/trade/allOrders",{
        "limit":1000,"symbol":"BTC-USDT","startTime":start,"endTime":start+7*24*60*60*1000})
    with pytest.raises(BingXAPIError,match="seven days"):
        asyncio.run(client.order_history(start_time=start,end_time=start+7*24*60*60*1000+1))
    with pytest.raises(BingXAPIError,match="supplied together"):
        asyncio.run(client.order_history(start_time=start))
    with pytest.raises(BingXAPIError,match="at or after"):
        asyncio.run(client.order_history(start_time=start+1,end_time=start))


def test_order_write_is_never_replayed_on_109500(monkeypatch):
    calls=[]
    class FakeResponse:
        status_code=200
        is_error=False
        def json(self):return {"code":109500,"msg":"Internal server error"}
    class FakeClient:
        async def __aenter__(self):return self
        async def __aexit__(self,*_args):return False
        async def request(self,*_args,**_kwargs):calls.append(1);return FakeResponse()
    monkeypatch.setattr("app.vst.httpx.AsyncClient",lambda **_kwargs:FakeClient())
    client=BingXClient("test-key","test-secret","https://open-api-vst.bingx.com","BingX VST")
    with pytest.raises(BingXAPIError,match="109500"):
        asyncio.run(client.request("POST","/openApi/swap/v2/trade/order",{
            "symbol":"BTC-USDT","side":"BUY","positionSide":"BOTH","type":"MARKET","quantity":"0.001",
            "clientOrderId":"safe-order-109500"}))
    assert len(calls)==1


def test_exchange_auth_failure_is_sanitized(monkeypatch):
    class FakeResponse:
        status_code = 200
        is_error = False

        def json(self):
            return {"code": 100413, "msg": "contains sensitive request details"}

    class FakeClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def request(self, *_args, **_kwargs):
            return FakeResponse()

    monkeypatch.setattr("app.vst.httpx.AsyncClient", lambda **_kwargs: FakeClient())
    client = BingXClient("private-key", "private-secret", "https://open-api-vst.bingx.com", "BingX VST")
    with pytest.raises(BingXAPIError, match="credentials, signature, or permissions") as error:
        asyncio.run(client.account_balance())
    assert "sensitive" not in str(error.value)


def test_exchange_ip_whitelist_error_has_specific_actionable_message(monkeypatch):
    class FakeResponse:
        status_code = 200
        is_error = False

        def json(self):
            return {"code": 100419, "msg": "private exchange response"}

    class FakeClient:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        async def request(self, *_args, **_kwargs):
            return FakeResponse()

    monkeypatch.setattr("app.vst.httpx.AsyncClient", lambda **_kwargs: FakeClient())
    client = BingXClient("private-key", "private-secret", "https://open-api-vst.bingx.com", "BingX VST")
    with pytest.raises(BingXAPIError, match="outbound IP.*not in the API key whitelist.*100419") as error:
        asyncio.run(client.account_balance())
    assert "private exchange response" not in str(error.value)


def test_109400_keeps_sanitized_exchange_message_and_blocks_identical_retries(monkeypatch):
    calls = []

    class FakeResponse:
        status_code = 200
        is_error = False

        def json(self):
            return {"code": 109400, "msg": "quantity precision mismatch apiKey=private-key signature=private-signature"}

    class FakeClient:
        async def __aenter__(self): return self
        async def __aexit__(self, *_args): return False
        async def request(self, *_args, **_kwargs):
            calls.append(1)
            return FakeResponse()

    monkeypatch.setattr("app.vst.httpx.AsyncClient", lambda **_kwargs: FakeClient())
    client = BingXClient("private-key", "private-signature", "https://open-api-vst.bingx.com", "BingX VST")
    params = {
        "symbol": "BTC-USDT", "side": "BUY", "positionSide": "BOTH", "type": "MARKET",
        "quantity": "0.001", "clientOrderId": "safe-order-1",
        "stopLoss": '{"type":"STOP_MARKET","stopPrice":90,"workingType":"MARK_PRICE"}',
        "takeProfit": '{"type":"TAKE_PROFIT_MARKET","stopPrice":110,"workingType":"MARK_PRICE"}',
    }
    with pytest.raises(BingXAPIError, match="109400.*quantity precision mismatch") as first:
        asyncio.run(client.request("POST", "/openApi/swap/v2/trade/order/test", params))
    assert "private-key" not in str(first.value)
    assert "private-signature" not in str(first.value)
    with pytest.raises(BingXAPIError, match="blocked an identical order request"):
        asyncio.run(client.request("POST", "/openApi/swap/v2/trade/order", {**params, "clientOrderId": "safe-order-2"}))
    assert len(calls) == 1


def test_order_validation_uses_contract_precision_and_one_way_mode_without_network():
    class RulesClient(BingXClient):
        def __init__(self):
            super().__init__("test-key", "test-secret", "https://open-api-vst.bingx.com", "BingX VST")
            self.sent = []
        async def position_mode(self): return {"dualSidePosition": "false"}
        async def contract_info(self, symbol):
            assert symbol == "BTC-USDT"
            return {"symbol": symbol, "status": 1, "apiStateOpen": "true", "quantityPrecision": 3, "pricePrecision": 2,
                    "tradeMinQuantity": "0.001", "tradeMinUSDT": "5", "maxLongLeverage": 50, "maxShortLeverage": 50}
        async def request(self, method, path, params=None):
            self.sent.append((method, path, params))
            return {"validated": True}

    client = RulesClient()
    result = asyncio.run(client.test_market_order("BTC-USDT", "BUY", "LONG", 0.0019, 90, 110,
                                                  "safe-order-1", reference_price=100000))
    assert result == {"validated": True}
    assert client.sent[0][2]["positionSide"] == "BOTH"
    assert client.sent[0][2]["quantity"] == "0.001"
    assert isinstance(__import__("json").loads(client.sent[0][2]["stopLoss"])["stopPrice"], (int, float))


def test_live_order_uses_authenticated_leverage_rules_before_setting_and_sending():
    class RulesClient(BingXClient):
        def __init__(self):
            super().__init__("test-key", "test-secret", "https://open-api.bingx.com", "BingX live")
            self.sent = []
        async def position_mode(self): return {"dualSidePosition": False}
        async def contract_info(self, symbol):
            return {"symbol": symbol, "status": 1, "apiStateOpen": "true", "quantityPrecision": 3, "pricePrecision": 2,
                    "tradeMinQuantity": "0.001", "tradeMinUSDT": "5"}
        async def request(self, method, path, params=None):
            self.sent.append((method, path, params))
            if method == "GET": return {"symbol": "BTC-USDT", "maxLongLeverage": 25, "maxShortLeverage": 20}
            return {"orderId": "mock-order"}

    client = RulesClient()
    result = asyncio.run(client.place_market_order("BTC-USDT", "BUY", "LONG", 0.12345, 900, 1100,
                                                    leverage=5, client_order_id="safe-order", reference_price=1000))
    assert result["orderId"] == "mock-order"
    assert client.sent[0] == ("GET", "/openApi/swap/v2/trade/leverage", {"symbol": "BTC-USDT"})
    assert client.sent[1][1] == "/openApi/swap/v2/trade/leverage"
    assert client.sent[1][2] == {"symbol": "BTC-USDT", "side": "BOTH", "leverage": 5}
    assert client.sent[2][1] == "/openApi/swap/v2/trade/order"
    assert client.sent[2][2]["quantity"] == "0.123"
    assert client.sent[2][2]["positionSide"] == "BOTH"


@pytest.mark.parametrize("base_url,environment", [
    ("https://open-api-vst.bingx.com", "BingX VST"),
    ("https://open-api.bingx.com", "BingX live"),
])
def test_contract_rules_use_selected_environment_public_endpoint_without_credentials(monkeypatch, base_url, environment):
    requests = []

    class FakeResponse:
        status_code = 200
        is_error = False
        def json(self):
            return {"code": 0, "data": [{"symbol": "BTC-USDT", "status": 1, "quantityPrecision": 3,
                    "pricePrecision": 1, "tradeMinQuantity": "0.001", "tradeMinUSDT": "5"}]}

    class FakeClient:
        async def __aenter__(self): return self
        async def __aexit__(self, *_args): return False
        async def get(self, url, **kwargs):
            requests.append((url, kwargs))
            return FakeResponse()

    monkeypatch.setattr("app.vst.httpx.AsyncClient", lambda **_kwargs: FakeClient())
    client = BingXClient("", "", base_url, environment)
    spec = asyncio.run(client.contract_info("BTC-USDT"))
    assert spec["quantityPrecision"] == 3
    assert requests[0][0] == f"{base_url}/openApi/swap/v2/quote/contracts?symbol=BTC-USDT"
    assert requests[0][1] == {}


def test_order_validation_fails_closed_for_invalid_mode_quantity_and_minimum_notional():
    class RulesClient(BingXClient):
        async def position_mode(self): return {"dualSidePosition": "unknown"}
        async def contract_info(self, symbol):
            return {"symbol": symbol, "status": 1, "quantityPrecision": 3, "pricePrecision": 2, "tradeMinQuantity": "0.001",
                    "tradeMinUSDT": "5", "maxLongLeverage": 50, "maxShortLeverage": 50}

    client = RulesClient("test-key", "test-secret", "https://open-api-vst.bingx.com", "BingX VST")
    with pytest.raises(BingXAPIError, match="position mode response was invalid"):
        asyncio.run(client.test_market_order("BTC-USDT", "BUY", "LONG", 0.001, 90, 110, reference_price=100000))
    with pytest.raises(BingXAPIError, match="order value must be at least 5 USDT"):
        asyncio.run(client.validate_market_order("BTC-USDT", "BUY", "LONG", 0.001, 90, 110, reference_price=100))
    with pytest.raises(BingXAPIError, match="uppercase BASE-QUOTE"):
        asyncio.run(client.validate_market_order("BTCUSDT", "BUY", "LONG", 0.001, 90, 110, reference_price=100000))


def test_live_and_vst_clients_cannot_be_misconfigured_to_cross_domains():
    with pytest.raises(ValueError, match="official environment endpoint"):
        BingXClient("live-key", "live-secret", "https://open-api-vst.bingx.com", "BingX live")


@pytest.mark.parametrize("params,message", [
    ({"symbol": "BTC-USDT", "side": "BUY", "positionSide": "BOTH", "type": "MARKET"}, "requires quantity"),
    ({"symbol": "BTCUSDT", "side": "BUY", "positionSide": "BOTH", "type": "MARKET", "quantity": 1}, "uppercase BASE-QUOTE"),
    ({"symbol": "BTC-USDT", "side": "BUY", "positionSide": "BOTH", "type": "STOP_MARKET", "quantity": 1}, "requires numeric stopPrice"),
])
def test_invalid_order_parameters_are_rejected_before_signing_or_network(params, message):
    client = BingXClient("", "", "https://open-api-vst.bingx.com", "BingX VST")
    with pytest.raises(BingXAPIError, match=message):
        asyncio.run(client.request("POST", "/openApi/swap/v2/trade/order", params))


@pytest.mark.parametrize("mode", ["DEMO", "LIVE"])
def test_manual_exchange_order_pipeline_uses_only_selected_client_without_real_requests(monkeypatch, mode):
    calls = {"vst": [], "live": []}
    async def record(kind, operation, *args, **kwargs):
        calls[kind].append((operation, args, kwargs))
        return {"orderId": f"{kind}-order"}
    for kind, client in (("vst", main.vst), ("live", main.live)):
        monkeypatch.setattr(client, "test_market_order", lambda *args, _kind=kind, **kwargs: record(_kind, "test", *args, **kwargs))
        monkeypatch.setattr(client, "place_market_order", lambda *args, _kind=kind, **kwargs: record(_kind, "place", *args, **kwargs))
    monkeypatch.setitem(main.state, "mode", mode)
    monkeypatch.setattr(main.settings, "enable_vst_orders", True)
    monkeypatch.setattr(main.settings, "enable_live_trading", True)
    monkeypatch.setattr(main, "fetch_klines", lambda *_args, **_kwargs: asyncio.sleep(0, result=__import__("pandas").DataFrame([{"close": 100.0}])))
    monkeypatch.setattr(main, "exchange_snapshot", lambda *_args, **_kwargs: asyncio.sleep(0, result={"equity": 1000, "available_margin": 1000, "positions": [], "orders": [], "trades": [], "open_orders": []}))
    monkeypatch.setattr(main, "external_risk_guard", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(main, "confirm_external_order", lambda _mode, _client, _symbol, _side, result, _client_id: asyncio.sleep(0, result=(result, {})))
    monkeypatch.setattr(main.storage, "reserve_exchange_order", lambda *_args: True)
    monkeypatch.setattr(main.storage, "get_setting", lambda _key, default=None: default)
    monkeypatch.setattr(main.storage, "set_setting", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(main.storage, "log_bot_event", lambda *_args, **_kwargs: None)
    body_args = {"symbol": "BTC-USDT", "side": "LONG", "quantity": 0.01, "stop_loss": 90.0, "take_profit": 130.0}
    if mode == "DEMO":
        body = main.VSTOrder(**body_args, confirm_demo_order=True)
        result = asyncio.run(main._vst_order_locked(body))
        selected, other = "vst", "live"
    else:
        body = main.LiveOrder(**body_args, confirm_live_order=True)
        result = asyncio.run(main._live_order_locked(body))
        selected, other = "live", "vst"
    assert result["confirmed"] is True
    assert [call[0] for call in calls[selected]] == ["test", "place"]
    assert calls[other] == []
    assert calls[selected][0][1][2] == "LONG"


def test_vst_order_schema_accepts_ticket_payload_and_rejects_empty_or_non_finite_prices():
    valid_payload = {
        "symbol": "BTC-USDT",
        "side": "LONG",
        "quantity": 0.001,
        "stop_loss": 46500.0,
        "take_profit": 47400.0,
        "confirm_demo_order": True,
    }
    order = main.VSTOrder.model_validate(valid_payload)
    assert order.model_dump() == {**valid_payload, "client_order_id": None}

    for field in ("quantity", "stop_loss", "take_profit"):
        for invalid in (0, float("nan"), float("inf")):
            with pytest.raises(ValidationError):
                main.VSTOrder.model_validate({**valid_payload, field: invalid})

    with pytest.raises(ValidationError):
        main.VSTOrder.model_validate({**valid_payload, "stop_loss": None})


@pytest.mark.parametrize(
    "quantity,stop_loss,expected_status",
    [
        (1.0, 46500.0, 400),  # exceeds configured leverage exposure
        (0.001, 45000.0, 400),  # exceeds configured per-trade risk budget
    ],
)
def test_vst_order_respects_risk_and_exposure_caps(monkeypatch, quantity, stop_loss, expected_status):
    monkeypatch.setattr(main.settings, "enable_vst_orders", True)
    monkeypatch.setitem(main.state, "mode", "DEMO")
    monkeypatch.setitem(main.prices, "BTC-USDT", 46956.3)

    async def fake_klines(*_args, **_kwargs):
        import pandas as pd
        return pd.DataFrame([{"close": 46956.3}])

    monkeypatch.setattr(main, "fetch_klines", fake_klines)
    monkeypatch.setattr(main, "exchange_snapshot", lambda *_args, **_kwargs: asyncio.sleep(0, result={"asset":"VST","balance":100,"equity":100,"unrealized_pnl":0,"positions":[],"trades":[]}))
    monkeypatch.setattr(main.storage, "get_setting", lambda _key, default=None: default)
    monkeypatch.setattr(main.storage, "set_setting", lambda *_args, **_kwargs: None)
    body = main.VSTOrder(
        symbol="BTC-USDT",
        side="LONG",
        quantity=quantity,
        stop_loss=stop_loss,
        take_profit=48000.0,
        confirm_demo_order=True,
    )
    with pytest.raises(HTTPException) as error:
        asyncio.run(main.vst_order(body))
    assert error.value.status_code == expected_status


def test_vst_order_bracket_error_includes_fresh_market_price(monkeypatch):
    monkeypatch.setattr(main.settings, "enable_vst_orders", True)
    monkeypatch.setitem(main.state, "mode", "DEMO")

    async def fake_klines(*_args, **_kwargs):
        import pandas as pd
        return pd.DataFrame([{"close": 46956.3}])

    monkeypatch.setattr(main, "fetch_klines", fake_klines)
    body = main.VSTOrder(
        symbol="BTC-USDT",
        side="LONG",
        quantity=0.001,
        stop_loss=47000.0,
        take_profit=48000.0,
        confirm_demo_order=True,
    )
    with pytest.raises(HTTPException) as error:
        asyncio.run(main.vst_order(body))
    assert error.value.status_code == 400
    assert error.value.detail == "LONG requires stop-loss < current price (46956.3) < take-profit"


def test_environment_switch_requires_live_confirmation_and_backend_gate(monkeypatch):
    monkeypatch.setitem(main.state, "mode", "PAPER")
    monkeypatch.setattr(main.settings, "enable_live_trading", False)
    class ConfiguredLive:
        configured = True
    monkeypatch.setattr(main, "live", ConfiguredLive())
    with pytest.raises(HTTPException) as no_confirmation:
        asyncio.run(main.switch_environment(main.EnvironmentSwitch(environment="LIVE", confirm_live=False)))
    assert no_confirmation.value.status_code == 400
    with pytest.raises(HTTPException) as disabled:
        asyncio.run(main.switch_environment(main.EnvironmentSwitch(environment="LIVE", confirm_live=True)))
    assert disabled.value.status_code == 403
    assert main.state["mode"] != "LIVE"


def test_exchange_snapshot_keeps_demo_and_live_account_data_separate(monkeypatch):
    class FakeClient:
        def __init__(self, asset, balance):
            self.asset = asset
            self.balance = balance

        async def account_balance(self):
            return [{"asset": self.asset, "balance": str(self.balance), "equity": str(self.balance), "unrealizedProfit": "0"}]

        async def positions(self):
            return [{"symbol": f"{self.asset}-PAIR", "positionAmt": "0.001"}]

        async def order_history(self, limit):
            return [{"orderId": int(self.balance)}]

        async def open_orders(self):
            return []

    monkeypatch.setattr(main, "environment_client", lambda mode: FakeClient("VST", 1000) if mode == "DEMO" else FakeClient("USDT", 2000))
    saved={}
    monkeypatch.setattr(main.storage,"get_setting",lambda key,default=None:saved.get(key,default))
    monkeypatch.setattr(main.storage,"set_setting",lambda key,value:saved.__setitem__(key,value))
    monkeypatch.setattr(main.storage,"log_bot_event",lambda *_args,**_kwargs:None)

    async def run():
        demo = await main.exchange_snapshot("DEMO", force=True)
        live = await main.exchange_snapshot("LIVE", force=True)
        assert demo["asset"] == "VST" and demo["balance"] == 1000
        assert live["asset"] == "USDT" and live["balance"] == 2000
        assert demo["positions"][0]["symbol"] != live["positions"][0]["symbol"]
        assert demo["trades"] != live["trades"]

    asyncio.run(run())


def test_demo_environment_switch_validates_connection_and_clears_old_market_cache(monkeypatch):
    monkeypatch.setitem(main.state, "mode", "PAPER")
    monkeypatch.setattr(main, "exchange_snapshot", lambda mode, force=False: asyncio.sleep(0, result={"asset": "VST", "balance": 1000, "equity": 1000, "unrealized_pnl": 0, "positions": [], "trades": []}))
    monkeypatch.setattr(main, "broadcast", lambda: asyncio.sleep(0))
    monkeypatch.setattr(main.storage, "set_setting", lambda *_args, **_kwargs: None)
    monkeypatch.setitem(main.prices, "BTC-USDT", 123.0)
    monkeypatch.setitem(main.market_cache, "BTC-USDT", object())
    result = asyncio.run(main.switch_environment(main.EnvironmentSwitch(environment="DEMO")))
    assert result["active"] == "DEMO"
    assert main.state["mode"] == "DEMO"
    assert main.prices == {}
    assert main.market_cache == {}


@pytest.mark.parametrize("mode", ["DEMO", "LIVE"])
def test_strategy_order_uses_only_selected_exchange_client(monkeypatch, mode):
    class FakeClient:
        def __init__(self):
            self.orders = []

        async def position_mode(self): return {"dualSidePosition": True}

        async def validate_market_order(self, _symbol, _side, _position_side, quantity, stop, target, _price):
            self.stop_loss, self.take_profit = stop, target
            return quantity, stop, target

        async def place_market_order(self, *args, **kwargs):
            self.orders.append((args, kwargs))
            return {"orderId": "entry-1"}

        async def test_market_order(self, *_args, **_kwargs):
            return {"validated": True}

        async def order_details(self, *_args, **_kwargs):
            return {"order":{"orderId":"entry-1","status": "FILLED", "executedQty": "0.9"}}

    client = FakeClient()
    monkeypatch.setitem(main.state, "mode", mode)
    monkeypatch.setattr(main.settings, "enable_vst_orders", True)
    monkeypatch.setattr(main.settings, "enable_live_trading", mode == "LIVE")
    monkeypatch.setattr(main, "environment_client", lambda selected: client if selected == mode else None)
    snapshots = [
        {"asset":"VST" if mode == "DEMO" else "USDT","balance":1000,"equity":1000,"available_margin":1000,"unrealized_pnl":0,"positions":[],"trades":[],"orders":[],"open_orders":[]},
        {"asset":"VST" if mode == "DEMO" else "USDT","balance":1000,"equity":1000,"available_margin":900,"unrealized_pnl":0,
         "positions":[{"symbol":"BTC-USDT","side":"LONG","positionSide":"LONG","positionAmt":"0.9","positionId":"p1"}],
         "trades":[],"orders":[],"open_orders":[{"symbol":"BTC-USDT","type":"STOP_MARKET"},{"symbol":"BTC-USDT","type":"TAKE_PROFIT_MARKET"}]},
    ]
    async def fake_snapshot(*_args, **_kwargs):
        snapshot = snapshots.pop(0)
        if snapshot["positions"]:
            snapshot["open_orders"] = [
                {"symbol":"BTC-USDT","positionSide":"LONG","status":"NEW","type":"STOP_MARKET","stopPrice":client.stop_loss},
                {"symbol":"BTC-USDT","positionSide":"LONG","status":"NEW","type":"TAKE_PROFIT_MARKET","stopPrice":client.take_profit},
            ]
        return snapshot
    monkeypatch.setattr(main, "exchange_snapshot", fake_snapshot)
    monkeypatch.setattr(main, "fetch_klines", lambda *_args, **_kwargs: asyncio.sleep(0, result=__import__("pandas").DataFrame([{"close":100.0}])))
    monkeypatch.setattr(main.storage, "get_setting", lambda _key, default=None: default)
    monkeypatch.setattr(main.storage, "set_setting", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(main.storage, "log_bot_event", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(main.storage, "reserve_strategy_entry", lambda *_args: True)
    monkeypatch.setitem(main.state, "safety_halt", False)
    assert asyncio.run(main.execute_strategy_order("BTC-USDT", {"signal":"LONG","atr":1.0,"stop_loss":99.0}, mode))
    assert len(client.orders) == 1
    assert client.orders[0][0][0] == "BTC-USDT"
    assert client.orders[0][1]["client_order_id"].startswith("qp")
    plan = main.build_position_plan("LONG",100,1,1000,99,risk_budget=1000*main.risk["risk_per_trade"],max_quantity=1000*main.risk["leverage"]/100)
    assert client.orders[0][0][3] == pytest.approx(plan["quantity"])
    assert client.orders[0][0][4] == pytest.approx(plan["stop_loss"])
    assert client.orders[0][0][5] == pytest.approx(plan["take_profit"])


def test_external_daily_trade_limit_counts_filled_and_partial_entries(monkeypatch):
    monkeypatch.setitem(main.state, "mode", "DEMO")
    monkeypatch.setattr(main.settings, "enable_vst_orders", True)
    monkeypatch.setattr(main.storage, "get_setting", lambda _key, default=None: default)
    monkeypatch.setattr(main.storage, "set_setting", lambda *_args, **_kwargs: None)
    now = int(main.datetime.now(main.timezone.utc).replace(hour=0,minute=0,second=0,microsecond=0).timestamp()*1000)+1000
    orders=[{"orderId":str(i),"type":"MARKET","status":"PARTIALLYFILLED" if i==0 else "FILLED","executedQty":"0.1","time":now} for i in range(10)]
    account={"equity":1000,"available_margin":1000,"positions":[],"orders":orders,"trades":[],"asset":"VST"}
    body=main.VSTOrder(symbol="BTC-USDT",side="LONG",quantity=0.001,stop_loss=99,take_profit=103,confirm_demo_order=True)
    with pytest.raises(HTTPException,match="daily trade limit") as error:
        main.external_risk_guard("DEMO",account,100,body)
    assert error.value.status_code==403


def test_shared_position_plan_targets_one_dollar_loss_and_three_dollar_profit():
    for side, price, stop in (("LONG",100,99),("SHORT",100,101)):
        plan=main.build_position_plan(side,price,1,1000,stop,risk_budget=1,target_profit_cash=3,max_quantity=100)
        assert plan["expected_loss"]==pytest.approx(1,abs=1e-9)
        assert plan["expected_profit"]==pytest.approx(3,abs=1e-9)


def test_bingx_nested_order_response_is_unwrapped_for_fill_confirmation():
    order=main.unwrap_exchange_order({"order":{"orderId":123,"clientOrderId":"safe-id","status":"FILLED","executedQty":"0.5"}})
    assert order=={"orderId":123,"clientOrderId":"safe-id","status":"FILLED","executedQty":"0.5"}


def test_strategy_order_stays_enabled_and_pauses_on_uncertain_fill(monkeypatch):
    class FakeClient:
        async def position_mode(self): return {"dualSidePosition": True}
        async def validate_market_order(self, _symbol, _side, _position_side, quantity, stop, target, _price):
            return quantity, stop, target
        async def test_market_order(self, *_args, **_kwargs): return {"validated":True}
        async def place_market_order(self, *_args, **kwargs):
            kwargs["before_submit"]()
            return {"orderId":"entry-uncertain"}
        async def order_details(self, *_args, **_kwargs): return {"status":"NEW","executedQty":"0"}
    client=FakeClient()
    monkeypatch.setitem(main.state,"mode","DEMO");monkeypatch.setitem(main.state,"safety_halt",False)
    monkeypatch.setitem(main.state,"running",True);monkeypatch.setitem(main.state,"bot_environment","DEMO")
    monkeypatch.setattr(main.settings,"enable_vst_orders",True)
    monkeypatch.setattr(main,"environment_client",lambda _mode:client)
    monkeypatch.setattr(main,"fetch_klines",lambda *_args,**_kwargs:asyncio.sleep(0,result=__import__("pandas").DataFrame([{"close":100.0}])))
    monkeypatch.setattr(main,"exchange_snapshot",lambda *_args,**_kwargs:asyncio.sleep(0,result={"equity":1000,"available_margin":1000,"positions":[],"orders":[],"trades":[],"open_orders":[]}))
    saved={}
    monkeypatch.setattr(main.storage,"get_setting",lambda key,default=None:saved.get(key,default))
    monkeypatch.setattr(main.storage,"set_setting",lambda key,value:saved.__setitem__(key,value))
    monkeypatch.setattr(main.storage,"log_bot_event",lambda *_args,**_kwargs:None)
    monkeypatch.setattr(main.storage,"reserve_strategy_entry",lambda *_args:True)
    with pytest.raises(BingXAPIError,match="not confirmed filled"):
        asyncio.run(main.execute_strategy_order("BTC-USDT",{"signal":"LONG","atr":1,"stop_loss":99,"candle_time":"one-candle"},"DEMO"))
    assert main.state["safety_halt"] is False
    assert main.state["running"] is True
    assert main.uncertain_orders("DEMO")[0]["client_order_id"].startswith("qpd")


def test_transient_account_failure_keeps_bot_running_and_blocks_entries(monkeypatch):
    monkeypatch.setitem(main.state,"mode","DEMO")
    monkeypatch.setitem(main.state,"running",True)
    monkeypatch.setitem(main.state,"bot_environment","DEMO")
    monkeypatch.setitem(main.state,"safety_halt",False)
    monkeypatch.setattr(main.storage,"log_bot_event",lambda *_args,**_kwargs:None)
    async def fail_snapshot(*_args,**_kwargs):raise HTTPException(502,"BingX VST request failed (code 109500)")
    monkeypatch.setattr(main,"exchange_snapshot",fail_snapshot)
    monkeypatch.setattr(main,"fetch_klines",lambda *_args,**_kwargs:asyncio.sleep(0,result=__import__("pandas").DataFrame([{"close":100.0}])))
    monkeypatch.setattr(main,"analyze_smc",lambda *_args,**_kwargs:{"signal":"LONG","price":100,"atr":1,"candle_time":"same-candle"})
    monkeypatch.setattr(main,"broadcast",lambda:asyncio.sleep(0))
    async def run_cycle():
        await main.cycle("DEMO")
    asyncio.run(run_cycle())
    assert main.state["running"] is True
    assert main.state["safety_halt"] is False
    assert main.state["connection_status"]["DEMO"]["status"]=="RECOVERING"


def test_uncertain_order_reconciliation_only_unpauses_after_terminal_status(monkeypatch):
    saved={"demo_uncertain_orders":[{"symbol":"BTC-USDT","side":"LONG","client_order_id":"qpd-ambiguous"}]}
    monkeypatch.setattr(main.storage,"get_setting",lambda key,default=None:saved.get(key,default))
    monkeypatch.setattr(main.storage,"set_setting",lambda key,value:saved.__setitem__(key,value))
    class FakeClient:
        status="NEW"
        async def order_details(self,*_args,**_kwargs):return {"status":self.status,"executedQty":"0"}
    client=FakeClient()
    account={"positions":[],"open_orders":[]}
    assert asyncio.run(main.reconcile_uncertain_orders("DEMO",client,account)) is False
    assert len(main.uncertain_orders("DEMO"))==1
    client.status="FILLED"
    assert asyncio.run(main.reconcile_uncertain_orders("DEMO",client,account)) is True
    assert main.uncertain_orders("DEMO")==[]


def test_strategy_order_does_not_retry_same_candle(monkeypatch):
    monkeypatch.setitem(main.state,"safety_halt",False)
    monkeypatch.setattr(main.storage,"log_bot_event",lambda *_args,**_kwargs:None)
    monkeypatch.setitem(main.last_entry_candle,"DEMO:BTC-USDT","same-candle")
    assert asyncio.run(main.execute_strategy_order("BTC-USDT",{"signal":"LONG","atr":1,"stop_loss":99,"candle_time":"same-candle"},"DEMO")) is False


def test_live_bot_start_requires_funded_exchange_account(monkeypatch):
    monkeypatch.setitem(main.state,"mode","LIVE");monkeypatch.setitem(main.state,"running",False)
    monkeypatch.setitem(main.state,"bot_environment","DEMO")
    monkeypatch.setitem(main.state,"bot_states",{mode:{"status":"STOPPED","error":None} for mode in main.BOT_ENVIRONMENTS})
    monkeypatch.setattr(main.settings,"enable_live_trading",True)
    monkeypatch.setattr(main,"exchange_snapshot",lambda *_args,**_kwargs:asyncio.sleep(0,result={"equity":0,"available_margin":0,"orders":[],"trades":[],"positions":[],"asset":"USDT"}))
    monkeypatch.setattr(main.storage,"log_bot_event",lambda *_args,**_kwargs:None)
    with pytest.raises(HTTPException,match="positive BingX equity and available margin") as error:
        asyncio.run(main.start_bot(main.BotStart(confirm_live_bot=True)))
    assert error.value.status_code==403


def test_saved_bot_stays_enabled_and_recovers_after_startup_account_outage(monkeypatch):
    saved_runtime={"active_environment":"DEMO","states":{
        "PAPER":{"status":"STOPPED","error":None},
        "DEMO":{"status":"RUNNING","error":None},
        "LIVE":{"status":"STOPPED","error":None},}}
    def get_setting(key,default=None):
        if key=="trading_environment":return "DEMO"
        if key=="max_open_positions_v5_migrated":return True
        if key=="bot_runtime":return saved_runtime
        if key.startswith("risk_") or key.startswith("last_entry_"):return default
        return default
    async def fail_snapshot(*_args,**_kwargs):raise HTTPException(502,"temporary account outage")
    async def idle_runner(_mode):await main.bot_stop_event.wait()
    async def no_op(*_args,**_kwargs):pass
    monkeypatch.setattr(main.storage,"init_db",lambda:None)
    monkeypatch.setattr(main.storage,"get_setting",get_setting)
    monkeypatch.setattr(main.storage,"set_setting",lambda *_args,**_kwargs:None)
    monkeypatch.setattr(main.storage,"close_db",lambda:None)
    monkeypatch.setattr(main.broker,"restore",lambda:None)
    monkeypatch.setattr(main,"close_market_client",no_op)
    monkeypatch.setattr(main,"exchange_snapshot",fail_snapshot)
    monkeypatch.setattr(main,"runner",idle_runner)
    monkeypatch.setattr(main.settings,"enable_vst_orders",True)
    monkeypatch.setattr(main.vst,"_api_key","test-key")
    monkeypatch.setattr(main.vst,"_secret","test-secret")
    monkeypatch.setattr(main,"bot_task",None)
    async def check():
        async with main.lifespan(main.app):
            assert main.state["running"] is True
            assert main.state["bot_environment"]=="DEMO"
            assert main.state["bot_states"]["DEMO"]["status"]=="RUNNING"
            assert main.state["connection_status"]["DEMO"]["status"]=="RECOVERING"
            assert main.state["risk_data_status"]["DEMO"]["verified"] is False
    asyncio.run(check())


def test_bot_start_stop_status_persists_and_environment_switch_is_blocked(monkeypatch):
    async def idle_runner(_mode):
        await main.bot_stop_event.wait()

    async def fake_risk():
        return {"trades_today": 0, "max_trades_per_day": 10}

    monkeypatch.setitem(main.state, "mode", "PAPER")
    monkeypatch.setitem(main.state, "running", False)
    monkeypatch.setitem(main.state, "bot_environment", None)
    monkeypatch.setitem(main.state, "bot_states", {mode: {"status": "STOPPED", "error": None} for mode in main.BOT_ENVIRONMENTS})
    monkeypatch.setattr(main, "bot_task", None)
    monkeypatch.setattr(main, "runner", idle_runner)
    monkeypatch.setattr(main, "get_risk", fake_risk)
    monkeypatch.setattr(main, "broadcast", lambda: asyncio.sleep(0))
    monkeypatch.setattr(main.storage, "set_setting", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(main.storage, "log_bot_event", lambda *_args, **_kwargs: None)

    async def flow():
        started = await main.start_bot(main.BotStart())
        assert started["running"] is True
        assert started["bot_environment"] == "PAPER"
        assert started["bot_states"]["PAPER"]["status"] == "RUNNING"

        with pytest.raises(HTTPException) as blocked:
            await main.switch_environment(main.EnvironmentSwitch(environment="DEMO"))
        assert blocked.value.status_code == 409

        stopped = await main.stop_bot()
        assert stopped["running"] is False
        assert stopped["bot_status"] == "STOPPED"
        assert stopped["bot_states"]["PAPER"]["status"] == "STOPPED"

    asyncio.run(flow())


def test_paper_cycle_opens_simulation_without_exchange_clients(monkeypatch):
    import pandas as pd

    opened = []
    async def fake_broadcast():
        return None
    def forbidden_exchange_client(*_args, **_kwargs):
        raise AssertionError("Paper mode must not select an exchange client")
    frame = pd.DataFrame([
        {"open":99.0,"high":101.0,"low":98.0,"close":100.0},
        {"open":100.0,"high":102.0,"low":99.0,"close":101.0},
    ])
    monkeypatch.setattr(main, "SYMBOLS", ["BTC-USDT"])
    monkeypatch.setitem(main.state, "mode", "PAPER")
    monkeypatch.setitem(main.state, "running", True)
    monkeypatch.setitem(main.state, "bot_environment", "PAPER")
    monkeypatch.setattr(main, "fetch_klines", lambda *_args, **_kwargs: asyncio.sleep(0, result=frame))
    monkeypatch.setattr(main, "fetch_market_context", lambda *_args, **_kwargs: asyncio.sleep(0, result={"fresh":False,"order_flow":{},"derivatives":{}}))
    monkeypatch.setattr(main, "analyze_smc", lambda *_args, **_kwargs: {"signal":"LONG","price":100.0,"atr":1.0,"candle_time":"paper-candle"})
    monkeypatch.setattr(main, "environment_client", forbidden_exchange_client)
    monkeypatch.setattr(main.broker, "open", lambda *args, **kwargs: opened.append((args, kwargs)) or {"id":1})
    monkeypatch.setattr(main.broker, "mark", lambda *_args, **_kwargs: [])
    monkeypatch.setattr(main.storage, "reserve_strategy_entry", lambda *_args: True)
    monkeypatch.setattr(main.storage, "get_setting", lambda _key, default=None: default)
    monkeypatch.setattr(main.storage, "set_setting", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(main.storage, "log_bot_event", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(main.storage, "save_equity", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(main, "broadcast", fake_broadcast)

    asyncio.run(main.cycle("PAPER"))
    assert len(opened) == 1
    assert opened[0][0][:3] == ("BTC-USDT", "LONG", 100.0)


def test_paper_cycle_isolates_pair_errors_and_records_traceback(monkeypatch, caplog):
    import pandas as pd

    symbols = ["FILL-USDT", "ATOM-USDT", "OP-USDT", "ARB-USDT"]
    frame = pd.DataFrame([
        {"time":i * 300_000,"open":100.0+i,"high":102.0+i,"low":99.0+i,"close":101.0+i,"volume":25.0}
        for i in range(5)
    ])
    audit = []
    decisions = []

    async def context_for(symbol, *_args, **_kwargs):
        if symbol == "ATOM-USDT":
            raise UnboundLocalError("reproduced nested sentiment cache failure")
        return {"symbol":symbol,"fresh":False,"order_flow":{},"derivatives":{}}

    def analyze_for_symbol(_h, _m, five_minute, _threshold, _rr, context):
        decisions.append(context["symbol"])
        return {"signal":"HOLD","price":float(five_minute.iloc[-1].close),"atr":1.0,"candle_time":"closed-candle"}

    async def no_op(*_args, **_kwargs):
        return None

    monkeypatch.setattr(main,"SYMBOLS",symbols)
    monkeypatch.setitem(main.state,"mode","PAPER")
    monkeypatch.setitem(main.state,"running",True)
    monkeypatch.setitem(main.state,"bot_environment","PAPER")
    monkeypatch.setitem(main.state,"signals",{})
    monkeypatch.setitem(main.state,"errors",[])
    monkeypatch.setattr(main,"fetch_klines",lambda *_args,**_kwargs:asyncio.sleep(0,result=frame))
    monkeypatch.setattr(main,"fetch_market_context",context_for)
    monkeypatch.setattr(main,"analyze_smc",analyze_for_symbol)
    monkeypatch.setattr(main.broker,"mark",lambda *_args,**_kwargs:[])
    monkeypatch.setattr(main.broker,"equity",lambda *_args,**_kwargs:100.0)
    monkeypatch.setattr(main.broker,"unrealized",lambda *_args,**_kwargs:0.0)
    monkeypatch.setattr(main.storage,"get_setting",lambda _key,default=None:default)
    monkeypatch.setattr(main.storage,"save_equity",lambda *_args,**_kwargs:None)
    monkeypatch.setattr(main.storage,"log_bot_event",lambda environment,category,message,symbol=None,details=None:audit.append({"environment":environment,"category":category,"message":message,"symbol":symbol,"details":details}))
    monkeypatch.setattr(main,"broadcast",no_op)

    asyncio.run(main.cycle("PAPER"))

    assert decisions == ["FILL-USDT", "OP-USDT", "ARB-USDT"]
    assert set(main.state["signals"]) == {"FILL-USDT", "OP-USDT", "ARB-USDT"}
    failure = next(event for event in audit if event["category"] == "DECISION_ERROR")
    assert failure["symbol"] == "ATOM-USDT"
    assert failure["details"]["exception_type"] == "UnboundLocalError"
    assert failure["details"]["function"] == "context_for"
    assert "reproduced nested sentiment cache failure" in failure["details"]["traceback"]
    assert "symbol=ATOM-USDT" in caplog.text


def test_live_order_endpoint_fails_closed_without_live_enable(monkeypatch):
    monkeypatch.setitem(main.state, "mode", "LIVE")
    monkeypatch.setattr(main.settings, "enable_live_trading", False)
    body = main.LiveOrder(symbol="BTC-USDT",side="LONG",quantity=0.001,stop_loss=90,take_profit=110,confirm_live_order=True)
    with pytest.raises(HTTPException) as error:
        asyncio.run(main.live_order(body))
    assert error.value.status_code == 403
