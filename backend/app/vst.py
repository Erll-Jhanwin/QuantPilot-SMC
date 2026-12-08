"""Authenticated BingX USDT-M perpetual clients with separate VST/live configs."""
import hashlib
import hmac
import json
import time
from urllib.parse import quote

import httpx

from .config import settings

VST_BASE = "https://open-api-vst.bingx.com"
LIVE_BASE = "https://open-api.bingx.com"
TIMEOUT_SECONDS = 10.0


class BingXAPIError(RuntimeError):
    """Safe, sanitized exchange error suitable for API responses."""


class BingXClient:
    def __init__(self, api_key: str, secret: str, base_url: str, environment: str):
        self._api_key = api_key.strip()
        self._secret = secret.strip()
        self.base_url = base_url.rstrip("/")
        self.environment = environment

    @property
    def configured(self) -> bool:
        return bool(self._api_key and self._secret)

    def _signed_query(self, params: dict) -> str:
        if not self.configured:
            raise BingXAPIError(f"{self.environment} API credentials are not configured")
        data = {**params, "timestamp": int(time.time() * 1000), "recvWindow": 5000}
        canonical = "&".join(f"{key}={value}" for key, value in sorted(data.items()))
        signature = hmac.new(self._secret.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()
        query = "&".join(
            f"{key}={quote(str(value), safe='-_.~')}" if any(char in str(value) for char in "[{\"") else f"{key}={value}"
            for key, value in sorted(data.items())
        )
        return f"{query}&signature={signature}"

    async def request(self, method: str, path: str, params: dict | None = None):
        query = self._signed_query(params or {})
        headers = {"X-BX-APIKEY": self._api_key, "X-SOURCE-KEY": "BX-AI-SKILL"}
        # Keep credentials and exchange response bodies out of exceptions/logs.
        try:
            async with httpx.AsyncClient(timeout=TIMEOUT_SECONDS, follow_redirects=False) as client:
                response = await client.request(method, f"{self.base_url}{path}?{query}", headers=headers)
        except httpx.TimeoutException as exc:
            raise BingXAPIError(f"{self.environment} request timed out") from exc
        except httpx.TransportError as exc:
            raise BingXAPIError(f"{self.environment} network request failed") from exc
        if response.status_code in (401, 403):
            raise BingXAPIError(f"{self.environment} rejected the API credentials or permissions")
        if response.is_error:
            raise BingXAPIError(f"{self.environment} returned HTTP {response.status_code}")
        try:
            payload = response.json()
        except (ValueError, json.JSONDecodeError) as exc:
            raise BingXAPIError(f"{self.environment} returned an invalid response") from exc
        if not isinstance(payload, dict):
            raise BingXAPIError(f"{self.environment} returned an invalid response")
        code = payload.get("code")
        if code not in (0, "0", None):
            if str(code) == "100419":
                raise BingXAPIError(
                    f"{self.environment} rejected the request because this server's outbound IP is not in the API key whitelist (code {code})"
                )
            if str(code) in {"100001", "100003", "100004", "100005", "100007", "100412", "100413", "100421"}:
                raise BingXAPIError(f"{self.environment} rejected the API credentials, signature, or permissions (code {code})")
            raise BingXAPIError(f"{self.environment} request failed (code {code})")
        return payload.get("data", payload)

    async def account_balance(self):
        return await self.request("GET", "/openApi/swap/v3/user/balance")

    async def positions(self):
        return await self.request("GET", "/openApi/swap/v2/user/positions")

    async def open_orders(self, symbol: str | None = None):
        params = {"symbol": symbol} if symbol else {}
        return await self.request("GET", "/openApi/swap/v2/trade/openOrders", params)

    async def order_history(self, symbol: str | None = None, limit: int = 500):
        params = {"limit": min(max(int(limit), 1), 500)}
        if symbol:
            params["symbol"] = symbol
        return await self.request("GET", "/openApi/swap/v2/trade/allOrders", params)

    async def order_details(self, symbol: str, order_id: str | int | None = None, client_order_id: str | None = None):
        params = {"symbol": symbol}
        if order_id is not None:
            params["orderId"] = order_id
        if client_order_id:
            params["clientOrderId"] = client_order_id
        if order_id is None and not client_order_id:
            raise BingXAPIError(f"{self.environment} order lookup requires an order identifier")
        return await self.request("GET", "/openApi/swap/v2/trade/order", params)

    async def fill_history(self, start_ts: int, end_ts: int, currency: str = "USDT"):
        return await self.request("GET", "/openApi/swap/v2/trade/allFillOrders", {
            "tradingUnit": "COIN", "startTs": int(start_ts), "endTs": int(end_ts), "currency": currency,
        })

    async def position_mode(self):
        return await self.request("GET", "/openApi/swap/v1/positionSide/dual")

    async def close_position(self, position_id: str):
        return await self.request("POST", "/openApi/swap/v1/trade/closePosition", {"positionId": str(position_id)})

    async def place_market_order(self, symbol, side, position_side, quantity, stop_loss, take_profit, leverage=2, client_order_id=None):
        mode = await self.position_mode()
        hedge = bool(mode.get("dualSidePosition", False)) if isinstance(mode, dict) else False
        exchange_position_side = position_side if hedge else "BOTH"
        await self.request("POST", "/openApi/swap/v2/trade/leverage", {
            "symbol": symbol, "side": exchange_position_side, "leverage": int(leverage),
        })
        params = {
            "symbol": symbol,
            "side": side,
            "positionSide": exchange_position_side,
            "type": "MARKET",
            "quantity": format(float(quantity), ".12f").rstrip("0").rstrip("."),
            # BingX accepts these bracket fields on the opening order.
            "stopLoss": json.dumps({"type": "STOP_MARKET", "stopPrice": float(stop_loss), "workingType": "MARK_PRICE"}, separators=(",", ":")),
            "takeProfit": json.dumps({"type": "TAKE_PROFIT_MARKET", "stopPrice": float(take_profit), "workingType": "MARK_PRICE"}, separators=(",", ":")),
        }
        if client_order_id:
            params["clientOrderId"] = client_order_id
        return await self.request("POST", "/openApi/swap/v2/trade/order", params)

    async def test_market_order(self, symbol, side, position_side, quantity, stop_loss, take_profit, client_order_id=None):
        mode = await self.position_mode()
        hedge = bool(mode.get("dualSidePosition", False)) if isinstance(mode, dict) else False
        exchange_position_side = position_side if hedge else "BOTH"
        params = {
            "symbol": symbol, "side": side, "positionSide": exchange_position_side,
            "type": "MARKET", "quantity": format(float(quantity), ".12f").rstrip("0").rstrip("."),
            "stopLoss": json.dumps({"type":"STOP_MARKET","stopPrice":float(stop_loss),"workingType":"MARK_PRICE"},separators=(",",":")),
            "takeProfit": json.dumps({"type":"TAKE_PROFIT_MARKET","stopPrice":float(take_profit),"workingType":"MARK_PRICE"},separators=(",",":")),
        }
        if client_order_id:params["clientOrderId"]=client_order_id
        return await self.request("POST", "/openApi/swap/v2/trade/order/test", params)


def _secret_value(value) -> str:
    return value.get_secret_value() if hasattr(value, "get_secret_value") else str(value or "")


vst = BingXClient(_secret_value(settings.bingx_api_key), _secret_value(settings.bingx_secret_key), VST_BASE, "BingX VST")
live = BingXClient(_secret_value(settings.bingx_live_api_key), _secret_value(settings.bingx_live_secret_key), LIVE_BASE, "BingX live")
