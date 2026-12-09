"""Authenticated BingX USDT-M perpetual clients with separate VST/live configs."""
import hashlib
import hmac
import json
import asyncio
import re
import time
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_UP
from urllib.parse import quote

import httpx

from .config import settings

VST_BASE = "https://open-api-vst.bingx.com"
LIVE_BASE = "https://open-api.bingx.com"
TIMEOUT_SECONDS = 10.0
MAX_READ_ATTEMPTS = 3
RETRYABLE_EXCHANGE_CODES = {"100500", "109500", "110500"}


class BingXAPIError(RuntimeError):
    """Safe, sanitized exchange error suitable for API responses."""

    def __init__(self, message: str, code: str | int | None = None):
        super().__init__(message)
        self.code = str(code) if code is not None else None


class BingXClient:
    def __init__(self, api_key: str, secret: str, base_url: str, environment: str):
        expected_base = {"BingX VST": VST_BASE, "BingX live": LIVE_BASE}.get(environment)
        if expected_base is None or base_url.rstrip("/") != expected_base:
            raise ValueError(f"Unsupported BingX API base URL for {environment}; use the official environment endpoint")
        self._api_key = api_key.strip()
        self._secret = secret.strip()
        self.base_url = base_url.rstrip("/")
        self.environment = environment
        self._contract_cache: dict[str, tuple[float, dict]] = {}
        self._invalid_order_requests: dict[str, float] = {}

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

    def _safe_exchange_message(self, value) -> str:
        message = str(value or "").replace("\r", " ").replace("\n", " ")
        for secret in (self._api_key, self._secret):
            if secret:
                message = message.replace(secret, "[redacted]")
        message = re.sub(
            r"(?i)(api[_ -]?key|secret(?:[_ -]?key)?|signature|authorization|access[_ -]?token|password)\s*[:=]\s*[^,;\s]+",
            r"\1=[redacted]", message,
        )
        message = re.sub(r"[\x00-\x1f\x7f]", " ", message)
        return " ".join(message.split())[:240]

    def _request_fingerprint(self, method: str, path: str, params: dict) -> str | None:
        if method.upper() != "POST" or path not in {
            "/openApi/swap/v2/trade/order", "/openApi/swap/v2/trade/order/test",
        }:
            return None
        safe_params = {key: value for key, value in params.items() if key not in {"clientOrderId", "timestamp", "recvWindow", "signature"}}
        raw = json.dumps([self.environment, "/openApi/swap/v2/trade/order", safe_params], sort_keys=True, separators=(",", ":"), default=str)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    def _check_order_retry_cooldown(self, fingerprint: str | None) -> None:
        if not fingerprint:
            return
        now = time.monotonic()
        self._invalid_order_requests = {key: until for key, until in self._invalid_order_requests.items() if until > now}
        if self._invalid_order_requests.get(fingerprint, 0) > now:
            raise BingXAPIError(f"{self.environment} blocked an identical order request for 60 seconds after BingX rejected its parameters (109400); change the invalid parameter before retrying", "109400")

    def _validate_order_request(self, method: str, path: str, params: dict) -> None:
        if method.upper() != "POST" or path not in {
            "/openApi/swap/v2/trade/order", "/openApi/swap/v2/trade/order/test",
        }:
            return
        symbol = params.get("symbol")
        if not re.fullmatch(r"[A-Z0-9]+-[A-Z0-9]+", str(symbol or "")):
            raise BingXAPIError(f"{self.environment} order symbol must use uppercase BASE-QUOTE format, such as BTC-USDT")
        if params.get("side") not in {"BUY", "SELL"}:
            raise BingXAPIError(f"{self.environment} order side must be BUY or SELL")
        order_type = params.get("type")
        if order_type not in {"MARKET", "LIMIT", "STOP_MARKET", "STOP", "TAKE_PROFIT_MARKET", "TAKE_PROFIT", "TRAILING_STOP_MARKET", "TRAILING_TP_SL"}:
            raise BingXAPIError(f"{self.environment} order type is not supported by the USDⓢ-M V2 order endpoint")
        if params.get("positionSide") not in {"BOTH", "LONG", "SHORT"}:
            raise BingXAPIError(f"{self.environment} positionSide must be BOTH (one-way) or LONG/SHORT (hedge mode)")
        if "quantity" in params:
            try:
                quantity = Decimal(str(params["quantity"]))
            except (InvalidOperation, TypeError, ValueError):
                raise BingXAPIError(f"{self.environment} order quantity must be a finite number greater than zero") from None
            if not quantity.is_finite() or quantity <= 0:
                raise BingXAPIError(f"{self.environment} order quantity must be a finite number greater than zero")
        elif order_type in {"MARKET", "LIMIT", "STOP", "STOP_MARKET", "TAKE_PROFIT", "TAKE_PROFIT_MARKET", "TRAILING_STOP_MARKET", "TRAILING_TP_SL"}:
            raise BingXAPIError(f"{self.environment} {order_type} order requires quantity")
        if order_type in {"LIMIT", "STOP", "TAKE_PROFIT"} and "price" not in params:
            raise BingXAPIError(f"{self.environment} {order_type} order requires price")
        if order_type in {"LIMIT", "STOP", "TAKE_PROFIT"} and params.get("timeInForce") not in {"GTC", "IOC", "FOK", "PostOnly"}:
            raise BingXAPIError(f"{self.environment} {order_type} order requires a supported timeInForce")
        if order_type in {"STOP_MARKET", "STOP", "TAKE_PROFIT_MARKET", "TAKE_PROFIT"}:
            try:
                stop_price = Decimal(str(params["stopPrice"]))
            except (KeyError, InvalidOperation, TypeError, ValueError):
                raise BingXAPIError(f"{self.environment} {order_type} order requires numeric stopPrice") from None
            if not stop_price.is_finite() or stop_price <= 0:
                raise BingXAPIError(f"{self.environment} {order_type} order requires numeric stopPrice greater than zero")
        if order_type in {"TRAILING_STOP_MARKET", "TRAILING_TP_SL"}:
            try:
                price_rate = Decimal(str(params["priceRate"]))
            except (KeyError, InvalidOperation, TypeError, ValueError):
                raise BingXAPIError(f"{self.environment} {order_type} order requires numeric priceRate") from None
            if not price_rate.is_finite() or not 0 < price_rate <= 1:
                raise BingXAPIError(f"{self.environment} {order_type} priceRate must be greater than zero and at most 1")
        if params.get("reduceOnly") in (True, "true", "True") and params.get("positionSide") != "BOTH":
            raise BingXAPIError(f"{self.environment} reduceOnly is supported only with positionSide BOTH; omit it in hedge mode")
        if params.get("closePosition") in (True, "true", "True") and (params.get("reduceOnly") in (True, "true", "True") or order_type not in {"STOP_MARKET", "TAKE_PROFIT_MARKET"}):
            raise BingXAPIError(f"{self.environment} closePosition requires STOP_MARKET or TAKE_PROFIT_MARKET and cannot be combined with reduceOnly")
        if params.get("clientOrderId") is not None:
            client_id = str(params["clientOrderId"])
            if not 1 <= len(client_id) <= 40 or not re.fullmatch(r"[A-Za-z0-9_-]+", client_id):
                raise BingXAPIError(f"{self.environment} clientOrderId must be 1–40 letters, numbers, underscores, or hyphens")
            if order_type not in {"MARKET", "LIMIT"}:
                raise BingXAPIError(f"{self.environment} clientOrderId is documented only for MARKET and LIMIT orders")
        for field, allowed_types in (
            ("stopLoss", {"STOP_MARKET", "STOP"}),
            ("takeProfit", {"TAKE_PROFIT_MARKET", "TAKE_PROFIT"}),
        ):
            if field not in params:
                continue
            try:
                item = json.loads(params[field]) if isinstance(params[field], str) else params[field]
                trigger = Decimal(str(item.get("stopPrice")))
            except (TypeError, ValueError, InvalidOperation, json.JSONDecodeError):
                raise BingXAPIError(f"{self.environment} {field} must be a JSON object with numeric stopPrice") from None
            if not isinstance(item, dict) or item.get("type") not in allowed_types or not trigger.is_finite() or trigger <= 0:
                raise BingXAPIError(f"{self.environment} {field} has an unsupported type or invalid stopPrice")
            if item.get("workingType", "MARK_PRICE") not in {"MARK_PRICE", "CONTRACT_PRICE"}:
                raise BingXAPIError(f"{self.environment} {field} workingType must be MARK_PRICE or CONTRACT_PRICE")
            if item.get("type") in {"STOP", "TAKE_PROFIT"}:
                try:
                    price = Decimal(str(item.get("price")))
                except (TypeError, ValueError, InvalidOperation):
                    raise BingXAPIError(f"{self.environment} {field} limit type requires numeric price") from None
                if not price.is_finite() or price <= 0:
                    raise BingXAPIError(f"{self.environment} {field} limit type requires numeric price greater than zero")

    async def contract_info(self, symbol: str) -> dict:
        if not re.fullmatch(r"[A-Z0-9]+-[A-Z0-9]+", symbol or ""):
            raise BingXAPIError(f"{self.environment} symbol must use uppercase BASE-QUOTE format, such as BTC-USDT")
        cached = self._contract_cache.get(symbol)
        now = time.monotonic()
        if cached and now - cached[0] < 300:
            return cached[1]
        # Contract metadata is public and has no timestamp, signature, or API-key header.
        try:
            async with httpx.AsyncClient(timeout=TIMEOUT_SECONDS, follow_redirects=False) as client:
                response = await client.get(f"{self.base_url}/openApi/swap/v2/quote/contracts?symbol={quote(symbol, safe='-')}")
        except httpx.TimeoutException:
            raise BingXAPIError(f"{self.environment} contract rules request timed out") from None
        except httpx.TransportError:
            raise BingXAPIError(f"{self.environment} contract rules request failed") from None
        try:
            payload = response.json()
        except (ValueError, json.JSONDecodeError):
            raise BingXAPIError(f"{self.environment} contract rules response was invalid (HTTP {response.status_code})") from None
        if not isinstance(payload, dict):
            raise BingXAPIError(f"{self.environment} contract rules response was invalid")
        code = payload.get("code")
        if response.is_error or code not in (0, "0", None):
            safe_msg = self._safe_exchange_message(payload.get("msg"))
            raise BingXAPIError(f"{self.environment} could not verify {symbol} contract rules (code {code or response.status_code}){': ' + safe_msg if safe_msg else ''}", code)
        rows = payload.get("data", [])
        if isinstance(rows, dict):
            rows = [rows]
        contract = next((row for row in rows if isinstance(row, dict) and row.get("symbol") == symbol), None) if isinstance(rows, list) else None
        if not contract:
            raise BingXAPIError(f"{self.environment} contract rules did not include supported symbol {symbol}")
        self._contract_cache[symbol] = (now, contract)
        return contract

    async def validate_market_order(self, symbol: str, side: str, position_side: str, quantity, stop_loss, take_profit, reference_price=None) -> tuple[str, str, str]:
        if not re.fullmatch(r"[A-Z0-9]+-[A-Z0-9]+", symbol or ""):
            raise BingXAPIError(f"{self.environment} symbol must use uppercase BASE-QUOTE format, such as BTC-USDT")
        if side not in {"BUY", "SELL"}:
            raise BingXAPIError(f"{self.environment} order side must be BUY or SELL")
        if position_side not in {"BOTH", "LONG", "SHORT"}:
            raise BingXAPIError(f"{self.environment} positionSide must be BOTH (one-way) or LONG/SHORT (hedge mode)")
        if position_side == "LONG" and side != "BUY" or position_side == "SHORT" and side != "SELL":
            raise BingXAPIError(f"{self.environment} opening side must match positionSide (BUY/LONG or SELL/SHORT)")
        try:
            qty = Decimal(str(quantity))
            stop = Decimal(str(stop_loss))
            target = Decimal(str(take_profit))
        except (InvalidOperation, TypeError, ValueError):
            raise BingXAPIError(f"{self.environment} quantity, stop-loss, and take-profit must be finite numbers") from None
        if not all(v.is_finite() and v > 0 for v in (qty, stop, target)):
            raise BingXAPIError(f"{self.environment} quantity, stop-loss, and take-profit must be finite numbers greater than zero")
        contract = await self.contract_info(symbol)
        if str(contract.get("status")) != "1" or str(contract.get("apiStateOpen", "true")).lower() == "false":
            raise BingXAPIError(f"{self.environment} {symbol} is not currently open for API trading")
        try:
            quantity_precision = int(contract["quantityPrecision"])
            price_precision = int(contract["pricePrecision"])
            if quantity_precision < 0 or quantity_precision > 18 or price_precision < 0 or price_precision > 18:
                raise ValueError
            quantity_quantum = Decimal(1).scaleb(-quantity_precision)
            price_quantum = Decimal(1).scaleb(-price_precision)
            normalized = qty.quantize(quantity_quantum, rounding=ROUND_DOWN)
            minimum = Decimal(str(contract.get("tradeMinQuantity", "0") or "0"))
            minimum_notional = Decimal(str(contract.get("tradeMinUSDT", "0") or "0"))
        except (KeyError, TypeError, ValueError, InvalidOperation):
            raise BingXAPIError(f"{self.environment} {symbol} contract quantity or price rules are incomplete; order was not sent") from None
        if normalized <= 0 or normalized < minimum:
            raise BingXAPIError(f"{self.environment} {symbol} quantity must be at least {minimum} with {quantity_precision} decimal places; received {qty}")
        # Round attached triggers toward entry so precision normalization cannot widen planned risk.
        stop_rounding = ROUND_UP if position_side == "LONG" else ROUND_DOWN
        target_rounding = ROUND_DOWN if position_side == "LONG" else ROUND_UP
        normalized_stop = stop.quantize(price_quantum, rounding=stop_rounding)
        normalized_target = target.quantize(price_quantum, rounding=target_rounding)
        if reference_price is not None:
            try:
                price = Decimal(str(reference_price))
            except (InvalidOperation, TypeError, ValueError):
                raise BingXAPIError(f"{self.environment} reference price is invalid; order was not sent") from None
            if not price.is_finite() or price <= 0:
                raise BingXAPIError(f"{self.environment} reference price is invalid; order was not sent")
            if position_side == "LONG" and not normalized_stop < price < normalized_target:
                raise BingXAPIError(f"{self.environment} LONG requires stop-loss < current price < take-profit after contract precision rounding")
            if position_side == "SHORT" and not normalized_target < price < normalized_stop:
                raise BingXAPIError(f"{self.environment} SHORT requires take-profit < current price < stop-loss after contract precision rounding")
        if reference_price is not None:
            if minimum_notional > 0 and normalized * price < minimum_notional:
                raise BingXAPIError(f"{self.environment} {symbol} order value must be at least {minimum_notional} USDT at the current price")
        return format(normalized, "f"), format(normalized_stop, "f"), format(normalized_target, "f")

    async def request(self, method: str, path: str, params: dict | None = None):
        params = params or {}
        self._validate_order_request(method, path, params)
        fingerprint = self._request_fingerprint(method, path, params)
        self._check_order_retry_cooldown(fingerprint)
        query = self._signed_query(params)
        headers = {"X-BX-APIKEY": self._api_key, "X-SOURCE-KEY": "BX-AI-SKILL"}
        # Reads are safe to retry. Never replay a write: a timeout or 5xx can
        # happen after BingX accepted it, so callers must reconcile by order ID.
        is_read = method.upper() in {"GET", "HEAD"}
        attempts = MAX_READ_ATTEMPTS if is_read else 1
        payload = None
        response = None
        code = None
        last_transport_error = None
        for attempt in range(attempts):
            try:
                async with httpx.AsyncClient(timeout=TIMEOUT_SECONDS, follow_redirects=False) as client:
                    response = await client.request(method, f"{self.base_url}{path}?{query}", headers=headers)
                try:
                    payload = response.json()
                except (ValueError, json.JSONDecodeError):
                    payload = None
                code = payload.get("code") if isinstance(payload, dict) else None
                retryable = (
                    is_read and attempt + 1 < attempts and (
                        code is not None and str(code) in RETRYABLE_EXCHANGE_CODES
                        or response.status_code >= 500
                        or payload is None and not response.is_error
                    )
                )
                if not retryable:
                    break
            except httpx.TimeoutException:
                last_transport_error = "timed out"
                if not is_read or attempt + 1 >= attempts:
                    outcome = "request timed out" if is_read else "request timed out; order outcome may be unknown"
                    raise BingXAPIError(f"{self.environment} {method.upper()} {path} {outcome}") from None
            except httpx.TransportError:
                last_transport_error = "network request failed"
                if not is_read or attempt + 1 >= attempts:
                    outcome = "network request failed" if is_read else "network request failed; order outcome may be unknown"
                    raise BingXAPIError(f"{self.environment} {method.upper()} {path} {outcome}") from None
            if attempt + 1 < attempts:
                await asyncio.sleep(min(0.25 * (2 ** attempt), 1.0))
        if last_transport_error and response is None:
            raise BingXAPIError(f"{self.environment} {last_transport_error}") from None
        if payload is None:
            if response and response.status_code in (401, 403):
                raise BingXAPIError(f"{self.environment} rejected the API credentials or permissions (HTTP {response.status_code})") from None
            raise BingXAPIError(f"{self.environment} returned an invalid response (HTTP {response.status_code if response else 'unknown'})") from None
        if not isinstance(payload, dict):
            raise BingXAPIError(f"{self.environment} returned an invalid response")
        code = payload.get("code")
        if code not in (0, "0", None):
            safe_msg = self._safe_exchange_message(payload.get("msg"))
            if str(code) == "109500":
                retry_note = "; read retries exhausted; safe to retry this read later" if is_read else "; do not replay the write until its clientOrderId has been reconciled"
                raise BingXAPIError(f"{self.environment} {method.upper()} {path} failed (code {code}){': ' + safe_msg if safe_msg else ''}{retry_note}", code)
            if str(code) == "109400":
                if fingerprint:
                    self._invalid_order_requests[fingerprint] = time.monotonic() + 60
                raise BingXAPIError(f"{self.environment} rejected {method.upper()} {path}: invalid request parameters (109400){': ' + safe_msg if safe_msg else ''}. Check symbol, required fields, order type, quantity precision/minimums, position mode, and millisecond timestamp.", code)
            if str(code) == "100419":
                raise BingXAPIError(
                    f"{self.environment} rejected the request because this server's outbound IP is not in the API key whitelist (code {code})"
                , code)
            if str(code) in {"100001", "100003", "100004", "100005", "100007", "100412", "100413", "100421"}:
                raise BingXAPIError(f"{self.environment} rejected the API credentials, signature, or permissions (code {code})", code)
            retry_note = "; BingX may be temporarily unavailable, retry the read later" if str(code) in RETRYABLE_EXCHANGE_CODES else ""
            raise BingXAPIError(f"{self.environment} request failed (code {code}){': ' + safe_msg if safe_msg else ''}{retry_note}", code)
        if response and response.is_error:
            raise BingXAPIError(f"{self.environment} returned HTTP {response.status_code}")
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

    async def leverage_info(self, symbol: str):
        if not re.fullmatch(r"[A-Z0-9]+-[A-Z0-9]+", symbol or ""):
            raise BingXAPIError(f"{self.environment} symbol must use uppercase BASE-QUOTE format, such as BTC-USDT")
        return await self.request("GET", "/openApi/swap/v2/trade/leverage", {"symbol": symbol})

    async def close_position(self, position_id: str):
        return await self.request("POST", "/openApi/swap/v1/trade/closePosition", {"positionId": str(position_id)})

    async def place_market_order(self, symbol, side, position_side, quantity, stop_loss, take_profit, leverage=2, client_order_id=None, reference_price=None, before_submit=None):
        mode = await self.position_mode()
        raw_mode = mode.get("dualSidePosition") if isinstance(mode, dict) else None
        if isinstance(raw_mode, bool):
            hedge = raw_mode
        elif isinstance(raw_mode, str) and raw_mode.strip().lower() in {"true", "false"}:
            hedge = raw_mode.strip().lower() == "true"
        else:
            raise BingXAPIError(f"{self.environment} position mode response was invalid; order was not sent")
        exchange_position_side = position_side if hedge else "BOTH"
        if hedge and position_side not in {"LONG", "SHORT"}:
            raise BingXAPIError(f"{self.environment} hedge mode requires positionSide LONG or SHORT")
        if not hedge and position_side not in {"BOTH", "LONG", "SHORT"}:
            raise BingXAPIError(f"{self.environment} one-way mode requires positionSide BOTH")
        quantity, stop_loss, take_profit = await self.validate_market_order(symbol, side, exchange_position_side, quantity, stop_loss, take_profit, reference_price)
        try:
            leverage_value = Decimal(str(leverage))
            if not leverage_value.is_finite() or leverage_value != leverage_value.to_integral_value():
                raise ValueError
            leverage = int(leverage_value)
        except (TypeError, ValueError):
            raise BingXAPIError(f"{self.environment} leverage must be a whole number") from None
        if leverage < 1:
            raise BingXAPIError(f"{self.environment} leverage must be a positive whole number")
        leverage_rules = await self.leverage_info(symbol)
        if not isinstance(leverage_rules, dict):
            raise BingXAPIError(f"{self.environment} {symbol} leverage limits could not be verified; order was not sent")
        try:
            max_leverage = int(leverage_rules.get("maxLongLeverage" if side == "BUY" else "maxShortLeverage", 0) or 0)
        except (TypeError, ValueError):
            max_leverage = 0
        if max_leverage < 1 or leverage > max_leverage:
            raise BingXAPIError(f"{self.environment} leverage must be between 1 and the {symbol} account maximum ({max_leverage or 'unavailable'})")
        await self.request("POST", "/openApi/swap/v2/trade/leverage", {
            "symbol": symbol, "side": exchange_position_side, "leverage": int(leverage),
        })
        params = {
            "symbol": symbol,
            "side": side,
            "positionSide": exchange_position_side,
            "type": "MARKET",
            "quantity": quantity,
            # BingX accepts these bracket fields on the opening order.
            "stopLoss": json.dumps({"type": "STOP_MARKET", "stopPrice": float(stop_loss), "workingType": "MARK_PRICE"}, separators=(",", ":")),
            "takeProfit": json.dumps({"type": "TAKE_PROFIT_MARKET", "stopPrice": float(take_profit), "workingType": "MARK_PRICE"}, separators=(",", ":")),
        }
        if client_order_id:
            params["clientOrderId"] = client_order_id
        if before_submit:
            before_submit()
        return await self.request("POST", "/openApi/swap/v2/trade/order", params)

    async def test_market_order(self, symbol, side, position_side, quantity, stop_loss, take_profit, client_order_id=None, reference_price=None):
        mode = await self.position_mode()
        raw_mode = mode.get("dualSidePosition") if isinstance(mode, dict) else None
        if isinstance(raw_mode, bool):
            hedge = raw_mode
        elif isinstance(raw_mode, str) and raw_mode.strip().lower() in {"true", "false"}:
            hedge = raw_mode.strip().lower() == "true"
        else:
            raise BingXAPIError(f"{self.environment} position mode response was invalid; order was not sent")
        exchange_position_side = position_side if hedge else "BOTH"
        if hedge and position_side not in {"LONG", "SHORT"}:
            raise BingXAPIError(f"{self.environment} hedge mode requires positionSide LONG or SHORT")
        if not hedge and position_side not in {"BOTH", "LONG", "SHORT"}:
            raise BingXAPIError(f"{self.environment} one-way mode requires positionSide BOTH")
        quantity, stop_loss, take_profit = await self.validate_market_order(symbol, side, exchange_position_side, quantity, stop_loss, take_profit, reference_price)
        params = {
            "symbol": symbol, "side": side, "positionSide": exchange_position_side,
            "type": "MARKET", "quantity": quantity,
            "stopLoss": json.dumps({"type":"STOP_MARKET","stopPrice":float(stop_loss),"workingType":"MARK_PRICE"},separators=(",",":")),
            "takeProfit": json.dumps({"type":"TAKE_PROFIT_MARKET","stopPrice":float(take_profit),"workingType":"MARK_PRICE"},separators=(",",":")),
        }
        if client_order_id:params["clientOrderId"]=client_order_id
        return await self.request("POST", "/openApi/swap/v2/trade/order/test", params)


def _secret_value(value) -> str:
    return value.get_secret_value() if hasattr(value, "get_secret_value") else str(value or "")


vst = BingXClient(_secret_value(settings.bingx_api_key), _secret_value(settings.bingx_secret_key), VST_BASE, "BingX VST")
live = BingXClient(_secret_value(settings.bingx_live_api_key), _secret_value(settings.bingx_live_secret_key), LIVE_BASE, "BingX live")
