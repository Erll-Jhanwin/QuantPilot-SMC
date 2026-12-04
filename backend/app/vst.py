"""BingX VST (simulated futures) client. Live environment is intentionally not supported."""
import hashlib, hmac, time
from urllib.parse import urlencode
import httpx
from .config import settings

VST_BASE = "https://open-api-vst.bingx.com"

class BingXVST:
    def __init__(self):
        self.api_key=settings.bingx_api_key.strip(); self.secret=settings.bingx_secret_key.strip()
    @property
    def configured(self): return bool(self.api_key and self.secret)
    def _signed(self, params):
        data={**params,"timestamp":int(time.time()*1000)}
        canonical='&'.join(f"{k}={data[k]}" for k in sorted(data))
        signature=hmac.new(self.secret.encode(),canonical.encode(),hashlib.sha256).hexdigest()
        return data,signature
    async def request(self,method,path,params=None):
        if not self.configured: raise RuntimeError("Add BINGX_API_KEY and BINGX_SECRET_KEY to backend/.env first")
        data,sig=self._signed(params or {})
        headers={"X-BX-APIKEY":self.api_key,"X-SOURCE-KEY":"BX-AI-SKILL"}
        url=f"{VST_BASE}{path}"
        async with httpx.AsyncClient(timeout=10,follow_redirects=False) as client:
            if method=='GET':
                response=await client.get(url,params={**data,"signature":sig},headers=headers)
            else:
                # Do not automatically retry a write: a timeout may have an unknown outcome.
                response=await client.request(method,url,content=urlencode({**data,"signature":sig}),headers={**headers,"Content-Type":"application/x-www-form-urlencoded"})
        response.raise_for_status(); payload=response.json()
        if payload.get('code') not in (0,'0',None): raise RuntimeError(f"BingX VST error {payload.get('code')}: {payload.get('msg','Unknown error')}")
        return payload.get('data',payload)
    async def account_balance(self): return await self.request('GET','/openApi/swap/v3/user/balance')
    async def positions(self): return await self.request('GET','/openApi/swap/v2/user/positions')
    async def position_mode(self): return await self.request('GET','/openApi/swap/v1/positionSide/dual')
    async def place_market_order(self,symbol,side,position_side,quantity,stop_loss,take_profit,leverage=2):
        mode=await self.position_mode()
        hedge=bool(mode.get('dualSidePosition',False)) if isinstance(mode,dict) else False
        exchange_side=position_side if hedge else 'BOTH'
        await self.request('POST','/openApi/swap/v2/trade/leverage',{"symbol":symbol,"side":exchange_side,"leverage":int(leverage)})
        params={"symbol":symbol,"side":side,"positionSide":exchange_side,"type":"MARKET","quantity":quantity,"recvWindow":5000,
          "stopLoss":'{"type":"STOP_MARKET","stopPrice":'+str(stop_loss)+',"workingType":"MARK_PRICE"}',
          "takeProfit":'{"type":"TAKE_PROFIT_MARKET","stopPrice":'+str(take_profit)+',"workingType":"MARK_PRICE"}'}
        return await self.request('POST','/openApi/swap/v2/trade/order',params)

vst=BingXVST()
