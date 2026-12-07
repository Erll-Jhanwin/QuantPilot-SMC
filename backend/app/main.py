import asyncio, hashlib, hmac, json, secrets
from datetime import datetime, timezone
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field, SecretStr
from .config import settings, SYMBOLS
from .market import fetch_klines, close_client as close_market_client
from .strategy import analyze, analyze_smc, enrich
from .paper import broker
from . import storage
from .backtest import run_backtest
from .vst import vst

state={"running":False,"last_cycle":None,"errors":[],"signals":{},"mode":"PAPER"}
prices={}; market_cache={}; last_entry_candle={}; bot_task=None; clients:set[WebSocket]=set()
risk={"risk_per_trade":settings.risk_per_trade,"max_open_positions":settings.max_open_positions,"daily_loss_limit":settings.daily_loss_limit,"leverage":settings.leverage,"sl_atr_multiplier":settings.sl_atr_multiplier,"risk_reward":settings.risk_reward,"taker_fee_rate":settings.taker_fee_rate,"max_trades_per_day":settings.max_trades_per_day,"min_signal_score":settings.min_signal_score}

SESSION_COOKIE="quantpilot_session"
PUBLIC_AUTH_PATHS={"/api/auth/login","/api/auth/session"}

def auth_configured() -> bool:
    return bool(settings.admin_username.get_secret_value() and settings.admin_password.get_secret_value())

def session_cookie_options(request:Request) -> dict:
    forwarded_proto=request.headers.get("x-forwarded-proto","").split(",",1)[0].strip().lower()
    secure=(request.url.scheme=="https" or forwarded_proto=="https" or settings.app_env.lower() in {"production","prod"})
    return {"httponly":True,"secure":secure,"samesite":"none" if secure else "lax","path":"/"}

def session_digest(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()

def stored_session_digests() -> set[str]:
    saved=storage.get_setting('auth_sessions', [])
    if not isinstance(saved,list):
        return set()
    return {value for value in saved if isinstance(value,str)}

def has_session(token: str | None) -> bool:
    if not token:
        return False
    digest=session_digest(token)
    active_sessions=stored_session_digests()
    return any(hmac.compare_digest(digest, active) for active in active_sessions)

async def snapshot():
    unrealized=broker.unrealized(prices); equity=broker.equity(prices)
    broker._roll_day()
    risk_snapshot={**risk,"trades_today":broker.trades_today,"daily_realized_pnl":broker.realized_today,"daily_loss_limit_cash":settings.starting_balance*risk['daily_loss_limit'],"open_positions":len(broker.positions),"max_open_positions":risk['max_open_positions'],"risk_status":"BLOCKED" if broker.realized_today<=-(settings.starting_balance*risk['daily_loss_limit']) else "NORMAL"}
    market={}
    for symbol, frame in market_cache.items():
        if frame is not None and not frame.empty:
            enriched=enrich(frame).tail(120)
            market[symbol]=json.loads(enriched.to_json(orient='records'))
    return {"running":state['running'],"last_cycle":state['last_cycle'],"errors":state['errors'][-8:],"signals":state['signals'],"prices":prices,"balance":broker.balance,"equity":equity,"unrealized_pnl":unrealized,"positions":[p.__dict__ for p in broker.positions],"trades":storage.get_trades(100),"equity_history":storage.get_equity(500),"market":market,"paper_mode":True,"mode":state['mode'],"risk":risk_snapshot,"symbols":SYMBOLS,"trades_today":broker.trades_today,"max_trades_per_day":settings.max_trades_per_day}
async def broadcast():
    msg=await snapshot(); dead=[]
    for ws in list(clients):
        try: await ws.send_json(msg)
        except Exception: dead.append(ws)
    for ws in dead: clients.discard(ws)

async def cycle():
    for symbol in SYMBOLS:
        try:
            df_1h,df_15m,df_5m=await asyncio.gather(fetch_klines(symbol,'1h',300),fetch_klines(symbol,'15m',300),fetch_klines(symbol,'5m',500))
            market_cache[symbol]=df_5m
            signal=analyze_smc(df_1h,df_15m,df_5m,settings.min_signal_score,risk['risk_reward']); state['signals'][symbol]=signal
            if signal.get('price'): prices[symbol]=signal['price']
            if len(df_5m)>=2:
                closed=df_5m.iloc[-2]; broker.mark(symbol,float(closed.high),float(closed.low),float(closed.close))
            if state['running'] and state['mode']=='PAPER' and signal.get('signal') in ('LONG','SHORT'):
                candle_key=signal.get('candle_time')
                if candle_key and last_entry_candle.get(symbol)!=candle_key:
                    opened=broker.open(symbol,signal['signal'],signal['price'],signal['atr'],signal.get('reason'),signal.get('stop_loss'))
                    if opened:
                        last_entry_candle[symbol]=candle_key
                        storage.set_setting('last_entry_'+symbol,candle_key)
        except Exception as exc:
            state['errors'].append(f"{symbol}: {str(exc)}"); state['errors']=state['errors'][-40:]
    state['last_cycle']=datetime.now(timezone.utc).isoformat()
    storage.save_equity(broker.balance,broker.equity(prices),broker.unrealized(prices)); await broadcast()

async def runner():
    while True:
        try:
            await cycle()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            state['errors'].append(f"Bot cycle: {str(exc)}")
            state['errors']=state['errors'][-40:]
            try: await broadcast()
            except Exception: pass
        await asyncio.sleep(max(15,settings.poll_seconds))

@asynccontextmanager
async def lifespan(app:FastAPI):
    storage.init_db()
    # One-time migration: raise legacy 1/2-position defaults to five without
    # overwriting a user's later, intentional risk-control adjustment.
    if not storage.get_setting('max_open_positions_v5_migrated', False):
        saved_positions = storage.get_setting('risk_max_open_positions', None)
        if settings.max_open_positions < 5 or (saved_positions is not None and int(saved_positions) < 5):
            settings.max_open_positions = 5
            risk['max_open_positions'] = 5
            storage.set_setting('risk_max_open_positions', 5)
        storage.set_setting('max_open_positions_v5_migrated', True)
    for key in risk:
        saved=storage.get_setting('risk_'+key, None)
        if saved is not None:
            risk[key]=saved; setattr(settings,key,saved)
    broker.restore()
    for symbol in SYMBOLS:
        last_entry_candle[symbol]=storage.get_setting('last_entry_'+symbol,None)
    global bot_task
    state['running']=bool(storage.get_setting('bot_running', False))
    bot_task=asyncio.create_task(runner()) if state['running'] else None
    yield
    if bot_task and not bot_task.done(): bot_task.cancel()
    if bot_task:
        try: await bot_task
        except asyncio.CancelledError: pass
    await close_market_client()
    storage.close_db()
app=FastAPI(title='QuantPilot BingX Futures Bot',version='2.2.0',lifespan=lifespan)
@app.middleware("http")
async def require_dashboard_auth(request: Request, call_next):
    path=request.url.path
    protected_path=(path.startswith("/api/") and path not in PUBLIC_AUTH_PATHS) or path in {"/docs","/redoc","/openapi.json"}
    if protected_path and request.method != "OPTIONS":
        try:
            authenticated=has_session(request.cookies.get(SESSION_COOKIE))
        except Exception:
            return JSONResponse({"detail":"Authentication service temporarily unavailable"}, status_code=503)
        if not authenticated:
            return JSONResponse({"detail":"Authentication required"}, status_code=401)
        origin=request.headers.get("origin")
        if request.method in {"POST","PUT","PATCH","DELETE"} and origin:
            allowed={value.rstrip("/") for value in settings.parsed_cors_origins}
            if origin.rstrip("/") not in allowed:
                return JSONResponse({"detail":"Request origin is not allowed"}, status_code=403)
    return await call_next(request)

# Keep CORS outside the auth middleware so browsers can read 401 responses.
app.add_middleware(CORSMiddleware,allow_origins=settings.parsed_cors_origins,allow_credentials=True,allow_methods=['*'],allow_headers=['*'])

class LoginRequest(BaseModel):
    username: str
    password: SecretStr

@app.get('/api/auth/session')
async def auth_session(request:Request):
    try:
        authenticated=has_session(request.cookies.get(SESSION_COOKIE))
    except Exception:
        raise HTTPException(503,"Authentication service temporarily unavailable")
    return {"authenticated":authenticated,"configured":auth_configured()}

@app.post('/api/auth/login')
async def login(body:LoginRequest, request:Request, response:Response):
    if not auth_configured():
        raise HTTPException(503,"Admin credentials are not configured on the backend")
    username_ok=hmac.compare_digest(body.username,settings.admin_username.get_secret_value())
    password_ok=hmac.compare_digest(body.password.get_secret_value(),settings.admin_password.get_secret_value())
    if not (username_ok and password_ok):
        raise HTTPException(401,"Invalid username or password")
    token=secrets.token_urlsafe(32)
    try:
        active_sessions=stored_session_digests()
        active_sessions.add(session_digest(token))
        storage.set_setting('auth_sessions', sorted(active_sessions))
    except Exception:
        raise HTTPException(503,"Authentication service temporarily unavailable")
    response.set_cookie(SESSION_COOKIE,token,**session_cookie_options(request))
    return {"authenticated":True}

@app.post('/api/auth/logout')
async def logout(request:Request):
    token=request.cookies.get(SESSION_COOKIE)
    if token:
        try:
            active_sessions=stored_session_digests()
            active_sessions.discard(session_digest(token))
            storage.set_setting('auth_sessions', sorted(active_sessions))
        except Exception:
            raise HTTPException(503,"Authentication service temporarily unavailable")
    response=JSONResponse({"authenticated":False})
    response.delete_cookie(SESSION_COOKIE,**session_cookie_options(request))
    return response

class RiskUpdate(BaseModel):
    risk_per_trade:float|None=Field(None,gt=0,le=0.02)
    max_open_positions:int|None=Field(None,ge=1,le=5)
    daily_loss_limit:float|None=Field(None,gt=0,le=0.02)
    max_trades_per_day:int|None=Field(None,ge=1,le=10)
    min_signal_score:int|None=Field(None,ge=60,le=100)
    leverage:float|None=Field(None,ge=1,le=5)
    sl_atr_multiplier:float|None=Field(None,gt=0.25,le=5)
    risk_reward:float|None=Field(None,gt=0.5,le=5)
    taker_fee_rate:float|None=Field(None,ge=0,le=0.01)
class VSTOrder(BaseModel):
    symbol:str; side:str; quantity:float=Field(gt=0); stop_loss:float=Field(gt=0); take_profit:float=Field(gt=0); confirm_demo_order:bool=False

@app.get('/api/health')
async def health(): return {"ok":True,"mode":"PAPER","vst_configured":vst.configured,"live_trading":"disabled"}
@app.get('/api/status')
async def status(): return await snapshot()
@app.get('/api/market')
async def market():
    # Serve the most recent scan cache instead of issuing one exchange request per pair.
    missing=[s for s in SYMBOLS if s not in market_cache]
    if missing:
        frames=await asyncio.gather(*(fetch_klines(s,settings.timeframe,500) for s in missing),return_exceptions=True)
        for symbol, frame in zip(missing,frames):
            if not isinstance(frame,Exception): market_cache[symbol]=frame
    out={}
    for symbol in SYMBOLS:
        frame=market_cache.get(symbol)
        if frame is not None:
            out[symbol]=json.loads(enrich(frame).tail(120).to_json(orient='records'))
    return out
@app.get('/api/market/{symbol}/detail')
async def market_detail(symbol:str):
    if symbol not in SYMBOLS:
        raise HTTPException(400,'Unsupported symbol')
    try:
        df_5m=market_cache.get(symbol)
        signal=state['signals'].get(symbol)
        if df_5m is None or signal is None:
            df_1h,df_15m,df_5m=await asyncio.gather(fetch_klines(symbol,'1h',300),fetch_klines(symbol,'15m',300),fetch_klines(symbol,'5m',500))
            signal=analyze_smc(df_1h,df_15m,df_5m,settings.min_signal_score,risk['risk_reward'])
            market_cache[symbol]=df_5m; state['signals'][symbol]=signal
            if signal.get('price') is not None: prices[symbol]=signal['price']
        candles=enrich(df_5m).tail(120)
        return {'symbol':symbol,'signal':signal,'price':prices.get(symbol),
                'candles':json.loads(candles.to_json(orient='records')),
                'updated_at':datetime.now(timezone.utc).isoformat(),
                'timeframe':'5m','confirmation_source':'latest closed candle'}
    except Exception as exc:
        raise HTTPException(502,f'Market detail unavailable for {symbol}: {exc}')

@app.post('/api/bot/start')
async def start_bot():
    if not state['running']:
        state['running']=True
        storage.set_setting('bot_running', True)
    global bot_task
    if bot_task is None or bot_task.done():
        bot_task=asyncio.create_task(runner())
    return {"running":True,"mode":state['mode'],"trades_today":broker.trades_today,"max_trades_per_day":settings.max_trades_per_day}
@app.post('/api/bot/stop')
async def stop_bot():
    state['running']=False
    storage.set_setting('bot_running', False)
    global bot_task
    if bot_task and not bot_task.done():
        bot_task.cancel()
        try: await bot_task
        except asyncio.CancelledError: pass
    bot_task=None
    await broadcast()
    return {"running":False,"mode":state['mode'],"trades_today":broker.trades_today,"max_trades_per_day":settings.max_trades_per_day}
@app.post('/api/bot/scan')
async def scan_now(): await cycle(); return await snapshot()
@app.get('/api/positions')
async def positions(): return [p.__dict__ for p in broker.positions]
@app.get('/api/trades')
async def trades(limit:int=500): return storage.get_trades(max(1,min(limit,1000)))
@app.get('/api/equity')
async def equity(): return storage.get_equity(500)
@app.get('/api/strategy')
async def strategy(): return {"signals":state['signals'],"timeframes":{"trend":"1h","setup":"15m","entry":"5m"},"definitions":{"trend":"1H EMA 50/200 and price alignment","liquidity":"5M swing liquidity sweep","structure":"5M market structure shift / BOS","displacement":"ATR-scaled directional candle","fvg":"Three-candle fair value gap","order_block":"Recent opposing candle proxy","premium_discount":"15M dealing range equilibrium"},"threshold":settings.min_signal_score}
@app.get('/api/risk')
async def get_risk():
    broker._roll_day()
    return {**risk,"trades_today":broker.trades_today,"daily_realized_pnl":broker.realized_today,"daily_loss_limit_cash":settings.starting_balance*risk['daily_loss_limit'],"open_positions":len(broker.positions),"max_open_positions":risk['max_open_positions'],"risk_status":"BLOCKED" if broker.realized_today<=-(settings.starting_balance*risk['daily_loss_limit']) else "NORMAL"}
@app.put('/api/risk')
async def update_risk(body:RiskUpdate):
    for k,v in body.model_dump(exclude_none=True).items():
        risk[k]=v; setattr(settings,k,v); storage.set_setting('risk_'+k,v)
    return await get_risk()
@app.post('/api/backtest/{symbol}')
async def backtest(symbol:str,limit:int=1000):
    if symbol not in SYMBOLS: raise HTTPException(400,'Unsupported symbol')
    df=await fetch_klines(symbol,settings.timeframe,min(max(limit,300),1500))
    return run_backtest(df,settings.starting_balance,risk['risk_per_trade'],risk['taker_fee_rate'],risk['leverage'],risk['sl_atr_multiplier'],risk['risk_reward'])
@app.get('/api/vst/status')
async def vst_status(): return {"configured":vst.configured,"environment":"VST TESTNET","base_url":"https://open-api-vst.bingx.com","orders_enabled":settings.enable_vst_orders,"live_trading_supported":False,"key_hint":(vst.api_key[:4]+'…'+vst.api_key[-3:] if vst.api_key else None)}
@app.post('/api/vst/test')
async def vst_test():
    try: return {"ok":True,"environment":"VST TESTNET","balance":await vst.account_balance()}
    except Exception as e: raise HTTPException(400,str(e))
@app.get('/api/vst/positions')
async def vst_positions():
    try: return await vst.positions()
    except Exception as e: raise HTTPException(400,str(e))
@app.post('/api/vst/order')
async def vst_order(body:VSTOrder):
    if not settings.enable_vst_orders: raise HTTPException(403,'VST order placement is disabled. Set ENABLE_VST_ORDERS=true in backend/.env to explicitly enable simulated orders.')
    if not body.confirm_demo_order: raise HTTPException(400,'Explicit demo-order confirmation is required')
    if body.symbol not in SYMBOLS or body.side not in ('LONG','SHORT'): raise HTTPException(400,'Unsupported symbol or side')
    if body.side=='LONG' and not (body.stop_loss<body.take_profit): raise HTTPException(400,'LONG requires stop-loss below take-profit')
    if body.side=='SHORT' and not (body.stop_loss>body.take_profit): raise HTTPException(400,'SHORT requires stop-loss above take-profit')
    try:
        result=await vst.place_market_order(body.symbol,'BUY' if body.side=='LONG' else 'SELL',body.side,body.quantity,body.stop_loss,body.take_profit,risk['leverage'])
        return {"accepted":True,"environment":"VST TESTNET","result":result,"note":"Order acceptance is not proof of fill. Reconcile against VST positions and order history."}
    except Exception as e: raise HTTPException(400,str(e))
@app.websocket('/ws')
async def websocket_endpoint(ws:WebSocket):
    try:
        authenticated=has_session(ws.cookies.get(SESSION_COOKIE))
    except Exception:
        await ws.close(code=1013,reason="Authentication service temporarily unavailable")
        return
    if not authenticated:
        await ws.close(code=4401,reason="Authentication required")
        return
    await ws.accept(); clients.add(ws)
    try:
        await ws.send_json(await snapshot())
        while True: await ws.receive_text()
    except WebSocketDisconnect: clients.discard(ws)
