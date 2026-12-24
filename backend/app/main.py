import asyncio, hashlib, hmac, json, logging, math, secrets, time, traceback
from datetime import datetime, timezone, date
from contextlib import asynccontextmanager
from typing import Literal
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field, SecretStr
from .config import settings, SYMBOLS
from .market import fetch_klines, fetch_market_context, close_client as close_market_client, BASE_URL as LIVE_MARKET_BASE
from .strategy import analyze, analyze_smc, enrich
from .paper import broker, build_position_plan
from . import storage
from .backtest import run_backtest
from . import learning
from . import learning_shadow
from . import exchange_learning
from . import intelligence
from . import coingecko
from .vst import vst, live, BingXAPIError

BOT_ENVIRONMENTS=('PAPER','DEMO','LIVE')
state={"running":False,"last_cycle":None,"errors":[],"signals":{},"mode":"PAPER",
       "bot_environment":None,"bot_states":{mode:{"status":"STOPPED","error":None} for mode in BOT_ENVIRONMENTS},
       "connection_status":{mode:{"status":"NOT_CHECKED","last_success":None,"last_error":None} for mode in BOT_ENVIRONMENTS},
       "risk_data_status":{mode:{"status":"NOT_REQUIRED" if mode=='PAPER' else "NOT_CHECKED","verified":mode=='PAPER',"last_success":None,"last_error":None} for mode in BOT_ENVIRONMENTS}}
prices={}; market_cache={}; last_entry_candle={}; bot_task=None; bot_task_environment=None; bot_stop_event=asyncio.Event(); clients:set[WebSocket]=set()
exchange_cache={}
bot_control_lock=asyncio.Lock()
environment_action_lock=asyncio.Lock()
cycle_lock=asyncio.Lock()
exchange_order_lock=asyncio.Lock()
LIVE_DAILY_TRADE_LIMIT=10
risk={"risk_per_trade":settings.risk_per_trade,"max_open_positions":settings.max_open_positions,"daily_loss_limit":settings.daily_loss_limit,"leverage":settings.leverage,"sl_atr_multiplier":settings.sl_atr_multiplier,"risk_reward":settings.risk_reward,"taker_fee_rate":settings.taker_fee_rate,"max_trades_per_day":settings.max_trades_per_day,"min_signal_score":settings.min_signal_score}
logger=logging.getLogger(__name__)

def audit_event(mode:str,category:str,message:str,symbol:str|None=None,details:dict|None=None):
    try: storage.log_bot_event(mode,category,message,symbol,details)
    except Exception as exc:
        raise HTTPException(503,'Automation audit storage is unavailable; exchange action was blocked') from exc

def _normalise_bot_states(value):
    states={mode:{"status":"STOPPED","error":None} for mode in BOT_ENVIRONMENTS}
    if isinstance(value,dict):
        for mode in BOT_ENVIRONMENTS:
            saved=value.get(mode)
            if isinstance(saved,dict) and saved.get('status') in {'RUNNING','STOPPED','ERROR'}:
                states[mode]={"status":saved['status'],"error":saved.get('error'),
                    **({"started_at":saved['started_at']} if saved.get('started_at') else {}),
                    **({"updated_at":saved['updated_at']} if saved.get('updated_at') else {})}
    return states

def set_bot_status(mode:str,status:str,error:str|None=None):
    if mode not in BOT_ENVIRONMENTS:return
    records=_normalise_bot_states(state.get('bot_states'))
    previous=records[mode]
    records[mode]={"status":status,"error":error,
        **({"started_at":previous.get('started_at')} if status=='RUNNING' and previous.get('started_at') else {}),
        "updated_at":datetime.now(timezone.utc).isoformat()}
    if status=='RUNNING':records[mode]['started_at']=datetime.now(timezone.utc).isoformat()
    state['bot_states']=records
    state['running']=status=='RUNNING'
    state['bot_environment']=mode if status=='RUNNING' else None
    state['safety_halt']=status=='ERROR'
    try:
        storage.set_setting('bot_runtime',{"states":records,"active_environment":state['bot_environment']})
        storage.set_setting('bot_running',state['running'])
    except Exception:
        if status=='RUNNING':
            state['running']=False;state['bot_environment']=None
            records[mode]={"status":"ERROR","error":"Trading state could not be persisted; the bot did not start."}
            state['bot_states']=records;state['safety_halt']=True
            try:storage.set_setting('bot_runtime',{"states":records,"active_environment":None})
            except Exception:pass

def bot_status_payload():
    records=_normalise_bot_states(state.get('bot_states'))
    mode=state.get('mode','PAPER')
    selected=records.get(mode,{"status":"STOPPED","error":None})
    active=state.get('bot_environment')
    return {"running":bool(active and records.get(active,{}).get('status')=='RUNNING'),
        "bot_environment":active,"bot_status":selected.get('status','STOPPED'),
        "bot_error":selected.get('error'),"bot_states":records,
        "connection":state.get('connection_status',{}).get(mode,{"status":"NOT_CHECKED","last_success":None,"last_error":None}),
        "order_history":getattr(environment_client(mode),'order_history_status',None) if mode in {'DEMO','LIVE'} else {"status":"NOT_REQUIRED","verified":True},
        "risk_data":state.get('risk_data_status',{}).get(mode,{"status":"NOT_CHECKED","verified":False}),
        "execution_paused":(bool(read_trading_setting(f'{mode.lower()}_uncertain_orders',[])) or not state.get('risk_data_status',{}).get(mode,{}).get('verified',False)) if mode in {'DEMO','LIVE'} else False}

def update_risk_data_status(mode:str,verified:bool,error:str|None=None):
    if mode not in {'DEMO','LIVE'}:return
    records=state.setdefault('risk_data_status',{})
    previous=records.get(mode,{})
    records[mode]={"status":"VERIFIED" if verified else "RECOVERING",
        "verified":bool(verified),
        "last_success":datetime.now(timezone.utc).isoformat() if verified else previous.get('last_success'),
        "last_error":None if verified else (error or 'Essential account risk data is not verified.')}

def update_connection_status(mode:str,status:str,error:str|None=None):
    if mode not in BOT_ENVIRONMENTS:return
    records=state.setdefault('connection_status',{})
    previous=records.get(mode,{})
    records[mode]={"status":status,
        "last_success":datetime.now(timezone.utc).isoformat() if status=='CONNECTED' else previous.get('last_success'),
        "last_error":error if status in {'RECOVERING','ERROR'} else None}

def read_trading_setting(key,default):
    try:return storage.get_setting(key,default)
    except Exception:raise HTTPException(503,'Trading state is unavailable; exchange trading is blocked') from None

def write_trading_setting(key,value):
    try:storage.set_setting(key,value)
    except Exception:raise HTTPException(503,'Trading state is unavailable; exchange trading is blocked') from None

def environment_client(mode:str|None=None):
    selected=mode or state['mode']
    if selected=='DEMO': return vst
    if selected=='LIVE': return live
    return None

def market_base(mode:str|None=None)->str:
    return 'https://open-api-vst.bingx.com' if (mode or state['mode'])=='DEMO' else LIVE_MARKET_BASE

async def exchange_snapshot(mode:str,force:bool=False)->dict:
    cached=exchange_cache.get(mode)
    if cached and not force and (datetime.now(timezone.utc)-cached['at']).total_seconds()<5:
        return cached['data']
    client=environment_client(mode)
    if client is None: return {}
    try:
        open_orders_call=client.open_orders() if hasattr(client,'open_orders') else asyncio.sleep(0,result=[])
        balance,positions,orders,open_orders=await asyncio.gather(
            client.account_balance(),client.positions(),client.order_history(limit=500),open_orders_call,
            return_exceptions=True)
    except BingXAPIError as exc:
        update_connection_status(mode,'RECOVERING',str(exc))
        raise HTTPException(502,str(exc))
    except Exception:
        update_connection_status(mode,'RECOVERING',f'{mode} account data is temporarily unavailable')
        raise HTTPException(502,f'{mode} account data is temporarily unavailable')
    essential_errors=[value for value in (balance,positions,open_orders) if isinstance(value,BaseException)]
    if essential_errors:
        exc=essential_errors[0]
        update_connection_status(mode,'RECOVERING',str(exc) if isinstance(exc,BingXAPIError) else f'{mode} account data is temporarily unavailable')
        update_risk_data_status(mode,False,'Balance, positions, or outstanding orders could not be verified.')
        raise HTTPException(502,str(exc) if isinstance(exc,BingXAPIError) else f'{mode} account data is temporarily unavailable')
    history_error=orders if isinstance(orders,BaseException) else None
    if history_error:
        # Order history supports trade-count risk controls, but its outage must
        # not hide a valid balance/position/open-order snapshot or stop the bot.
        orders=[]
    else:
        orders=orders if isinstance(orders,list) else orders.get('orders') if isinstance(orders,dict) else None
        orders_valid=isinstance(orders,list)
        if not orders_valid:orders=[]
    rows=balance if isinstance(balance,list) else balance.get('balances') if isinstance(balance,dict) else None
    if not isinstance(rows,list):
        update_connection_status(mode,'RECOVERING',f'{mode} balance response was invalid')
        update_risk_data_status(mode,False,'Balance response was not a verifiable asset list.')
        raise HTTPException(502,f'{mode} balance response was invalid')
    asset='VST' if mode=='DEMO' else 'USDT'
    account=next((r for r in rows if isinstance(r,dict) and r.get('asset')==asset),None)
    if account is None and mode=='DEMO' and rows:
        account=next((r for r in rows if isinstance(r,dict)),None)
    if account is None:
        update_connection_status(mode,'RECOVERING',f'BingX {mode} account did not return the expected {asset} balance')
        update_risk_data_status(mode,False,f'{asset} balance was not returned.')
        raise HTTPException(502,f'BingX {mode} account did not return the expected {asset} balance')
    def number(value):
        try: return float(value or 0)
        except (TypeError,ValueError): return 0.0
    def finite(value):
        try:return math.isfinite(float(value))
        except (TypeError,ValueError):return False
    account_metrics_verified=all(finite(account.get(key)) for key in ('balance','equity','availableMargin'))
    positions=positions if isinstance(positions,list) else positions.get('positions') if isinstance(positions,dict) else None
    if not isinstance(positions,list):
        update_connection_status(mode,'RECOVERING','Position response was invalid')
        update_risk_data_status(mode,False,'Positions were not returned in a verifiable format.')
        raise HTTPException(502,f'{mode} position response was invalid')
    fills=[]
    fills_verified=False
    if hasattr(client,'fill_history'):
        now_ms=int(datetime.now(timezone.utc).timestamp()*1000)
        start_ms=now_ms-7*24*60*60*1000
        try:
            fills=await client.fill_history(start_ms,now_ms)
            fills=fills if isinstance(fills,list) else fills.get('fills',fills.get('fill_orders')) if isinstance(fills,dict) else None
            fills_verified=isinstance(fills,list)
            if not fills_verified:fills=[]
        except Exception:
            fills=[]
    open_orders=open_orders if isinstance(open_orders,list) else open_orders.get('orders') if isinstance(open_orders,dict) else None
    if not isinstance(open_orders,list):
        update_connection_status(mode,'RECOVERING','Open order response was invalid')
        update_risk_data_status(mode,False,'Outstanding order states were not returned in a verifiable format.')
        raise HTTPException(502,f'{mode} open order response was invalid')
    positions_verified=all(isinstance(item,dict) and finite(item.get('positionAmt')) for item in positions)
    open_orders_verified=all(isinstance(item,dict) and item.get('status') is not None for item in open_orders)
    fills_verified=fills_verified and all(isinstance(item,dict) and
        (item.get('orderId') is not None or item.get('orderID') is not None) and finite(item.get('time')) for item in fills)
    def order_trigger(order):
        for key in ('stopPrice','triggerPrice','price'):
            try:
                value=float(order.get(key) or 0)
                if value>0:return value
            except (TypeError,ValueError): pass
        return 0.0
    active_positions=[]
    for position in positions:
        if not isinstance(position,dict):continue
        try: amount=float(position.get('positionAmt') or 0)
        except (TypeError,ValueError): amount=0
        if amount==0:continue
        symbol=position.get('symbol')
        raw_side=str(position.get('positionSide') or '').upper()
        side=raw_side if raw_side in {'LONG','SHORT'} else ('LONG' if amount>0 else 'SHORT')
        matching=[o for o in open_orders if isinstance(o,dict) and o.get('symbol')==symbol and str(o.get('positionSide') or 'BOTH').upper() in {side,'BOTH'}]
        stop=next((order_trigger(o) for o in matching if 'STOP' in str(o.get('type','')).upper()),0.0)
        target=next((order_trigger(o) for o in matching if 'TAKE_PROFIT' in str(o.get('type','')).upper()),0.0)
        active_positions.append({**position,'id':str(position.get('positionId') or f'{symbol}:{side}'),'side':side,
            'entry':number(position.get('avgPrice')),'quantity':abs(amount),'stop_loss':stop or None,'take_profit':target or None,
            'current_price':prices.get(symbol),'unrealized_pnl':number(position.get('unrealizedProfit')),
            'realized_pnl':number(position.get('realisedProfit',position.get('realizedProfit'))),
            'opened_at':position.get('updateTime') or position.get('openTime')})
    now=datetime.now(timezone.utc)
    history_key=f'{mode.lower()}_equity_history'
    try:equity_history=storage.get_setting(history_key,[])
    except Exception:equity_history=[]
    if not isinstance(equity_history,list):equity_history=[]
    try:last_sample=datetime.fromisoformat(equity_history[-1]['created_at']).timestamp() if equity_history else 0
    except (KeyError,TypeError,ValueError):last_sample=0
    if now.timestamp()-last_sample>=60:
        equity_history=(equity_history+[{'created_at':now.isoformat(),'balance':number(account.get('balance')) if account else 0.0,
            'equity':number(account.get('equity')) if account else 0.0,'unrealized_pnl':number(account.get('unrealizedProfit')) if account else 0.0}])[-500:]
        try:storage.set_setting(history_key,equity_history)
        except Exception:equity_history=[]
    history_status=getattr(client,'order_history_status',{})
    orders_verified=bool(history_status.get('verified',not history_error)) and not history_error and (isinstance(orders,list) if history_error else orders_valid)
    orders_verified=orders_verified and all(isinstance(item,dict) for item in orders)
    history_verified=orders_verified
    if history_error:
        history_status={**history_status,'status':'UNAVAILABLE','verified':False,
            'last_error':client._safe_exchange_message(history_error) if hasattr(client,'_safe_exchange_message') else 'Order history is temporarily unavailable.'}
    risk_data_verified=bool(account is not None and account_metrics_verified and positions_verified and open_orders_verified and (history_verified or fills_verified))
    risk_error=None if risk_data_verified else 'Daily trade activity could not be verified from orders or fills.'
    update_risk_data_status(mode,risk_data_verified,risk_error)
    result={'asset':asset,'balance':number(account.get('balance')) if account else 0.0,
            'equity':number(account.get('equity')) if account else 0.0,
            'available_margin':number(account.get('availableMargin')) if account else 0.0,
            'used_margin':number(account.get('usedMargin')) if account else 0.0,
            'realized_pnl':number(account.get('realisedProfit',account.get('realizedProfit'))) if account else 0.0,
            'unrealized_pnl':number(account.get('unrealizedProfit')) if account else 0.0,
            'positions':active_positions,'trades':fills if fills else orders,'orders':orders,'open_orders':open_orders,'equity_history':equity_history,
            'fills':fills,
            'trade_history_source':'fills' if fills_verified else 'orders' if history_verified else 'unavailable','order_history':history_status,
            'history_verified':history_verified,'orders_verified':history_verified,
            'fills_verified':fills_verified,'risk_data_verified':risk_data_verified,
            'outstanding_orders_verified':open_orders_verified}
    if fills_verified:
        managed_learning=read_trading_setting(f'{mode.lower()}_bot_positions',{})
        try:
            learning_sync=exchange_learning.ingest_fills(mode,fills,managed_learning)
            result['learning_sync']=learning_sync
        except Exception:
            # Learning reconciliation cannot interrupt account refresh or protected execution.
            result['learning_sync']={"status":"RECOVERING"}
    exchange_cache[mode]={'at':datetime.now(timezone.utc),'data':result}
    update_connection_status(mode,'CONNECTED' if risk_data_verified else 'RECOVERING',
        None if risk_data_verified else risk_error)
    return result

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
    if state['mode'] in {'DEMO','LIVE'}:
        account=await exchange_snapshot(state['mode'])
        await reconcile_uncertain_orders(state['mode'],environment_client(state['mode']),account)
        market={}
        for symbol,frame in market_cache.items():
            if frame is not None and not frame.empty:
                market[symbol]=json.loads(enrich(frame).tail(120).to_json(orient='records'))
        risk_snapshot=await get_risk()
        return {**bot_status_payload(),'last_cycle':state['last_cycle'],'errors':state['errors'][-8:],'signals':state['signals'],
                'automation_events':storage.get_bot_events(250),
                'prices':prices,'balance':account['balance'],'equity':account['equity'],'unrealized_pnl':account['unrealized_pnl'],
                'realized_pnl':account['realized_pnl'],'available_margin':account['available_margin'],'used_margin':account['used_margin'],
                'balance_asset':account['asset'],'positions':account['positions'],'trades':account['trades'],'orders':account['orders'],
                'open_orders':account['open_orders'],'trade_history_source':account['trade_history_source'],'equity_history':account['equity_history'],
                'market':market,'paper_mode':False,'mode':state['mode'],'risk':risk_snapshot,'symbols':SYMBOLS,
                'trades_today':risk_snapshot['trades_today'],'max_trades_per_day':settings.max_trades_per_day,
                'order_history':account.get('order_history'),'history_verified':account.get('history_verified',False)}
    unrealized=broker.unrealized(prices); equity=broker.equity(prices)
    broker._roll_day()
    risk_snapshot={**risk,"trades_today":broker.trades_today,"daily_realized_pnl":broker.realized_today,"daily_loss_limit_cash":settings.starting_balance*risk['daily_loss_limit'],"open_positions":len(broker.positions),"max_open_positions":risk['max_open_positions'],"risk_status":"BLOCKED" if broker.realized_today<=-(settings.starting_balance*risk['daily_loss_limit']) else "NORMAL"}
    market={}
    for symbol, frame in market_cache.items():
        if frame is not None and not frame.empty:
            enriched=enrich(frame).tail(120)
            market[symbol]=json.loads(enriched.to_json(orient='records'))
    return {**bot_status_payload(),'last_cycle':state['last_cycle'],'errors':state['errors'][-8:],'automation_events':storage.get_bot_events(250),'signals':state['signals'],'prices':prices,'balance':broker.balance,'equity':equity,'unrealized_pnl':unrealized,'positions':[p.__dict__ for p in broker.positions],'trades':storage.get_trades(100),'equity_history':storage.get_equity(500),'market':market,'paper_mode':True,'mode':state['mode'],'risk':risk_snapshot,'symbols':SYMBOLS,'trades_today':broker.trades_today,'max_trades_per_day':settings.max_trades_per_day}
async def broadcast():
    msg=await snapshot(); dead=[]
    for ws in list(clients):
        try: await ws.send_json(msg)
        except Exception: dead.append(ws)
    for ws in dead: clients.discard(ws)

def halt_automated_trading(message:str,mode:str|None=None):
    selected=mode or state.get('bot_environment') or state['mode']
    state['errors'].append(message)
    state['errors']=state['errors'][-40:]
    set_bot_status(selected,'ERROR',message)
    try: storage.log_bot_event(selected,'SAFETY_HALT',message)
    except Exception: pass
    bot_stop_event.set()

def uncertain_orders(mode:str)->list[dict]:
    saved=read_trading_setting(f'{mode.lower()}_uncertain_orders',[])
    return [item for item in saved if isinstance(item,dict)] if isinstance(saved,list) else []

def register_uncertain_order(mode:str,symbol:str,side:str,client_order_id:str):
    pending=uncertain_orders(mode)
    if not any(item.get('client_order_id')==client_order_id for item in pending):
        pending.append({'symbol':symbol,'side':side,'client_order_id':client_order_id,
                        'created_at':datetime.now(timezone.utc).isoformat()})
        write_trading_setting(f'{mode.lower()}_uncertain_orders',pending[-100:])
    update_connection_status(mode,'RECOVERING','Order outcome needs reconciliation before more entries are allowed.')

def clear_uncertain_order(mode:str,client_order_id:str):
    pending=[item for item in uncertain_orders(mode) if item.get('client_order_id')!=client_order_id]
    write_trading_setting(f'{mode.lower()}_uncertain_orders',pending)

async def reconcile_uncertain_orders(mode:str,client,account:dict)->bool:
    """Resolve every ambiguous order by client ID before allowing new entries."""
    pending=uncertain_orders(mode)
    if not pending:return True
    unresolved=[]
    terminal={'FILLED','CANCELLED','CANCELED','FAILED','REJECTED','EXPIRED'}
    for item in pending:
        try:
            detail=unwrap_exchange_order(await client.order_details(item['symbol'],client_order_id=item['client_order_id']))
            status=str((detail or {}).get('status','')).upper()
            # PARTIALLYFILLED / NEW / PENDING are known outcomes but still live;
            # keep entries paused until BingX reports a terminal state.
            if status in terminal:
                continue
        except Exception:
            # 109421 or a transient lookup failure does not prove that the
            # original order was absent. Keep the persistent claim and pause.
            pass
        unresolved.append(item)
    write_trading_setting(f'{mode.lower()}_uncertain_orders',unresolved)
    if unresolved:
        update_connection_status(mode,'CONNECTED','Order outcome is still being reconciled; new entries are paused.')
        return False
    update_connection_status(mode,'CONNECTED')
    return True

def unwrap_exchange_order(value):
    current=value
    for _ in range(3):
        if not isinstance(current,dict):return None
        if any(key in current for key in ('orderId','orderID','status','executedQty')):return current
        nested=next((current[key] for key in ('order','data','result') if isinstance(current.get(key),dict)),None)
        if nested is None:return current
        current=nested
    return current if isinstance(current,dict) else None

async def confirm_external_order(mode:str,client,symbol:str,side:str,result:dict,client_order_id:str|None=None,stop_loss:float|None=None,take_profit:float|None=None)->tuple[dict,dict]:
    submitted=unwrap_exchange_order(result)
    if submitted is None:raise BingXAPIError(f'{mode} returned no order confirmation')
    order_id=submitted.get('orderId') or submitted.get('orderID')
    if order_id:
        confirmed=unwrap_exchange_order(await client.order_details(symbol,order_id=order_id))
    elif client_order_id:
        confirmed=unwrap_exchange_order(await client.order_details(symbol,client_order_id=client_order_id))
    else:raise BingXAPIError(f'{mode} returned no verifiable order identifier')
    if confirmed is None:raise BingXAPIError(f'{mode} order lookup returned no details')
    status=str(confirmed.get('status','')).upper() if isinstance(confirmed,dict) else ''
    try:executed=float(confirmed.get('executedQty') or 0) if isinstance(confirmed,dict) else 0
    except (TypeError,ValueError):executed=0
    if status in {'PARTIALLYFILLED','PARTIALLY_FILLED'}:
        if not order_id:raise BingXAPIError(f'{mode} partially filled entry has no order ID; cancellation cannot be verified')
        await client.cancel_order(symbol,order_id)
        confirmed=unwrap_exchange_order(await client.order_details(symbol,order_id=order_id))
        status=str((confirmed or {}).get('status','')).upper()
        try:executed=float((confirmed or {}).get('executedQty') or 0)
        except (TypeError,ValueError):executed=0
        if status not in {'FILLED','CANCELLED','CANCELED','EXPIRED','REJECTED','FAILED'}:
            raise BingXAPIError(f'{mode} partial entry remainder could not be confirmed cancelled')
    if status not in {'FILLED','PARTIALLYFILLED','PARTIALLY_FILLED'} or executed<=0:
        if not (status in {'CANCELLED','CANCELED'} and executed>0):
            raise BingXAPIError(f'{mode} order is not confirmed filled')
    exchange_cache.pop(mode,None)
    account=await exchange_snapshot(mode,force=True)
    position=next((p for p in account['positions'] if p.get('symbol')==symbol and p.get('side')==side),None)
    if not position:raise BingXAPIError(f'{mode} order fill was not reflected in the verified exchange positions')
    has_stop,has_target=_position_protection_state(account,symbol,side,float(stop_loss or 0),float(take_profit or 0),position.get('quantity'))
    if not has_stop or not has_target:
        raise BingXAPIError(f'{mode} fill or attached TP/SL could not be verified')
    return confirmed,account

async def _execute_strategy_order(symbol:str,signal:dict,mode:str,candle_key:str|None=None,account_snapshot:dict|None=None,require_running:bool=False)->bool:
    if mode not in {'DEMO','LIVE'}: return False
    if mode=='DEMO' and not settings.enable_vst_orders: return False
    if mode=='LIVE' and not settings.enable_live_trading: return False
    if state.get('safety_halt'): return False
    side=signal.get('signal')
    if side not in {'LONG','SHORT'}: return False
    candle_key=candle_key or signal.get('candle_time')
    entry_key=f'{mode}:{symbol}'
    if candle_key and last_entry_candle.get(entry_key)==candle_key:
        audit_event(mode,'DECISION','Entry skipped: this strategy candle was already claimed.',symbol,{'candle_time':candle_key})
        return False
    frame=await fetch_klines(symbol,'1m',2,market_base(mode))
    if require_running and not (state['running'] and state.get('bot_environment')==mode and state['mode']==mode):return False
    current=float(frame.iloc[-1].close)
    atr=float(signal.get('atr') or 0)
    if not math.isfinite(current) or current<=0 or not math.isfinite(atr) or atr<=0: return False
    client=environment_client(mode)
    account=await exchange_snapshot(mode,force=True)
    if not account.get('risk_data_verified',True):
        update_connection_status(mode,'RECOVERING','Daily trade activity is not verified; new entries are paused while risk data recovers.')
        audit_event(mode,'DECISION','Entry paused: account and daily risk data are not fully verified.',symbol)
        return False
    if require_running and not (state['running'] and state.get('bot_environment')==mode and state['mode']==mode):return False
    if any(p.get('symbol')==symbol for p in account['positions']):
        audit_event(mode,'DECISION','Entry skipped: BingX already reports a position for this symbol.',symbol)
        return False
    if any(o.get('symbol')==symbol and str(o.get('type','')).upper()=='MARKET' for o in account.get('open_orders',[]) if isinstance(o,dict)):
        audit_event(mode,'DECISION','Entry skipped: an unresolved market order already exists for this symbol.',symbol)
        return False
    margin_value=account.get('available_margin')
    available=min(float(account.get('equity') or 0),float(account.get('equity') or 0) if margin_value is None else float(margin_value or 0))
    max_quantity=available*risk['leverage']/current if available>0 else 0
    risk_budget=float(account['equity'])*float(risk['risk_per_trade'])
    plan=build_position_plan(side,current,atr,account['equity'],signal.get('stop_loss'),
        risk_budget=risk_budget,max_quantity=max_quantity)
    if not plan or plan['expected_loss']>risk_budget+0.01:
        audit_event(mode,'DECISION','Entry blocked: configured risk budget could not produce a valid position plan.',symbol,{'risk_budget':risk_budget})
        return False
    if plan['quantity']*current>available*float(risk['leverage'])+0.01:
        audit_event(mode,'DECISION','Entry blocked: position size exceeds available margin and configured leverage.',symbol)
        return False
    quantity=plan['quantity']; stop=plan['stop_loss']; target=plan['take_profit']
    position_mode=await client.position_mode()
    dual=position_mode.get('dualSidePosition') if isinstance(position_mode,dict) else None
    if isinstance(dual,str):dual=dual.strip().lower()=='true' if dual.strip().lower() in {'true','false'} else None
    if not isinstance(dual,bool):
        audit_event(mode,'DECISION','Entry blocked: BingX position mode could not be verified.',symbol)
        return False
    quantity,stop,target=await client.validate_market_order(symbol,'BUY' if side=='LONG' else 'SELL',side if dual else 'BOTH',quantity,stop,target,current)
    quantity=float(quantity);stop=float(stop);target=float(target)
    body=VSTOrder(symbol=symbol,side=side,quantity=quantity,stop_loss=stop,take_profit=target,confirm_demo_order=True) if mode=='DEMO' else LiveOrder(symbol=symbol,side=side,quantity=quantity,stop_loss=stop,take_profit=target,confirm_live_order=True)
    try: external_risk_guard(mode,account,current,body)
    except HTTPException as exc:
        audit_event(mode,'DECISION',f'Entry blocked by risk control: {exc.detail}',symbol,
            {'side':side,'quantity':quantity,'risk_amount':plan['expected_loss'],'risk_budget':risk_budget})
        return False
    today_count=exchange_trades_today(account)
    if today_count>=min(int(risk['max_trades_per_day']),LIVE_DAILY_TRADE_LIMIT):
        raise HTTPException(403,f'{mode} daily trade limit reached')
    candle_key=candle_key or datetime.now(timezone.utc).isoformat()
    digest=hashlib.sha256(f'{mode}:{symbol}:{candle_key}'.encode()).hexdigest()[:28]
    client_order_id=f'qp{mode[0].lower()}{digest}'
    if not storage.reserve_strategy_entry(mode,symbol,candle_key):return False
    # Record the attempted candle before sending. A timeout must never cause an
    # automatic retry with a new market order for the same signal.
    last_entry_candle[entry_key]=candle_key
    try:
        write_trading_setting(f'last_entry_{mode}_{symbol}',candle_key)
        audit_event(mode,'DECISION','Entry approved after strategy, account-sync, concurrency, daily-limit, margin, and risk checks.',symbol,
            {'side':side,'quantity':quantity,'entry_reference':current,'stop_loss':stop,'take_profit':target,
             'risk_amount':plan['expected_loss'],'risk_budget':risk_budget,'risk_reward':risk['risk_reward'],'leverage':risk['leverage']})
        test_result=await client.test_market_order(symbol,'BUY' if side=='LONG' else 'SELL',side,quantity,stop,target,client_order_id,reference_price=current)
        if not isinstance(test_result,dict):raise BingXAPIError(f'{mode} order parameter test was not confirmed')
        if require_running and not (state['running'] and state.get('bot_environment')==mode and state['mode']==mode):return False
        result=await client.place_market_order(symbol,'BUY' if side=='LONG' else 'SELL',side,quantity,stop,target,
            risk['leverage'],client_order_id=client_order_id,reference_price=current,
            before_submit=lambda:register_uncertain_order(mode,symbol,side,client_order_id))
        audit_event(mode,'ENTRY_SUBMITTED','Exchange accepted the market order request; awaiting order and protection verification.',symbol,
            {'client_order_id':client_order_id,'quantity':quantity,'stop_loss':stop,'take_profit':target})
        confirmed,verified=await confirm_external_order(mode,client,symbol,side,result,client_order_id,stop,target)
        clear_uncertain_order(mode,client_order_id)
        order_id=confirmed.get('orderId') or confirmed.get('orderID') or client_order_id
        position=next((p for p in verified['positions'] if p.get('symbol')==symbol and p.get('side')==side),None)
        managed=read_trading_setting(f'{mode.lower()}_bot_positions',{})
        if not isinstance(managed,dict):managed={}
        managed[symbol]={'side':side,'stop_loss':stop,'take_profit':target,
            'client_order_id':client_order_id,'order_id':str(order_id),'opened_at':datetime.now(timezone.utc).isoformat(),
            'entry_context':learning.build_context(market_cache.get(symbol),signal)}
        write_trading_setting(f'{mode.lower()}_bot_positions',managed)
        audit_event(mode,'ENTRY_FILLED','BingX fill and both exchange-side protective orders verified.',symbol,
            {'order_id':str(order_id),'status':confirmed.get('status'),'executed_quantity':confirmed.get('executedQty'),
             'stop_loss':managed[symbol]['stop_loss'],'take_profit':managed[symbol]['take_profit']})
        return True
    except Exception as exc:
        try:
            storage.log_bot_event(mode,'ORDER_RECONCILIATION',
                'Entry order requires exchange reconciliation after an incomplete or failed response.',symbol,
                {'client_order_id':client_order_id,'error':str(exc)[:250],
                 'outcome_uncertain':any(item.get('client_order_id')==client_order_id for item in uncertain_orders(mode))})
        except Exception: pass
        # The market order may have filled even when its attached bracket or
        # response was incomplete. Reconcile before leaving this path.
        try:
            recovered=await exchange_snapshot(mode,force=True)
            filled_position=next((p for p in recovered.get('positions',[]) if p.get('symbol')==symbol and p.get('side')==side),None)
            if filled_position:
                recovered_managed={'side':side,'stop_loss':stop,'take_profit':target,
                    'client_order_id':client_order_id,'order_id':client_order_id,
                    'opened_at':datetime.now(timezone.utc).isoformat()}
                if await ensure_exchange_protection(mode,filled_position,recovered_managed,recovered):
                    current_managed=read_trading_setting(f'{mode.lower()}_bot_positions',{})
                    if not isinstance(current_managed,dict):current_managed={}
                    current_managed[symbol]=recovered_managed
                    write_trading_setting(f'{mode.lower()}_bot_positions',current_managed)
                    clear_uncertain_order(mode,client_order_id)
                    audit_event(mode,'ENTRY_FILLED','BingX position reconciled; both exchange-side protections repaired and verified.',symbol,
                        {'client_order_id':client_order_id,'stop_loss':stop,'take_profit':target})
                    return True
        except Exception:
            pass
        if any(item.get('client_order_id')==client_order_id for item in uncertain_orders(mode)):
            update_connection_status(mode,'RECOVERING',f'{mode} order outcome for {symbol} is uncertain; reconciliation is required before new entries.')
        raise exc

async def execute_strategy_order(symbol:str,signal:dict,mode:str,candle_key:str|None=None,account_snapshot:dict|None=None,require_running:bool=False)->bool:
    in_flight=state.setdefault('entry_in_flight',set())
    key=f'{mode}:{symbol}'
    if key in in_flight:return False
    in_flight.add(key)
    try:
        async with exchange_order_lock:
            return await _execute_strategy_order(symbol,signal,mode,candle_key,account_snapshot,require_running)
    finally:in_flight.discard(key)

def _position_protection_state(account:dict,symbol:str,side:str,stop:float,target:float,quantity:float|None=None)->tuple[bool,bool]:
    orders=[o for o in account.get('open_orders',[]) if isinstance(o,dict) and o.get('symbol')==symbol
        and str(o.get('positionSide') or 'BOTH').upper() in {side,'BOTH'}
        and str(o.get('status','')).upper() in {'NEW','PENDING','ACCEPTED','PARTIALLYFILLED'}]
    def matches(order,kind,expected):
        if kind not in str(order.get('type','')).upper():return False
        try:
            trigger=float(order.get('stopPrice') or order.get('triggerPrice') or order.get('price') or 0)
            if not trigger>0 or abs(trigger-expected)>max(abs(expected)*1e-8,1e-8):return False
            if quantity is not None and str(order.get('closePosition','')).lower() not in {'true','1'}:
                order_qty=order.get('origQty') or order.get('quantity')
                if order_qty is not None and float(order_qty)+1e-12<float(quantity):return False
            return True
        except (TypeError,ValueError):return False
    return (any(matches(o,'STOP',stop) for o in orders),any(matches(o,'TAKE_PROFIT',target) for o in orders))

async def _close_unprotected_position(mode:str,client,position:dict,symbol:str,side:str,reason:str)->bool:
    position_id=position.get('positionId')
    if not position_id:return False
    for attempt in range(2):
        try:
            await client.close_position(str(position_id))
        except Exception:
            pass
        exchange_cache.pop(mode,None)
        try:
            refreshed=await exchange_snapshot(mode,force=True)
        except Exception:
            if attempt==0:await asyncio.sleep(0.5)
            continue
        remains=next((p for p in refreshed.get('positions',[]) if p.get('symbol')==symbol and p.get('side')==side),None)
        if not remains:
            audit_event(mode,'EXIT',f'Position closed by safety action: {reason}.',symbol,
                {'position_id':str(position_id),'attempts':attempt+1})
            return True
        position=remains;position_id=position.get('positionId')
        if attempt==0:await asyncio.sleep(0.5)
    return False

async def ensure_exchange_protection(mode:str,position:dict,managed:dict,account:dict)->bool:
    """Repair missing exchange-side brackets; close and halt if verified protection fails."""
    symbol=position.get('symbol');side=position.get('side');client=environment_client(mode)
    try:
        stop=float(managed.get('stop_loss') or position.get('stop_loss') or 0)
        target=float(managed.get('take_profit') or position.get('take_profit') or 0)
        if stop<=0 or target<=0:raise ValueError('Saved TP/SL levels are unavailable')
        has_stop,has_target=_position_protection_state(account,symbol,side,stop,target,position.get('quantity'))
        for kind,order_type,trigger,already in (('STOP','STOP_MARKET',stop,has_stop),('TAKE_PROFIT','TAKE_PROFIT_MARKET',target,has_target)):
            if already:continue
            audit_event(mode,'PROTECTION','Missing exchange-side protection detected; attempting automatic repair.',symbol,
                {'order_type':order_type,'trigger_price':trigger})
            submission_error=None
            for attempt in range(2):
                # A successful write with a delayed open-order snapshot is
                # ambiguous; reconcile it, never replay it as a duplicate.
                should_submit=attempt==0 or (submission_error is not None and
                    isinstance(submission_error,BingXAPIError) and submission_error.code is not None and
                    str(submission_error.code) not in {'100500','109500','110500'})
                if attempt==1:await asyncio.sleep(1.0)
                if should_submit:
                    try:
                        await client.place_protective_order(symbol,side,position.get('quantity'),order_type,trigger)
                        submission_error=None
                    except Exception as exc:
                        submission_error=exc
                exchange_cache.pop(mode,None)
                try: refreshed=await exchange_snapshot(mode,force=True)
                except Exception: refreshed=None
                if refreshed:
                    has_stop,has_target=_position_protection_state(refreshed,symbol,side,stop,target,position.get('quantity'))
                    found=has_stop if kind=='STOP' else has_target
                    if found:
                        account=refreshed
                        audit_event(mode,'PROTECTION','Exchange-side protective order accepted and verified.',symbol,
                            {'order_type':order_type,'trigger_price':trigger,'attempt':attempt+1})
                        break
                if attempt==0:await asyncio.sleep(0.5)
            else:
                closed=await _close_unprotected_position(mode,client,position,symbol,side,
                    f'{kind} protection could not be established after two safe attempts')
                if closed:return False
                halt_automated_trading(f'{mode} could not establish {kind} protection or confirm emergency close for {symbol}; automation stopped.',mode)
                return False
        exchange_cache.pop(mode,None)
        verified=await exchange_snapshot(mode,force=True)
        has_stop,has_target=_position_protection_state(verified,symbol,side,stop,target,position.get('quantity'))
        if has_stop and has_target:
            return True
        closed=await _close_unprotected_position(mode,client,position,symbol,side,'final TP/SL verification failed')
        if closed:return False
        halt_automated_trading(f'{mode} TP/SL verification and emergency close failed for {symbol}; automation stopped.',mode)
        return False
    except Exception as exc:
        closed=await _close_unprotected_position(mode,client,position,symbol,side,'protection repair raised an error')
        if closed:
            audit_event(mode,'PROTECTION','Protection recovery failed; the position was closed by the safety path.',symbol,{'reason':str(exc)[:250]})
            return False
        halt_automated_trading(f'{mode} protection recovery failed for {symbol}; emergency close could not be verified.',mode)
        return False

async def monitor_automated_position(mode:str,symbol:str,current:float,account:dict|None=None):
    managed=read_trading_setting(f'{mode.lower()}_bot_positions',{})
    if not isinstance(managed,dict) or symbol not in managed:return
    position=next((p for p in (account or {}).get('positions',[]) if p.get('symbol')==symbol and p.get('side')==managed[symbol].get('side')),None)
    if not position:
        audit_event(mode,'EXIT','BingX reports the managed position closed; exchange-side exit was reconciled.',symbol,
            {'side':managed[symbol].get('side'),'order_id':managed[symbol].get('order_id'),'client_order_id':managed[symbol].get('client_order_id')})
        managed.pop(symbol,None);write_trading_setting(f'{mode.lower()}_bot_positions',managed);return
    stop=float(managed[symbol].get('stop_loss') or position.get('stop_loss') or 0)
    target=float(managed[symbol].get('take_profit') or position.get('take_profit') or 0)
    side=managed[symbol].get('side')
    if not await ensure_exchange_protection(mode,position,managed[symbol],account or {}):
        return
    try:
        latest=await fetch_klines(symbol,'1m',2,market_base(mode))
        current=float(latest.iloc[-1].close)
        prices[symbol]=current
    except Exception as exc:
        try: storage.log_bot_event(mode,'PRICE_RECOVERY','Local exit monitor is waiting for market data; verified exchange-side TP/SL remain active.',symbol,{'error':str(exc)[:200]})
        except Exception: pass
        return
    triggered=(side=='LONG' and (current<=stop or current>=target)) or (side=='SHORT' and (current>=stop or current<=target))
    if not triggered:
        return
    audit_event(mode,'EXIT','Configured TP/SL level reached; sending exchange close and verifying position removal.',symbol,
        {'side':side,'current_price':current,'stop_loss':stop,'take_profit':target})
    client=environment_client(mode)
    position_id=position.get('positionId')
    if not position_id:
        halt_automated_trading(f'{mode} position ID unavailable for {symbol}; automation stopped for manual reconciliation.',mode)
        return
    try:
        async with exchange_order_lock:
            close_result=await client.close_position(str(position_id))
        if not isinstance(close_result,dict) or not (close_result.get('orderId') or close_result.get('positionId')):
            raise BingXAPIError(f'{mode} TP/SL exit was not confirmed by BingX')
        exchange_cache.pop(mode,None)
        refreshed=await exchange_snapshot(mode,force=True)
        still_open=any(p.get('symbol')==symbol and p.get('side')==side for p in refreshed['positions'])
        if still_open:raise BingXAPIError(f'{mode} TP/SL exit did not close the exchange position')
        managed.pop(symbol,None);write_trading_setting(f'{mode.lower()}_bot_positions',managed)
        audit_event(mode,'EXIT','Automated position exit verified on BingX.',symbol,{'side':side,'reason':'strategy TP/SL trigger','position_id':str(position_id)})
    except Exception:
        try:
            refreshed=await exchange_snapshot(mode,force=True)
            if not any(p.get('symbol')==symbol and p.get('side')==side for p in refreshed['positions']):
                managed.pop(symbol,None);write_trading_setting(f'{mode.lower()}_bot_positions',managed);return
        except Exception:pass
        halt_automated_trading(f'{mode} TP/SL exit for {symbol} could not be confirmed; automation stopped. Check BingX immediately.',mode)
        raise

async def cycle(active_mode:str|None=None,allow_trading:bool=True):
    active_mode=active_mode or state['mode']
    base_url=market_base(active_mode)
    ext_mode=active_mode if active_mode in {'DEMO','LIVE'} else None
    ext_account=None
    execution_ready=True
    bot_active=allow_trading and state['running'] and state.get('bot_environment')==active_mode and state['mode']==active_mode
    filter_config_error=False
    try:
        # These are shared strategy settings, deliberately independent of account mode.
        news_on=bool(storage.get_setting('news_filter_enabled',False))
        fundamentals_on=bool(storage.get_setting('fundamentals_filter_enabled',False))
    except Exception:
        # Unknown filter configuration must not silently turn an enabled filter off.
        news_on=fundamentals_on=True
        filter_config_error=True
    if bot_active and ext_mode:
        try:
            ext_account=await exchange_snapshot(ext_mode,force=True)
            execution_ready=await reconcile_uncertain_orders(ext_mode,environment_client(ext_mode),ext_account)
            execution_ready=execution_ready and bool(ext_account.get('risk_data_verified',True))
            if not ext_account.get('risk_data_verified',True):
                update_connection_status(ext_mode,'RECOVERING','Daily trade activity is not verified; new entries are paused while risk data recovers.')
        except Exception as exc:
            execution_ready=False
            update_connection_status(ext_mode,'RECOVERING',f'{ext_mode} account sync failed; new entries are paused while the connection recovers.')
            if isinstance(exc,(HTTPException,BingXAPIError)):
                detail=exc.detail if isinstance(exc,HTTPException) else str(exc)
                state['errors'].append(f'{ext_mode} connection recovering: {detail}')
                state['errors']=state['errors'][-40:]
    for symbol in SYMBOLS:
        if allow_trading and not state['running']:break
        try:
            df_1h,df_15m,df_5m,market_context=await asyncio.gather(fetch_klines(symbol,'1h',300,base_url),fetch_klines(symbol,'15m',300,base_url),fetch_klines(symbol,'5m',500,base_url),fetch_market_context(symbol,base_url))
            market_cache[symbol]=df_5m
            try:paper_threshold=int(storage.get_setting('paper_signal_threshold',settings.min_signal_score))
            except Exception:paper_threshold=int(settings.min_signal_score)
            strategy_threshold=paper_threshold if active_mode=='PAPER' else int(settings.min_signal_score)
            baseline_signal=analyze_smc(df_1h,df_15m,df_5m,strategy_threshold,risk['risk_reward'],market_context)
            try:
                external = await intelligence.fetch_intelligence(symbol)
            except Exception as exc:
                logger.exception('Intelligence evaluation failed symbol=%s',symbol)
                external={'symbol':symbol,'observed_at':int(time.time()*1000),
                    'news':{'available':False,'fresh':False,'reason':type(exc).__name__},
                    'fundamentals':{'available':False,'fresh':False,'reason':type(exc).__name__}}
            if filter_config_error:
                external={**external,'news':{'available':False,'fresh':False,'reason':'filter_configuration_unavailable'},
                    'fundamentals':{'available':False,'fresh':False,'reason':'filter_configuration_unavailable'}}
            signal=intelligence.apply_filters(dict(baseline_signal),external,news_on,fundamentals_on)
            if active_mode=='PAPER':
                try:
                    decision_ms=int(time.time()*1000)
                    closed_bar=df_5m.iloc[-2]
                    intel_record={**external,'observed_at':external.get('observed_at')}
                    archive_row={'symbol':symbol,'candle_time':int(closed_bar.time),'decision_ms':decision_ms,
                        'high':float(closed_bar.high),'low':float(closed_bar.low),'close':float(closed_bar.close),
                        'baseline':baseline_signal,'intelligence':intel_record,
                        'point_in_time_valid':intelligence.point_in_time_record(intel_record,decision_ms)}
                    recorded=storage.record_intelligence_decision(archive_row)
                    if recorded:
                        storage.log_bot_event('PAPER','INTELLIGENCE_DECISION','Shared fundamental/news filters evaluated for all account modes.',symbol,{
                            'candle_time':int(closed_bar.time),'decision_ms':decision_ms,
                            'baseline_signal':baseline_signal.get('signal'),'filtered_signal':signal.get('signal'),
                            'score':baseline_signal.get('score'),'confidence':baseline_signal.get('confidence_label'),
                            'news':signal['intelligence']['news'],'fundamentals':signal['intelligence']['fundamentals'],
                            'applied':signal['intelligence']['applied']})
                except Exception:
                    # Archive failure must not alter the already-filtered execution decision.
                    logger.exception('Intelligence archive failed symbol=%s',symbol)
            state['signals'][symbol]=signal
            learning_context=learning.build_context(df_5m,signal)
            if signal.get('price'): prices[symbol]=signal['price']
            if bot_active:
                side=signal.get('signal') if signal.get('signal') in ('LONG','SHORT') else None
                audit_event(active_mode,'DECISION',
                    f"Strategy evaluation: {'candidate '+side if side else 'no entry signal'}.",symbol,
                    {'signal':side,'score':signal.get('score'),'reason':signal.get('reason'),
                     'candle_time':signal.get('candle_time'),'price':signal.get('price'),
                     'analysis_engine':'shared_smc','account_mode':active_mode,
                     'filters':signal.get('intelligence',{}).get('applied',[]),
                     'news_filter_enabled':news_on,'fundamentals_filter_enabled':fundamentals_on,
                     'filter_config_available':not filter_config_error})
            if bot_active and state['running'] and state.get('bot_environment')==active_mode and ext_mode and ext_account and signal.get('price'):
                await monitor_automated_position(ext_mode,symbol,float(signal['price']),ext_account)
            if active_mode=='PAPER' and len(df_5m)>=2:
                closed=df_5m.iloc[-2]; broker.mark(symbol,float(closed.high),float(closed.low),float(closed.close),learning_context)
                try:
                    shadow=learning_shadow.get_state()
                    if shadow.get('status')=='SHADOWING':
                        shadow_base=analyze_smc(df_1h,df_15m,df_5m,int(shadow['baseline_threshold']),risk['risk_reward'],market_context)
                        shadow_candidate=analyze_smc(df_1h,df_15m,df_5m,int(shadow['candidate_threshold']),risk['risk_reward'],market_context)
                        learning_shadow.on_closed_candle(symbol,int(closed.time),shadow_base,shadow_candidate,float(closed.high),float(closed.low),float(closed.close))
                except Exception as exc:
                    # Shadow evaluation is isolated from the Paper execution path.
                    logger.exception("Paper shadow evaluation failed for symbol=%s",symbol)
                    try: storage.log_bot_event('PAPER','SHADOW_ERROR',f"Paper shadow evaluation failed: {type(exc).__name__}: {exc}"[:500],symbol,{'exception_type':type(exc).__name__,'function':'cycle.shadow_evaluation','traceback':traceback.format_exc()[-12000:]})
                    except Exception: logger.exception("Could not persist Paper shadow error for symbol=%s",symbol)
            if allow_trading and execution_ready and state['running'] and state.get('bot_environment')==active_mode and state['mode']==active_mode and signal.get('signal') in ('LONG','SHORT'):
                entry_key=f"{active_mode}:{symbol}"
                candle_key=signal.get('candle_time')
                if candle_key and last_entry_candle.get(entry_key)!=candle_key:
                    if active_mode=='PAPER':
                        opened=broker.open(symbol,signal['signal'],signal['price'],signal['atr'],signal.get('reason'),signal.get('stop_loss'),learning_context) if storage.reserve_strategy_entry(active_mode,symbol,candle_key) else None
                    else:
                        opened=await execute_strategy_order(symbol,signal,active_mode,candle_key,ext_account,require_running=True)
                    if opened:
                        if ext_mode:ext_account=await exchange_snapshot(ext_mode)
                        last_entry_candle[entry_key]=candle_key
                        storage.set_setting(f"last_entry_{active_mode}_{symbol}",candle_key)
        except Exception as exc:
            frames=traceback.extract_tb(exc.__traceback__)
            failing_function=frames[-1].name if frames else 'cycle'
            detail=exc.detail if isinstance(exc,HTTPException) else str(exc)
            message=f"Automated scan or execution decision failed in {failing_function}: {type(exc).__name__}: {detail}"
            logger.exception("Automated scan or execution decision failed mode=%s symbol=%s function=%s",active_mode,symbol,failing_function)
            state['errors'].append(f"{symbol}: {message}"); state['errors']=state['errors'][-40:]
            try:
                storage.log_bot_event(active_mode,'DECISION_ERROR',message[:500],symbol,{
                    'exception_type':type(exc).__name__,'function':failing_function,
                    'traceback':traceback.format_exc()[-12000:]})
            except Exception:
                logger.exception("Could not persist automated decision error mode=%s symbol=%s",active_mode,symbol)
            if ext_mode and uncertain_orders(ext_mode):execution_ready=False
    state['last_cycle']=datetime.now(timezone.utc).isoformat()
    if active_mode=='PAPER': storage.save_equity(broker.balance,broker.equity(prices),broker.unrealized(prices))
    try:await broadcast()
    except HTTPException:
        # Snapshot failures are reflected in connection_status and must not
        # unwind the runner or turn a temporary outage into a bot stop.
        pass

async def runner(mode:str):
    while state['running'] and state.get('bot_environment')==mode and state['mode']==mode:
        try:
            async with cycle_lock:
                if not (state['running'] and state.get('bot_environment')==mode and state['mode']==mode):break
                await cycle(mode)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            frames=traceback.extract_tb(exc.__traceback__)
            failing_function=frames[-1].name if frames else 'runner'
            detail=exc.detail if isinstance(exc,HTTPException) else str(exc)
            message=f"Bot cycle: {detail}"
            logger.exception("Automated runner failed mode=%s function=%s",mode,failing_function)
            try:
                storage.log_bot_event(mode,'CYCLE_ERROR',f"Automated runner failed in {failing_function}: {type(exc).__name__}: {detail}"[:500],details={
                    'exception_type':type(exc).__name__,'function':failing_function,
                    'traceback':traceback.format_exc()[-12000:]})
            except Exception:
                logger.exception("Could not persist automated runner failure mode=%s",mode)
            state['errors'].append(message)
            state['errors']=state['errors'][-40:]
            halt_automated_trading(message,mode)
            try: await broadcast()
            except Exception: pass
            break
        try:await asyncio.wait_for(bot_stop_event.wait(),timeout=max(15,settings.poll_seconds))
        except asyncio.TimeoutError:pass

@asynccontextmanager
async def lifespan(app:FastAPI):
    storage.init_db()
    saved_environment=storage.get_setting('trading_environment','PAPER')
    state['mode']=saved_environment if saved_environment in BOT_ENVIRONMENTS else 'PAPER'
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
        last_entry_candle[f'PAPER:{symbol}']=storage.get_setting(f'last_entry_PAPER_{symbol}',storage.get_setting('last_entry_'+symbol,None))
        last_entry_candle[f'DEMO:{symbol}']=storage.get_setting(f'last_entry_DEMO_{symbol}',None)
        last_entry_candle[f'LIVE:{symbol}']=storage.get_setting(f'last_entry_LIVE_{symbol}',None)
    global bot_task,bot_stop_event
    saved_runtime=storage.get_setting('bot_runtime',None)
    if isinstance(saved_runtime,dict):
        state['bot_states']=_normalise_bot_states(saved_runtime.get('states'))
        resume_mode=saved_runtime.get('active_environment')
        running_modes=[mode for mode in BOT_ENVIRONMENTS if state['bot_states'][mode]['status']=='RUNNING']
        if resume_mode not in BOT_ENVIRONMENTS or running_modes!=[resume_mode]:
            for mode in running_modes:
                state['bot_states'][mode]={"status":"ERROR","error":"Saved bot state was inconsistent; automation stayed stopped. Explicitly stop and restart the selected environment."}
            resume_mode=None
            storage.set_setting('bot_runtime',{"states":state['bot_states'],"active_environment":None})
    else:
        state['bot_states']={mode:{"status":"STOPPED","error":None} for mode in BOT_ENVIRONMENTS}
        legacy_running=bool(storage.get_setting('bot_running',False))
        resume_mode=None
        if legacy_running:
            state['bot_states'][state['mode']]={"status":"ERROR","error":"Previous bot environment could not be verified safely after upgrade; stop and explicitly restart the selected bot."}
            storage.set_setting('bot_runtime',{"states":state['bot_states'],"active_environment":None})
    bot_task=None;state['running']=False;state['bot_environment']=None
    if resume_mode in BOT_ENVIRONMENTS and state['bot_states'][resume_mode]['status']=='RUNNING':
        if resume_mode!=state['mode']:
            set_bot_status(resume_mode,'ERROR','Saved bot environment did not match the selected environment; automation stayed stopped.')
        elif resume_mode=='DEMO' and (not vst.configured or not settings.enable_vst_orders):
            set_bot_status(resume_mode,'ERROR','Demo credentials or the VST order gate are unavailable; automation stayed stopped.')
        elif resume_mode=='LIVE' and (not live.configured or not settings.enable_live_trading):
            set_bot_status(resume_mode,'ERROR','Live credentials or the Live order gate are unavailable; automation stayed stopped.')
        else:
            try:
                if resume_mode in {'DEMO','LIVE'}:
                    try:
                        account=await exchange_snapshot(resume_mode,force=True)
                    except (HTTPException,BingXAPIError):
                        # Keep a previously enabled bot alive through an exchange
                        # outage; runner cycles will hold entries until its full
                        # risk snapshot and outstanding orders can be verified.
                        update_connection_status(resume_mode,'RECOVERING','Account sync is retrying; the bot remains enabled and new entries are paused.')
                        update_risk_data_status(resume_mode,False,'Account sync is unavailable during automatic recovery.')
                    else:
                        if account['equity']<=0 or account['available_margin']<=0:
                            raise RuntimeError('Positive exchange equity and available margin are required to resume.')
                        if account.get('risk_data_verified') and exchange_trades_today(account)>=min(int(risk['max_trades_per_day']),LIVE_DAILY_TRADE_LIMIT):
                            raise RuntimeError('The daily trade limit has been reached; automation stayed stopped.')
                state['running']=True;state['bot_environment']=resume_mode;state['safety_halt']=False
                bot_stop_event=asyncio.Event()
                bot_task=asyncio.create_task(runner(resume_mode))
            except Exception:
                set_bot_status(resume_mode,'ERROR','Startup checks failed; automation stayed stopped. Review the selected account and risk limits before restarting.')
    yield
    bot_stop_event.set()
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
    symbol:str=Field(pattern=r'^[A-Z0-9]+-[A-Z0-9]+$')
    side:Literal['LONG','SHORT']
    quantity:float=Field(gt=0,allow_inf_nan=False)
    stop_loss:float=Field(gt=0,allow_inf_nan=False)
    take_profit:float=Field(gt=0,allow_inf_nan=False)
    confirm_demo_order:bool=False
    client_order_id:str|None=Field(None,min_length=1,max_length=40,pattern=r'^[A-Za-z0-9_-]+$')

class LiveOrder(BaseModel):
    symbol:str=Field(pattern=r'^[A-Z0-9]+-[A-Z0-9]+$')
    side:Literal['LONG','SHORT']
    quantity:float=Field(gt=0,allow_inf_nan=False)
    stop_loss:float=Field(gt=0,allow_inf_nan=False)
    take_profit:float=Field(gt=0,allow_inf_nan=False)
    confirm_live_order:bool=False
    client_order_id:str|None=Field(None,min_length=1,max_length=40,pattern=r'^[A-Za-z0-9_-]+$')

class EnvironmentSwitch(BaseModel):
    environment:Literal['PAPER','DEMO','LIVE']
    confirm_live:bool=False

class BotStart(BaseModel):
    confirm_live_bot:bool=False

def external_risk_guard(mode:str,account:dict,current:float,body):
    if not account.get('risk_data_verified',True):
        raise HTTPException(503,f'{mode} daily trade activity is not verified; trading is paused while risk data recovers')
    balance=account['equity']
    if not math.isfinite(balance) or balance<=0: raise HTTPException(503,f'{mode} account equity is unavailable')
    available=float(account.get('available_margin',balance) or 0)
    if not math.isfinite(available) or available<=0: raise HTTPException(403,f'{mode} account has no available futures margin')
    today=datetime.now(timezone.utc).date().isoformat()
    key=f'{mode.lower()}_day_start_equity'
    saved=read_trading_setting(key,None)
    if not isinstance(saved,dict) or saved.get('day')!=today:
        saved={'day':today,'equity':balance}; write_trading_setting(key,saved)
    day_start=float(saved.get('equity',balance))
    if balance<=day_start*(1-risk['daily_loss_limit']): raise HTTPException(403,f'{mode} daily loss limit reached')
    traded_today=exchange_trades_today(account)
    if traded_today>=min(int(risk['max_trades_per_day']),LIVE_DAILY_TRADE_LIMIT): raise HTTPException(403,f'{mode} daily trade limit reached')
    positions=[p for p in account['positions'] if isinstance(p,dict) and abs(float(p.get('positionAmt',0) or 0))>0]
    if len(positions)>=risk['max_open_positions']: raise HTTPException(403,f'{mode} maximum open positions reached')
    if any(p.get('symbol')==body.symbol for p in positions): raise HTTPException(409,f'{mode} already has an open position for this symbol')
    if body.quantity*current>min(balance,available)*risk['leverage']: raise HTTPException(400,'Order exceeds the available-margin leverage exposure limit')
    estimated_risk=body.quantity*abs(current-body.stop_loss)+body.quantity*(current+body.stop_loss)*risk['taker_fee_rate']
    if estimated_risk>balance*risk['risk_per_trade']: raise HTTPException(400,'Order exceeds the configured per-trade risk limit')

def exchange_trades_today(account:dict)->int:
    today_ms=int(datetime.now(timezone.utc).replace(hour=0,minute=0,second=0,microsecond=0).timestamp()*1000)
    # Prefer the order list because it distinguishes opening orders from
    # reduce-only exits. Fill history is the verified fallback if allOrders is
    # unavailable; count unique IDs conservatively there.
    if not account.get('orders_verified',True) and account.get('fills_verified'):
        fills=account.get('fills',account.get('trades',[]))
        matched_fills=set()
        for item in fills if isinstance(fills,list) else []:
            if not isinstance(item,dict):continue
            try:timestamp=int(float(item.get('time') or 0))
            except (TypeError,ValueError):continue
            if timestamp<today_ms:continue
            identity=str(item.get('orderId') or item.get('orderID') or item.get('tradeId') or '')
            if identity:matched_fills.add(identity)
        return len(matched_fills)
    if not account.get('risk_data_verified',True):
        return min(int(risk['max_trades_per_day']),LIVE_DAILY_TRADE_LIMIT)
    orders=account.get('orders',account.get('trades',[]))
    matched=set()
    for item in orders if isinstance(orders,list) else []:
        if not isinstance(item,dict) or str(item.get('type','')).upper()!='MARKET':continue
        status=str(item.get('status','')).upper()
        try: executed=float(item.get('executedQty') or item.get('cumExecQty') or 0)
        except (TypeError,ValueError): executed=0
        if status not in {'FILLED','PARTIALLYFILLED','PARTIALLY_FILLED'} and executed<=0:continue
        if executed<=0:continue
        if str(item.get('reduceOnly','')).lower()=='true':continue
        try: timestamp=int(float(item.get('time') or item.get('updateTime') or 0))
        except (TypeError,ValueError): timestamp=0
        if timestamp<today_ms:continue
        identity=str(item.get('orderId') or item.get('clientOrderId') or f"{item.get('symbol')}:{timestamp}:{item.get('side')}")
        matched.add(identity)
    return len(matched)

@app.get('/api/environment/status')
async def environment_status():
    return {'active':state['mode'],'paper_available':True,'demo_configured':vst.configured,
            'live_configured':live.configured,'live_enabled':settings.enable_live_trading,
            'live_warning':'Real funds are at risk in Live Trading.','bot_states':_normalise_bot_states(state.get('bot_states')),
            'bot_environment':state.get('bot_environment'),'connection':state.get('connection_status',{}).get(state['mode'])}

@app.post('/api/environment/switch')
async def switch_environment(body:EnvironmentSwitch):
    async with bot_control_lock,environment_action_lock:
        if state['running']: raise HTTPException(409,'Stop the active environment bot before switching trading environments')
        async with cycle_lock:
            if state['running']: raise HTTPException(409,'Stop the active environment bot before switching trading environments')
            selected=body.environment
            if selected=='LIVE':
                if not body.confirm_live: raise HTTPException(400,'Explicit confirmation is required before switching to Live Trading')
                if not live.configured: raise HTTPException(503,'Separate BingX live credentials are not configured')
                if not settings.enable_live_trading: raise HTTPException(403,'Live Trading is disabled by the backend configuration')
            if selected=='DEMO' and not vst.configured: raise HTTPException(503,'BingX Demo credentials are not configured')
            if selected in {'DEMO','LIVE'}:
                await exchange_snapshot(selected,force=True)
            state['mode']=selected
            prices.clear(); market_cache.clear(); state['signals'].clear(); exchange_cache.clear()
            write_trading_setting('trading_environment',selected)
            await broadcast()
            return {'active':selected,'paper_trading_preserved':True,'bot_states':_normalise_bot_states(state.get('bot_states'))}

@app.get('/api/health')
async def health(): return {"ok":True,"mode":state['mode'],"vst_configured":vst.configured,"live_trading":"enabled" if state['mode']=='LIVE' else "inactive"}
@app.get('/api/status')
async def status(): return await snapshot()
@app.get('/api/market')
async def market():
    # Serve the most recent scan cache instead of issuing one exchange request per pair.
    missing=[s for s in SYMBOLS if s not in market_cache]
    if missing:
        base_url=market_base()
        frames=await asyncio.gather(*(fetch_klines(s,settings.timeframe,500,base_url) for s in missing),return_exceptions=True)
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
            base_url=market_base()
            df_1h,df_15m,df_5m,market_context=await asyncio.gather(fetch_klines(symbol,'1h',300,base_url),fetch_klines(symbol,'15m',300,base_url),fetch_klines(symbol,'5m',500,base_url),fetch_market_context(symbol,base_url))
            signal=analyze_smc(df_1h,df_15m,df_5m,settings.min_signal_score,risk['risk_reward'],market_context)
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
async def start_bot(body:BotStart):
    async with bot_control_lock:
        selected=state['mode']
        if state['running']:
            if state.get('bot_environment')==selected:
                return {**bot_status_payload(),"mode":selected}
            raise HTTPException(409,'A bot is already running in a different environment')
        record=_normalise_bot_states(state.get('bot_states'))[selected]
        if record['status']=='ERROR':
            raise HTTPException(409,'Stop the bot to acknowledge the safety error before restarting it')
        if selected=='DEMO':
            if not vst.configured:raise HTTPException(503,'BingX Demo credentials are not configured')
            if not settings.enable_vst_orders: raise HTTPException(403,'Demo bot orders are disabled by backend configuration')
        if selected=='LIVE':
            if not live.configured:raise HTTPException(503,'Separate BingX live credentials are not configured')
            if not settings.enable_live_trading: raise HTTPException(403,'Live Trading is disabled by the backend configuration')
            if not body.confirm_live_bot: raise HTTPException(400,'Confirm live bot automation before starting')
        if selected in {'DEMO','LIVE'}:
            account=await exchange_snapshot(selected,force=True)
            if account['equity']<=0 or account['available_margin']<=0:
                raise HTTPException(403,f"{selected} automated trading requires positive BingX equity and available margin")
            if exchange_trades_today(account)>=min(int(risk['max_trades_per_day']),LIVE_DAILY_TRADE_LIMIT):
                raise HTTPException(403,f"{selected} daily trade limit reached")
        audit_event(selected,'BOT','Automated trading start approved after environment and account checks.',details={'risk_per_trade':risk['risk_per_trade'],'risk_reward':risk['risk_reward'],'leverage':risk['leverage'],'max_open_positions':risk['max_open_positions'],'max_trades_per_day':risk['max_trades_per_day']})
        set_bot_status(selected,'RUNNING')
        if not state['running']:raise HTTPException(503,'Trading state could not be persisted; the bot did not start')
        state['safety_halt']=False
        global bot_task,bot_task_environment,bot_stop_event
        if bot_task is None or bot_task.done():
            bot_task_environment=selected
            bot_stop_event=asyncio.Event()
            bot_task=asyncio.create_task(runner(selected))
        risk_state=await get_risk()
        return {**bot_status_payload(),"mode":selected,"trades_today":risk_state['trades_today'],"max_trades_per_day":risk_state['max_trades_per_day']}
@app.post('/api/bot/stop')
async def stop_bot():
    async with bot_control_lock:
        selected=state.get('bot_environment') or state['mode']
        set_bot_status(selected,'STOPPED')
        try: audit_event(selected,'BOT','Automated trading stopped by user.')
        except HTTPException: pass
        global bot_task,bot_task_environment
        bot_stop_event.set()
        if bot_task and not bot_task.done():
            try: await bot_task
            except asyncio.CancelledError: pass
        bot_task=None;bot_task_environment=None
        await broadcast()
        risk_state=await get_risk()
        return {**bot_status_payload(),"mode":selected,"trades_today":risk_state['trades_today'],"max_trades_per_day":risk_state['max_trades_per_day']}
@app.post('/api/bot/scan')
async def scan_now():
    async with environment_action_lock,cycle_lock:
        await cycle(state['mode'],allow_trading=False)
        return await snapshot()
@app.get('/api/positions')
async def positions():
    return (await exchange_snapshot(state['mode']))['positions'] if state['mode'] in {'DEMO','LIVE'} else [p.__dict__ for p in broker.positions]
@app.get('/api/trades')
async def trades(limit:int=500):
    return (await exchange_snapshot(state['mode']))['trades'][:max(1,min(limit,500))] if state['mode'] in {'DEMO','LIVE'} else storage.get_trades(max(1,min(limit,1000)))
@app.get('/api/equity')
async def equity(): return storage.get_equity(500) if state['mode']=='PAPER' else (await exchange_snapshot(state['mode']))['equity_history']
@app.get('/api/strategy')
async def strategy(): return {"signals":state['signals'],"timeframes":{"trend":"1h","setup":"15m","entry":"5m"},"definitions":{"trend":"1H EMA 50/200 and price alignment","liquidity":"5M swing liquidity sweep","structure":"5M market structure shift / BOS","displacement":"ATR-scaled directional candle","fvg":"Three-candle fair value gap retest","order_block":"Recent opposing candle proxy","supply_demand":"Fresh 15M impulse-origin zone with at most one retest","order_flow":"Fresh 5m trade delta blended with top-20 book imbalance","sentiment":"Funding crowding, open-interest change, Fear & Greed, plus globally configured timestamped news filter","fundamental":"Perpetual funding/open-interest and CoinGecko token/project market metrics, applied as a shared veto filter"},"account_mode":state['mode'],"analysis_engine":"shared_smc","threshold":int(storage.get_setting('paper_signal_threshold',settings.min_signal_score)) if state['mode']=='PAPER' else settings.min_signal_score}

class IntelligenceSettings(BaseModel):
    news_enabled: bool | None = None
    fundamentals_enabled: bool | None = None

def coingecko_error(exc: coingecko.CoinGeckoError) -> HTTPException:
    headers = {"Retry-After": str(exc.retry_after)} if exc.retry_after else None
    return HTTPException(exc.status_code, str(exc), headers=headers)

@app.get('/api/coingecko/markets')
async def coingecko_markets(page: int = 1, per_page: int = 100):
    if page < 1 or page > 100 or per_page < 1 or per_page > 100:
        raise HTTPException(400, 'page must be 1–100 and per_page must be 1–100')
    try:
        return await coingecko.markets(page, per_page)
    except coingecko.CoinGeckoError as exc:
        raise coingecko_error(exc)

@app.get('/api/coingecko/search')
async def coingecko_search(q: str):
    query = q.strip()
    if len(query) < 2 or len(query) > 80:
        raise HTTPException(400, 'Search text must be between 2 and 80 characters')
    try:
        return await coingecko.search(query)
    except coingecko.CoinGeckoError as exc:
        raise coingecko_error(exc)

@app.get('/api/coingecko/coins/{coin_id}')
async def coingecko_coin(coin_id: str):
    try:
        return await coingecko.coin_detail(coin_id)
    except coingecko.CoinGeckoError as exc:
        raise coingecko_error(exc)

@app.get('/api/coingecko/coins/{coin_id}/history')
async def coingecko_coin_history(coin_id: str, days: int = 30):
    try:
        return await coingecko.history(coin_id, days)
    except coingecko.CoinGeckoError as exc:
        raise coingecko_error(exc)

@app.get('/api/coingecko/status')
async def coingecko_status():
    return {'configured': coingecko.configured(), 'source': 'CoinGecko Demo API', 'refresh_seconds': coingecko.MARKET_REFRESH_SECONDS}

@app.get('/api/intelligence')
async def intelligence_status():
    archive_count=storage.count_intelligence_decisions()
    return {'news_enabled':bool(storage.get_setting('news_filter_enabled',False)),
            'fundamentals_enabled':bool(storage.get_setting('fundamentals_filter_enabled',False)),
            'filter_scope':['PAPER','DEMO','LIVE'],'validation':'NOT_VALIDATED',
            'analysis_engine':'shared','filter_behavior':'enabled filters block entries when data is unavailable or stale',
            'live_order_safety_gate':'unchanged; separate explicit authorization remains required',
            'sources':{'news':'CoinDesk RSS','fundamentals':'CoinGecko API','coingecko_api_key_configured':bool(settings.coingecko_api_key.get_secret_value().strip())},
            'archive_scope':'PAPER point-in-time snapshots for replay',
            'archive':{'records':archive_count},
            'replay':{'status':'AVAILABLE' if archive_count else 'INSUFFICIENT_ARCHIVED_DATA','message':'Replay uses only point-in-time snapshots collected by Paper scans.'}}

@app.put('/api/intelligence')
async def update_intelligence(body:IntelligenceSettings):
    if body.news_enabled is not None: storage.set_setting('news_filter_enabled',body.news_enabled)
    if body.fundamentals_enabled is not None: storage.set_setting('fundamentals_filter_enabled',body.fundamentals_enabled)
    return await intelligence_status()

@app.get('/api/intelligence/shadow')
async def intelligence_shadow(limit:int=250):
    events=storage.get_bot_events(max(1,min(limit,1000)))
    archive=storage.get_intelligence_decisions(500000)
    report=intelligence.replay(archive,True,True,
        risk['taker_fee_rate'],risk['risk_per_trade'],risk['leverage'],settings.starting_balance,
        risk['max_open_positions'],risk['max_trades_per_day'],risk['daily_loss_limit'])
    outcome_index={}
    for variant,metrics in report['variants'].items():
        for trade in metrics.get('trades',[]):
            outcome_index[(trade.get('symbol'),trade.get('opened_at'),variant)]={
                'status':'CLOSED','reason':trade.get('reason'),'net_pnl':trade.get('net_pnl'),
                'closed_at':trade.get('closed_at')}
    shadow_events=[]
    for event in events:
        if event.get('category') not in {'INTELLIGENCE_SHADOW','INTELLIGENCE_DECISION'}: continue
        detail=event.get('details') or {}
        candle=detail.get('candle_time')
        outcomes={variant:outcome_index.get((event.get('symbol'),candle,variant),{'status':'NOT_ENTERED_OR_STILL_OPEN'})
                  for variant in ('baseline','news','fundamentals','combined')}
        shadow_events.append({**event,'details':{**detail,'hypothetical_outcomes':outcomes}})
    for metrics in report['variants'].values():
        metrics.pop('trades',None)
    return {'events':shadow_events,
            'metrics_status':report['status'],'performance':report,
            'message':'Hypothetical outcomes are resolved from subsequent archived closed candles; open positions at the archive boundary remain unscored.'}

@app.post('/api/intelligence/replay')
async def intelligence_replay(news_enabled:bool=True,fundamentals_enabled:bool=True):
    archive=storage.get_intelligence_decisions(500000)
    report=intelligence.replay(archive,news_enabled,fundamentals_enabled,
        risk['taker_fee_rate'],risk['risk_per_trade'],risk['leverage'],settings.starting_balance,
        risk['max_open_positions'],risk['max_trades_per_day'],risk['daily_loss_limit'])
    for metrics in report['variants'].values(): metrics.pop('trades',None)
    return report
@app.get('/api/risk')
async def get_risk():
    if state['mode'] in {'DEMO','LIVE'}:
        account=await exchange_snapshot(state['mode'])
        today=datetime.now(timezone.utc).date().isoformat(); key=f"{state['mode'].lower()}_day_start_equity"; saved=read_trading_setting(key,None)
        if not isinstance(saved,dict) or saved.get('day')!=today:
            saved={'day':today,'equity':account['equity']}; write_trading_setting(key,saved)
        traded_today=exchange_trades_today(account)
        risk_data_verified=bool(account.get('risk_data_verified',account.get('history_verified')))
        if not risk_data_verified:
            traded_today=min(int(risk['max_trades_per_day']),LIVE_DAILY_TRADE_LIMIT)
        if account.get('trade_history_source')=='fills':
            midnight_ms=int(datetime.now(timezone.utc).replace(hour=0,minute=0,second=0,microsecond=0).timestamp()*1000)
            daily_pnl=0.0
            for item in account['trades']:
                if not isinstance(item,dict):continue
                try:
                    if int(float(item.get('time') or 0))>=midnight_ms:
                        daily_pnl+=float(item.get('realizedPnl') or 0)+float(item.get('fee') or 0)
                except (TypeError,ValueError):continue
        else:daily_pnl=account['equity']-float(saved.get('equity',account['equity']))
        return {**risk,'trades_today':traded_today,'max_trades_per_day':min(int(risk['max_trades_per_day']),LIVE_DAILY_TRADE_LIMIT),'daily_realized_pnl':daily_pnl,'daily_loss_limit_cash':float(saved.get('equity',account['equity']))*risk['daily_loss_limit'],'open_positions':len(account['positions']),'max_open_positions':risk['max_open_positions'],'risk_status':'DATA_UNVERIFIED' if not risk_data_verified else 'BLOCKED' if daily_pnl<=-(float(saved.get('equity',account['equity']))*risk['daily_loss_limit']) else 'NORMAL'}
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
    df=await fetch_klines(symbol,settings.timeframe,min(max(limit,300),1500),market_base())
    return run_backtest(df,settings.starting_balance,risk['risk_per_trade'],risk['taker_fee_rate'],risk['leverage'],risk['sl_atr_multiplier'],risk['risk_reward'])

@app.get('/api/learning/summary')
async def learning_summary():
    records=storage.get_learning_records(5000)
    shadow=learning_shadow.get_state()
    active_threshold=int(storage.get_setting('paper_signal_threshold',settings.min_signal_score))
    incomplete_exchange=sum(int((storage.get_setting(f'exchange_learning_state_{mode.lower()}',{}) or {}).get('incomplete_total',0)) for mode in ('DEMO','LIVE'))
    return {**learning.summarize(records,storage.get_setting('learning_optimization_history',[])),
            "recent_analyses":records[:25],
            "incomplete_exchange_fills":incomplete_exchange,
            "current_threshold":active_threshold,
            "strategy_status":{"baseline":f"SMC score {settings.min_signal_score}","optimized":f"Paper score {active_threshold}" if active_threshold!=int(settings.min_signal_score) else "No validated optimization active","live_authorized":False},
            "shadow":shadow,
            "strategy_versions":storage.get_setting('paper_strategy_versions',[])}

@app.get('/api/learning/analyses')
async def learning_analyses(limit:int=100,offset:int=0):
    bounded=max(1,min(int(limit),200)); start=max(0,min(int(offset),5000))
    rows=storage.get_learning_records(5000)
    return {"total":len(rows),"limit":bounded,"offset":start,"items":rows[start:start+bounded]}

class LearningOptimizationRequest(BaseModel):
    symbols:list[str]=Field(default_factory=list,max_length=3)
    candidate_thresholds:list[int]=Field(default_factory=lambda:[70,80],min_length=1,max_length=4)

@app.get('/api/learning/optimizations')
async def learning_optimizations():
    return {"history":storage.get_setting('learning_optimization_history',[]),"shadow":learning_shadow.get_state(),
            "paper_threshold":int(storage.get_setting('paper_signal_threshold',settings.min_signal_score)),
            "strategy_versions":storage.get_setting('paper_strategy_versions',[])}

class LearningActionRequest(BaseModel):
    confirm:bool=False

@app.post('/api/learning/strategy/activate')
async def activate_learning_strategy(body:LearningActionRequest):
    if state['mode']!='PAPER':raise HTTPException(409,'Optimized thresholds can only be activated in the Paper environment')
    if state['running'] and state.get('bot_environment')=='PAPER':raise HTTPException(409,'Stop the Paper bot before activating a strategy version')
    if not body.confirm:raise HTTPException(400,'Explicit confirmation is required to activate a validated Paper threshold')
    try:version=learning_shadow.activate()
    except ValueError as exc:raise HTTPException(409,str(exc)) from exc
    storage.log_bot_event('PAPER','LEARNING_ACTIVATION','Validated score threshold activated for Paper only.',details=version)
    return version

@app.post('/api/learning/strategy/rollback')
async def rollback_learning_strategy(body:LearningActionRequest):
    if state['mode']!='PAPER':raise HTTPException(409,'Paper strategy rollback is available only in the Paper environment')
    if state['running'] and state.get('bot_environment')=='PAPER':raise HTTPException(409,'Stop the Paper bot before rolling back a strategy version')
    if not body.confirm:raise HTTPException(400,'Explicit confirmation is required to roll back the Paper threshold')
    try:threshold=learning_shadow.rollback()
    except ValueError as exc:raise HTTPException(409,str(exc)) from exc
    storage.log_bot_event('PAPER','LEARNING_ROLLBACK','Paper threshold rolled back to its recorded prior value.',details={"threshold":threshold})
    return {"threshold":threshold,"status":"ROLLED_BACK"}

@app.post('/api/learning/optimize')
async def learning_optimize(body:LearningOptimizationRequest):
    if state['mode']!='PAPER':raise HTTPException(409,'Threshold evaluation and Paper shadowing require the Paper environment')
    symbols=body.symbols or SYMBOLS[:1]
    if any(symbol not in SYMBOLS for symbol in symbols):raise HTTPException(400,'Unsupported symbol in optimization request')
    thresholds=sorted(set(int(value) for value in body.candidate_thresholds))
    if any(value<50 or value>95 for value in thresholds):raise HTTPException(400,'Candidate thresholds must be between 50 and 95')
    base_threshold=int(storage.get_setting('paper_signal_threshold',settings.min_signal_score))
    run={"created_at":datetime.now(timezone.utc).isoformat(),"baseline_threshold":base_threshold,
         "candidates":[],"method":"single-timeframe chronological 5m backtest; fixed configured risk and bracket rules",
         "status":"HISTORICAL_EVALUATION_ONLY","activation_allowed":False,
         "note":"The current backtester does not reproduce the live 1H/15M/5M filter. Results are screening evidence only; Paper shadow validation and explicit Paper activation are still required."}
    try:
        for symbol in symbols:
            df=market_cache.get(symbol)
            if df is None or len(df)<300:df=await fetch_klines(symbol,'5m',500,market_base('PAPER'))
            baseline=run_backtest(df,settings.starting_balance,risk['risk_per_trade'],risk['taker_fee_rate'],risk['leverage'],risk['sl_atr_multiplier'],risk['risk_reward'],base_threshold)
            for threshold in thresholds:
                candidate=run_backtest(df,settings.starting_balance,risk['risk_per_trade'],risk['taker_fee_rate'],risk['leverage'],risk['sl_atr_multiplier'],risk['risk_reward'],threshold)
                enough=candidate['total_trades']>=30 and baseline['total_trades']>=30
                drawdown_ok=candidate['max_drawdown_pct']<=baseline['max_drawdown_pct']
                improves=(candidate['net_pnl']>baseline['net_pnl'] and candidate['profit_factor'] is not None and
                          (baseline['profit_factor'] is None or candidate['profit_factor']>baseline['profit_factor']))
                run['candidates'].append({"symbol":symbol,"threshold":threshold,"baseline":{"trades":baseline['total_trades'],"net_pnl":baseline['net_pnl'],"win_rate":baseline['win_rate'],"profit_factor":baseline['profit_factor'],"max_drawdown_pct":baseline['max_drawdown_pct']},
                    "candidate":{"trades":candidate['total_trades'],"net_pnl":candidate['net_pnl'],"win_rate":candidate['win_rate'],"profit_factor":candidate['profit_factor'],"max_drawdown_pct":candidate['max_drawdown_pct']},
                    "sample_sufficient":enough,"drawdown_within_baseline":drawdown_ok,"historical_improvement_observed":bool(enough and drawdown_ok and improves),
                    "status":"NEEDS_PAPER_SHADOW" if enough and drawdown_ok and improves else "NOT_VALIDATED"})
    except Exception as exc:
        raise HTTPException(503,'Historical optimization could not complete with the available candle data') from exc
    history=storage.get_setting('learning_optimization_history',[])
    if not isinstance(history,list):history=[]
    history.insert(0,run);storage.set_setting('learning_optimization_history',history[:100])
    shadow=learning_shadow.get_state()
    if shadow.get('status') not in {'SHADOWING','VALIDATED_PENDING_EXPLICIT_PAPER_ACTIVATION'}:
        passed=[threshold for threshold in thresholds if sum(item['threshold']==threshold for item in run['candidates'])==len(symbols) and all(item.get('historical_improvement_observed') for item in run['candidates'] if item['threshold']==threshold)]
        if passed:
            selected=max(passed,key=lambda threshold:sum(item['candidate']['net_pnl']-item['baseline']['net_pnl'] for item in run['candidates'] if item['threshold']==threshold))
            try:learning_shadow.start(selected,[item for item in run['candidates'] if item['threshold']==selected],base_threshold)
            except ValueError:pass
            run['paper_shadow_threshold']=selected
            run['status']='HISTORICAL_SCREEN_PASSED_SHADOW_STARTED'
            history[0]=run;storage.set_setting('learning_optimization_history',history[:100])
    storage.log_bot_event(state['mode'],'LEARNING_OPTIMIZATION','Historical strategy threshold evaluation completed; no strategy was activated.',details={"candidate_count":len(run['candidates']),"status":run['status']})
    return run
@app.get('/api/vst/status')
async def vst_status():
    return {"configured":vst.configured,"environment":"VST TESTNET","orders_enabled":settings.enable_vst_orders,
            "vst_api_base":vst.base_url,"live_api_base":live.base_url,
            "live_credentials_configured":live.configured,"live_enabled":settings.enable_live_trading,
            "live_trading_enabled":state['mode']=='LIVE',
            "live_trading_supported":True,"paper_trading_enabled":True,
            "connection":state.get('connection_status',{}).get(state['mode']),
            "vst_connection":state.get('connection_status',{}).get('DEMO'),
            "order_history":getattr(environment_client(state['mode']),'order_history_status',None) if state['mode'] in {'DEMO','LIVE'} else {"status":"NOT_REQUIRED","verified":True},
            "vst_order_history":vst.order_history_status,
            "risk_data":state.get('risk_data_status',{}).get(state['mode']),
            "execution_paused":(bool(uncertain_orders(state['mode'])) or not state.get('risk_data_status',{}).get(state['mode'],{}).get('verified',False)) if state['mode'] in {'DEMO','LIVE'} else False}
@app.post('/api/vst/test')
async def vst_test():
    if state['mode']!='DEMO': raise HTTPException(409,'Select Demo Trading before testing the demo account')
    try:
        balance=await vst.account_balance();update_connection_status('DEMO','CONNECTED')
        return {"ok":True,"environment":"VST TESTNET","balance":balance}
    except BingXAPIError as e:
        update_connection_status('DEMO','RECOVERING',str(e));raise HTTPException(502,str(e))
    except Exception: raise HTTPException(502,"BingX VST connection failed")
@app.get('/api/vst/positions')
async def vst_positions():
    if state['mode']!='DEMO': raise HTTPException(409,'Select Demo Trading before reading demo positions')
    try:
        positions=await vst.positions();update_connection_status('DEMO','CONNECTED');return positions
    except BingXAPIError as e:
        update_connection_status('DEMO','RECOVERING',str(e));raise HTTPException(502,str(e))
    except Exception: raise HTTPException(502,"BingX VST positions are unavailable")
@app.get('/api/vst/market')
async def vst_market(symbol:str|None=None):
    if state['mode']!='DEMO': raise HTTPException(409,'Select Demo Trading before reading demo market data')
    if symbol is not None and symbol not in SYMBOLS: raise HTTPException(400,'Unsupported symbol')
    return {key:value for key,value in prices.items() if symbol is None or key==symbol}
@app.post('/api/vst/order')
async def vst_order(body:VSTOrder):
    async with environment_action_lock,exchange_order_lock:
        return await _vst_order_locked(body)

async def _vst_order_locked(body:VSTOrder):
    if state['mode']!='DEMO': raise HTTPException(409,'Select Demo Trading before placing demo orders')
    if not settings.enable_vst_orders: raise HTTPException(403,'VST order placement is disabled. Set ENABLE_VST_ORDERS=true in backend/.env to explicitly enable simulated orders.')
    if not body.confirm_demo_order: raise HTTPException(400,'Explicit demo-order confirmation is required')
    if body.symbol not in SYMBOLS or body.side not in ('LONG','SHORT'): raise HTTPException(400,'Unsupported symbol or side')
    try:
        frame=await fetch_klines(body.symbol,'1m',2,market_base('DEMO'))
        current=float(frame.iloc[-1].close)
        if not math.isfinite(current) or current<=0: raise ValueError('invalid current market price')
        prices[body.symbol]=current
    except Exception: raise HTTPException(503,'Current BingX market price is unavailable')
    if body.side=='LONG' and not (body.stop_loss<current<body.take_profit):
        raise HTTPException(400,f'LONG requires stop-loss < current price ({current:g}) < take-profit')
    if body.side=='SHORT' and not (body.stop_loss>current>body.take_profit):
        raise HTTPException(400,f'SHORT requires stop-loss > current price ({current:g}) > take-profit')
    try:
        account=await exchange_snapshot('DEMO',force=True)
        if not await reconcile_uncertain_orders('DEMO',vst,account):
            raise HTTPException(409,'A previous VST order is still being reconciled; new orders are paused')
        external_risk_guard('DEMO',account,current,body)
        client_order_id=body.client_order_id or f"qpd{hashlib.sha256(f'{body.symbol}:{body.side}:{datetime.now(timezone.utc).timestamp()}'.encode()).hexdigest()[:28]}"
        await vst.test_market_order(body.symbol,'BUY' if body.side=='LONG' else 'SELL',body.side,body.quantity,body.stop_loss,body.take_profit,client_order_id,reference_price=current)
        if not storage.reserve_exchange_order('DEMO',client_order_id):raise HTTPException(409,'This Demo order identifier was already submitted or is awaiting reconciliation')
        result=await vst.place_market_order(body.symbol,'BUY' if body.side=='LONG' else 'SELL',body.side,body.quantity,body.stop_loss,body.take_profit,risk['leverage'],client_order_id=client_order_id,reference_price=current,
            before_submit=lambda:register_uncertain_order('DEMO',body.symbol,body.side,client_order_id))
        confirmed,_=await confirm_external_order('DEMO',vst,body.symbol,body.side,result,client_order_id)
        clear_uncertain_order('DEMO',client_order_id)
        exchange_cache.pop('DEMO',None)
        return {"accepted":True,"confirmed":True,"environment":"VST TESTNET","result":confirmed}
    except HTTPException: raise
    except BingXAPIError as e: raise HTTPException(502,str(e))
    except (TypeError,ValueError): raise HTTPException(502,'BingX VST returned malformed position data')
    except Exception: raise HTTPException(502,'BingX VST order request failed')

@app.post('/api/live/test')
async def live_test():
    if state['mode']!='LIVE': raise HTTPException(409,'Select Live Trading before testing the live account')
    return {'ok':True,'environment':'LIVE','asset':'USDT','account':await exchange_snapshot('LIVE',force=True)}

@app.post('/api/live/order')
async def live_order(body:LiveOrder):
    async with environment_action_lock,exchange_order_lock:
        return await _live_order_locked(body)

async def _live_order_locked(body:LiveOrder):
    if state['mode']!='LIVE': raise HTTPException(409,'Select Live Trading before placing live orders')
    if not settings.enable_live_trading: raise HTTPException(403,'Live Trading is disabled by the backend configuration')
    if not body.confirm_live_order: raise HTTPException(400,'Explicit confirmation is required for every live order')
    if body.symbol not in SYMBOLS or body.side not in ('LONG','SHORT'): raise HTTPException(400,'Unsupported symbol or side')
    try:
        frame=await fetch_klines(body.symbol,'1m',2,market_base('LIVE'))
        current=float(frame.iloc[-1].close)
        if not math.isfinite(current) or current<=0: raise ValueError('invalid current market price')
        prices[body.symbol]=current
    except Exception: raise HTTPException(503,'Current live BingX market price is unavailable')
    if body.side=='LONG' and not body.stop_loss<current<body.take_profit: raise HTTPException(400,f'LONG requires stop-loss < current price ({current:g}) < take-profit')
    if body.side=='SHORT' and not body.stop_loss>current>body.take_profit: raise HTTPException(400,f'SHORT requires stop-loss > current price ({current:g}) > take-profit')
    try:
        account=await exchange_snapshot('LIVE',force=True)
        if not await reconcile_uncertain_orders('LIVE',live,account):
            raise HTTPException(409,'A previous Live order is still being reconciled; new orders are paused')
        external_risk_guard('LIVE',account,current,body)
        client_order_id=body.client_order_id or f"qpm{hashlib.sha256(f'{body.symbol}:{body.side}:{datetime.now(timezone.utc).timestamp()}'.encode()).hexdigest()[:28]}"
        pending=read_trading_setting('live_pending_client_orders',[])
        if not isinstance(pending,list):pending=[]
        if client_order_id in pending or any(str(o.get('clientOrderId',''))==client_order_id for o in account.get('orders',[]) if isinstance(o,dict)):
            raise HTTPException(409,'This Live order identifier was already submitted or is awaiting reconciliation')
        await live.test_market_order(body.symbol,'BUY' if body.side=='LONG' else 'SELL',body.side,body.quantity,body.stop_loss,body.take_profit,client_order_id,reference_price=current)
        if not storage.reserve_exchange_order('LIVE',client_order_id):raise HTTPException(409,'This Live order identifier was already submitted or is awaiting reconciliation')
        pending.append(client_order_id);write_trading_setting('live_pending_client_orders',pending[-100:])
        result=await live.place_market_order(body.symbol,'BUY' if body.side=='LONG' else 'SELL',body.side,body.quantity,body.stop_loss,body.take_profit,risk['leverage'],client_order_id=client_order_id,reference_price=current,
            before_submit=lambda:register_uncertain_order('LIVE',body.symbol,body.side,client_order_id))
        confirmed,_=await confirm_external_order('LIVE',live,body.symbol,body.side,result,client_order_id)
        clear_uncertain_order('LIVE',client_order_id)
        pending.remove(client_order_id);write_trading_setting('live_pending_client_orders',pending)
        exchange_cache.pop('LIVE',None)
        return {'accepted':True,'confirmed':True,'environment':'LIVE','result':confirmed}
    except HTTPException: raise
    except BingXAPIError as exc: raise HTTPException(502,str(exc))
    except (TypeError,ValueError): raise HTTPException(502,'BingX live account data was invalid')
    except Exception: raise HTTPException(502,'BingX live order request failed')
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
