from dataclasses import dataclass, asdict
from datetime import datetime, timezone, date
from typing import Optional
from .config import settings
from . import storage

def build_position_plan(side, price, atr, equity, structural_stop=None, risk_budget=None, target_profit_cash=None, max_quantity=None):
    """Shared Paper/exchange sizing and bracket calculation."""
    if side not in ('LONG', 'SHORT') or price <= 0 or atr <= 0 or equity <= 0:
        return None
    risk_budget = equity * settings.risk_per_trade if risk_budget is None else float(risk_budget)
    direction = 1 if side == 'LONG' else -1
    fallback_distance = atr * settings.sl_atr_multiplier
    stop = float(structural_stop) if structural_stop is not None else price - direction * fallback_distance
    if (side == 'LONG' and not 0 < stop < price) or (side == 'SHORT' and stop <= price):
        stop = price - direction * fallback_distance
    stop_distance = abs(price - stop)
    fee = settings.taker_fee_rate
    risk_per_unit = stop_distance + fee * (price + stop)
    if risk_per_unit <= 0:
        return None
    quantity = min(risk_budget / risk_per_unit, (equity * settings.leverage) / price)
    if max_quantity is not None:
        quantity = min(quantity, float(max_quantity))
    if quantity <= 0:
        return None
    actual_risk = quantity * risk_per_unit
    if target_profit_cash is not None:
        target_cash = float(target_profit_cash)
        if side == 'LONG':
            target = (target_cash / quantity + price * (1 + fee)) / (1 - fee)
        else:
            target = (price * (1 - fee) - target_cash / quantity) / (1 + fee)
    elif side == 'LONG':
        target = (price * (1 + fee) + settings.risk_reward * actual_risk / quantity) / (1 - fee)
    else:
        target = (price * (1 - fee) - settings.risk_reward * actual_risk / quantity) / (1 + fee)
    if (side == 'LONG' and target <= price) or (side == 'SHORT' and target >= price):
        return None
    entry_fee = price * quantity * fee
    expected_profit = abs(target - price) * quantity - entry_fee - target * quantity * fee
    expected_loss = stop_distance * quantity + entry_fee + stop * quantity * fee
    return {'quantity': quantity, 'stop_loss': stop, 'take_profit': target,
            'risk_amount': actual_risk, 'expected_profit': expected_profit,
            'expected_loss': expected_loss, 'entry_fee': entry_fee}

@dataclass
class Position:
    id:int; symbol:str; side:str; entry:float; quantity:float; stop_loss:float; take_profit:float; opened_at:str
    entry_fee:float; risk_amount:float; expected_profit:float; expected_loss:float; entry_signal:str='multi-strategy'
    entry_context:dict|None=None

class PaperBroker:
    def __init__(self):
        self.balance=settings.starting_balance; self.positions:list[Position]=[]; self.realized_today=0.0; self.day=date.today(); self.next_id=1; self.trades_today=0
    def restore(self):
        state=storage.load_account(settings.starting_balance)
        self.balance=float(state.get('balance',settings.starting_balance)); self.realized_today=float(state.get('realized_today',0.0))
        if state.get('day'):
            try: self.day=date.fromisoformat(state['day'])
            except ValueError: self.day=date.today()
        restored=[]
        for item in storage.load_positions():
            try: restored.append(Position(**item))
            except (TypeError,ValueError): continue
        self.positions=restored; self.next_id=max(max([p.id for p in restored],default=0),storage.max_trade_id())+1
        self.trades_today=len([t for t in storage.get_trades(1000) if str(t.get('closed_at',''))[:10]==date.today().isoformat()])+len([p for p in restored if str(p.opened_at)[:10]==date.today().isoformat()])
    def persist(self):
        storage.save_account(self.balance,self.realized_today,self.day)
        storage.save_positions([asdict(p) for p in self.positions])
    def _roll_day(self):
        if date.today()!=self.day: self.day=date.today(); self.realized_today=0.0; self.trades_today=0
    def unrealized(self,prices=None):
        prices=prices or {}; return sum(((prices.get(p.symbol,p.entry)-p.entry)*p.quantity*(1 if p.side=='LONG' else -1)) for p in self.positions)
    def equity(self,prices=None): return self.balance+self.unrealized(prices)
    def open(self,symbol,side,price,atr,signal='multi-strategy',structural_stop=None,entry_context=None):
        self._roll_day()
        if len(self.positions)>=settings.max_open_positions or any(p.symbol==symbol for p in self.positions): return None
        if self.trades_today >= settings.max_trades_per_day: return None
        if self.realized_today<=-(settings.starting_balance*settings.daily_loss_limit) or price<=0 or atr<=0: return None
        equity=self.equity()
        plan=build_position_plan(side,price,atr,equity,structural_stop)
        if not plan:return None
        qty=plan['quantity']; sl=plan['stop_loss']; tp=plan['take_profit']
        actual_risk=plan['risk_amount']; entry_fee=plan['entry_fee']
        expected_profit=plan['expected_profit']; expected_loss=plan['expected_loss']
        self.balance-=entry_fee
        p=Position(self.next_id,symbol,side,price,qty,sl,tp,datetime.now(timezone.utc).isoformat(),entry_fee,actual_risk,expected_profit,expected_loss,signal,entry_context)
        self.next_id+=1; self.trades_today+=1; self.positions.append(p); self.persist(); return asdict(p)
    def close(self,p,price,reason,exit_context=None):
        direction=1 if p.side=='LONG' else -1; gross=(price-p.entry)*p.quantity*direction
        exit_fee=price*p.quantity*settings.taker_fee_rate; net=gross-exit_fee-p.entry_fee
        self.balance+=gross-exit_fee; self.realized_today+=net; self.positions=[x for x in self.positions if x.id!=p.id]
        opened=datetime.fromisoformat(p.opened_at); closed=datetime.now(timezone.utc)
        t={**asdict(p),'exit':price,'exit_price':price,'gross_pnl':gross,'exit_fee':exit_fee,'net_pnl':net,'reason':reason,'closed_at':closed.isoformat(),'duration_seconds':(closed-opened).total_seconds()}
        from . import learning
        history=storage.get_learning_records(5000)
        analysis=learning.analyze_closed_trade(t,p.entry_context or {},exit_context or {},history)
        storage.record_learning_trade(t,p.entry_context or {},exit_context or {},analysis)
        self.persist(); return t
    def mark(self,symbol,high,low,close,exit_context=None):
        closed=[]
        for p in list(self.positions):
            if p.symbol!=symbol: continue
            if p.side=='LONG':
                if low<=p.stop_loss: closed.append(self.close(p,p.stop_loss,'STOP_LOSS',exit_context))
                elif high>=p.take_profit: closed.append(self.close(p,p.take_profit,'TAKE_PROFIT',exit_context))
            else:
                if high>=p.stop_loss: closed.append(self.close(p,p.stop_loss,'STOP_LOSS',exit_context))
                elif low<=p.take_profit: closed.append(self.close(p,p.take_profit,'TAKE_PROFIT',exit_context))
        return closed
broker=PaperBroker()
