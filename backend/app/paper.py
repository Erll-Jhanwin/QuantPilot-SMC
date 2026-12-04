from dataclasses import dataclass, asdict
from datetime import datetime, timezone, date
from typing import Optional
from .config import settings
from . import storage

@dataclass
class Position:
    id:int; symbol:str; side:str; entry:float; quantity:float; stop_loss:float; take_profit:float; opened_at:str
    entry_fee:float; risk_amount:float; expected_profit:float; expected_loss:float; entry_signal:str='multi-strategy'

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
    def open(self,symbol,side,price,atr,signal='multi-strategy',structural_stop=None):
        self._roll_day()
        if len(self.positions)>=settings.max_open_positions or any(p.symbol==symbol for p in self.positions): return None
        if self.trades_today >= settings.max_trades_per_day: return None
        if self.realized_today<=-(settings.starting_balance*settings.daily_loss_limit) or price<=0 or atr<=0: return None
        if side not in ('LONG','SHORT'): return None
        equity=self.equity(); risk_budget=equity*settings.risk_per_trade
        direction=1 if side=='LONG' else -1
        fallback_distance=atr*settings.sl_atr_multiplier
        proposed_stop=float(structural_stop) if structural_stop is not None else price-direction*fallback_distance
        if (side=='LONG' and not 0 < proposed_stop < price) or (side=='SHORT' and proposed_stop <= price):
            proposed_stop=price-direction*fallback_distance
        stop_distance=abs(price-proposed_stop)
        fee=settings.taker_fee_rate
        # Size to the requested NET loss after entry and stop-exit fees.
        risk_per_unit=stop_distance + fee*(price+proposed_stop)
        qty=min(risk_budget/risk_per_unit,(equity*settings.leverage)/price)
        if qty<=0:return None
        sl=proposed_stop
        actual_risk=qty*risk_per_unit
        # Solve target price so estimated net profit after entry/exit fees is R times risk.
        if side=='LONG':
            tp=(price*(1+fee)+settings.risk_reward*actual_risk/qty)/(1-fee)
        else:
            tp=(price*(1-fee)-settings.risk_reward*actual_risk/qty)/(1+fee)
        if (side=='LONG' and tp<=price) or (side=='SHORT' and tp>=price): return None
        entry_fee=price*qty*fee
        expected_profit=abs(tp-price)*qty-(entry_fee+tp*qty*fee)
        expected_loss=stop_distance*qty+entry_fee+sl*qty*fee
        self.balance-=entry_fee
        p=Position(self.next_id,symbol,side,price,qty,sl,tp,datetime.now(timezone.utc).isoformat(),entry_fee,actual_risk,expected_profit,expected_loss,signal)
        self.next_id+=1; self.trades_today+=1; self.positions.append(p); self.persist(); return asdict(p)
    def close(self,p,price,reason):
        direction=1 if p.side=='LONG' else -1; gross=(price-p.entry)*p.quantity*direction
        exit_fee=price*p.quantity*settings.taker_fee_rate; net=gross-exit_fee-p.entry_fee
        self.balance+=gross-exit_fee; self.realized_today+=net; self.positions=[x for x in self.positions if x.id!=p.id]
        opened=datetime.fromisoformat(p.opened_at); closed=datetime.now(timezone.utc)
        t={**asdict(p),'exit':price,'exit_price':price,'gross_pnl':gross,'exit_fee':exit_fee,'net_pnl':net,'reason':reason,'closed_at':closed.isoformat(),'duration_seconds':(closed-opened).total_seconds()}
        storage.save_trade(t); self.persist(); return t
    def mark(self,symbol,high,low,close):
        closed=[]
        for p in list(self.positions):
            if p.symbol!=symbol: continue
            if p.side=='LONG':
                if low<=p.stop_loss: closed.append(self.close(p,p.stop_loss,'STOP_LOSS'))
                elif high>=p.take_profit: closed.append(self.close(p,p.take_profit,'TAKE_PROFIT'))
            else:
                if high>=p.stop_loss: closed.append(self.close(p,p.stop_loss,'STOP_LOSS'))
                elif low<=p.take_profit: closed.append(self.close(p,p.take_profit,'TAKE_PROFIT'))
        return closed
broker=PaperBroker()
