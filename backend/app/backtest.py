import pandas as pd
from .strategy import analyze
from .config import settings

def run_backtest(df, starting_balance=settings.starting_balance, risk_pct=settings.risk_per_trade, fee_rate=settings.taker_fee_rate, leverage=settings.leverage, sl_atr_multiplier=settings.sl_atr_multiplier, risk_reward=settings.risk_reward, min_score=75):
    balance=float(starting_balance); equity=[{"time":int(df.iloc[0].time),"equity":balance}]; trades=[]; position=None; trades_by_day={}
    # Walk forward; strategy function only reads closed candles, so pass the data available at each step.
    for i in range(225,len(df)):
        window=df.iloc[:i+1]
        row=df.iloc[i-1]
        if position:
            p=position; hit=None; exit_price=None
            if p['side']=='LONG':
                if row.low<=p['sl']: hit='STOP_LOSS'; exit_price=p['sl']
                elif row.high>=p['tp']: hit='TAKE_PROFIT'; exit_price=p['tp']
            else:
                if row.high>=p['sl']: hit='STOP_LOSS'; exit_price=p['sl']
                elif row.low<=p['tp']: hit='TAKE_PROFIT'; exit_price=p['tp']
            if hit:
                direction=1 if p['side']=='LONG' else -1; gross=(exit_price-p['entry'])*p['qty']*direction
                exit_fee=exit_price*p['qty']*fee_rate; net=gross-exit_fee-p['entry_fee']; balance+=gross-exit_fee
                trades.append({"symbol":p['symbol'],"side":p['side'],"entry":p['entry'],"exit":exit_price,"quantity":p['qty'],"net_pnl":net,"reason":hit,"opened_at":p['time']}); position=None
        if not position:
            sig=analyze(window,min_score=min_score)
            day_key=str(pd.to_datetime(int(row.time),unit='ms',utc=True).date())
            if sig.get('signal') in ('LONG','SHORT') and sig.get('atr') and trades_by_day.get(day_key,0)<settings.max_trades_per_day:
                entry=float(row.close); stop=sl_atr_multiplier*float(sig['atr']); direction=1 if sig['signal']=='LONG' else -1
                sl=entry-direction*stop
                risk_per_unit=stop+fee_rate*(entry+sl)
                qty=min((balance*risk_pct)/risk_per_unit,balance*leverage/entry)
                actual_risk=qty*risk_per_unit
                if sig['signal']=='LONG': tp=(entry*(1+fee_rate)+risk_reward*actual_risk/qty)/(1-fee_rate)
                else: tp=(entry*(1-fee_rate)-risk_reward*actual_risk/qty)/(1+fee_rate)
                entry_fee=entry*qty*fee_rate
                position={"symbol":"BACKTEST","side":sig['signal'],"entry":entry,"qty":qty,"sl":sl,"tp":tp,"time":int(row.time),"entry_fee":entry_fee}
                balance-=entry_fee; trades_by_day[day_key]=trades_by_day.get(day_key,0)+1
        equity.append({"time":int(row.time),"equity":balance})
    wins=sum(t['net_pnl']>0 for t in trades); losses=sum(t['net_pnl']<=0 for t in trades); gross_profit=sum(t['net_pnl'] for t in trades if t['net_pnl']>0); gross_loss=abs(sum(t['net_pnl'] for t in trades if t['net_pnl']<0))
    peak=starting_balance; max_dd=0
    for p in equity:
        peak=max(peak,p['equity']); max_dd=max(max_dd,(peak-p['equity'])/peak if peak else 0)
    return {"starting_balance":starting_balance,"ending_balance":balance,"net_pnl":balance-starting_balance,"return_pct":(balance/starting_balance-1)*100,"total_trades":len(trades),"wins":wins,"losses":losses,"win_rate":wins/len(trades)*100 if trades else 0,"profit_factor":gross_profit/gross_loss if gross_loss else None,"max_drawdown_pct":max_dd*100,"equity_curve":equity,"trades":trades[-100:],"note":"Historical baseline simulation only. This single-timeframe 5M replay does not evaluate the live 1H/15M/5M strategy or its supply/demand, recent order-flow, funding, open-interest, or Fear & Greed confirmations. It includes fees, leverage caps and the daily entry cap, but excludes funding costs, order-book slippage, liquidation and daily-loss blocking. Same-candle stop/target collisions are resolved stop-first; an open final position is not force-closed."}
