"""Rule-based SMC/ICT multi-timeframe signal engine.

All structures are calculated from closed candles only. Pivot confirmation uses
right-hand candles, so no future bars are used for live signals.
"""
from __future__ import annotations
import pandas as pd
import numpy as np


def enrich(df: pd.DataFrame) -> pd.DataFrame:
    x = df.copy()
    c = x.close.astype(float)
    x['ema50'] = c.ewm(span=50, adjust=False).mean()
    x['ema200'] = c.ewm(span=200, adjust=False).mean()
    x['ema9'] = c.ewm(span=9, adjust=False).mean()
    x['ema21'] = c.ewm(span=21, adjust=False).mean()
    pc = c.shift(1)
    tr = pd.concat([(x.high-x.low).abs(), (x.high-pc).abs(), (x.low-pc).abs()], axis=1).max(axis=1)
    x['atr'] = tr.rolling(14, min_periods=14).mean()
    delta = c.diff()
    gain = delta.clip(lower=0).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1/14, adjust=False, min_periods=14).mean()
    rs = gain / loss.replace(0, np.nan)
    x['rsi14'] = 100 - (100 / (1 + rs))
    x['rsi14'] = x['rsi14'].where(loss.ne(0), 100.0)
    x['macd'] = c.ewm(span=12, adjust=False).mean() - c.ewm(span=26, adjust=False).mean()
    x['macd_signal'] = x['macd'].ewm(span=9, adjust=False).mean()
    x['macd_hist'] = x['macd'] - x['macd_signal']
    x['vol_sma20'] = x.volume.rolling(20, min_periods=5).mean()
    x['swing_high'] = x.high.shift(2).rolling(5, min_periods=5).max()
    x['swing_low'] = x.low.shift(2).rolling(5, min_periods=5).min()
    return x


def _empty(reason: str) -> dict:
    return {'signal':'HOLD','score':0,'confidence_label':'NO SETUP','votes':{},'reason':reason,
            'confirmations':0,'entry':None,'stop_loss':None,'take_profit':None}


def analyze_smc(df_1h: pd.DataFrame, df_15m: pd.DataFrame, df_5m: pd.DataFrame,
                min_score: int = 75, risk_reward: float = 3.0) -> dict:
    if min(len(df_1h), len(df_15m), len(df_5m)) < 30:
        return _empty('Waiting for at least 30 candles on each timeframe')
    h, m, x = enrich(df_1h), enrich(df_15m), enrich(df_5m)
    # Last row may still be forming on exchange; use only completed candles.
    hrow, mrow, row = h.iloc[-2], m.iloc[-2], x.iloc[-2]
    prev = x.iloc[-3]
    if pd.isna(row.atr) or pd.isna(row.swing_high) or pd.isna(row.swing_low):
        return _empty('Indicators are warming up')

    bias = 'BULLISH' if hrow.close > hrow.ema200 and hrow.ema50 > hrow.ema200 else (
        'BEARISH' if hrow.close < hrow.ema200 and hrow.ema50 < hrow.ema200 else 'NEUTRAL')
    # 15m dealing range and premium/discount location.
    look = m.iloc[-22:-2]
    range_high, range_low = float(look.high.max()), float(look.low.min())
    equilibrium = (range_high + range_low) / 2
    discount = float(mrow.close) <= equilibrium
    premium = float(mrow.close) >= equilibrium

    # Detect a liquidity raid in the recent completed 5M bars (not the live candle).
    bullish_sweep = bearish_sweep = False
    sweep_low = sweep_high = None
    for j in range(max(5, len(x)-10), len(x)-2):
        bar = x.iloc[j]
        prior = x.iloc[max(0,j-6):j]
        if len(prior) < 3: continue
        lo, hi = float(prior.low.min()), float(prior.high.max())
        if float(bar.low) < lo and float(bar.close) > lo:
            bullish_sweep, sweep_low = True, min(float(bar.low), sweep_low or float(bar.low))
        if float(bar.high) > hi and float(bar.close) < hi:
            bearish_sweep, sweep_high = True, max(float(bar.high), sweep_high or float(bar.high))

    # Find a recently formed displacement FVG, then require the latest closed candle
    # to revisit/overlap the gap before considering an entry.
    body = abs(float(row.close-row.open))
    atr = float(row.atr)
    bullish_fvg = bearish_fvg = False
    bullish_displacement = bearish_displacement = False
    fvg_low = fvg_high = None
    fvg_origin = None
    for k in range(len(x)-3, max(3, len(x)-9), -1):
        left, middle, right = x.iloc[k-2], x.iloc[k-1], x.iloc[k]
        mid_atr = float(middle.atr) if pd.notna(middle.atr) else atr
        mid_body = abs(float(middle.close-middle.open))
        if float(left.high) < float(right.low) and middle.close > middle.open and mid_body >= .55*mid_atr:
            gap_low, gap_high = float(left.high), float(right.low)
            if float(row.low) <= gap_high and float(row.high) >= gap_low:
                bullish_fvg, bullish_displacement = True, True
                fvg_low, fvg_high, fvg_origin = gap_low, gap_high, int(right.time)
                break
        if float(left.low) > float(right.high) and middle.close < middle.open and mid_body >= .55*mid_atr:
            gap_low, gap_high = float(right.high), float(left.low)
            if float(row.high) >= gap_low and float(row.low) <= gap_high:
                bearish_fvg, bearish_displacement = True, True
                fvg_low, fvg_high, fvg_origin = gap_low, gap_high, int(right.time)
                break

    # MSS confirmation: the latest closed candle holds beyond a previously confirmed swing.
    bullish_mss = pd.notna(prev.swing_high) and float(row.close) > float(prev.swing_high)
    bearish_mss = pd.notna(prev.swing_low) and float(row.close) < float(prev.swing_low)
    vol_ok = pd.notna(row.vol_sma20) and float(row.volume) >= float(row.vol_sma20)
    # Order-block proxy: last opposing candle in the displacement leg (bounded lookback).
    recent = x.iloc[-8:-2]
    bullish_ob = bool(((recent.close < recent.open) & (recent.high >= row.close - 1.5*atr)).any())
    bearish_ob = bool(((recent.close > recent.open) & (recent.low <= row.close + 1.5*atr)).any())

    long_points = {
        'htf_trend':20 if bias=='BULLISH' else 0,
        'liquidity_sweep':20 if bullish_sweep else 0,
        'market_structure_shift':15 if bullish_mss else 0,
        'displacement':15 if bullish_displacement else 0,
        'fair_value_gap':15 if bullish_fvg else 0,
        'order_block':10 if bullish_ob else 0,
        'premium_discount':5 if discount else 0,
    }
    short_points = {
        'htf_trend':20 if bias=='BEARISH' else 0,
        'liquidity_sweep':20 if bearish_sweep else 0,
        'market_structure_shift':15 if bearish_mss else 0,
        'displacement':15 if bearish_displacement else 0,
        'fair_value_gap':15 if bearish_fvg else 0,
        'order_block':10 if bearish_ob else 0,
        'premium_discount':5 if premium else 0,
    }
    long_score, short_score = sum(long_points.values()), sum(short_points.values())
    direction = 'LONG' if long_score >= short_score else 'SHORT'
    score = max(long_score, short_score)
    # Mandatory conditions prevent a high score from bypassing the actual entry pattern.
    mandatory = (bullish_sweep and bullish_displacement and bullish_mss and bullish_fvg and bias=='BULLISH') if direction=='LONG' else (bearish_sweep and bearish_displacement and bearish_mss and bearish_fvg and bias=='BEARISH')
    signal = direction if score >= min_score and mandatory else 'HOLD'
    entry = float(row.close)
    prior_low = float(x.iloc[-8:-2].low.min())
    prior_high = float(x.iloc[-8:-2].high.max())
    # Structure stop with ATR padding; risk/reward is based on actual stop distance.
    if direction=='LONG':
        structural = min(float(row.low), prior_low)
        stop = structural - 0.15*atr
        target = entry + (entry-stop)*risk_reward
    else:
        structural = max(float(row.high), prior_high)
        stop = structural + 0.15*atr
        target = entry - (stop-entry)*risk_reward
    valid = stop < entry < target if direction=='LONG' else target < entry < stop
    if not valid or abs(entry-stop) <= 0:
        signal='HOLD'
    points = long_points if direction=='LONG' else short_points
    return {
        'signal':signal,'candidate':direction,'score':int(score),'long_score':int(long_score),'short_score':int(short_score),
        'confidence_label':'HIGH CONFLUENCE' if score>=85 and mandatory else ('QUALIFIED' if score>=min_score and mandatory else 'WATCHLIST'),
        'votes':points,'reason':f"{bias} HTF bias; {score}% confluence; sweep={bullish_sweep or bearish_sweep}; MSS={bullish_mss or bearish_mss}; FVG={bullish_fvg or bearish_fvg}",
        'confirmations':sum(v>0 for v in points.values()),'market_bias':bias,'liquidity_sweep':bool(bullish_sweep or bearish_sweep), 'fvg_retest':bool(bullish_fvg or bearish_fvg),
        'mss':bool(bullish_mss or bearish_mss),'fvg':bool(bullish_fvg or bearish_fvg),'order_block':bool(bullish_ob or bearish_ob),
        'premium_discount':'DISCOUNT' if discount else ('PREMIUM' if premium else 'EQUILIBRIUM'),
        'price':entry,'atr':atr,'entry':entry,'stop_loss':float(stop),'take_profit':float(target),
        'fvg_zone':{'low':fvg_low,'high':fvg_high,'origin_time':fvg_origin} if fvg_low is not None else None,
        'candle_time':int(row.time),'volume':float(row.volume),'volume_confirmation':bool(vol_ok),
        'timeframes':{'trend':'1h','setup':'15m','entry':'5m'},'mandatory_conditions_met':bool(mandatory and valid)
    }


def analyze(df: pd.DataFrame, min_score: int = 75) -> dict:
    """Single-timeframe SMC fallback for historical 5m backtests."""
    if len(df) < 230:
        return _empty('Need at least 230 candles for a stable 5m backtest')
    x = enrich(df)
    row, prev = x.iloc[-2], x.iloc[-3]
    if pd.isna(row.atr): return _empty('Indicators not ready')
    trend = 'LONG' if row.ema50 > row.ema200 else 'SHORT' if row.ema50 < row.ema200 else 'HOLD'
    sweep_l = row.low < row.swing_low and row.close > row.swing_low if pd.notna(row.swing_low) else False
    sweep_s = row.high > row.swing_high and row.close < row.swing_high if pd.notna(row.swing_high) else False
    disp_l = row.close > row.open and abs(row.close-row.open) >= .55*row.atr
    disp_s = row.close < row.open and abs(row.close-row.open) >= .55*row.atr
    fvg_l = x.iloc[-4].high < row.low
    fvg_s = x.iloc[-4].low > row.high
    mss_l = pd.notna(prev.swing_high) and row.close > prev.swing_high
    mss_s = pd.notna(prev.swing_low) and row.close < prev.swing_low
    long_score = (20 if trend=='LONG' else 0)+(20 if sweep_l else 0)+(15 if mss_l else 0)+(15 if disp_l else 0)+(15 if fvg_l else 0)+(10 if row.close>row.ema50 else 0)+(5 if row.close<row.ema200*1.02 else 0)
    short_score = (20 if trend=='SHORT' else 0)+(20 if sweep_s else 0)+(15 if mss_s else 0)+(15 if disp_s else 0)+(15 if fvg_s else 0)+(10 if row.close<row.ema50 else 0)+(5 if row.close>row.ema200*.98 else 0)
    side = 'LONG' if long_score>=short_score else 'SHORT'; score=max(long_score,short_score)
    mandatory = (trend=='LONG' and sweep_l and disp_l and mss_l and fvg_l) if side=='LONG' else (trend=='SHORT' and sweep_s and disp_s and mss_s and fvg_s)
    entry=float(row.close); dist=max(float(row.atr)*1.2, entry*.0005)
    sl=entry-dist if side=='LONG' else entry+dist; tp=entry+dist*3 if side=='LONG' else entry-dist*3
    sig=side if score>=min_score and mandatory else 'HOLD'
    return {'signal':sig,'candidate':side,'score':int(score),'votes':{},'confirmations':sum([sweep_l or sweep_s,mss_l or mss_s,disp_l or disp_s,fvg_l or fvg_s]),'price':entry,'atr':float(row.atr),'entry':entry,'stop_loss':sl,'take_profit':tp,'candle_time':int(row.time),'reason':f'Single-timeframe SMC: {score}%; mandatory={mandatory}'}
