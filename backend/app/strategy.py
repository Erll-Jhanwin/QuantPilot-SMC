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


def _supply_demand(df: pd.DataFrame, side: str, atr: float) -> dict:
    """Find the nearest fresh 15m base that launched a directional impulse."""
    zones = []
    start = max(3, len(df) - 90)
    for i in range(start, len(df) - 2):
        base = df.iloc[i]
        impulse = df.iloc[i + 1]
        if side == 'LONG':
            qualifies = impulse.close > impulse.open and float(impulse.close - impulse.open) >= 0.8 * atr
            low, high = float(base.low), float(max(base.open, base.close))
            invalid = df.iloc[i + 2:-1].close.lt(low).any()
        else:
            qualifies = impulse.close < impulse.open and float(impulse.open - impulse.close) >= 0.8 * atr
            low, high = float(min(base.open, base.close)), float(base.high)
            invalid = df.iloc[i + 2:-1].close.gt(high).any()
        if not qualifies or invalid or high <= low:
            continue
        touches = int(((df.iloc[i + 2:-1].low <= high) & (df.iloc[i + 2:-1].high >= low)).sum())
        if touches <= 2:
            zones.append({'low': low, 'high': high, 'origin_time': int(base.time), 'retests': touches})
    if not zones:
        return {'found': False, 'in_zone': False, 'fresh': False, 'zone': None}
    price = float(df.iloc[-2].close)
    eligible = [z for z in zones if (z['low'] <= price <= z['high'])]
    zone = min(eligible, key=lambda z: z['retests']) if eligible else min(zones, key=lambda z: min(abs(price-z['high']), abs(price-z['low'])))
    return {'found': True, 'in_zone': zone['low'] <= price <= zone['high'], 'fresh': zone['retests'] <= 1, 'zone': zone}


def _market_confirmations(context: dict | None, side: str) -> dict:
    """Interpret fresh exchange microstructure and derivatives context."""
    context = context or {}
    flow = context.get('order_flow') if isinstance(context.get('order_flow'), dict) else {}
    metrics = context.get('derivatives') if isinstance(context.get('derivatives'), dict) else {}
    flow_ok = bool(context.get('fresh')) and flow.get('imbalance') is not None
    imbalance = float(flow.get('imbalance') or 0.0)
    flow_aligned = flow_ok and (imbalance >= 0.08 if side == 'LONG' else imbalance <= -0.08)
    funding = metrics.get('funding_rate')
    oi_change = metrics.get('open_interest_change_pct')
    funding_ok = funding is not None
    # Crowded positioning is a caution signal, not a directional entry by itself.
    funding_crowded = bool(funding_ok and ((side == 'LONG' and float(funding) > 0.001) or (side == 'SHORT' and float(funding) < -0.001)))
    oi_supports = oi_change is not None and float(oi_change) >= 0.25
    global_sentiment = context.get('global_sentiment') if isinstance(context.get('global_sentiment'), dict) else {}
    try:
        sentiment_value = int(global_sentiment.get('value'))
        sentiment_ok = bool(global_sentiment.get('fresh')) and 10 < sentiment_value < 90
    except (TypeError, ValueError):
        sentiment_value, sentiment_ok = None, False
    return {
        'order_flow': {'available': flow_ok, 'imbalance': imbalance if flow_ok else None, 'aligned': bool(flow_aligned)},
        'derivatives': {'available': funding_ok, 'funding_rate': float(funding) if funding_ok else None,
                        'open_interest_change_pct': float(oi_change) if oi_change is not None else None,
                        'crowded': funding_crowded, 'open_interest_expanding': bool(oi_supports)},
        'global_sentiment': global_sentiment,
        'global_sentiment_ok': sentiment_ok,
        'sentiment': 'CROWDED' if funding_crowded else ('RISK_ON' if oi_supports and flow_aligned else 'MIXED' if flow_ok else 'UNAVAILABLE'),
    }


def analyze_smc(df_1h: pd.DataFrame, df_15m: pd.DataFrame, df_5m: pd.DataFrame,
                min_score: int = 75, risk_reward: float = 3.0, market_context: dict | None = None) -> dict:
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

    demand = _supply_demand(m, 'LONG', float(mrow.atr) if pd.notna(mrow.atr) else atr)
    supply = _supply_demand(m, 'SHORT', float(mrow.atr) if pd.notna(mrow.atr) else atr)
    long_context = _market_confirmations(market_context, 'LONG')
    short_context = _market_confirmations(market_context, 'SHORT')

    long_points = {
        'htf_trend':14 if bias=='BULLISH' else 0,
        'liquidity_sweep':14 if bullish_sweep else 0,
        'market_structure_shift':10 if bullish_mss else 0,
        'displacement':10 if bullish_displacement else 0,
        'fair_value_gap':10 if bullish_fvg else 0,
        'order_block':6 if bullish_ob else 0,
        'premium_discount':4 if discount else 0,
        'supply_demand':10 if demand['in_zone'] and demand['fresh'] else 0,
        'order_flow':12 if long_context['order_flow']['aligned'] else 0,
        'derivatives_positioning':6 if long_context['derivatives']['open_interest_expanding'] and not long_context['derivatives']['crowded'] else 0,
        'sentiment_context':4 if long_context['global_sentiment_ok'] else 0,
    }
    short_points = {
        'htf_trend':14 if bias=='BEARISH' else 0,
        'liquidity_sweep':14 if bearish_sweep else 0,
        'market_structure_shift':10 if bearish_mss else 0,
        'displacement':10 if bearish_displacement else 0,
        'fair_value_gap':10 if bearish_fvg else 0,
        'order_block':6 if bearish_ob else 0,
        'premium_discount':4 if premium else 0,
        'supply_demand':10 if supply['in_zone'] and supply['fresh'] else 0,
        'order_flow':12 if short_context['order_flow']['aligned'] else 0,
        'derivatives_positioning':6 if short_context['derivatives']['open_interest_expanding'] and not short_context['derivatives']['crowded'] else 0,
        'sentiment_context':4 if short_context['global_sentiment_ok'] else 0,
    }
    long_score, short_score = sum(long_points.values()), sum(short_points.values())
    direction = 'LONG' if long_score >= short_score else 'SHORT'
    score = max(long_score, short_score)
    # Mandatory conditions prevent a high score from bypassing the actual entry pattern.
    mandatory = (bullish_sweep and bullish_displacement and bullish_mss and bullish_fvg and bias=='BULLISH'
                 and demand['in_zone'] and demand['fresh'] and long_context['order_flow']['aligned']
                 and not long_context['derivatives']['crowded']) if direction=='LONG' else (
                 bearish_sweep and bearish_displacement and bearish_mss and bearish_fvg and bias=='BEARISH'
                 and supply['in_zone'] and supply['fresh'] and short_context['order_flow']['aligned']
                 and not short_context['derivatives']['crowded'])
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
        'votes':points,'reason':f"{bias} HTF bias; {score}% confluence; sweep={bullish_sweep or bearish_sweep}; MSS={bullish_mss or bearish_mss}; FVG={bullish_fvg or bearish_fvg}; supply/demand={demand['in_zone'] if direction=='LONG' else supply['in_zone']}; order flow={long_context['order_flow']['aligned'] if direction=='LONG' else short_context['order_flow']['aligned']}; derivatives crowded={long_context['derivatives']['crowded'] if direction=='LONG' else short_context['derivatives']['crowded']}",
        'confirmations':sum(v>0 for v in points.values()),'market_bias':bias,'liquidity_sweep':bool(bullish_sweep or bearish_sweep), 'fvg_retest':bool(bullish_fvg or bearish_fvg),
        'mss':bool(bullish_mss or bearish_mss),'fvg':bool(bullish_fvg or bearish_fvg),'order_block':bool(bullish_ob or bearish_ob),
        'premium_discount':'DISCOUNT' if discount else ('PREMIUM' if premium else 'EQUILIBRIUM'),
        'price':entry,'atr':atr,'entry':entry,'stop_loss':float(stop),'take_profit':float(target),
        'fvg_zone':{'low':fvg_low,'high':fvg_high,'origin_time':fvg_origin} if fvg_low is not None else None,
        'candle_time':int(row.time),'volume':float(row.volume),'volume_confirmation':bool(vol_ok),
        'timeframes':{'trend':'1h','setup':'15m','entry':'5m'},'mandatory_conditions_met':bool(mandatory and valid),
        'supply_demand': {'demand': demand, 'supply': supply},
        'market_context': long_context if direction == 'LONG' else short_context,
        'entry_quality': {'trend_aligned': bias == ('BULLISH' if direction == 'LONG' else 'BEARISH'),
                          'structure_confirmed': bullish_mss if direction == 'LONG' else bearish_mss,
                          'fresh_zone': demand['in_zone'] and demand['fresh'] if direction == 'LONG' else supply['in_zone'] and supply['fresh'],
                          'order_flow_aligned': long_context['order_flow']['aligned'] if direction == 'LONG' else short_context['order_flow']['aligned']}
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
