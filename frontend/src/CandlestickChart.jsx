import React, { useMemo, useState } from 'react';

const fmt = value => Number(value).toLocaleString('en-US', { maximumFractionDigits: 4 });
const shortTime = value => new Date(Number(value)).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });

export default function CandlestickChart({ candles, price }) {
  const [range, setRange] = useState(60);
  const [hovered, setHovered] = useState(null);
  const bars = useMemo(() => (Array.isArray(candles) ? candles : [])
    .filter(c => [c.open, c.high, c.low, c.close].every(v => Number.isFinite(Number(v))))
    .slice(-range), [candles, range]);

  if (!bars.length) return <div className="empty-chart candle-empty">Waiting for live candles from the market feed.</div>;

  const W = 960, H = 360, left = 74, right = 24, top = 18, bottom = 36;
  const plotW = W - left - right, plotH = H - top - bottom;
  const lows = bars.map(c => Number(c.low)), highs = bars.map(c => Number(c.high));
  const min = Math.min(...lows), max = Math.max(...highs);
  const pad = (max - min || Math.abs(max) * 0.002 || 1) * 0.08;
  const yMin = min - pad, yMax = max + pad;
  const y = value => top + ((yMax - Number(value)) / (yMax - yMin)) * plotH;
  const slot = plotW / bars.length, bodyW = Math.max(2, Math.min(12, slot * 0.62));
  const active = hovered == null ? bars[bars.length - 1] : bars[hovered];

  return <div className="candle-chart-wrap">
    <div className="candle-chart-meta">
      <div className="candle-price"><strong>{fmt(price ?? active.close)}</strong><span>USDT</span><small>{shortTime(active.time)}</small></div>
      <div className="candle-ohlc"><span>O <b>{fmt(active.open)}</b></span><span>H <b>{fmt(active.high)}</b></span><span>L <b>{fmt(active.low)}</b></span><span>C <b className={Number(active.close) >= Number(active.open) ? 'positive' : 'negative'}>{fmt(active.close)}</b></span></div>
      <div className="candle-ranges" aria-label="Chart range">
        {[30, 60, 120].map(n => <button key={n} type="button" className={range === n ? 'active' : ''} aria-pressed={range === n} aria-label={`Show last ${n} candles`} onClick={() => { setRange(n); setHovered(null) }}>{n}</button>)}
      </div>
    </div>
    <div className="candle-svg-scroll"><svg className="candle-svg" viewBox={`0 0 ${W} ${H}`} role="img" aria-label={`Candlestick price chart with ${bars.length} five-minute candles`} onMouseLeave={() => setHovered(null)}>
      {[0, 1, 2, 3, 4].map(i => { const yy = top + plotH * i / 4; const value = yMax - (yMax - yMin) * i / 4; return <g key={i}><line x1={left} x2={W - right} y1={yy} y2={yy} className="candle-grid" /><text x={left - 10} y={yy + 4} textAnchor="end" className="candle-axis-label">{fmt(value)}</text></g> })}
      {bars.map((c, i) => {
        const cx = left + slot * (i + 0.5), openY = y(c.open), closeY = y(c.close), up = Number(c.close) >= Number(c.open);
        const bodyY = Math.min(openY, closeY), bodyH = Math.max(1.5, Math.abs(closeY - openY));
        return <g key={`${c.time}-${i}`} onMouseEnter={() => setHovered(i)} className={hovered === i ? 'candle-hovered' : ''}>
          <line x1={cx} x2={cx} y1={y(c.high)} y2={y(c.low)} className={up ? 'candle-wick up' : 'candle-wick down'} />
          <rect x={cx - bodyW / 2} y={bodyY} width={bodyW} height={bodyH} rx="1" className={up ? 'candle-body up' : 'candle-body down'} />
        </g>;
      })}
      {[0, 1, 2, 3, 4].map(i => { const idx = Math.round(i * (bars.length - 1) / 4); const xx = left + slot * (idx + 0.5); return <text key={i} x={xx} y={H - 10} textAnchor="middle" className="candle-axis-label">{shortTime(bars[idx].time)}</text> })}
    </svg></div>
    <div className="candle-legend"><span><i className="up" /> Bullish</span><span><i className="down" /> Bearish</span><small>5 minute candles · updates with market feed</small></div>
  </div>;
}
