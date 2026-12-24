import React, { useEffect, useMemo, useState } from 'react';
import { Area, AreaChart, CartesianGrid, ResponsiveContainer, Tooltip, XAxis, YAxis } from 'recharts';

const usd = value => value == null || !Number.isFinite(Number(value)) ? '—' : `$${Number(value).toLocaleString('en-US', { maximumFractionDigits: Number(value) < 1 ? 8 : 2 })}`;
const compactUsd = value => value == null || !Number.isFinite(Number(value)) ? '—' : `$${Number(value).toLocaleString('en-US', { notation: 'compact', maximumFractionDigits: 2 })}`;
const percent = value => value == null || !Number.isFinite(Number(value)) ? '—' : `${Number(value) > 0 ? '+' : ''}${Number(value).toFixed(2)}%`;
const dateLabel = value => new Date(Number(value)).toLocaleDateString([], { month: 'short', day: 'numeric' });

export default function CoinGeckoMarkets({ request }) {
    const [markets, setMarkets] = useState([]);
    const [marketMeta, setMarketMeta] = useState(null);
    const [activeId, setActiveId] = useState('');
    const [detail, setDetail] = useState(null);
    const [history, setHistory] = useState([]);
    const [days, setDays] = useState(30);
    const [loading, setLoading] = useState(true);
    const [detailLoading, setDetailLoading] = useState(false);
    const [error, setError] = useState('');
    const [search, setSearch] = useState('');
    const [searchResults, setSearchResults] = useState([]);
    const [searchLoading, setSearchLoading] = useState(false);
    const [page, setPage] = useState(1);
    const pageSize = 15;

    useEffect(() => {
        let active = true;
        let timer;
        const refresh = async () => {
            try {
                const result = await request('/api/coingecko/markets?page=1&per_page=100');
                if (!active) return;
                setMarkets(Array.isArray(result.data) ? result.data : []);
                setMarketMeta(result.meta || null);
                setError('');
            } catch (problem) {
                if (active) setError(problem.message || 'CoinGecko market data is temporarily unavailable.');
            } finally {
                if (active) { setLoading(false); timer = setTimeout(refresh, 60000); }
            }
        };
        refresh();
        return () => { active = false; clearTimeout(timer); };
    }, [request]);

    useEffect(() => {
        if (!activeId && markets.length) setActiveId(markets[0].id);
    }, [markets, activeId]);

    useEffect(() => {
        if (!activeId) return undefined;
        let active = true;
        setDetailLoading(true);
        setDetail(null);
        setHistory([]);
        Promise.all([
            request(`/api/coingecko/coins/${encodeURIComponent(activeId)}`),
            request(`/api/coingecko/coins/${encodeURIComponent(activeId)}/history?days=${days}`),
        ]).then(([coin, chart]) => {
            if (!active) return;
            setDetail(coin.data || null);
            setHistory(Array.isArray(chart.data) ? chart.data : []);
        }).catch(problem => {
            if (active) setError(problem.message || 'CoinGecko details are temporarily unavailable.');
        }).finally(() => { if (active) setDetailLoading(false); });
        return () => { active = false; };
    }, [activeId, days, request]);

    useEffect(() => {
        const query = search.trim();
        if (query.length < 2) { setSearchResults([]); setSearchLoading(false); return undefined; }
        let active = true;
        const timer = setTimeout(async () => {
            setSearchLoading(true);
            try {
                const result = await request(`/api/coingecko/search?q=${encodeURIComponent(query)}`);
                if (active) setSearchResults(Array.isArray(result.data) ? result.data : []);
            } catch (problem) {
                if (active) setError(problem.message || 'CoinGecko search is temporarily unavailable.');
            } finally { if (active) setSearchLoading(false); }
        }, 350);
        return () => { active = false; clearTimeout(timer); };
    }, [search, request]);

    const selectedRow = useMemo(() => {
        const listed = markets.find(item => item.id === activeId);
        if (listed) return listed;
        const marketData = detail?.market_data || {};
        return detail ? {
            id: detail.id, symbol: detail.symbol, name: detail.name, image: detail.image?.small,
            current_price: marketData.current_price?.usd, market_cap: marketData.market_cap?.usd,
            market_cap_rank: detail.market_cap_rank, total_volume: marketData.total_volume?.usd,
            price_change_percentage_24h: marketData.price_change_percentage_24h,
            price_change_percentage_7d: marketData.price_change_percentage_7d,
            price_change_percentage_30d: marketData.price_change_percentage_30d,
        } : null;
    }, [markets, activeId, detail]);
    const visible = markets.slice((page - 1) * pageSize, page * pageSize);
    const maxPage = Math.max(1, Math.ceil(markets.length / pageSize));

    function chooseCoin(coin) {
        setActiveId(coin.id);
        setSearch('');
        setSearchResults([]);
        setError('');
    }

    return <div className="coingecko-page">
        <section className="panel coingecko-heading">
            <div><div className="eyebrow">COINGECKO · USD MARKET DATA</div><h2>Crypto market</h2><p>Prices, market cap, volume, rankings, and history from CoinGecko.</p></div>
            <div className={`coingecko-feed-status ${marketMeta?.stale ? 'stale' : ''}`} role="status"><i />{loading ? 'Loading market data' : marketMeta?.stale ? 'Cached data · upstream limited' : 'Live feed · refreshes every 60 seconds'}{marketMeta?.fetched_at && <small>Updated {new Date(marketMeta.fetched_at * 1000).toLocaleTimeString()}</small>}</div>
        </section>
        {error && <div className="alert warning" role="alert">{error}</div>}
        <section className="coingecko-search-wrap">
            <label className="coingecko-search-label" htmlFor="coin-search">Search coins</label>
            <input id="coin-search" className="coingecko-search" type="search" autoComplete="off" placeholder="Search by coin name or symbol" value={search} onChange={event => { setSearch(event.target.value); setSearchResults([]); }} onBlur={() => setTimeout(() => setSearchResults([]), 150)} />
            {(searchLoading || searchResults.length > 0 || (search.trim().length >= 2 && !searchLoading)) && <div className="coingecko-search-results" role="listbox">{searchLoading ? <div className="coingecko-search-status">Searching CoinGecko…</div> : searchResults.length ? searchResults.map(coin => <button type="button" role="option" key={coin.id} onMouseDown={event => event.preventDefault()} onClick={() => chooseCoin(coin)}><span>{coin.name} <small>{coin.symbol?.toUpperCase()}</small></span><small>{coin.market_cap_rank ? `Rank #${coin.market_cap_rank}` : 'Rank unavailable'}</small></button>) : <div className="coingecko-search-status">No matching coins found.</div>}</div>}
        </section>
        {selectedRow && <>
            <div className="coingecko-selected-head"><div>{selectedRow.image && <img src={selectedRow.image} alt="" />}<div><h2>{selectedRow.name} <span>{selectedRow.symbol?.toUpperCase()}</span></h2><p>{detail?.categories?.slice(0, 3).join(' · ') || 'CoinGecko market listing'}</p></div></div><span className="coingecko-rank">Market cap rank <b>{selectedRow.market_cap_rank ? `#${selectedRow.market_cap_rank}` : '—'}</b></span></div>
            <div className="metric-grid coingecko-metrics">
                <div className="metric-card"><div className="metric-label">Current price</div><strong>{usd(selectedRow.current_price)}</strong><small>USD · CoinGecko</small></div>
                <div className="metric-card"><div className="metric-label">Market capitalization</div><strong>{compactUsd(selectedRow.market_cap)}</strong><small>Reported market cap</small></div>
                <div className="metric-card"><div className="metric-label">24 hour volume</div><strong>{compactUsd(selectedRow.total_volume)}</strong><small>Reported trading volume</small></div>
                <div className="metric-card"><div className="metric-label">Price movement</div><strong className={Number(selectedRow.price_change_percentage_24h) >= 0 ? 'positive' : 'negative'}>{percent(selectedRow.price_change_percentage_24h)}</strong><small>24h · 7d {percent(selectedRow.price_change_percentage_7d)} · 30d {percent(selectedRow.price_change_percentage_30d)}</small></div>
            </div>
            <section className="panel coingecko-history"><div className="chart-toolbar"><div><h2>{selectedRow.name} price history</h2><p>Actual CoinGecko price observations · USD</p></div><div className="coingecko-range" aria-label="Historical range">{[1, 7, 30, 90, 365].map(range => <button type="button" key={range} className={days === range ? 'active' : ''} onClick={() => setDays(range)}>{range === 1 ? '24H' : `${range}D`}</button>)}</div></div>
                {detailLoading ? <div className="empty-chart" role="status">Loading coin details and historical prices…</div> : history.length ? <div className="coingecko-history-chart"><ResponsiveContainer width="100%" height="100%"><AreaChart data={history}><defs><linearGradient id="cgPriceFill" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stopColor="#FFC93C" stopOpacity={.32} /><stop offset="95%" stopColor="#FFC93C" stopOpacity={0} /></linearGradient></defs><CartesianGrid strokeDasharray="3 5" /><XAxis dataKey="timestamp" tickFormatter={dateLabel} minTickGap={24} /><YAxis domain={['auto', 'auto']} tickFormatter={value => Number(value).toLocaleString('en-US', { notation: 'compact', maximumFractionDigits: 2 })} width={54} /><Tooltip labelFormatter={dateLabel} formatter={value => [usd(value), 'Price']} /><Area type="monotone" dataKey="price" stroke="#A87900" fill="url(#cgPriceFill)" strokeWidth={2} dot={false} /></AreaChart></ResponsiveContainer></div> : <div className="empty-chart">Historical prices are currently unavailable.</div>}
            </section>
            {detail && <section className="panel coingecko-details"><div className="section-title"><div><h2>Coin details</h2><p>Project information reported by CoinGecko</p></div></div><div className="coingecko-detail-grid"><div><span>Categories</span><b>{detail.categories?.length ? detail.categories.join(', ') : 'Not provided'}</b></div><div><span>Circulating supply</span><b>{detail.market_data?.circulating_supply == null ? '—' : Number(detail.market_data.circulating_supply).toLocaleString()}</b></div><div><span>Total supply</span><b>{detail.market_data?.total_supply == null ? '—' : Number(detail.market_data.total_supply).toLocaleString()}</b></div><div><span>All time high</span><b>{usd(detail.market_data?.ath?.usd)}</b></div>{detail.links?.homepage?.[0] && <div><span>Project website</span><b><a href={detail.links.homepage[0]} target="_blank" rel="noreferrer">{detail.links.homepage[0]}</a></b></div>}</div>{detail.description?.en && <p className="coingecko-description">{detail.description.en.replace(/<[^>]*>/g, ' ').replace(/\s+/g, ' ').trim()}</p>}</section>}
        </>}
        <section className="panel coingecko-market-table"><div className="section-title"><div><h2>Market rankings</h2><p>Coins ordered by CoinGecko market cap rank · {markets.length} results</p></div></div>
            {loading && !markets.length ? <div className="empty-state">Loading CoinGecko market rankings…</div> : !markets.length ? <div className="empty-state">No market data is available right now.</div> : <><div className="table-scroll"><table><thead><tr><th>RANK</th><th>ASSET</th><th>PRICE</th><th>24H</th><th>MARKET CAP</th><th>24H VOLUME</th></tr></thead><tbody>{visible.map(coin => <tr key={coin.id} className={coin.id === activeId ? 'coingecko-row-selected' : ''}><td>{coin.market_cap_rank ?? '—'}</td><td><button type="button" className="coingecko-coin-link" onClick={() => chooseCoin(coin)}>{coin.image && <img src={coin.image} alt="" />}<span>{coin.name}<small>{coin.symbol?.toUpperCase()}</small></span></button></td><td>{usd(coin.current_price)}</td><td className={Number(coin.price_change_percentage_24h) >= 0 ? 'positive' : 'negative'}>{percent(coin.price_change_percentage_24h)}</td><td>{compactUsd(coin.market_cap)}</td><td>{compactUsd(coin.total_volume)}</td></tr>)}</tbody></table></div><div className="table-pagination"><span>Showing {(page - 1) * pageSize + 1}–{Math.min(page * pageSize, markets.length)} of {markets.length}</span><div className="pagination-pages"><button type="button" className="page-arrow" disabled={page <= 1} onClick={() => setPage(page - 1)}>Previous</button><span className="page-number active">{page} / {maxPage}</span><button type="button" className="page-arrow" disabled={page >= maxPage} onClick={() => setPage(page + 1)}>Next</button></div></div></>}
        </section>
    </div>;
}
