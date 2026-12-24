# QuantPilot SMC — BingX USDT-M Paper Trading Bot

A local-first crypto futures research and paper-trading dashboard. This release upgrades the previous QuantPilot BingX starter with a rule-based multi-timeframe Smart Money Concepts (SMC) + ICT-style scalping engine.

> **Safety:** PAPER mode is the default. BingX VST and production Live orders use separate credentials and are disabled by default in `.env.example`. Live automation requires a separate backend enable flag plus explicit confirmation when switching to Live and starting the bot. Automated exchange entries target approximately $1 estimated loss / $3 net profit after estimated trading fees, with a hard maximum of 10 entries per UTC day. Slippage, funding, and exchange execution can change results; trading is risky and strategy signals are not guaranteed to be profitable.

## Strategy profile

| Setting | Default |
|---|---:|
| Starting paper equity | 100 USDT |
| Risk per trade | 1% of current equity (1 USDT at start) |
| Target reward:risk | 3:1 |
| Leverage cap | 5× |
| Maximum entries per day | 10 |
| Maximum concurrent positions | 5 |
| Daily realized loss guard | 2% of starting balance |
| Signal threshold | 75 / 100 |
| Markets | 20 USDT pairs: BTC, ETH, SOL, XRP, BNB, DOGE, ADA, AVAX, LINK, DOT, LTC, BCH, TRX, SUI, APT, NEAR, ARB, OP, ATOM, FIL |
| Trend timeframe | 1H |
| Setup timeframe | 15M |
| Entry timeframe | 5M |
| Poll interval | 15 seconds |
| Persistence | Supabase PostgreSQL (SQLite fallback) |

The paper broker sizes to the requested **net** loss after estimated entry and stop-exit fees, then solves the take-profit price for the requested net reward multiple (subject to the leverage cap). Risk sizing uses stop distance: `quantity = min((equity * risk_pct) / abs(entry - stop), (equity * leverage) / entry)`. Leverage limits notional exposure; it does not set the cash risk. Fees are charged in the paper broker. Funding and realistic order-book slippage are not yet modeled in the live paper loop.

## SMC / ICT signal logic

The engine evaluates completed candles only and returns LONG, SHORT, or HOLD.

- **1H bias (20 points):** EMA 50/200 and price alignment.
- **Liquidity sweep (20):** 5M candle takes a prior swing level and closes back inside.
- **MSS / BOS (15):** 5M close crosses a confirmed prior local swing boundary.
- **Displacement (15):** directional candle body is at least 0.55 × ATR(14).
- **Fair Value Gap (15):** three-candle imbalance.
- **Order-block proxy (10):** recent opposing candle in the displacement leg.
- **Premium/discount (5):** 15M dealing-range midpoint location.

A score of 75 is necessary but not sufficient. Entry also requires higher-timeframe alignment, liquidity sweep, displacement, MSS, and FVG. The FVG and order-block calculations are deterministic approximations of discretionary SMC concepts, not a claim that all traders define these structures identically. The score is confluence points, not a win probability.

The current paper execution enters at the latest closed-candle price after the rule set qualifies. It does not yet simulate waiting for a later retracement into the FVG. Use the backtester and forward paper results to evaluate this assumption before any VST testing.

## Included features

- FastAPI backend with health/status, market, signals, risk, positions, trades, equity, backtest, and WebSocket endpoints.
- React + Vite responsive dashboard with a username/password login, logout, overview, strategy signals, charts, risk controls, trade history, and VST testnet panel.
- Backend-enforced authentication for dashboard API and WebSocket access, using an HttpOnly session cookie and server-side session records.
- BingX public candle data for 1H, 15M, and 5M intervals.
- Supabase PostgreSQL persistence for account state, positions, trades, equity, and settings (with SQLite fallback).
- Paper broker with fee-adjusted P&L, structural stop/target values, leverage cap, daily trade cap, and daily loss guard.
- Historical backtest endpoint and summary metrics.
- Tests for paper broker accounting, strategy response, and backtesting.

## Requirements

- Windows 10/11, macOS, or Linux
- Python 3.11 or newer
- Node.js 20 or newer (includes npm)
- Internet access for BingX public market data

## Windows installation (PowerShell)

Open PowerShell in the extracted `bingx-futures-bot` folder.

### 1. Backend

```powershell
cd backend
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
Copy-Item .env.example .env
uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```

If PowerShell blocks activation, run this in the same terminal, then activate again:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.\.venv\Scripts\Activate.ps1
```

Backend health: http://127.0.0.1:8000/api/health
API docs: http://127.0.0.1:8000/docs

### 2. Frontend (open a second PowerShell window)

```powershell
cd frontend
npm install
npm run dev
```

Open http://localhost:5173

### 3. Run tests

In the backend terminal, activate `.venv` if needed:

```powershell
pip install -r requirements-dev.txt
pytest -q
```

### 4. Production frontend build check

```powershell
cd frontend
npm run build
```

## Linux / macOS quick start

Backend:

```bash
cd backend
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
uvicorn app.main:app --reload --host 127.0.0.1 --port 8000
```

Frontend, in another terminal:

```bash
cd frontend
npm install
npm run dev
```



The frontend never receives these values. The backend returns an error for all dashboard API access without a valid login. Session records survive backend restarts and are revoked when you log out. The frontend uses the current site for API and WebSocket requests by default, so production deployments on one origin need no API URL override. If the frontend and backend use separate origins, set the frontend build variable `VITE_API_URL` to the backend origin and set backend `CORS_ORIGINS` to the exact frontend origin. For HTTPS deployments, set `APP_ENV=production` so the session cookie uses the Secure and cross-site cookie settings.

If you already have a `backend/.env` file, change `MAX_OPEN_POSITIONS` to `5` and restart the backend. The app also upgrades an older saved dashboard limit to five on startup.

The bot is paper-only by default. Do not set exchange credentials unless you are intentionally configuring the VST demo panel. Never use production keys. Do not enable VST order placement until you understand the testnet behavior and have manually reviewed the order ticket.

## API overview

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/api/auth/session` | Check whether the browser has an active session |
| POST | `/api/auth/login` | Validate administrator credentials and start a session |
| POST | `/api/auth/logout` | Revoke the current session |
| GET | `/api/health` | Health and safety mode |
| GET | `/api/status` | Account, signals, positions, trades |
| GET | `/api/market` | Latest cached 5M candles and indicators |
| GET | `/api/coingecko/markets` | CoinGecko market rankings and USD market metrics |
| GET | `/api/coingecko/search` | Search CoinGecko assets by name or symbol |
| GET | `/api/coingecko/coins/{coin_id}` | Coin details and reported market data |
| GET | `/api/coingecko/coins/{coin_id}/history` | Historical prices, market cap, and volume |
| GET | `/api/coingecko/status` | Key configuration and refresh interval |
| GET | `/api/strategy` | Strategy definitions and current signals |
| GET/PUT | `/api/risk` | Read/update risk controls |
| POST | `/api/bot/start` | Start paper scanner |
| POST | `/api/bot/stop` | Stop scanner |
| POST | `/api/bot/scan` | Run one scan cycle |
| GET | `/api/positions` | Open paper positions |
| GET | `/api/trades` | Closed trade history |
| GET | `/api/equity` | Equity snapshots |
| POST | `/api/backtest/{symbol}` | Run historical 5M backtest |
| WS | `/ws` | Live dashboard snapshots |

## Backtesting and limitations

The backtest is a historical approximation, not an exchange fill simulator. The current backtest uses a single 5M series for SMC signal replay and should not be treated as identical to the live 1H/15M/5M filter. It currently does not fully model funding, order-book slippage, partial fills, liquidation, exchange-specific contract quantity precision, and all intrabar sequencing ambiguity. A same-candle stop/target collision is handled conservatively by checking stop first. The last open position is not force-closed at the end of the test.

## News and token fundamentals

The CoinGecko Markets page displays actual USD prices, market caps, 24-hour volume and movement, market-cap rankings, coin details, and 1/7/30/90/365-day price history. Search is debounced and coin details/history load when selected. Market data refreshes every 60 seconds. The backend keeps keys server-side, caches market responses for 60 seconds, search for 5 minutes, details for 15 minutes, and history for 5 minutes; each backend process caps upstream traffic at 80 calls per minute and serves cached data for up to 30 minutes during upstream errors or rate limits.

The Paper scanner also archives timestamped CoinDesk RSS sentiment and CoinGecko market snapshots alongside each closed 5M decision. Set `COINGECKO_API_KEY` to a CoinGecko Demo API key for fundamentals; without it, news remains available and fundamentals fail closed as unavailable. Settings exposes independent Paper shadow switches; they never modify executed trades. Missing, stale, or future-dated data cannot affect a shadow decision. Both filters are hard-disabled for Demo and Live. `GET /api/intelligence` reports configuration and archive size, `GET /api/intelligence/shadow` reports Paper shadow outcomes, and `POST /api/intelligence/replay` compares baseline, news-only, fundamentals-only, and combined variants from the point-in-time archive. Replay checks publication and observation timestamps again and resolves hypothetical exits from later archived candles with stop-first collision handling.

Replay requires at least 30 days and 100 closed trades in both baseline and combined variants before its explicit screening criteria can pass. That result remains a review gate and does not enable Live filters. The replay uses the strategy's saved entry/stop/target levels, fees, risk/leverage sizing, open-position cap, daily trade cap, and daily loss block. It does not model funding, slippage, liquidation, or the exchange's complete intrabar execution behavior. Stop-loss exits are reported only as a false-signal proxy. Fresh archives begin when Paper scans run; current external data is never backfilled into earlier decisions.

Before relying on results:

1. Verify candle timestamps and closed-candle alignment.
2. Add funding and slippage assumptions appropriate to the contract.
3. Run a chronological train/validation/test split and walk-forward analysis.
4. Use enough trades across bull, bear, sideways, and high-volatility regimes.
5. Compare expected vs. realized fills during forward paper trading.
6. Do not optimize repeatedly on the final holdout period.

## Project structure

```text
bingx-futures-bot/
├── backend/
│   ├── app/
│   │   ├── main.py          # FastAPI endpoints, polling, WebSocket
│   │   ├── strategy.py      # SMC/ICT multi-timeframe signal logic
│   │   ├── paper.py         # Paper account and risk enforcement
│   │   ├── market.py        # BingX public candles
│   │   ├── backtest.py      # Historical simulation
│   │   ├── storage.py       # PostgreSQL / SQLite persistence
│   │   ├── config.py        # Runtime configuration
│   │   └── vst.py           # Optional BingX VST adapter
│   ├── tests/
│   ├── .env.example
│   └── requirements.txt
└── frontend/
    ├── src/main.jsx
    ├── src/style.css
    └── package.json
```

