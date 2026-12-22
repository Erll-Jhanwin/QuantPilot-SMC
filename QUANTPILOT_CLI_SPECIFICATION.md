# QuantPilot SMC CLI Specification

**Status:** Implementation blueprint based on the current repository source.  
**Scope:** A Windows CMD/PowerShell terminal client for the existing QuantPilot backend. This document does not describe an implemented CLI; no CLI is present yet.

## 1. Purpose and implementation boundary

QuantPilot currently consists of a React/Vite website, a FastAPI backend, a Paper broker, strategy and market-data services, a SQLite/PostgreSQL persistence adapter, and optional BingX Demo/Live clients. The website is a client of the backend. It does not own a second copy of the trading engine.

The CLI should be a terminal interface to that same backend. It should call the authenticated HTTP API and WebSocket, and must not reimplement signal qualification, sizing, exchange signing, order execution, position monitoring, or learning decisions. The backend remains responsible for account isolation, risk checks, order verification, stop/target protection, durable settings, and scheduled scanning.

```mermaid
flowchart LR
  CLI[Windows CMD / PowerShell CLI] -->|login cookie + HTTP| API[FastAPI API]
  CLI <-->|authenticated WebSocket snapshots| WS[/ws]
  API --> Engine[cycle / runner]
  Engine --> Market[market.py: BingX candles]
  Engine --> Strategy[strategy.py: SMC]
  Engine --> Paper[paper.py: Paper broker]
  Engine --> Exchange[vst.py: Demo / Live]
  Paper --> Learning[learning.py + learning_shadow.py]
  Exchange --> Reconcile[exchange_learning.py]
  API --> Store[storage.py]
  Engine --> Store
  Web[React website] -->|same API and /ws| API
```

**Existing behavior:** The FastAPI process must be running for the CLI to operate the engine. “Standalone” means no browser or website is required; it does not mean a second embedded trading engine or an offline executable that replaces the backend. The CLI should continue to use `http://127.0.0.1:8000` (or the configured deployment URL) and the same database/configuration as the website.

## 2. Inspected source map

| Area | Source of truth |
|---|---|
| FastAPI routes, auth middleware, environment control, scan loop, exchange orchestration | [`backend/app/main.py`](backend/app/main.py) |
| Runtime settings, validation, supported pairs | [`backend/app/config.py`](backend/app/config.py) |
| Candles, cache, retry and stale fallback | [`backend/app/market.py`](backend/app/market.py) |
| Indicators, SMC confluence and entry qualification | [`backend/app/strategy.py`](backend/app/strategy.py) |
| Paper sizing, accounting and position lifecycle | [`backend/app/paper.py`](backend/app/paper.py) |
| Historical simulation | [`backend/app/backtest.py`](backend/app/backtest.py) |
| SQLite/PostgreSQL persistence and audit storage | [`backend/app/storage.py`](backend/app/storage.py) |
| Signed BingX clients and exchange protections | [`backend/app/vst.py`](backend/app/vst.py) |
| Trade features, deterministic analysis and summary calculations | [`backend/app/learning.py`](backend/app/learning.py) |
| Virtual Paper shadow validation and version activation/rollback | [`backend/app/learning_shadow.py`](backend/app/learning_shadow.py) |
| Managed BingX fill reconciliation | [`backend/app/exchange_learning.py`](backend/app/exchange_learning.py) |
| Website navigation, forms, polling, API client and learning view | [`frontend/src/main.jsx`](frontend/src/main.jsx) |
| Candlestick rendering | [`frontend/src/CandlestickChart.jsx`](frontend/src/CandlestickChart.jsx) |
| Web and local startup scripts | `run-*-windows.bat`, `README.md` |

Current implementation tests are in `backend/tests/`; the learning tests are in `backend/tests/test_learning_system.py`. Existing repository requirements are Python 3.11+, FastAPI, Pydantic Settings, pandas, httpx, psycopg, and Node 20+ for the website. No terminal UI package is currently installed.

## 3. Existing features and verified behavior

### 3.1 Dashboard, accounts and environments

The site has Overview, Charts, Strategy Signals, Learning & Performance, Risk Control, Positions, Trade History, Trading Environment, Settings, and Logs workspaces. It displays the currently selected environment (`PAPER`, `DEMO`, or `LIVE`), summary status, prices, positions, account values, risk status, trades and errors. Website controls are hidden behind username/password authentication.

Paper uses a persisted local simulated account. Demo uses BingX VST credentials and the VST API host. Live uses a separate production key pair, a separate enable flag, explicit environment-switch and bot-start confirmations, and confirmation on each manual order. The API performs the gates server-side; a CLI must preserve those gates and must never silently default into a live order.

The environment setting and risk settings persist in the database settings table. Only one automated bot environment may run at a time. Startup checks persisted bot state; inconsistent or errored prior state is stopped and requires explicit user action.

### 3.2 Supported pairs and market data

The backend defines 20 supported BingX USDT perpetual symbols in `config.SYMBOLS`: BTC-USDT, ETH-USDT, SOL-USDT, XRP-USDT, BNB-USDT, DOGE-USDT, ADA-USDT, AVAX-USDT, LINK-USDT, DOT-USDT, LTC-USDT, BCH-USDT, TRX-USDT, SUI-USDT, APT-USDT, NEAR-USDT, ARB-USDT, OP-USDT, ATOM-USDT, FIL-USDT.

The public market client fetches 1H, 15M, and 5M klines for strategy scans; it also fetches 1M candles for current exchange-order price checks. Market candles come from `https://open-api.bingx.com/openApi/swap/v3/quote/klines`. The in-memory cache uses interval TTLs (1m 5s, 5m 8s, 15m 20s, 1h 45s) and retries transient failures. It may return a cached candle frame up to 120 seconds old on retryable failure. The current implementation does not expose a general freshness field to the CLI; stale candle age is not explicitly available through `/api/market`.

`strategy.enrich` calculates EMA 9/21/50/200, ATR(14), RSI(14), MACD and signal/histogram, volume average, swing high/low. Chart and detail responses include enriched 5M candle rows. The browser renders a 5M candlestick chart with EMA overlays and a separate line chart.

### 3.3 Strategy and signals

`analyze_smc` evaluates completed candles only (it excludes the last potentially forming candle). It returns `LONG`, `SHORT`, or `HOLD`, candidate side, score, rule votes, explanation, entry reference, ATR, structural stop and take-profit, candle time, and condition flags. Current 1H/15M/5M inputs are respectively trend/setup/entry.

The score is confluence points, not a probability. The default threshold is 75. A qualifying score alone does not trigger an entry: the higher-timeframe direction must agree and the 5M setup must include a liquidity sweep, displacement, MSS and FVG retest. Other score components include the order-block proxy and 15M premium/discount location. SMC structures are deterministic approximations.

`analyze` is a separate single-timeframe historical/backtest function. Do not treat it as equivalent to the live three-timeframe strategy.

### 3.4 Automated bot and position management

`POST /api/bot/start` starts the backend runner in the selected environment. It scans supported symbols, fetches candles, calls `analyze_smc`, monitors managed exchange positions, processes Paper candle stops/targets, and submits a new automated entry only when the signal, mode, safety gates, and per-candle idempotency check pass. The loop waits at least 15 seconds between cycles (or the configured polling interval, whichever is greater).

`POST /api/bot/stop` stops new scans and automation. `POST /api/bot/scan` performs one scan with `allow_trading=False`; it updates signals and Paper exit checks but does not open automated orders. `/api/status` and the WebSocket expose bot state and the latest scan information.

Paper exits are checked against each closed 5M candle high/low; if stop and target are both crossed in one candle, stop-loss is checked first. Exchange positions are read from BingX and matched against persisted bot-managed stop/target metadata. The backend verifies exchange-side protective orders, attempts recovery/repair, and halts automation when an exchange order outcome is uncertain. It does not expose a general manual close-position API route.

### 3.5 Order tickets and order verification

The website has manual Demo and Live tickets. `POST /api/vst/order` is available only in selected DEMO mode, with `ENABLE_VST_ORDERS=true` and explicit confirmation. `POST /api/live/order` requires selected LIVE mode, `ENABLE_LIVE_TRADING=true`, configured separate Live credentials, and explicit confirmation on every order. Both validate supported symbol, direction, positive finite quantity and brackets, current market price relation to stop/target, account sync, daily and per-position risk, available margin, and leverage exposure.

The client preflights order parameters, uses a generated/persisted client order ID, reserves it to prevent duplicate submission, submits to the selected BingX client, then verifies fill state and attached stop/target. Uncertain outcomes are persisted and reconciled before further automated entries. Demo and Live account state are isolated.

There are read endpoints for account positions and order/fill history, but no API for arbitrary cancel-order or manual close-position commands. CLI “Order Management” must not promise those operations unless an authorized backend API is added in a separate future change.

### 3.6 Balances, P&L, history and risk

The Paper account tracks balance, equity, realized-today P&L, unrealized P&L, positions, entry/exit fees, gross/net P&L, expected profit/loss, risk amount, reason and duration. Paper equity snapshots are saved. Demo/Live balance and margin are fetched from the selected BingX account and are not the Paper ledger.

The shared `build_position_plan` sizes quantity from configured risk and stop distance, with fee-aware expected stop loss/target, and caps notional by configured leverage. Leverage limits exposure; it does not itself set cash risk. Existing defaults are starting balance 100, risk 1%, leverage 5x, max 5 positions, max 10 trades/day, daily loss limit 2%, fee 0.0005 and SMC threshold 75. Settings validators constrain risk to at most 2%, leverage to at most 5x, daily loss limit to at most 2%, positions to at most 5, trades/day to at most 10, and signal score to 60–100.

Demo/Live use an additional hard 10-trades-per-day cap, daily starting equity tracking and exchange history/fill verification. If required account/risk data is not verified, new entries are blocked. `/api/risk` GET returns current values and live daily account state; PUT updates supported controls after Pydantic validation.

The historic backtest reports ending balance, net P&L, return, trade count, win rate, profit factor, max drawdown, equity curve and recent trades. It is a single-timeframe 5M approximation; no funding, realistic slippage, partial fills, liquidation, or all exchange precision/execution behavior are modeled. Last open backtest position is not force-closed.

### 3.7 BingX integration and connection handling

`BingXClient` is instantiated separately for VST and Live and enforces the official base URL for each. Signed account/order requests use HMAC-SHA256 query signatures, API key headers, bounded `recvWindow`, server-time sync, sanitized errors, retry rules and order-history circuit-breaker/cache state. Contract rules are used to validate/round market orders and protective order quantities/prices. Public candle requests use the public market client.

Account snapshots fetch balance, positions, order history, open orders and (when available) the most recent seven days of fills. Order-history/fill state, connection status and risk data verification are separately exposed. A five-second account snapshot cache avoids unnecessary repeated exchange calls.

### 3.8 Authentication, logs and errors

All `/api/*` routes are authenticated except `/api/auth/session` and `/api/auth/login`; `/docs`, `/redoc` and `/openapi.json` are protected. Login checks `ADMIN_USERNAME` and `ADMIN_PASSWORD`, then sets an HttpOnly cookie named `quantpilot_session`. The server stores only SHA-256 digests of active random session tokens in `settings.auth_sessions`. Logout revokes the digest. `/ws` performs the same session check. HTTPS deployments use Secure/SameSite=None cookie configuration when `APP_ENV=production` or forwarded HTTPS is detected. Mutating HTTP calls with an Origin header are restricted to configured CORS origins.

Automation audit events are stored in `bot_events` and returned in status/log views, bounded to the most recent 5,000 events; the API list clamps reads to 1,000. System errors are held in a bounded in-memory error list. BingX errors are sanitized to avoid exposing key/secret text. The terminal should use stderr for errors, redact secrets, distinguish HTTP/API errors from connection failures, and avoid logging credentials or session cookies.

## 4. Backend API reference for the CLI

All routes below require an authenticated session except login/session. Keep one in-memory `httpx.Client`/`AsyncClient` cookie jar after login. Do not put passwords, BingX keys, or session cookies in CLI arguments, environment diagnostics, logs, or history. For POST/PUT errors, display status code and sanitized `detail` from FastAPI.

| Method / path | Current purpose and CLI mapping |
|---|---|
| `GET /api/auth/session` | Check auth session/configured state; public. |
| `POST /api/auth/login` | JSON `{username,password}`; returns authenticated and HttpOnly session cookie. Public. |
| `POST /api/auth/logout` | Revoke current session and clear cookie. |
| `GET /api/health` | Service health, selected mode, credential/config flags. |
| `GET /api/status` | Main snapshot: environment, bot status, signals, positions, trades, account/risk, prices, market and audit events. |
| `GET /api/environment/status` | Selected mode, configuration gates, bot states and connection. |
| `POST /api/environment/switch` | JSON `{environment: PAPER\|DEMO\|LIVE, confirm_live: bool}`. Bot must be stopped; Live requires confirmation, credentials and enabled gate; Demo requires credentials. |
| `GET /api/market` | Latest cached/enriched 5M candle data for supported pairs; may fetch missing cache entries. |
| `GET /api/market/{symbol}/detail` | Signal, price and last 120 enriched candles for a supported symbol. |
| `GET /api/strategy` | Latest signals, timeframes, rule descriptions and environment-appropriate score threshold. |
| `POST /api/bot/start` | `{confirm_live_bot: bool}`; starts runner for selected mode, Live needs explicit confirmation. |
| `POST /api/bot/stop` | Stop runner. |
| `POST /api/bot/scan` | Run one non-entry scan. |
| `GET /api/positions` | Paper local positions or selected exchange positions. |
| `GET /api/trades?limit=N` | Paper closed trades or selected exchange fills/orders. |
| `GET /api/equity` | Paper equity snapshots or exchange equity history. |
| `GET /api/risk` | Current risk and daily usage/status. |
| `PUT /api/risk` | Update validated risk fields (see schema in `main.RiskUpdate`). |
| `POST /api/backtest/{symbol}?limit=1000` | Historical single-timeframe 5M backtest; limit bounded 300–1500. |
| `GET /api/vst/status` | Demo/Live configured state, enable gates, connection/history/risk status. |
| `POST /api/vst/test` | Test account balance; selected mode must be DEMO. |
| `GET /api/vst/positions` | Read VST positions; selected mode must be DEMO. |
| `GET /api/vst/market?symbol=BTC-USDT` | Current cached market prices; selected mode must be DEMO. |
| `POST /api/vst/order` | Manual Demo order; requires gate, confirmation, risk checks and exchange fill/protection verification. |
| `POST /api/live/test` | Refresh Live account snapshot; selected mode must be LIVE. |
| `POST /api/live/order` | Manual Live order; requires Live gate, per-order confirmation, risk checks and exchange verification. |
| `GET /api/learning/summary` | Learning counts, patterns, regime performance, Paper trend, optimization/shadow/version status. |
| `GET /api/learning/analyses?limit=&offset=` | Bounded page of learning records/explanations. |
| `GET /api/learning/optimizations` | Optimization history, current shadow, Paper threshold, strategy versions. |
| `POST /api/learning/optimize` | JSON `{symbols:[up to 3],candidate_thresholds:[1–4]}`; Paper only; runs backtest screen and can start Paper virtual shadow. |
| `POST /api/learning/strategy/activate` | JSON `{confirm:true}`; validated shadow only, selected PAPER, bot stopped. |
| `POST /api/learning/strategy/rollback` | JSON `{confirm:true}`; selected PAPER, bot stopped. |
| `WS /ws` | Authenticated snapshot push; client sends text frames to keep the connection open. |

The website gets initial `/api/status`, `/api/market`, `/api/vst/status`, and `/api/learning/summary`, then listens to `/ws`. It also refreshes connection/learning status periodically and falls back to HTTP polling when the socket is unavailable. The CLI should use the same snapshot/WebSocket approach and reconnect with bounded backoff; it should not issue one API call per pair every render.

### 4.1 Risk update request fields

Only fields defined by `RiskUpdate` can be written: `risk_per_trade`, `max_open_positions`, `daily_loss_limit`, `max_trades_per_day`, `min_signal_score`, `leverage`, `sl_atr_multiplier`, `risk_reward`, and `taker_fee_rate`. Limits are enforced server-side. The current Paper adaptive threshold is separately stored as `paper_signal_threshold` after validated activation; it is not a Live/Demo threshold.

### 4.2 Manual order request bodies

Demo and Live order bodies have `symbol`, `side` (`LONG`/`SHORT`), positive finite `quantity`, positive finite `stop_loss`, positive finite `take_profit`, explicit mode-specific confirmation boolean, and optional safe client order ID (1–40 alphanumeric/underscore/hyphen). LONG requires stop < current price < target; SHORT requires target < current price < stop. Server-side account/risk checks remain authoritative. The CLI must confirm Live intent interactively and never infer confirmation from command defaults.

## 5. Database and persisted state

`storage.init_db()` creates compatible additive SQLite/PostgreSQL structures. The active backend is selected from `DATABASE_URL` (`postgresql://`/`postgres://` or `sqlite:///...`). A monkeypatched/local SQLite path is available to tests; runtime uses configured `DATABASE_URL`.

| Table | Stored data / role |
|---|---|
| `trades` | Paper completed trade rows: symbol, side, entry/exit, quantity, SL/TP, timestamps, gross/fees/net P&L, reason, risk, expected results, duration and entry signal. |
| `open_positions` | Paper open `Position` objects serialized as JSON payload, including learning entry context where present. |
| `equity_snapshots` | Paper timestamped balance/equity/unrealized-P&L records. |
| `settings` | Key/value JSON state: environment, risks, account balance/day, sessions, bot runtime, positions-related state, thresholds, optimizer/shadow state, exchange reconciliation state and histories. |
| `bot_events` | Environment, category, symbol, message and JSON details for automation audit. |
| `strategy_entry_claims` | Unique `(environment,symbol,candle_key)` claim to avoid duplicate strategy entries. |
| `exchange_order_claims` | Unique `(environment,client_order_id)` claim to avoid duplicate exchange submissions. |
| `learning_records` | One verified outcome per `trade_id`: environment, symbol/side, outcome/net P&L, regime/pattern key, entry/exit context JSON, analysis JSON and timestamp. Paper closes are committed with their learning record; verified exchange round trips write records after reconciliation. |

There are no foreign-key relationships between these tables. Exchange fill IDs and partial-round-trip state are persisted in the environment-specific JSON settings state, not a separate fills table. Market candle history is not durably stored: candles/features remain in process memory until captured on a completed Paper or eligible managed exchange round trip. Existing historical trades are not automatically backfilled into learning records.

PostgreSQL uses a cached psycopg connection protected by a lock and transaction wrapper; SQLite writes use per-operation connections and transactions. CLI code should prefer backend APIs over opening either database directly.

## 6. Learning & Intelligence: implemented, partial and absent capabilities

### Implemented

- `learning.build_context` stores a versioned `quantpilot-context-v1` snapshot with 5M regime, RSI, MACD histogram, ATR percentage, EMA distances/slope, volume ratio, swing distances, SMC score/votes/bias/setup/reason and candle time.
- Paper entries save the context on the position. On every stop/target close, `PaperBroker.close` analyzes the realized outcome and stores trade + learning record. Losses are not automatically treated as strategy failure. A recurring weakness/profitable pattern is observational; pattern summaries require at least five comparable records and show a Wilson interval labeled exploratory.
- BingX fill ingestion is attempted when a valid seven-day fill response is available. It labels only QuantPilot-managed Demo/Live round trips with persisted entry context and verified IDs, quantities, prices, realized P&L, fee and a flat position reconciliation. Partial fills stay pending; unmatched or incomplete fills increment an incomplete count and are excluded.
- The dashboard/API expose win/loss totals, context patterns, regimes, trend, analysis history, incomplete exchange fills, optimization/shadow state and strategy version history.
- Historical optimization tests alternative signal score thresholds using the existing single-timeframe backtester, unchanged risk/bracket settings, and minimum sample/drawdown/profit-factor/expectancy screens. A promising threshold can enter a virtual Paper shadow. The shadow uses the existing multi-timeframe strategy signal, its own persisted baseline/challenger virtual portfolios, the same Paper sizing/fees/daily controls, and requires at least 30 closed trades per portfolio, positive approximate 95% expectancy-difference interval, and no worse max drawdown. Activation is explicit, Paper-only, requires the bot stopped, and has rollback.

### Not implemented / limitations

- There is **no supervised machine-learning model**, model artifact, training/retraining endpoint, calibrated ML probability, or hybrid ML decision gate in source. Do not label the current feature as supervised AI/ML.
- The analyzer is deterministic rule/statistical analysis, not an external AI service. It does not discover arbitrary causal features; it groups stored signal context and outcomes.
- Historical candidate backtests use `backtest.run_backtest` and `strategy.analyze` on one 5M series; they do not replay live 1H/15M/5M conditions. The API calls this screening evidence and only uses forward Paper shadow for its separate activation gate.
- Shadow performance uses a normal-approximation interval for separate portfolio trade outcomes; it is not a robust paired, regime-aware, walk-forward statistical test and does not account for serial dependence or multiple candidate testing. Do not present it as a guarantee of edge or profitability.
- Exchange learning only includes QuantPilot-managed round trips with recoverable managed entry context. It does not reconstruct arbitrary manual/external account positions, and fill sync covers only the last seven days returned by BingX. There is no durable raw fills table.
- No market snapshots/candles are durably backfilled for arbitrary historical analysis. Existing trade history before the learning feature is not learned retroactively.
- No automatic Live/Demo optimization activation exists. Paper activation does not propagate to Demo or Live. No live authorization endpoint exists; Live continues to use configured SMC threshold and existing risk gates.
- The current Dashboard display reports “live_authorized: false”; there is no user-managed authorization mechanism for experimental models.

CLI Learning menu should display these exact statuses, call the existing API, never claim an ML model is trained, and explain that optimization results are exploratory. Do not add CLI-only learning adjustments.

## 7. CLI navigation and feature mapping

The following is a proposed interface, not an existing command parser. Support both a menu and explicit subcommands. Keep output readable in 80-column Windows terminals; add `--json` for scripting, pagination for long lists, and `--no-color` for CMD/log capture. Exact syntax may vary, but every action must map to an existing backend endpoint or be labeled unsupported.

Suggested menu:

```text
QUANTPILOT SMC TERMINAL
  1 Dashboard                 9 Account Balance
  2 Automated Trading        10 Trading History
  3 Market Watch             11 Performance Analytics
  4 Strategies & Signals     12 Learning & Intelligence
  5 Open Positions           13 API Connections
  6 Order Management         14 System Settings
  7 Risk Management          15 Logs & Monitoring
  8 Environment              16 Exit
```

| Section | Proposed commands/actions | API / backend | Output, errors and dependencies |
|---|---|---|---|
| Dashboard | `qp dashboard`, `qp status --watch` | `GET /api/status`; `/ws` | Mode, bot state, balance/equity, P&L, risk, signal summary, open positions, latest update. Report recoverable connection/data warnings. |
| Bot control | `qp bot start`, `qp bot stop`, `qp bot scan`, `qp bot status` | `POST /api/bot/start`, `/stop`, `/scan`; status endpoint | Start should confirm Live in interactive prompt and send explicit body boolean. Scan is observation-only and does not open entries. Stop applies to active environment and waits for runner. Surface ERROR state and require the existing stop/restart flow. |
| Market Watch | `qp market list`, `qp market show BTC-USDT`, `qp market watch --interval 2` | `/api/market`, `/api/market/{symbol}/detail`, optional `/ws` | 20 configured pairs, last price/candles/EMA and signal. No historical durable candle store; endpoint uses cache and can be stale on retry fallback. |
| Strategies & Signals | `qp signals`, `qp strategy explain BTC-USDT` | `/api/strategy`, `/api/market/{symbol}/detail` | Side/HOLD, confluence score, votes, mandatory conditions, HTF bias, reason, ATR and rule definitions. State score is not probability. |
| Open Positions | `qp positions [--refresh]` | `GET /api/positions`, `/api/status` | Paper or selected exchange positions, entry, current mark, quantity, SL/TP, unrealized P&L. Protection status should be displayed for exchange positions. No generic close API exists. |
| Order Management | `qp order demo ...`, `qp order live ...`, `qp orders` | `POST /api/vst/order`, `/api/live/order`, `/api/trades` | Requires explicit direction, quantity, brackets, confirmation. Server gate and risk control remain authoritative. No CLI cancel or arbitrary close capability; do not emulate it. |
| Risk Management | `qp risk show`, `qp risk set --risk-per-trade ...` | `GET/PUT /api/risk` | Read current settings and usage. Writes only validated fields. Print daily loss/trades/positions state and block user-facing claims that terminal validation supersedes server. |
| Account Balance | `qp account`, `qp equity` | `/api/status`, `/api/equity`, `/api/vst/status`, `/api/live/test` | Separate Paper simulated funds from Demo VST and Live USDT. Show available margin only when API returns it. Connection tests must clearly identify selected account. |
| Trading History | `qp trades --limit 50 --offset 0` | `/api/trades?limit=` | Paper closed trade rows vs exchange fills/orders; source may be unavailable or order-only. Account fill rows are not necessarily complete round trips. |
| Performance Analytics | `qp performance`, `qp backtest BTC-USDT` | `/api/status`, `/api/trades`, `/api/equity`, `/api/backtest/{symbol}` | Display actual values, denominator/sample size and backtest caveat. No strategy guarantee. |
| Learning & Intelligence | `qp learn summary`, `qp learn analyses`, `qp learn optimize`, `qp learn activate`, `qp learn rollback` | `/api/learning/*` | Show Paper and verified exchange samples, incomplete count, exploratory patterns, threshold screen, shadow count/interval, history. Optimization only in Paper mode; activation/rollback require explicit confirmation, Paper selected and bot stopped. Clearly report no supervised ML implementation. |
| API Connections | `qp connections`, `qp connections test demo/live` | `/api/vst/status`, `/api/vst/test`, `/api/live/test` | Credential state, order gate, connection, order-history freshness and risk verification. Never print credential values. Live test refreshes actual account data; clearly prompt before requesting it. |
| System Settings | `qp environment`, `qp environment use paper|demo|live`, `qp settings` | `/api/environment/status`, `/api/environment/switch`, `/api/risk`, `/api/strategy` | Switching requires stopped bot. Live needs confirmation, separate credentials and backend gate; Demo requires credentials. Settings shared with website because both use the same backend/database. |
| Logs & Monitoring | `qp logs --limit 100`, `qp errors --watch` | `/api/status` includes events/errors; `/ws` | Audit records, last cycle and errors. Protect output from credential/session leakage; reconnect with bounded backoff and retain last known snapshot marked stale. |
| Exit | `qp exit` | None | Close WebSocket and HTTP session in memory; do not stop the backend or bot unless the user invokes `qp bot stop`. |

Example safe use:

```text
qp login --url http://127.0.0.1:8000
qp environment
qp dashboard --watch
qp signals --symbol BTC-USDT
qp bot scan
qp risk show
qp bot start                 # interactive mode-specific confirmation
qp bot stop
```

For password entry, prompt with a no-echo input (`getpass`) rather than a command-line argument. The CLI can hold the session cookie in an in-memory `httpx` cookie jar for the process lifetime. Do not persist a bearer token: the backend exposes no token API. If a session expires, return to login and retry only read calls; never automatically replay an order POST after a timeout.

## 8. Terminal architecture and implementation rules

### 8.1 Recommended structure (proposed)

```text
cli/
  quantpilot_cli/
    __main__.py          # entry point / command parser
    client.py            # HTTP session, cookie auth, WebSocket, retry policy
    commands/            # dashboard, market, bot, risk, orders, learning
    render.py            # tables, charts-as-text, color/JSON modes
    config.py            # nonsecret URL/preferences only
```

This tree is a proposal, not present in the repository. Prefer Python 3.11+ and the already-installed `httpx` dependency; do not add a parallel strategy or exchange library. An optional command framework (`typer`/`rich`) would be a new dependency and should be justified against a small built-in `argparse` implementation. Windows CMD compatibility favors plain text/table output; any colors should be optional. Use `asyncio`/`httpx.AsyncClient` if implementing WebSocket streaming.

### 8.2 Request and connection lifecycle

1. Load backend URL from a CLI-specific user config or `QUANTPILOT_API_URL`; default to `http://127.0.0.1:8000`. This variable is proposed for the CLI and is not currently a backend setting.
2. Check `/api/auth/session`. If unauthenticated, POST login credentials collected interactively. Preserve `quantpilot_session` only in the process cookie jar.
3. Connect to `/ws` using the same session cookie (`ws://` local, `wss://` secure deployment). Expect immediate snapshot followed by broadcasts; reconnect with exponential backoff and show stale state during disconnect.
4. For one-shot commands, use specific GET endpoints. For mutations, confirm intent, send one request with JSON, display server response, then refresh status.
5. Never retry order, environment switch, start, activate, or rollback POST automatically after an ambiguous timeout. Query status/order history and ask the user to reconcile.
6. Use API HTTP errors (`400`, `401`, `403`, `409`, `502`, `503`) to guide the user. `401` prompts login; `409` commonly means wrong selected mode, running bot, duplicate order, or unresolved reconciliation; `503` can mean disabled/missing credentials or unverified data.

### 8.3 No duplicated engine

Do not import `strategy.py` and create a second local scan loop inside the CLI. The existing runner is authoritative and owns order locks, per-candle claims, account synchronization, hard limits, live confirmation and TP/SL verification. The CLI may call `POST /api/bot/scan` only for a non-entry scan; it must not simulate an automated order and claim the backend placed it.

## 9. Security, risk and operational safeguards

- Keep VST and Live keys exclusively in the backend `.env`/deployment secret store. Never put exchange secrets in CLI config, command args, echo output, crash reports, terminal history or debug logs.
- Configure `ADMIN_USERNAME` and a strong `ADMIN_PASSWORD`; the site/CLI API is unavailable without authenticated session (except auth entry routes).
- Local backend should bind to `127.0.0.1` unless intentionally serving a trusted network. Remote use requires HTTPS, correct `CORS_ORIGINS`, `APP_ENV=production`, and protected deployment secrets.
- Preserve backend side validation. CLI-side validation improves usability only and never replaces API checks.
- Live requires separate `BINGX_LIVE_API_KEY`/`BINGX_LIVE_SECRET_KEY`, `ENABLE_LIVE_TRADING=true`, selected LIVE mode, explicit environment confirmation, explicit bot-start confirmation or per-order confirmation, account verification and available margin. Keep disabled unless deliberately configured.
- Demo requires `BINGX_API_KEY`/`BINGX_SECRET_KEY`, selected DEMO and `ENABLE_VST_ORDERS=true` for orders. It is a testnet account, not Live.
- Existing exchange risk controls include max ten exchange entries/day, configured daily loss, max positions, per-trade cash risk, leverage notional cap, order ID claims and uncertainty reconciliation. Do not add loss-recovery sizing, martingale behavior, or any command that raises size after a loss.
- Stop-loss and take-profit are validated and attached/protected at BingX for exchange orders. Do not allow CLI learning/optimization actions to edit risk, sizing, brackets or protective orders.
- A Learning threshold activation is limited to a validated candidate in Paper, explicit confirmation, selected PAPER, and stopped Paper bot. Rollback is similarly explicit. No Live/Demo optimizer authorization route exists.
- On terminal crash/disconnect, the backend continues its own bot lifecycle. Closing the CLI should not implicitly stop automation; display a clear reminder and offer a separately confirmed stop command.

## 10. Configuration and install/deploy requirements

### Existing backend `.env`

`backend/.env.example` documents:

| Variable | Purpose / default |
|---|---|
| `APP_ENV` | Cookie/security environment; `development` default. |
| `ADMIN_USERNAME`, `ADMIN_PASSWORD` | Dashboard/API admin login; configure before operation. |
| `STARTING_BALANCE` | Paper starting balance, default 100. |
| `RISK_PER_TRADE` | Default 0.01; validated max 0.02. |
| `MAX_OPEN_POSITIONS` | Default 5, range 1–5. |
| `DAILY_LOSS_LIMIT` | Default 0.02, validated max 0.02. |
| `LEVERAGE` | Default 5, max 5. |
| `TIMEFRAME` | Default `5m`, used by the historical backtest request. |
| `POLL_SECONDS` | Bot wait interval; runner waits at least 15 seconds. |
| `TAKER_FEE_RATE` | Default 0.0005. |
| `SL_ATR_MULTIPLIER` | Default 1.2. |
| `RISK_REWARD` | Default 3.0. |
| `DATABASE_URL` | PostgreSQL URL or SQLite URL; actual config default is `sqlite:///./quantpilot.db`. `.env.example` provides a PostgreSQL example. |
| `CORS_ORIGINS` | Comma-separated frontend origins. |
| `MAX_TRADES_PER_DAY` | Default 10, max 10. |
| `MIN_SIGNAL_SCORE` | Default 75, range 60–100. |
| `BINGX_API_KEY`, `BINGX_SECRET_KEY` | Paired VST credentials; empty by default. |
| `ENABLE_VST_ORDERS` | VST order gate; false by default. |
| `BINGX_LIVE_API_KEY`, `BINGX_LIVE_SECRET_KEY` | Separate production credential pair; empty by default. |
| `ENABLE_LIVE_TRADING` | Live gate; false by default. |

Pydantic Settings reads `backend/.env` and `.env` with unknown variables ignored. CLI-only settings (server URL, display preferences) do not currently exist and should not be conflated with backend environment variables.

### Windows setup (existing website/backend)

```powershell
cd backend
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
Copy-Item .env.example .env   # configure admin login; keep credentials private
uvicorn app.main:app --host 127.0.0.1 --port 8000
```

The website is optional for CLI use. The backend should be initialized/running first; its lifespan initializes the database and restores the Paper broker. Existing `run-backend-windows.bat` creates `.venv`, installs requirements, copies `.env.example` when needed and starts Uvicorn with reload on loopback. `run-all-windows.bat` also launches the React website; a CLI user should launch only the backend script/process.

No extra dependency is needed for a basic CLI HTTP client because `httpx` is already in backend requirements. A separately packaged CLI may declare its own project/dependency metadata, but that project is not implemented. Node/npm are needed only for the existing website, not for terminal use.

### BingX requirements

Public market access requires network connectivity to `open-api.bingx.com`; authenticated Demo/Live access requires the respective paired API key/secret and account permission. Credentials are backend-only. Demo uses `open-api-vst.bingx.com`; Live uses `open-api.bingx.com`. Live order permissions must not be granted unless intentionally operating production. The code also enforces public/official API base URLs; do not bypass its signer by constructing alternate hosts in the CLI.

## 11. Phased implementation roadmap

1. **Inspect and document existing website** — complete; this document captures the current source behavior and limitations.
2. **Establish CLI architecture and existing-backend connections** — build Python client, in-memory session cookie handling, endpoint models, WebSocket reconnect and error mapping. Do not create local engine logic.
3. **Implement terminal navigation and dashboard** — menu/subcommands, status snapshot, watch mode, JSON output and environment label.
4. **Implement market monitoring, strategies and signals** — list pairs, detail/candles, explain current signal and scores from API.
5. **Implement positions, order execution and risk controls** — read positions/orders, safe bot start/stop, risk settings, Demo/Live tickets with server-backed confirmations; explicitly omit unsupported manual close/cancel operations.
6. **Implement history, analytics and learning** — use history/equity/backtest and learning endpoints; clearly label 5M backtest and non-ML learning limitations; gated Paper activation/rollback only.
7. **Implement authentication, logging, error handling and recovery** — no-echo login, cookie lifetime, reconnect, redaction, no unsafe POST retries, clean shutdown behavior.
8. **Integration/regression/Paper-trading tests** — test against isolated SQLite and stubbed exchange responses first; then verify real public market and read-only account sync; do not place Demo/Live orders during routine integration checks. Exercise Paper end-to-end before considering Demo.
9. **Verify feature parity** — use checklist below, including parity of server gates rather than visual similarity; document any unsupported operation and never silently emulate it.

## 12. Feature parity and verification checklist

| Website capability | CLI parity target | Current status / limitation |
|---|---|---|
| Admin login/logout | Login/logout with in-memory cookie | Backend implementation verified; CLI absent. |
| Overview account snapshot | `dashboard/status` and watch | API exists; CLI absent. |
| Paper/Demo/Live environment switch | `environment use` with server confirmation | API exists; Live and Demo gates enforced. |
| Automated bot start/stop/status | start, stop, status | API exists; Live explicit confirmation; CLI absent. |
| One-off scan | non-entry scan command | API exists; must not imply it can open positions. |
| 20-pair market watch | list/detail/watch | API exists; market data is in-memory/cache-backed; CLI absent. |
| Candles/EMA charts | text/optional terminal graph | API provides enriched recent candles; no terminal renderer. |
| SMC signals/confluence | signal/explain | API provides latest scan details; algorithm remains backend-owned. |
| Paper positions and lifecycle | positions/watch | Implemented in backend; CLI absent. |
| Exchange positions and TP/SL monitoring | positions/status | Read and automated monitoring exist; no arbitrary close-position endpoint. |
| Manual Demo/Live order entry | explicit ticket command | API exists with strict mode, gate, risk and confirmation; CLI absent. |
| Order cancel/manual close | no command unless future API added | Missing API capability; document as unsupported. |
| Account balance/margin/equity | account/equity | API exists; returned account varies by mode. |
| Risk settings and hard caps | risk read/update | API exists; server validates fields; keep all backend limits. |
| Trade history and P&L stats | trades/performance | APIs exist; exchange history may be fills, orders or unavailable. |
| Historical backtest | backtest command | Exists, but single-5M approximation; not equivalent to live strategy. |
| Audit log/errors | logs/watch | Audit storage and status errors exist; API has bounded events. |
| Learning trade analysis | learning summary/analyses | Implemented for closed Paper trades and verified managed exchange round trips. No backfill; unmanaged fills excluded. |
| Pattern/regime analysis | learning summary | Deterministic and exploratory; sample-limited, not causal proof. |
| Threshold historical optimizer | learning optimize | Implemented; uses single-timeframe 5M backtest screen. |
| Forward shadow + Paper activation/rollback | learning shadow actions | Implemented with limitations described above; must be explicit and Paper-only. |
| Supervised ML/model training | none | Not implemented. Do not claim ML feature parity. |
| Real-time push | WebSocket watch | Authenticated `/ws` exists; CLI client/reconnect absent. |
| Notification integrations (email/SMS/Telegram) | none | No external notification service found in source. |
| Durable market history/backfill | none | No candle-history table or backfill service found. |
| External account/manual trade learning | incomplete count only | General arbitrary round-trip reconstruction is not implemented. |

## 13. Sources and implementation references

- Run instructions and strategy notes: `README.md`, `run-backend-windows.bat`, `run-frontend-windows.bat`.
- Route, auth, scan and order details: `backend/app/main.py`.
- Runtime defaults and symbols: `backend/app/config.py`, `backend/.env.example`.
- SMC details and indicator calculations: `backend/app/strategy.py`.
- Risk sizing/accounting: `backend/app/paper.py`.
- Market retry/cache behavior: `backend/app/market.py`.
- Exchange signing/validation/clients: `backend/app/vst.py`.
- Backtest assumptions: `backend/app/backtest.py` and its response `note`.
- Database schema and persistence: `backend/app/storage.py`.
- Learning behavior: `backend/app/learning.py`, `backend/app/learning_shadow.py`, `backend/app/exchange_learning.py`.
- Current site controls and feature surfaces: `frontend/src/main.jsx`, `frontend/src/CandlestickChart.jsx`.
- Environment and API behavior regressions: `backend/tests/test_auth.py`, `backend/tests/test_vst_client.py`, `backend/tests/test_core.py`, `backend/tests/test_learning_system.py`.

