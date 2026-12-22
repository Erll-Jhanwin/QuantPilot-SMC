# QuantPilot Hybrid Adaptive Learning Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add persistent BingX market-aware trade learning and a supervised model that can safely filter qualified Paper SMC entries after historical and Paper validation.

**Architecture:** Extend the existing BingX candle and SQLite/PostgreSQL storage adapters, add focused feature/analysis/model and learning orchestration modules, and integrate them at the paper close and scan boundaries. Keep the broker’s existing risk sizing and the exchange order lifecycle authoritative; expose the learning state through authenticated FastAPI endpoints and a new React dashboard section.

**Tech Stack:** Python 3.11+, FastAPI, pandas/numpy, scikit-learn logistic regression, SQLite/PostgreSQL via existing storage adapter, React 18, Vite, pytest.

**Spec:** `docs/superpowers/specs/2026-12-13-quantpilot-hybrid-learning-design.md`

## Global Constraints

- Use BingX 1H/15M/5M candles and completed candles only for decision features.
- Minimum model readiness: 100 eligible closed trades, at least 25 samples from each outcome class, and adequate representation of at least two regimes.
- Use a chronological 80/20 holdout; choose the probability cutoff from training data only; retrain only after at least 25 new eligible trades.
- Learning and optimization never change configured risk, leverage, size, stop-loss, take-profit, daily loss, daily trade, or open-position limits.
- ML may reject a qualified Paper SMC entry; it cannot originate a signal, reverse a side, or set a bracket/size.
- Do not open automated entries when any required timeframe is missing, stale, incomplete, or unverified.
- Every selected-account BingX fill is ingested; only verified closed round trips with recoverable entry features train the model.
- Strategy optimization is limited to signal-score threshold candidates; Demo/Live changes require a validated version and explicit authorization.
- Additive SQLite/PostgreSQL migrations only; preserve existing features and user working-tree changes.

## Review Focus

- Stale fallback candles during a BingX outage must not authorize a new automated order; pin with `test_stale_market_data_blocks_paper_and_exchange_entries` in Task 3.
- Duplicate and partial BingX fills must not create duplicate or premature labeled trades; pin with `test_exchange_fill_reconciliation_is_idempotent_and_waits_for_flat` in Task 4.
- Sparse or single-class datasets must not train or activate an ML filter; pin with `test_model_refuses_insufficient_or_single_class_data` in Task 5.
- A model or strategy-version rollback must restore the previous Paper behavior without changing risk settings; pin with `test_paper_strategy_rollback_restores_previous_threshold_only` in Task 6.
- PostgreSQL and SQLite learning schemas must stay behaviorally aligned, and old rows must remain readable; pin with migration/adapter tests in Task 2 and existing `test_storage_config.py` regression tests in Task 8.

---

### Task 1: Enrich BingX market features and expose freshness

**Files:**
- Modify: `backend/app/market.py`
- Modify: `backend/app/strategy.py`
- Test: `backend/tests/test_market.py`
- Test: `backend/tests/test_core.py`

**Interfaces:**
- Produce `market.cache_freshness(symbol: str, interval: str, limit: int, base_url: str) -> dict` with `fresh`, `age_seconds`, `last_success_at`, `candle_time`, and `reason`.
- Produce enriched columns `rsi14`, `macd`, `macd_signal`, `macd_hist`, `adx14`, `atr_pct`, `volume_ratio20`, `ema50_slope`, `support20`, and `resistance20` from `strategy.enrich(df)`.
- Produce `strategy.classify_regime(enriched: pd.DataFrame) -> str` returning `BULL_TREND`, `BEAR_TREND`, `RANGE`, or `HIGH_VOLATILITY` from completed-candle indicators.

- [ ] **Step 1: Write failing indicator and freshness tests**
  - Assert RSI/MACD/ADX/ATR%/volume ratio/support/resistance columns are present, finite after warm-up, and use only current/past rows.
  - Assert cache freshness is fresh after a successful fetch, then stale after advancing the monotonic cache age; assert timestamp parsing handles second and millisecond candle times.
  - Assert a constant-price frame classifies as `RANGE`, sustained upward/downward frames classify in the matching trend regime, and a high ATR frame classifies `HIGH_VOLATILITY`.
- [ ] **Step 2: Run focused tests and confirm failure**
  - Run: `pytest backend/tests/test_market.py backend/tests/test_core.py -q`
  - Expected: FAIL for missing freshness/indicator/regime functions.
- [ ] **Step 3: Implement indicator enrichment and freshness reporting**
  - Track successful fetch monotonic time and UTC time without changing the existing stale chart fallback.
  - Compute indicators from sorted completed candle history; keep existing SMC fields unchanged.
  - Ensure regime logic uses finite values and deterministic thresholds.
- [ ] **Step 4: Run focused tests and confirm pass**
  - Run: `pytest backend/tests/test_market.py backend/tests/test_core.py -q`
  - Expected: PASS, including all existing strategy/backtest tests.
- [ ] **Step 5: Commit the market-analysis slice**
  - Stage only `backend/app/market.py`, `backend/app/strategy.py`, and their tests; commit after tests pass.

### Task 2: Add persistent market history and learning storage

**Files:**
- Modify: `backend/app/storage.py`
- Create: `backend/tests/test_learning_storage.py`

**Interfaces:**
- Add tables for candle bars, feature snapshots, completed learning samples, trade analyses, exchange fills/round-trip reconciliation, model versions, strategy versions, validation runs, and audit events. Use unique keys for candle, fill, and trade idempotency.
- Produce `storage.upsert_market_candles(source: str, symbol: str, timeframe: str, rows: list[dict]) -> int`.
- Produce `storage.save_learning_snapshot(snapshot: dict) -> str`.
- Produce `storage.record_learning_trade(trade: dict, sample: dict, analysis: dict) -> bool` in one transaction.
- Produce `storage.upsert_exchange_fills(environment: str, fills: list[dict]) -> int`.
- Produce bounded query/save methods for learning summary, analyses, model versions, strategy versions, and validation records.

- [ ] **Step 1: Write failing SQLite and PostgreSQL-adapter tests**
  - Verify candle and exchange fill upserts are idempotent.
  - Verify trade sample and analysis write atomically and a duplicate close does not duplicate any row.
  - Verify persisted JSON round-trips and query limits clamp to safe bounds.
  - Verify schema initialization is repeatable and existing trades/settings remain intact.
- [ ] **Step 2: Run storage tests and confirm failure**
  - Run: `pytest backend/tests/test_learning_storage.py -q`
  - Expected: FAIL because the new persistence methods/tables do not exist.
- [ ] **Step 3: Implement additive SQLite/PostgreSQL schemas and adapter methods**
  - Keep shared method behavior aligned across existing adapter branches.
  - Use transaction boundaries for completed trade/sample/analysis and include schema version and source.
  - Retain a bounded market-candle history and indexed timestamps.
- [ ] **Step 4: Run storage tests and confirm pass**
  - Run: `pytest backend/tests/test_learning_storage.py backend/tests/test_storage_config.py -q`
  - Expected: PASS for new persistence and existing adapter tests.
- [ ] **Step 5: Commit the persistence slice**
  - Stage only `backend/app/storage.py` and `backend/tests/test_learning_storage.py`; commit after tests pass.

### Task 3: Capture real market snapshots and Paper trade context

**Files:**
- Modify: `backend/app/paper.py`
- Modify: `backend/app/main.py`
- Create: `backend/app/learning_features.py`
- Test: `backend/tests/test_learning_capture.py`
- Test: `backend/tests/test_core.py`

**Interfaces:**
- Produce `learning_features.build_snapshot(df_1h, df_15m, df_5m, signal, source, freshness, captured_at) -> dict` with fixed feature schema version, signal details, regime, and raw candle timestamps.
- Extend Paper `Position` with backward-compatible `entry_snapshot: dict | None = None` and `feature_schema: str | None = None` fields.
- Extend `PaperBroker.open(..., entry_snapshot: dict | None = None)` and `PaperBroker.mark(..., exit_snapshot: dict | None = None)`; keep all existing sizing/bracket arguments and behavior.
- Persist unseen 1H/15M/5M BingX candles per symbol and store one decision snapshot per closed 5M candle.

- [ ] **Step 1: Write failing snapshot and Paper lifecycle tests**
  - Assert a snapshot includes finite indicator features, side/score/votes, regime, source, capture time, and freshness.
  - Assert a Paper position restores from old serialized state without entry snapshot.
  - Assert a new Paper close includes entry and exit snapshots and a duplicate save stays idempotent.
  - Assert missing/stale data produces a non-tradable snapshot state.
- [ ] **Step 2: Run focused tests and confirm failure**
  - Run: `pytest backend/tests/test_learning_capture.py backend/tests/test_core.py -q`
  - Expected: FAIL on the new snapshot and lifecycle assertions.
- [ ] **Step 3: Implement feature snapshots and trade capture**
  - Build snapshots from existing live BingX DataFrames; do not synthesize market data.
  - Store entry context on open and current completed-candle context on mark/close.
  - Save trade, sample, and first analysis using the Task 2 atomic method.
- [ ] **Step 4: Integrate capture into the scan cycle and enforce freshness for entries**
  - Persist newly observed candles and snapshots in `cycle`.
  - Skip new Paper, Demo, and Live automated entries if required timeframe freshness is false; do not alter existing position protection or manual tickets.
  - Continue to render cached market data with explicit stale status.
- [ ] **Step 5: Run focused tests and confirm pass**
  - Run: `pytest backend/tests/test_learning_capture.py backend/tests/test_core.py backend/tests/test_market.py -q`
  - Expected: PASS, including `test_stale_market_data_blocks_paper_and_exchange_entries`.
- [ ] **Step 6: Commit the capture slice**
  - Stage only the Paper, scan, feature, and test files changed by this task; commit after tests pass.

### Task 4: Reconcile selected-account BingX fills into completed trades

**Files:**
- Modify: `backend/app/main.py`
- Modify: `backend/app/vst.py`
- Create: `backend/app/exchange_learning.py`
- Create: `backend/tests/test_exchange_learning.py`

**Interfaces:**
- Produce `exchange_learning.ingest_fills(environment: str, fills: list[dict], snapshots: dict[str, dict]) -> dict`.
- Normalize fill identity using environment and BingX `tradeId`; preserve `orderId`, symbol, side/position side when present, price, quantity, `realizedPnl`, fee, and time.
- Track quantity and realized P&L by environment/symbol/side until flat; persist partial state and only emit one learning trade on verified close.
- For QuantPilot-managed entries, attach the saved entry snapshot. For other account entries, resolve a feature snapshot by nearest stored market candle at/before fill time and mark confidence/source.
- Missing side, invalid quantity/P&L, stale/missing entry snapshot, or unresolved position transition marks the record incomplete and excludes it from training.

- [ ] **Step 1: Write failing fill-normalization/reconciliation tests**
  - Assert duplicate fills do not double P&L; partial closes remain open; the final close emits exactly one round trip; long and short sides reconcile independently.
  - Assert missing IDs, side conflicts, negative/invalid quantity, and unavailable entry candles remain incomplete.
- [ ] **Step 2: Run focused tests and confirm failure**
  - Run: `pytest backend/tests/test_exchange_learning.py -q`
  - Expected: FAIL because exchange learning reconciliation is absent.
- [ ] **Step 3: Implement fill normalization and persistent reconciliation**
  - Use the existing BingX fill-history call and its 7-day query window; ingest on account refresh with fill-ID idempotency.
  - Do not create, close, or modify exchange orders from this service.
- [ ] **Step 4: Run focused tests and confirm pass**
  - Run: `pytest backend/tests/test_exchange_learning.py backend/tests/test_vst_client.py -q`
  - Expected: PASS for fill reconciliation and existing BingX client behavior.
- [ ] **Step 5: Commit the exchange-learning slice**
  - Stage only exchange-learning code and tests; commit after tests pass.

### Task 5: Build explainable analysis and supervised ML lifecycle

**Files:**
- Create: `backend/app/learning.py`
- Modify: `backend/app/config.py`
- Modify: `backend/requirements.txt`
- Create: `backend/tests/test_learning.py`

**Interfaces:**
- Produce `learning.analyze_trade(trade: dict, sample: dict, history: list[dict]) -> dict` with outcome explanation, normal-loss/recurring-weakness classification, evidence count, and actionable lesson tags.
- Produce `learning.readiness(samples: list[dict]) -> dict` using the design thresholds: 100 total, 25 per class, and at least 10 samples in each of two regimes.
- Produce `learning.train(samples: list[dict], previous_model: dict | None = None) -> dict` with chronological 80/20 holdout, logistic regression, fixed feature schema, baseline/model metrics, and serialized scaler/coefficients.
- Produce `learning.predict(model: dict, snapshot: dict) -> dict` with win/loss probabilities for the already-qualified candidate and model/version health.
- Add `scikit-learn` as a bounded backend dependency; train only from complete finite labeled samples, retraining after at least 25 new eligible closes.

- [ ] **Step 1: Write failing analysis/readiness/training tests**
  - Assert one losing trade is a normal loss, while a subgroup can become a recurring weakness only after at least 20 examples and a 95% Wilson upper bound below the baseline win rate.
  - Assert readiness rejects sparse/single-class/one-regime datasets.
  - Assert chronological split keeps the newest 20% out of training and persisted model parameters reproduce predictions after serialization/reload.
  - Assert model metrics are finite and invalid/degenerate holdouts reject the candidate model.
- [ ] **Step 2: Run focused tests and confirm failure**
  - Run: `pytest backend/tests/test_learning.py -q`
  - Expected: FAIL because learning and model lifecycle functions are absent.
- [ ] **Step 3: Implement deterministic explanations and model lifecycle**
  - Use a standardized scikit-learn logistic regression classifier and persist only serializable model parameters/metrics through Task 2 storage.
  - Select the probability cutoff using training data only; report the untouched chronological holdout metrics separately.
  - Record every training attempt and disable a gate on schema mismatch, missing inputs, stale model, or degradation.
- [ ] **Step 4: Run focused tests and confirm pass**
  - Run: `pytest backend/tests/test_learning.py -q`
  - Expected: PASS with deterministic outcomes and out-of-sample model metrics.
- [ ] **Step 5: Commit the learning/model slice**
  - Stage only the learning module, dependency file, and its tests; commit after tests pass.

### Task 6: Add multi-timeframe candidate backtesting, Paper shadow validation, and hybrid gate

**Files:**
- Modify: `backend/app/backtest.py`
- Modify: `backend/app/main.py`
- Modify: `backend/app/paper.py`
- Create: `backend/tests/test_learning_optimization.py`

**Interfaces:**
- Produce `backtest.run_multitimeframe_backtest(candles: dict[str, dict[str, pd.DataFrame]], threshold: int, starting_balance: float, risk_pct: float, fee_rate: float, leverage: float, risk_reward: float) -> dict` using the production `analyze_smc` path and existing fixed sizing rules.
- Produce `learning.evaluate_thresholds(history: dict, current_threshold: int, candidates: list[int]) -> list[dict]` with time-ordered walk-forward results and the defined metrics.
- Produce `learning.hybrid_decision(signal: dict, model_result: dict, environment: str, model_authorized: bool) -> dict`; only a fully qualified Paper SMC signal can be rejected by a healthy validated model.
- Persist Paper baseline/challenger shadow orders and trades with separate virtual balances using the same fees and fixed sizing; require at least 30 completed shadow trades per variant and a positive paired expectancy improvement without higher max drawdown before activation; activation changes only the selected signal threshold.
- Rollback selects the previously active Paper strategy version and writes a durable audit event.

- [ ] **Step 1: Write failing replay/gate/shadow/rollback tests**
  - Assert multi-timeframe replay uses no future candles and matches production signal function.
  - Assert risk sizing and bracket fields are identical between baseline and challenger.
  - Assert the ML gate cannot create/reverse a signal, never applies in Demo/Live without explicit authorization, and fails closed on unhealthy model state.
  - Assert threshold candidates must pass historical improvement and at least 30 shadow trades per variant before activation; rollback restores the prior threshold only.
- [ ] **Step 2: Run focused tests and confirm failure**
  - Run: `pytest backend/tests/test_learning_optimization.py -q`
  - Expected: FAIL for multi-timeframe evaluation and hybrid policy.
- [ ] **Step 3: Implement chronological replay and candidate metrics**
  - Hold risk settings constant; report win rate, profit factor, expectancy, drawdown, trade count, and risk/reward.
  - Reject insufficient sample sizes and candidate results with invalid or worse risk-adjusted performance.
- [ ] **Step 4: Implement Paper shadow mode, validated threshold activation, and rollback**
  - Keep candidate activity virtual; do not call the exchange client from shadow logic.
  - Apply the ML filter only after model readiness, holdout validation, and Paper validation; keep the existing rule-only path while unready.
- [ ] **Step 5: Run focused tests and confirm pass**
  - Run: `pytest backend/tests/test_learning_optimization.py backend/tests/test_core.py -q`
  - Expected: PASS; existing risk and broker tests remain unchanged.
- [ ] **Step 6: Commit the optimization slice**
  - Stage only backtest, learning-policy integration, and optimization tests; commit after tests pass.

### Task 7: Add authenticated Learning API and dashboard

**Files:**
- Modify: `backend/app/main.py`
- Modify: `frontend/src/main.jsx`
- Modify: `frontend/src/style.css`
- Test: `backend/tests/test_learning_api.py`
- Create: `frontend/src/learning-api.js`

**Interfaces:**
- Add authenticated endpoints: `GET /api/learning/summary`, `GET /api/learning/analyses?limit=&offset=`, `GET /api/learning/models`, `GET /api/learning/optimizations`, `POST /api/learning/train`, `POST /api/learning/optimize`, `POST /api/learning/strategy/activate`, `POST /api/learning/strategy/rollback`, and `POST /api/learning/live-authorization`.
- All mutation endpoints accept explicit typed request models, run no exchange order calls, and persist audit events.
- Add “Learning & Intelligence” navigation and dashboard panels for analyzed wins/losses, market coverage/regimes, patterns/lessons, model readiness/metrics, optimization runs, Paper shadow comparison, and reversible activation state.
- Add a live authorization action requiring a validated current model/strategy, explicit confirmation, admin session, and audit record; default remains unauthorized.

- [ ] **Step 1: Write failing endpoint/auth tests**
  - Assert unauthenticated calls are rejected, summary counts match persisted learning rows, list pagination clamps correctly, and mutation endpoints persist records without invoking the exchange client.
  - Assert live authorization rejects unvalidated versions and missing explicit confirmation.
- [ ] **Step 2: Run API tests and confirm failure**
  - Run: `pytest backend/tests/test_learning_api.py -q`
  - Expected: FAIL for missing endpoints.
- [ ] **Step 3: Implement endpoint schemas and authenticated handlers**
  - Keep analytical/model operations bounded and outside the order critical section.
- [ ] **Step 4: Implement dashboard API client and Learning & Intelligence view**
  - Match the approved mockup; show insufficient-data and stale-coverage states explicitly.
  - Add no controls that alter risk values or submit exchange orders.
- [ ] **Step 5: Run API tests and frontend production build**
  - Run: `pytest backend/tests/test_learning_api.py -q`
  - Run: `npm run build` from `frontend`.
  - Expected: PASS and a clean Vite production build.
- [ ] **Step 6: Commit the API/dashboard slice**
  - Stage only learning API, dashboard, styles, and their tests; commit after checks pass.

### Task 8: End-to-end regression, safety review, and verification

**Files:**
- Modify as needed: `README.md`
- Modify as needed: `VERSION.md`
- Test: `backend/tests/test_api_realtime.py`
- Test: `backend/tests/test_auth.py`
- Test: all existing backend tests

**Interfaces:**
- Document feature activation/readiness, data retention, model prerequisites, and environment authorization. Preserve current risk defaults and live mode defaults.

- [ ] **Step 1: Add integration/regression coverage**
  - Verify full cycle: fresh BingX candle snapshots -> Paper entry -> close -> durable analysis -> training readiness -> model gate decision -> dashboard summary.
  - Verify selected Demo/Live account fills sync and reconcile without changing exchange execution; unverified or stale data cannot open automated entries.
  - Verify login, WebSocket snapshot, Paper accounting, VST order checks, Live confirmations, and risk endpoints remain functional.
- [ ] **Step 2: Run focused integration tests**
  - Run: `pytest backend/tests/test_api_realtime.py backend/tests/test_auth.py backend/tests/test_vst_client.py -q`
  - Expected: PASS.
- [ ] **Step 3: Run the full backend suite and frontend build**
  - Run: `pytest -q` from `backend`.
  - Run: `npm run build` from `frontend`.
  - Expected: all backend tests PASS and Vite build PASS.
- [ ] **Step 4: Review final diff and safety invariants**
  - Confirm only intended files are modified, the pre-existing reference-image deletion remains unstaged/unchanged, no production API requests/orders were sent, and no live strategy was activated.
  - Confirm existing configured risk controls are not modified by any learner path.
- [ ] **Step 5: Update documentation and commit scoped changes**
  - Add only the intended implementation/documentation paths; do not stage unrelated user changes.
  - Commit each approved task with a scoped message after its tests pass.

