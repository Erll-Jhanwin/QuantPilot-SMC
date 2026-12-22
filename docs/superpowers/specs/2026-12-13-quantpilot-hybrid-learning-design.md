# QuantPilot Hybrid Adaptive Learning Design

Date: 2026-12-13
Status: Draft for user review

## Intent

Add a persistent, explainable learning system to QuantPilot that learns from actual BingX market data and closed trades, then uses a supervised model as a cautious supporting signal. The goal is better evidence about when the existing SMC strategy works and when it struggles, while preserving existing position sizing, stop-loss, take-profit, and environment safety gates.

## Goals

- Capture real BingX candles, derived indicators, market regime, support/resistance context, SMC signal details, and freshness at decision time.
- Analyze completed Paper trades idempotently, classify normal losses separately from recurring weak patterns, and preserve an explanation for every finding.
- Keep market history and learning records in the configured SQLite/PostgreSQL database across restarts.
- Train a supervised win/loss model only on quality-labeled trade snapshots after sufficient class and market-regime coverage; use chronological out-of-sample validation and persist its parameters and metrics.
- Run candidate strategy thresholds through historical walk-forward evaluation and Paper shadow validation before any Paper activation. Keep immutable strategy versions and rollback history.
- Combine the current SMC qualification with a validated ML probability gate. ML may reject a qualified Paper candidate; it may not create a trade, change side, size, leverage, stop, or target.
- Expose learning coverage, patterns, lessons, model metrics, candidate results, and activation history through an authenticated Learning & Intelligence dashboard and API.
- Require explicit authenticated authorization before an already-validated learner or strategy version can affect Demo/Live automated entries. Invalid, missing, stale, or unverified inputs fail closed for new automated entries.

## Non-goals

- No increase to configured risk, trade count, leverage, position count, or loss limits.
- No autonomous Live strategy or model activation, no changes to manual order tickets, and no exchange-side order behavior changes in this release.
- No promise of profitability or win probability from the SMC confluence score.
- No opaque generative-AI commentary or external model API; all analysis and ML are local, reproducible computations over stored market and trade data.
- No guessing when reconstructing exchange round trips. Every selected-account BingX fill is durably ingested, but only a verified, fully closed round trip with recoverable entry-market features becomes a labeled training sample; unresolved partials remain visible as incomplete.

## Constraints and existing architecture

- FastAPI backend (`backend/app/main.py`), market fetch/cache (`market.py`), indicator and SMC logic (`strategy.py`), paper lifecycle (`paper.py`), and a SQLite/PostgreSQL persistence adapter (`storage.py`).
- The scan cycle fetches 1H/15M/5M BingX klines for the 20 supported symbols, calls `analyze_smc`, and currently stores a string signal on a Paper position. The position close path persists realized net P&L.
- `market.fetch_klines` has a stale fallback up to 120 seconds but does not report freshness. The execution path must be able to distinguish a fresh exchange response from stale fallback data.
- Demo/Live histories are exchange snapshots/fills; Paper trades have the authoritative local open/close lifecycle. The selected BingX account’s fills include QuantPilot, manually submitted, and external orders, and must be reconciled into round trips before being labeled as completed learning trades.
- The current backtest is a single-timeframe SMC replay and does not fully mirror the 1H/15M/5M live signal. Candidate evaluation must use a chronological replay of the same signal and feature logic, rather than treating the current backtest as equivalent.
- Frontend is a single React/Vite application in `frontend/src/main.jsx` and `style.css`. Authentication already protects backend API routes.
- A pre-existing user change deletes `References/QUANPILOT Neon Trading Dashboard.png`; implementation must preserve that working-tree state.

## Approaches

1. **Explainable rules and deterministic threshold tuning only.** Low dependency cost and highly auditable, but does not fulfill the requested supervised ML stage.
2. **Supervised ML as the main signal.** Flexible, but the existing trade history may be too small and biased for a safe standalone decision maker, and the model is harder to explain.
3. **Hybrid: explainable outcome analysis plus supervised model as a supporting gate.** Chosen by the user. Rule-based evidence and walk-forward evaluation establish the baseline; a supervised logistic classifier is trained only when coverage/readiness thresholds pass. It can filter a qualified Paper SMC signal but cannot originate or size a trade. This keeps the existing strategy and risk controls authoritative while providing a path to measurable learning.

## Proposed data flow

```text
BingX 1H/15M/5M klines
  -> freshness validation -> enriched indicators + regime + support/resistance
  -> SMC signal -> (Paper SMC qualification AND validated ML probability gate)
  -> existing broker sizing/brackets and existing risk checks
  -> closed trade + entry/exit context persisted atomically
  -> explainable outcome analysis -> quality-labeled training dataset
  -> chronological out-of-sample training/evaluation and candidate walk-forward backtests
  -> Paper shadow validation -> versioned, reversible activation record
  -> Learning API and dashboard
```

Market features reuse the candle fetcher and `strategy.enrich`, extending it with RSI, MACD and signal, normalized ATR/volatility, volume ratio/change, EMA alignment/slope, rolling support/resistance and breakout distance. A deterministic regime label uses trend alignment/slope, volatility, and structure to distinguish bullish trend, bearish trend, range, and high volatility. All feature windows use completed candles only. The feature schema is versioned.

The learning collector stores candle bars by `(source, symbol, timeframe, candle_time)` using upserts, bounded retention, and batched writes. It initially backfills the existing BingX candle lookback on scan and then records only unseen candles. Scan/decision snapshots are keyed by source, symbol, and closed 5M candle time. They include raw data source, observation time, candle time, feature schema version, freshness, signal votes/score/reason, and computed features. Only fresh and complete data can create a new automated entry. Stale cached data may remain available for charts, and existing independent exchange-side stop/target protection continues to govern open exchange positions.

Paper positions persist a structured entry snapshot and feature-schema version. At close, the system attaches the latest fresh completed-candle exit snapshot and actual realized result. A single database transaction stores the closed trade, training sample, and pending analysis record; a unique trade key makes replay/restart processing idempotent. Analysis is deterministic: it reports conditions and outcomes, groups patterns by regime and signal features, and labels a recurring weakness only after a minimum sample and a statistically credible underperformance versus the relevant baseline. A single loss is reported as a normal outcome unless stronger evidence exists.

For Demo/Live, continuously ingest fills from the selected BingX account using unique fill IDs, then reconstruct positions by symbol and side, quantity changes, realized P&L and fees until the position is fully closed. QuantPilot-managed fills use their persisted entry snapshot. Manual/external entries use the closest stored BingX market snapshot at entry time. Persist fill IDs and reconciliation state so syncs are idempotent. If side, quantity, position transitions, realized P&L, or entry market snapshot cannot be verified, retain the fill and expose the affected round trip as incomplete, but exclude it from labeled learning and model training. Do not infer a loss or successful pattern from an incomplete record. Live model inference remains advisory unless a validated artifact and explicit admin authorization are both present; unvalidated versions are rejected by the authorization path.

## Model and validation

- Model: scikit-learn logistic regression with standardized, fixed-schema features. Persist schema, scaler statistics, coefficients, intercept, training range/count, chronological split, and validation metrics as JSON in the database; inference uses these persisted parameters and the versioned schema.
- Label: closed trade net P&L greater than zero is a win; zero/negative is a loss. Only complete, finite, correctly paired samples enter training.
- Readiness: at least 100 eligible closed trades, at least 25 examples of each class, and adequate representation of at least two regimes. Model training is not attempted before readiness.
- Evaluation: sorted, chronological holdout (last 20%); report balanced accuracy, precision/recall, ROC AUC when defined, and Brier score against the holdout base-rate. Do not deploy/gate on a model that fails minimum class coverage, has invalid/nonfinite metrics, or does not improve on the holdout baseline. Retrain after at least 25 new eligible trades and record every model version, including rejected attempts.
- Degradation: monitor rolling outcomes and calibration against the validated holdout; automatically disable the ML gate and retain SMC-only behavior when coverage degrades, the model is stale, or recent calibration fails. Do not auto-promote a retrained model.
- Hybrid gate: a current SMC LONG/SHORT signal with all existing mandatory conditions remains required. A healthy validated model may reject that signal if its calibrated side-specific probability is below a conservative threshold selected from validation. The model cannot reverse direction, create a signal, or edit risk/bracket values. Until model readiness and Paper validation are achieved, behavior remains existing SMC-only behavior, with an explicit dashboard status.

Optimization is limited to signal-score threshold candidates; risk settings and structural stop/target calculation are fixed. Candidate and baseline use the same chronological BingX multi-timeframe data and the same broker fee, leverage, daily entry, stop-first collision, and sizing rules. Results report net expectancy, win rate, profit factor, drawdown, trade count, and risk/reward. Walk-forward results are followed by a separate Paper shadow period with paired baseline/challenger results. A candidate must pass a meaningful sample and improve expectancy without breaching the baseline drawdown limit before it can be activated for Paper. Activation is explicit, versioned, and reversible. Live/Demo never inherit a Paper change automatically.

## API and dashboard

Add authenticated read endpoints for a compact learning summary, paginated analyses/patterns, model status/history, market coverage/regimes, and optimization runs. Add explicit actions for a historical candidate evaluation, a Paper shadow/activation/rollback, and validated model retraining. These actions never place exchange orders. Any live-authorization endpoint must require an explicit confirmation field, an administrator session, a currently validated model/strategy version, and a complete audit record.

Add a “Learning & Intelligence” workspace navigation item. Proposed layout:

```text
Learning & Intelligence                 DATA: LIVE / LAST UPDATE / COVERAGE
[Analyzed wins] [Analyzed losses] [Market snapshots] [Model status + readiness]

[Win / loss and expectancy trend]       [Regime performance: trend / range / volatile]
[Learned profitable patterns]           [Recurring weaknesses + sample confidence]

[Model holdout metrics + versions]      [Baseline vs candidate backtest and Paper shadow]
[Optimization history / activate / rollback with clear safety states]

[Recent trade explanations: entry conditions -> exit conditions -> outcome / lesson]
```

The dashboard distinguishes analyzed records, exchange records excluded for incomplete reconciliation, insufficient-data state, shadow mode, active Paper version, and live authorization. It exposes evidence/sample counts and never labels a pattern successful based on one trade.

## Safety and failure behavior

- Preserve the existing broker `build_position_plan`, maximum risk validation, hard daily loss/trade/position caps, and exchange-side TP/SL. The learner never writes those settings.
- Missing feature values, old candle data, incomplete timeframes, schema mismatch, failed database writes, model load errors, or unverified exchange fills fail closed for automated learning-gated entries; keep stop/target execution operational.
- Paper is the only environment eligible for automated model gating and optimized strategy activation by default. Demo/Live stay on the existing SMC behavior unless separately validated and explicitly authorized; no data outage can open an order.
- Model versions, candidate backtests, shadow results, activations, deactivations, rollback, and authorizations are durable and auditable.
- Preserve the current working-tree deletion and existing database rows via additive migrations only.

## Acceptance criteria

- Fresh BingX candles persist as market history and expose RSI/MACD/EMA/ATR/volume/regime/support-resistance fields; stale fallback is detectable and blocks automated entries.
- A Paper close and each reliably reconstructed selected-account BingX round trip produce exactly one persistent structured sample and an explainable analysis, survive restart, and separate isolated losses from recurrent underperformance. Partial/unmatched fills remain visible and do not train the model.
- ML training refuses insufficient or incomplete samples, trains once thresholds pass, validates on a chronological holdout, persists/reloads the same inference behavior, and records model history and degradation state.
- A model cannot create or reverse an SMC signal or bypass risk checks. Candidate rule versions require backtest and Paper shadow validation, are reversible, and never affect Live without explicit authorization.
- Authenticated dashboard displays requested counts, patterns, lessons, model status/performance, market regime performance, optimization history, and baseline-vs-candidate results.
- Existing Paper accounting, risk controls, exchange execution, login, and BingX integrations retain their current behavior when learning is unready or disabled.

## Decisions left to the builder

- Exact table and endpoint names, query pagination limits, internal statistical test and confidence interval implementation, retention cap, and presentation details within the layout above.
- Choose a conservative ML probability threshold using the chronological validation data; do not hard-code a threshold that has not been evaluated.
- Keep any training or optimization computationally bounded and run it outside the exchange order critical section.
