from datetime import datetime, timezone

import pandas as pd

from app import exchange_learning, learning, learning_shadow, storage
from app.paper import PaperBroker


def candles(n=260, step=300_000):
    close = [100 + i * 0.1 for i in range(n)]
    return pd.DataFrame({"time": [i * step for i in range(n)], "open": [x-.03 for x in close],
        "high": [x+.1 for x in close], "low": [x-.1 for x in close], "close": close,
        "volume": [100 + i % 7 for i in range(n)]})


def test_paper_close_persists_context_outcome_and_analysis_once(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "DB_PATH", str(tmp_path / "learning.db"))
    storage.init_db()
    broker = PaperBroker()
    frame = candles()
    context = learning.build_context(frame, {"score": 85, "signal": "LONG", "premium_discount": "DISCOUNT", "votes": {"trend": 20}})
    opened = broker.open("BTC-USDT", "LONG", 110, 1, "test", entry_context=context)
    assert opened and opened["entry_context"]["features"]["rsi14"] is not None
    trade = broker.close(broker.positions[0], broker.positions[0].take_profit, "TAKE_PROFIT",
                         learning.build_context(frame, {"signal": "CLOSED"}))
    records = storage.get_learning_records()
    assert len(records) == 1
    assert records[0]["outcome"] == "WIN"
    assert records[0]["entry_context"]["score"] == 85
    assert records[0]["analysis"]["exit_reason"] == "TAKE_PROFIT"
    assert storage.record_learning_trade(trade, context, {}, {}) is False
    assert len(storage.get_learning_records()) == 1


def test_loss_analysis_does_not_call_single_loss_a_strategy_failure():
    entry = {"regime": "RANGE", "score": 75, "setup": "PREMIUM"}
    result = learning.analyze_closed_trade({"side": "SHORT", "net_pnl": -2, "risk_amount": 1,
        "reason": "STOP_LOSS"}, entry, {}, [])
    assert result["outcome"] == "LOSS"
    assert "does not establish" in result["finding"]
    assert "Protective stop" in result["lesson"]


def test_exchange_learning_waits_for_flat_and_deduplicates_fills(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "DB_PATH", str(tmp_path / "exchange-learning.db"))
    storage.init_db()
    now = int(datetime.now(timezone.utc).timestamp() * 1000)
    managed = {"BTC-USDT": {"side": "LONG", "opened_at": datetime.fromtimestamp((now-5000)/1000, timezone.utc).isoformat(),
        "entry_context": {"schema": "v1", "regime": "BULL_TREND", "score": 80, "setup": "DISCOUNT",
                          "features": {"atr_pct": .2}}}}
    entry = {"tradeId": "e1", "orderId": "o1", "symbol": "BTC-USDT", "positionSide": "LONG", "side": "BUY",
        "qty": "1", "price": "100", "realizedPnl": "0", "commission": "0.1", "time": now-1000}
    close = {"tradeId": "c1", "orderId": "o2", "symbol": "BTC-USDT", "positionSide": "LONG", "side": "SELL",
        "qty": "1", "price": "103", "realizedPnl": "3", "commission": "0.1", "time": now}
    assert exchange_learning.ingest_fills("LIVE", [entry], managed)["analyzed"] == 0
    assert storage.get_learning_records() == []
    result = exchange_learning.ingest_fills("LIVE", [entry, close], managed)
    assert result["analyzed"] == 1
    assert exchange_learning.ingest_fills("LIVE", [entry, close], managed)["analyzed"] == 0
    record = storage.get_learning_records()[0]
    assert record["environment"] == "LIVE"
    assert record["net_pnl"] == 2.8


def test_shadow_requires_history_and_only_activates_validated_paper_threshold(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, "DB_PATH", str(tmp_path / "shadow.db"))
    storage.init_db()
    from app.config import settings
    monkeypatch.setattr(settings, "max_trades_per_day", 100)
    monkeypatch.setattr(settings, "daily_loss_limit", 0.5)
    result = {"historical_improvement_observed": True}
    shadow = learning_shadow.start(80, [result], baseline_threshold=75)
    assert shadow["status"] == "SHADOWING"
    try:
        learning_shadow.activate()
    except ValueError:
        pass
    else:
        raise AssertionError("An unvalidated shadow must not activate")
    for index in range(30):
        learning_shadow.on_closed_candle("BTC-USDT", index*2,
            {"signal":"SHORT","price":100,"atr":1,"stop_loss":101},
            {"signal":"LONG","price":100,"atr":1,"stop_loss":99}, 100.5, 99.5, 100)
        learning_shadow.on_closed_candle("BTC-USDT", index*2+1,
            {"signal":"HOLD"}, {"signal":"HOLD"}, 104, 99.5, 103)
    shadow = learning_shadow.get_state()
    assert shadow["validation"]["baseline_trades"] == 30
    assert shadow["validation"]["candidate_trades"] == 30
    assert shadow["validation"]["validated"] is True
    version = learning_shadow.activate()
    assert version["threshold"] == 80
    assert storage.get_setting("paper_signal_threshold", None) == 80
    assert learning_shadow.rollback() == 75
    assert storage.get_setting("paper_signal_threshold", None) == 75


def test_regime_classification_features_include_indicators_and_are_persistent():
    context = learning.build_context(candles(), {"score": 82, "signal": "LONG"})
    assert context["regime"] == "BULL_TREND"
    assert {"rsi14", "macd_hist_pct", "atr_pct", "volume_ratio20"} <= context["features"].keys()


def test_learning_api_requires_session_and_blocks_unvalidated_activation(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from pydantic import SecretStr
    from app import main

    monkeypatch.setattr(storage, "DB_PATH", str(tmp_path / "learning-api.db"))
    storage.init_db()
    monkeypatch.setattr(main.settings, "admin_username", SecretStr("learning-admin"))
    monkeypatch.setattr(main.settings, "admin_password", SecretStr("learning-password"))
    client = TestClient(main.app)
    assert client.get("/api/learning/summary").status_code == 401
    login = client.post("/api/auth/login", json={"username": "learning-admin", "password": "learning-password"})
    assert login.status_code == 200
    assert client.get("/api/learning/summary").status_code == 200
    assert client.post("/api/learning/strategy/activate", json={"confirm": True}).status_code == 409


def test_optimizer_screens_candidates_and_starts_separate_paper_shadow(tmp_path, monkeypatch):
    import asyncio
    from app import main

    monkeypatch.setattr(storage, "DB_PATH", str(tmp_path / "optimizer.db"))
    storage.init_db()
    monkeypatch.setitem(main.state, "mode", "PAPER")
    monkeypatch.setitem(main.market_cache, "BTC-USDT", candles(400))
    monkeypatch.setattr(storage, "log_bot_event", lambda *_args, **_kwargs: None)
    def fake_backtest(*args):
        threshold = args[7]
        candidate = threshold == 80
        return {"total_trades": 40, "net_pnl": 20 if candidate else 10,
            "profit_factor": 2.0 if candidate else 1.5, "win_rate": 60,
            "max_drawdown_pct": 3 if candidate else 4}
    monkeypatch.setattr(main, "run_backtest", fake_backtest)
    result = asyncio.run(main.learning_optimize(main.LearningOptimizationRequest(
        symbols=["BTC-USDT"], candidate_thresholds=[80])))
    assert result["candidates"][0]["historical_improvement_observed"] is True
    assert result["status"] == "HISTORICAL_SCREEN_PASSED_SHADOW_STARTED"
    assert learning_shadow.get_state()["candidate_threshold"] == 80
    assert storage.get_setting("paper_signal_threshold", None) is None
