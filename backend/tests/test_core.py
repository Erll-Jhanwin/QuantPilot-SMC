import pytest
import numpy as np
import pandas as pd
from app import storage
from app.paper import PaperBroker
from app.strategy import analyze
from app.backtest import run_backtest
from app.config import Settings, settings, SYMBOLS, MAX_SYMBOLS

def test_position_has_fee_adjusted_expected_profit_and_loss(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, 'DB_PATH', str(tmp_path / 'test.db'))
    storage.init_db()
    broker = PaperBroker()
    opened = broker.open('BTC-USDT', 'LONG', 60000, 100, 'test signal')
    assert opened is not None
    assert opened['expected_profit'] > 0
    assert opened['expected_loss'] > 0
    assert opened['stop_loss'] < opened['entry'] < opened['take_profit']

def test_closed_trade_net_includes_both_fees_and_persists(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, 'DB_PATH', str(tmp_path / 'test.db'))
    storage.init_db()
    broker = PaperBroker()
    broker.open('ETH-USDT', 'LONG', 3000, 10, 'test signal')
    position = broker.positions[0]
    trade = broker.close(position, position.take_profit, 'TAKE_PROFIT')
    assert abs(trade['net_pnl'] - (trade['gross_pnl'] - trade['entry_fee'] - trade['exit_fee'])) < 1e-8
    assert len(storage.get_trades()) == 1
    restored = PaperBroker(); restored.restore()
    assert restored.next_id > trade['id']

def test_strategy_and_backtest_return_expected_fields():
    rng = np.random.default_rng(12)
    n = 500
    close = 30000 * np.exp(np.cumsum(rng.normal(0.0001, 0.002, n)))
    open_ = np.r_[close[0], close[:-1]]
    df = pd.DataFrame({
        'time': np.arange(n) * 900000,
        'open': open_,
        'high': np.maximum(open_, close) * 1.001,
        'low': np.minimum(open_, close) * 0.999,
        'close': close,
        'volume': rng.uniform(10, 100, n),
    })
    signal = analyze(df)
    assert signal['signal'] in {'LONG', 'SHORT', 'HOLD'}
    result = run_backtest(df)
    assert {'net_pnl', 'win_rate', 'max_drawdown_pct', 'equity_curve', 'trades'} <= result.keys()

def test_smc_engine_uses_multi_timeframe_and_returns_structured_hold():
    from app.strategy import analyze_smc
    rng = np.random.default_rng(41)
    def candles(n, step):
        close = 30000 * np.exp(np.cumsum(rng.normal(0, 0.001, n)))
        open_ = np.r_[close[0], close[:-1]]
        return pd.DataFrame({'time':np.arange(n)*step,'open':open_,
            'high':np.maximum(open_,close)*1.001,'low':np.minimum(open_,close)*0.999,
            'close':close,'volume':rng.uniform(10,100,n)})
    result = analyze_smc(candles(260,3600000), candles(260,900000), candles(300,300000))
    assert result['signal'] in {'LONG','SHORT','HOLD'}
    assert result['signal'] == 'HOLD'  # Missing order-flow context must fail closed.
    assert 0 <= result['score'] <= 100
    assert result['timeframes'] == {'trend':'1h','setup':'15m','entry':'5m'}
    assert 'mandatory_conditions_met' in result


def test_daily_trade_cap_blocks_additional_entry(tmp_path, monkeypatch):
    from app.config import settings
    monkeypatch.setattr(storage, 'DB_PATH', str(tmp_path / 'daily-cap.db'))
    monkeypatch.setattr(settings, 'max_trades_per_day', 1)
    storage.init_db()
    broker = PaperBroker()
    opened = broker.open('BTC-USDT','LONG',60000,100,'test')
    assert opened is not None
    broker.close(broker.positions[0], broker.positions[0].take_profit, 'TAKE_PROFIT')
    assert broker.open('ETH-USDT','LONG',3000,10,'second') is None

def test_net_risk_and_reward_target_include_entry_and_exit_fees(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, 'DB_PATH', str(tmp_path / 'net-risk.db'))
    storage.init_db()
    broker = PaperBroker()
    opened = broker.open('BTC-USDT','LONG',100.0,1.0,'net R:R test',99.0)
    assert opened is not None
    assert abs(opened['expected_loss'] - 1.0) < 1e-6
    assert abs(opened['expected_profit'] - 3.0) < 1e-6
    assert opened['stop_loss'] == 99.0


def test_daily_trade_limit_defaults_to_ten_and_rejects_values_above_ten():
    from pydantic import ValidationError
    assert settings.max_trades_per_day == 10
    with pytest.raises(ValidationError):
        Settings(max_trades_per_day=11)


def test_maximum_open_positions_is_five_and_rejects_six():
    assert Settings(_env_file=None).max_open_positions == 5
    with pytest.raises(Exception):
        Settings(_env_file=None, max_open_positions=6)

def test_supported_market_universe_contains_twenty_unique_pairs():
    assert len(SYMBOLS) == 20
    assert len(set(SYMBOLS)) == len(SYMBOLS)
    assert len(SYMBOLS) <= MAX_SYMBOLS
    assert all(symbol.endswith('-USDT') for symbol in SYMBOLS)


def test_broker_allows_five_concurrent_distinct_positions(tmp_path, monkeypatch):
    monkeypatch.setattr(storage, 'DB_PATH', str(tmp_path / 'multi-position.db'))
    storage.init_db()
    monkeypatch.setattr(settings, 'max_open_positions', 5)
    monkeypatch.setattr(settings, 'max_trades_per_day', 10)
    broker = PaperBroker()
    symbols = ['BTC-USDT', 'ETH-USDT', 'SOL-USDT', 'XRP-USDT', 'BNB-USDT']
    opened = [broker.open(symbol, 'LONG', 100.0, 1.0, 'multi-position test') for symbol in symbols]
    assert all(position is not None for position in opened)
    assert len(broker.positions) == 5
    assert broker.open('DOGE-USDT', 'LONG', 100.0, 1.0, 'sixth position') is None
