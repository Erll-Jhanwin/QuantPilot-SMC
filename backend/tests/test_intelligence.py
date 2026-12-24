from app.intelligence import apply_filters, point_in_time_record, _sentiment, replay, shadow_decision


def test_news_sentiment_classifies_positive_negative_and_neutral():
    assert _sentiment('adoption partnership launch')[0] == 'positive'
    assert _sentiment('ban hack fraud')[0] == 'negative'
    assert _sentiment('market update today')[0] == 'neutral'


def test_filters_only_veto_when_fresh_and_enabled():
    base = {'signal': 'LONG', 'score': 82, 'reason': 'SMC setup'}
    stale = {'news': {'available': True, 'fresh': False, 'score': -1, 'sentiment': 'negative'}, 'fundamentals': {'available': False}}
    assert apply_filters(base, stale, True, True)['signal'] == 'LONG'
    fresh = {'news': {'available': True, 'fresh': True, 'score': -0.8, 'sentiment': 'negative'}, 'fundamentals': {'available': False}}
    filtered = apply_filters(base, fresh, True, False)
    assert filtered['signal'] == 'HOLD'
    assert filtered['score'] == 82
    assert filtered['intelligence']['applied'] == ['news_veto']
    assert apply_filters(base, fresh, False, False)['signal'] == 'LONG'


def test_shadow_filter_never_changes_the_execution_signal():
    baseline = {'signal': 'LONG', 'score': 80}
    news = {'observed_at': 100, 'news': {'available': True, 'fresh': True, 'score': -0.9, 'sentiment': 'negative', 'items': []}, 'fundamentals': {}}
    result = shadow_decision(baseline, news, True, False)
    assert result['signal'] == 'LONG'
    assert result['intelligence']['shadow_signal'] == 'HOLD'


def test_fundamentals_veto_requires_fresh_available_data():
    base = {'signal': 'LONG'}
    unavailable = {'news': {}, 'fundamentals': {'available': False, 'fresh': False, 'price_change_24h_pct': -30}}
    assert apply_filters(base, unavailable, False, True)['signal'] == 'LONG'
    current = {'news': {}, 'fundamentals': {'available': True, 'fresh': True, 'price_change_24h_pct': -16}}
    assert apply_filters(base, current, False, True)['signal'] == 'HOLD'


def test_point_in_time_record_rejects_future_observations_and_news():
    record = {'observed_at': 1000, 'news': {'items': [{'published_at': 900}]}}
    assert point_in_time_record(record, 1000)
    assert not point_in_time_record(record, 999)
    record['news']['items'][0]['published_at'] = 1001
    assert not point_in_time_record(record, 1000)


def test_point_in_time_record_rejects_future_fundamental_observation():
    assert not point_in_time_record({'observed_at': 900, 'fundamentals': {'observed_at': 1001}, 'news': {'items': []}}, 1000)


def test_replay_compares_baseline_and_filters_without_lookahead():
    entry = {'signal': 'LONG', 'price': 100.0, 'stop_loss': 90.0, 'take_profit': 110.0, 'score': 80}
    rows = [
        {'symbol': 'BTC-USDT', 'candle_time': 1, 'decision_ms': 3, 'point_in_time_valid': True, 'baseline': entry,
         'intelligence': {'observed_at': 1, 'news': {'available': True, 'fresh': True, 'score': -0.9, 'sentiment': 'negative', 'items': [{'published_at': 2}]}, 'fundamentals': {}}},
        {'symbol': 'BTC-USDT', 'candle_time': 2, 'decision_ms': 4, 'high': 111.0, 'low': 99.0, 'point_in_time_valid': True,
         'baseline': {'signal': 'HOLD'}, 'intelligence': {'observed_at': 2, 'news': {'available': True, 'fresh': True, 'score': 0, 'items': []}, 'fundamentals': {}}},
    ]
    report = replay(rows)
    assert report['variants']['baseline']['closed_trades'] == 1
    assert report['variants']['baseline']['wins'] == 1
    assert report['variants']['news']['closed_trades'] == 0
