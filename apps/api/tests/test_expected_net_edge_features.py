from copy import deepcopy
from datetime import date, datetime, timedelta, timezone

import pytest

from app.analytics.expected_net_edge_features import FEATURE_NAMES, build_feature_row


SOURCE_DATE = date(2026, 12, 2)


def histories():
    bars = []
    market = []
    for index in range(21):
        day = SOURCE_DATE - timedelta(days=20 - index)
        bars.append({
            'trade_date': day.isoformat(), 'open_price': 100.0, 'high_price': 101.0,
            'low_price': 99.0, 'close_price': 100.0, 'volume': 1000,
            'trading_value_krw': None,
        })
        market.append({'trade_date': day.isoformat(), 'market_ret1_pct': 1.0, 'market_breadth_up': 0.6})
    return bars, market


def test_complete_prefix_produces_all_sixteen_named_features_from_worked_prices():
    bars, market = histories()

    result = build_feature_row(symbol='005930', bars=bars, market_history=market, source_date=SOURCE_DATE)

    assert result['status'] == 'available'
    assert result['source_date'] == '2026-12-02'
    assert result['source_close'] == 100.0
    assert result['turnover_basis'] == 'close_times_volume_proxy'
    assert tuple(result['features']) == FEATURE_NAMES
    assert result['features'] == pytest.approx({
        'ret1_pct': 0.0, 'ret5_pct': 0.0, 'ret20_pct': 0.0,
        'intraday_pct': 0.0, 'gap_pct': 0.0, 'vol20_pct': 0.0,
        'atr14_pct': 2.0, 'volume_ratio20': 1.0, 'close_location': 0.5,
        'ma5_distance_pct': 0.0, 'ma20_distance_pct': 0.0,
        'market_ret1_pct': 1.0, 'market_ret5_pct': 5.10100501,
        'market_breadth_up': 0.6, 'market_vol20_pct': 0.0,
        'log_turnover20': 11.51293546492023,
    })


def test_changing_source_bar_has_worked_returns_gap_atr_and_participation():
    bars, market = histories()
    bars[-1].update(open_price=105.0, high_price=112.0, low_price=98.0, close_price=110.0, volume=2000)
    market[-1].update(market_ret1_pct=-1.0, market_breadth_up=0.4)

    result = build_feature_row(symbol='005930', bars=bars, market_history=market, source_date=SOURCE_DATE)

    assert result['status'] == 'available'
    features = result['features']
    assert {key: features[key] for key in (
        'ret1_pct', 'ret5_pct', 'ret20_pct', 'intraday_pct', 'gap_pct', 'vol20_pct',
        'atr14_pct', 'volume_ratio20', 'close_location', 'ma5_distance_pct',
        'ma20_distance_pct', 'market_ret1_pct', 'market_ret5_pct', 'market_breadth_up',
        'market_vol20_pct',
    )} == pytest.approx({
        'ret1_pct': 10.0, 'ret5_pct': 10.0, 'ret20_pct': 10.0,
        'intraday_pct': 4.761904761904767, 'gap_pct': 5.0,
        'vol20_pct': 2.179449471770337, 'atr14_pct': 2.5974025974025974,
        'volume_ratio20': 1.9047619047619047, 'close_location': 0.8571428571428571,
        'ma5_distance_pct': 7.843137254901955, 'ma20_distance_pct': 9.45273631840795,
        'market_ret1_pct': -1.0, 'market_ret5_pct': 3.01979699,
        'market_breadth_up': 0.4, 'market_vol20_pct': 0.43588989435406733,
    })


def test_future_rows_and_input_order_cannot_change_asof_features_or_mutate_inputs():
    bars, market = histories()
    original = deepcopy((bars, market))
    expected = build_feature_row(symbol='005930', bars=bars, market_history=market, source_date=SOURCE_DATE)
    future = (SOURCE_DATE + timedelta(days=1)).isoformat()
    bars.extend([{'trade_date': future, 'close_price': float('nan')}] * 2)
    market.extend([{'trade_date': future, 'market_ret1_pct': float('inf')}] * 2)
    candidate = deepcopy((bars, market))

    actual = build_feature_row(symbol='005930', bars=list(reversed(bars)),
                               market_history=list(reversed(market)), source_date=SOURCE_DATE.isoformat())

    assert actual == expected
    assert (bars[:21], market[:21]) == original
    assert bars == candidate[0] and market == candidate[1]


def test_raw_turnover_is_not_mixed_into_the_uniform_liquidity_proxy():
    bars, market = histories()
    expected = build_feature_row(symbol='005930', bars=bars, market_history=market, source_date=SOURCE_DATE)
    for row in bars:
        row['trading_value_krw'] = 0 if row['trade_date'] < '2026-12-01' else 1e15

    actual = build_feature_row(symbol='005930', bars=bars, market_history=market, source_date=SOURCE_DATE)

    assert actual == expected


@pytest.mark.parametrize(('field', 'value'), [
    ('open_price', 0), ('high_price', 99), ('low_price', 101),
    ('close_price', -1), ('close_price', float('nan')), ('close_price', float('inf')),
    ('volume', -1), ('volume', True), ('open_price', 'not-a-price'),
])
def test_invalid_stock_prices_and_volume_are_unavailable_not_fabricated(field, value):
    bars, market = histories()
    bars[-1][field] = value

    result = build_feature_row(symbol='005930', bars=bars, market_history=market, source_date=SOURCE_DATE)

    assert result['status'] == 'unavailable'
    assert result['reason'] == 'invalid_stock_ohlcv'
    assert result['features'] == {}


def test_source_with_no_trades_is_unavailable_and_flat_traded_source_is_valid():
    bars, market = histories()
    bars[-1].update(high_price=100, low_price=100, volume=0)
    no_trades = build_feature_row(symbol='005930', bars=bars, market_history=market, source_date=SOURCE_DATE)
    assert no_trades['reason'] == 'source_volume_unavailable'
    bars[-1]['volume'] = 1000
    flat = build_feature_row(symbol='005930', bars=bars, market_history=market, source_date=SOURCE_DATE)
    assert flat['status'] == 'available'
    assert flat['features']['close_location'] == 0.5


@pytest.mark.parametrize(('kind', 'reason'), [
    ('stock_duplicate', 'duplicate_stock_date'),
    ('market_duplicate', 'duplicate_market_date'),
    ('stock_short', 'insufficient_stock_history'),
    ('market_short', 'insufficient_market_history'),
    ('source_stock_absent', 'missing_stock_source_date'),
    ('source_market_absent', 'missing_market_source_date'),
    ('market_misaligned', 'misaligned_market_history'),
])
def test_incomplete_or_conflicting_history_is_not_a_valid_feature_vector(kind, reason):
    bars, market = histories()
    if kind == 'stock_duplicate':
        bars.append(deepcopy(bars[-1]))
    elif kind == 'market_duplicate':
        market.append(deepcopy(market[-1]))
    elif kind == 'stock_short':
        bars = bars[1:]
    elif kind == 'market_short':
        market = market[2:]
    elif kind == 'source_stock_absent':
        bars = bars[:-1]
    elif kind == 'source_market_absent':
        market = market[:-1]
    else:
        del market[-3]

    result = build_feature_row(symbol='005930', bars=bars, market_history=market, source_date=SOURCE_DATE)

    assert result['status'] == 'unavailable'
    assert result['reason'] == reason
    assert result['features'] == {}


@pytest.mark.parametrize(('field', 'value', 'reason'), [
    ('market_ret1_pct', float('nan'), 'invalid_market_return'),
    ('market_ret1_pct', -100, 'invalid_market_values'),
    ('market_breadth_up', None, 'invalid_market_breadth'),
    ('market_breadth_up', 1.1, 'invalid_market_values'),
])
def test_missing_or_invalid_market_measurement_is_not_zero(field, value, reason):
    bars, market = histories()
    market[-1][field] = value
    result = build_feature_row(symbol='005930', bars=bars, market_history=market, source_date=SOURCE_DATE)
    assert result['reason'] == reason
    assert result['features'] == {}


@pytest.mark.parametrize('day', [datetime(2026, 12, 2), datetime(2026, 12, 2, tzinfo=timezone.utc), '20261202'])
def test_timestamps_and_noncanonical_dates_are_not_silently_reinterpreted(day):
    bars, market = histories()
    result = build_feature_row(symbol='005930', bars=bars, market_history=market, source_date=day)
    assert result['reason'] == 'invalid_source_date'


def test_frozen_close_identity_check_has_explicit_one_percent_tolerance():
    bars, market = histories()
    matched = build_feature_row(symbol='005930', bars=bars, market_history=market,
                                source_date=SOURCE_DATE, expected_source_close=100)
    assert matched['status'] == 'available'
    mismatched = build_feature_row(symbol='005930', bars=bars, market_history=market,
                                   source_date=SOURCE_DATE, expected_source_close=110)
    assert mismatched['reason'] == 'source_close_mismatch'
    bars[-1].update(high_price=101, close_price=101)
    boundary = build_feature_row(symbol='005930', bars=bars, market_history=market,
                                 source_date=SOURCE_DATE, expected_source_close=100)
    assert boundary['status'] == 'available'


def test_finite_but_extreme_prices_cannot_overflow_into_a_usable_feature():
    bars, market = histories()
    bars[-2].update(open_price=1e-308, high_price=1e-308, low_price=1e-308, close_price=1e-308)
    bars[-1].update(open_price=1e308, high_price=1e308, low_price=1e308, close_price=1e308)

    result = build_feature_row(symbol='005930', bars=bars, market_history=market, source_date=SOURCE_DATE)

    assert result['status'] == 'unavailable'
    assert result['reason'] == 'feature_calculation_invalid'
    assert result['features'] == {}
