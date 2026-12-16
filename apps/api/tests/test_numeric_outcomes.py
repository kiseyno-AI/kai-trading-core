from datetime import date

import pandas as pd
import pytest

from app.analytics.numeric_outcomes import numeric_outcomes, realized_returns

DAYS = [
    date.fromisoformat(s)
    for s in (
        '2026-12-24',
        '2026-12-28',
        '2026-12-29',
        '2026-12-30',
        '2027-01-04',
        '2027-01-05',
        '2027-01-06',
        '2027-01-07',
    )
]


def bar(index, **updates):
    row = {
        'day': DAYS[index],
        'symbol': '005930',
        'market': 'KOSPI',
        'available': True,
        'bar_known_open': DAYS[index + 1],
        'open': 100,
        'high': 150,
        'low': 80,
        'close': 100 + 2 * index,
        'volume': 100,
        'turnover': 10000,
        'r5': 1,
        'r20': 2,
        'volume_ratio': 1.5,
        'atr_pct': 3,
        'momentum': 0.4,
        'value': 0.6,
        'advanced_value': 0.2,
        'low_risk': 0.8,
        'low_beta': 0.7,
        'composite': 0.54,
    }
    return {**row, **updates}


def test_exact_krx_horizons_cross_holidays_and_include_the_entry_day():
    rows = [bar(0, close=125), *(bar(i, available=False) for i in range(1, 6))]
    result = numeric_outcomes(pd.DataFrame(rows[::-1]), through=DAYS[5])
    assert len(result) == 1
    row = result.iloc[0]
    assert row.entry_day == row.exit_1 == DAYS[1]
    assert (row.exit_3, row.exit_5) == (DAYS[3], DAYS[5])
    assert (row.y_1, row.y_3, row.y_5) == pytest.approx((2, 6, 10))
    assert (row.known_1, row.known_3, row.known_5) == (DAYS[2], DAYS[4], DAYS[6])


@pytest.mark.parametrize('missing', [1, 2, 4])
def test_suspension_or_gap_never_moves_an_entry_or_exit(missing):
    rows = [bar(i) for i in range(7) if i != missing]
    result = numeric_outcomes(pd.DataFrame(rows), through=DAYS[6])
    row = result.iloc[0]
    for n in (1, 3, 5):
        assert row[f'exit_{n}'] == DAYS[n]
        if n < missing:
            assert row[f'y_{n}'] == pytest.approx(2 * n)
        else:
            assert pd.isna(row[f'y_{n}']) and pd.isna(row[f'known_{n}'])


@pytest.mark.parametrize('change', [{'volume': 0}, {'high': 90}, {'open': 0}, {'low': float('nan')}])
def test_unusable_entry_bar_suppresses_all_labels(change):
    rows = [bar(0), bar(1, **change), *(bar(i) for i in range(2, 6))]
    row = numeric_outcomes(pd.DataFrame(rows), through=DAYS[5]).iloc[0]
    assert row[['y_1', 'y_3', 'y_5']].isna().all()


def test_labels_wait_for_latest_capture_on_path_and_skip_future_rows():
    rows = [bar(i) if i != 2 else bar(i, bar_known_open=DAYS[6], available=False) for i in range(6)]
    before = numeric_outcomes(pd.DataFrame(rows), through=DAYS[3])
    assert before.day.max() == DAYS[3]
    assert pd.isna(before.iloc[0].y_3) and pd.isna(before.iloc[0].y_5)
    assert before.iloc[-1][['y_1', 'y_3', 'y_5']].isna().all()
    after = numeric_outcomes(pd.DataFrame(rows), through=DAYS[5])
    assert (after.iloc[0].known_1, after.iloc[0].known_3, after.iloc[0].known_5) == (DAYS[2], DAYS[6], DAYS[6])
    assert after.iloc[0].y_3 == pytest.approx(6)


def test_only_available_features_enter_ranks_and_unknown_outcomes_stay_in_sample():
    rows = [
        bar(0, symbol='0010A0', r5=-2),
        bar(0, r5=3),
        bar(0, symbol='123450', market='KOSDAQ', r5=8),
        bar(0, symbol='120000', available=False),
        bar(0, symbol='120001', composite=None),
        bar(0, symbol='120002', value=float('inf')),
        bar(0, symbol='120003', bar_known_open=DAYS[4]),
        bar(0, symbol='120004', market='KONEX'),
        bar(0, symbol='123'),
        bar(1),
    ]
    frame = numeric_outcomes(pd.DataFrame(rows), through=DAYS[1])
    result = frame[frame.day == DAYS[0]].set_index('symbol')
    assert set(result.index) == {'0010A0', '005930', '123450'}
    assert result.loc['0010A0', 'r5'] == pytest.approx(-1)
    assert pd.isna(result.loc['0010A0', 'y_1'])
    assert result.loc['005930', 'r5'] == pytest.approx(1)
    assert result.loc['123450', 'r5'] == 0
    assert (result['value'] == 0).all()
    assert (result.composite == 0.54).all()


def test_ambiguous_keys_fail_and_empty_universe_retains_output_columns():
    with pytest.raises(ValueError, match='Ambiguous'):
        numeric_outcomes(pd.DataFrame([bar(0), bar(0)]), through=DAYS[0])
    empty = numeric_outcomes(pd.DataFrame([bar(0, composite=None)]), through=DAYS[0])
    assert empty.empty and {'entry_day', 'y_3', 'exit_5', 'known_1'} <= set(empty)


def test_frozen_basket_return_uses_only_raw_prices_for_scheduled_market_and_days():
    rows = [bar(i, available=False, composite=None, r5=None) for i in range(4)]
    rows += [bar(i, market='KOSDAQ', symbol='0010A0') for i in range(4)]
    prices = pd.DataFrame(rows[::-1])[
        [
            'day',
            'symbol',
            'market',
            'open',
            'high',
            'low',
            'close',
            'volume',
            'bar_known_open',
        ]
    ]
    returns = realized_returns(prices, market='KOSPI', sessions=DAYS[1:4], through=DAYS[3])
    assert returns.to_dict() == pytest.approx({'005930': 6})
    single = realized_returns(prices, market='KOSPI', sessions=[DAYS[1]], through=DAYS[3])
    assert single.to_dict() == pytest.approx({'005930': 2})
    assert realized_returns(prices, market='KOSPI', sessions=DAYS[1:4], through=DAYS[2]).empty


@pytest.mark.parametrize('change', [None, {'volume': 0}, {'bar_known_open': None}, {'bar_known_open': DAYS[6]}])
def test_frozen_basket_discards_incomplete_or_late_price_paths(change):
    rows = [bar(1), bar(3), bar(4)]
    if change is not None:
        rows.append(bar(2, **change))
    panel = pd.DataFrame(rows)
    assert realized_returns(panel, market='KOSPI', sessions=DAYS[1:4], through=DAYS[3]).empty
    if change and change.get('bar_known_open') == DAYS[6]:
        updated = realized_returns(panel, market='KOSPI', sessions=DAYS[1:4], through=DAYS[5])
        assert updated.to_dict() == pytest.approx({'005930': 6})


def test_frozen_basket_cannot_skip_a_scheduled_trading_day():
    rows = pd.DataFrame([bar(1), bar(3)])
    with pytest.raises(ValueError, match='sessions'):
        realized_returns(rows, market='KOSPI', sessions=[DAYS[1], DAYS[3]], through=DAYS[3])
