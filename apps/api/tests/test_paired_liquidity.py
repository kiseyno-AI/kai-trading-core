"""Prove the daily low-risk screen can use stored, matching turnover evidence."""

from datetime import UTC, date, datetime
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from app.eod import exact_factor_bulk_repair as bulk
from app.market import paired_liquidity as liquidity
from app.signals import low_risk_factor as low

DAY = date(2025, 12, 19)
FRIDAY = datetime(2025, 12, 19, 11, tzinfo=UTC)
MONDAY = datetime(2025, 12, 22, tzinfo=UTC)
CODE = '005930'


def sample():
    bar = {
        'trade_date': str(DAY),
        'source': 'pykrx',
        'open_price': 100,
        'high_price': 110,
        'low_price': 90,
        'close_price': 105,
        'volume': 100,
        'turnover': 0,
        'captured_at': FRIDAY.isoformat(),
    }
    times = {
        'captured_at': FRIDAY,
        'created_at': FRIDAY,
        'updated_at': FRIDAY,
        'market_date': DAY,
    }
    raw = {
        'stck_oprc': '100',
        'stck_hgpr': '110',
        'stck_lwpr': '90',
        'stck_prpr': '105',
        'acml_vol': '100',
        'acml_tr_pbmn': '10200',
        'trht_yn': 'N',
    }
    src = {'market_code': 'J', 'source_endpoint': 'inquire-price-2'}
    risk = SimpleNamespace(
        **times,
        **src,
        source='kis_quote2_snapshot_v1',
        is_trade_halted=False,
        snapshot_payload=dict(**src, feature_version='kis_quote2_snapshot_v1', raw=raw),
    )
    valuation = SimpleNamespace(
        **times,
        market='KOSPI',
        source='pykrx',
        scope_key=CODE,
        scope_type='symbol',
        category='valuation_snapshot',
        payload={'market': 'KOSPI', 'volume': 100, 'trading_value': 10200},
    )
    return bar, risk, valuation


def test_late_chart_and_quote_agreement_cannot_override_a_regular_close():
    bar, risk, value = sample()
    day = date(2026, 12, 21)
    cutoff = datetime(2026, 12, 21, 14, tzinfo=UTC)
    observed = datetime(2026, 12, 21, 12, tzinfo=UTC)
    for item in (risk, value):
        item.market_date = day
        item.captured_at = item.created_at = item.updated_at = observed
    bar.update(trade_date=day.isoformat(), captured_at=observed.isoformat())
    value.payload['close_price'] = 102
    assert liquidity._amount(CODE, 'KOSPI', bar, risk, value, cutoff) is None
    value.payload['close_price'] = 105
    assert liquidity._amount(CODE, 'KOSPI', bar, risk, value, cutoff) == 10200


def test_daily_liquidity_uses_existing_pair_without_rewriting_the_bar(monkeypatch):
    bar, risk, valuation = sample()
    rest = [dict(bar, trade_date='2025-12-18', turnover=10000) for _ in range(19)]
    histories = {CODE: [bar, *rest]}
    monkeypatch.setattr(low, 'load_symbols', lambda **kw: [{'symbol': CODE, 'market': 'KOSPI'}])
    monkeypatch.setattr(low, 'load_recent_price_bars_by_symbol', lambda **kw: histories)
    service = low.DailyLowRiskFactorService()
    with patch(
        'app.market.paired_liquidity._load_pairs',
        return_value=[(CODE, 'KOSPI', risk, valuation)],
    ) as load:
        inputs, _, _ = service._load_inputs(market_date=DAY, symbols=[CODE])
    item = service._build_symbol_result(input_row=inputs[0], market_date=DAY, source=low.LOW_RISK_SOURCE)
    assert item['avg_trading_value_20d'] == 10010
    assert item['_latest_turnover'] == 10200
    assert item['_paired_turnover_days'] == ['2025-12-19']
    payload = service._build_factor_payload(item=item, source=low.LOW_RISK_SOURCE, universe_counts={})
    service._strip_internal_fields(item)
    assert '_paired_turnover_days' not in item
    assert payload['inputs'][liquidity.BASIS] == [str(DAY)]
    assert bar['turnover'] == 0
    load.assert_called_once()


@pytest.mark.parametrize(
    ('target', 'key', 'value'),
    [
        ('bar', 'turnover', 9999),
        ('bar', 'source', 'other'),
        ('bar', 'volume', 0),
        ('bar', 'captured_at', MONDAY.isoformat()),
        ('risk', 'updated_at', MONDAY),
        ('risk', 'created_at', FRIDAY.replace(hour=5)),
        ('risk', 'is_trade_halted', True),
        ('quote', 'stck_shrn_iscd', '000660'),
        ('quote', 'stck_bsop_date', '20251218'),
        ('quote', 'stck_oprc', '99'),
        ('quote', 'stck_hgpr', '111'),
        ('quote', 'stck_lwpr', '89'),
        ('quote', 'stck_prpr', '104'),
        ('quote', 'acml_vol', '101'),
        ('quote', 'acml_tr_pbmn', '10201'),
        ('quote', 'acml_tr_pbmn', False),
        ('valuation', 'captured_at', MONDAY),
        ('valuation', 'market_date', date(2025, 12, 18)),
        ('valuation', 'updated_at', MONDAY),
        ('payload', 'volume', 99),
        ('payload', 'market', 'KOSDAQ'),
        ('payload', 'trading_value', 10200.5),
        ('payload', 'trading_value', None),
    ],
)
def test_mismatched_or_late_evidence_cannot_change_liquidity(target, key, value):
    bar, risk, valuation = sample()
    obj = {
        'bar': bar,
        'risk': vars(risk),
        'quote': risk.snapshot_payload['raw'],
        'valuation': vars(valuation),
        'payload': valuation.payload,
    }[target]
    obj[key] = value
    data = {CODE: [bar]}
    with patch.object(liquidity, '_load_pairs', return_value=[(CODE, 'KOSPI', risk, valuation)]):
        liquidity.supplement_liquidity(data)
    assert data[CODE][0] is bar and 'turnover_basis' not in bar


def test_recovery_fingerprint_follows_the_same_window_and_excludes_impossible_amounts():
    bar, risk, valuation = sample()
    bar['turnover'] = None
    with (
        patch.object(
            bulk,
            'load_recent_price_bars_by_symbol',
            side_effect=lambda **kw: {CODE: [bar]},
        ),
        patch.object(liquidity, '_load_pairs', return_value=[(CODE, 'KOSPI', risk, valuation)]) as load,
    ):

        def fingerprint():
            return bulk._fingerprint_price_history(market_date=DAY, symbols=[CODE])

        paired = fingerprint()
        valuation.payload['trading_value'] = 11001
        risk.snapshot_payload['raw']['acml_tr_pbmn'] = '11001'
        invalid = fingerprint()
        assert paired != invalid
        load.return_value = []
        assert fingerprint() == invalid
        load.side_effect = SQLAlchemyError('unavailable')
        assert fingerprint() == invalid


def test_no_query_for_valid_history_or_gaps_outside_twenty_bars():
    bar, _, _ = sample()
    histories = {CODE: [dict(bar, turnover=10200) for _ in range(20)] + [bar]}
    with patch.object(liquidity, '_load_pairs') as load:
        liquidity.supplement_liquidity(histories)
    load.assert_not_called()


def test_ambiguous_observations_and_bad_records_do_not_override_verified_values():
    bar, risk, value = sample()
    _, other, second = sample()
    other.snapshot_payload['raw']['acml_tr_pbmn'] = '10100'
    second.payload['trading_value'] = 10100
    rows = [(CODE, 'KOSPI', risk, value), (CODE, 'KOSPI', other, second)]
    for evidence in (rows, rows[::-1]):
        histories = {CODE: [bar]}
        with patch.object(liquidity, '_load_pairs', return_value=evidence):
            liquidity.supplement_liquidity(histories)
        assert histories[CODE][0] is bar


def test_one_cutoff_for_proof_and_rebuild_rejects_future_observations():
    bar, risk, valuation = sample()
    histories = {CODE: [bar]}
    with patch.object(liquidity, '_load_pairs', return_value=[(CODE, 'KOSPI', risk, valuation)]):
        with liquidity.liquidity_cutoff(FRIDAY):
            liquidity.supplement_liquidity(histories)
            assert histories[CODE][0] is bar
            liquidity.supplement_liquidity(histories)
            assert histories[CODE][0] is bar
        with liquidity.liquidity_cutoff(MONDAY):
            liquidity.supplement_liquidity(histories)
            assert histories[CODE][0]['turnover'] == 10200


def test_bad_date_or_optional_storage_failure_preserves_gaps():
    bar, _, _ = sample()
    histories = {CODE: [bar, dict(bar, trade_date='broken')]}
    with patch.object(liquidity, '_load_pairs', side_effect=RuntimeError('unavailable')):
        liquidity.supplement_liquidity(histories)
    assert all(b['turnover'] == 0 for b in histories[CODE])
