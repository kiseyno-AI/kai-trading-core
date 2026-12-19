import json
import sqlite3

import pytest

from app.krx_archive.flow import import_flow


@pytest.fixture
def archive():
    db = sqlite3.connect(':memory:')
    db.execute('CREATE TABLE instruments(symbol_id INTEGER, symbol TEXT)')
    db.execute("INSERT INTO instruments VALUES (12,'000660')")
    yield db
    db.close()


def sample(category, payload, **kwargs):
    return {
        'market_date': '2026-11-05', 'market': 'KOSPI', 'scope_type': 'symbol',
        'scope_key': '000660', 'symbol_id': '12', 'source': 'pykrx',
        'category': category, 'payload': json.dumps(payload),
        'captured_at': '2026-11-05 16:00:00+09', **kwargs,
    }


def test_symbol_and_market_flows_keep_groups_units_and_knowledge_dates(archive):
    rows = [
        sample('investor_flow_symbol', {
            'window_start_date': '20261105', 'window_end_date': '20261105',
            'investor_groups': {
                '외국인': {'net_value': -20, 'sell_value': 20, 'buy_value': 0},
                '연기금등': {'net_volume': 0},
            },
        }, created_at='2026-11-05 16:31:45+00'),
        sample('investor_flow_market', {
            'investor_groups': [{'investor_type': '외국인', 'net_value': 10}],
        }, scope_type='market', scope_key='KOSPI', symbol_id=None),
    ]
    def stream(table):
        assert table == 'daily_pykrx_enrichment_rows'
        return iter(rows)
    for _ in range(2):
        import_flow(archive, stream)
    assert archive.execute(
        'SELECT symbol,investor,buy_value,net_value,net_volume,available_date '
        'FROM flow_investors ORDER BY symbol,investor'
    ).fetchall() == [
        (None, '외국인', None, 10, None, '2026-11-06'),
        ('000660', '연기금등', None, None, 0, '2026-11-07'),
        ('000660', '외국인', 0, -20, None, '2026-11-07'),
    ]
    assert archive.in_transaction


def test_balance_reference_dates_are_not_availability_dates(archive):
    def short(ref, **changes):
        return sample('short_selling', {
            'short_volume': {'short_volume': 0, 'short_value': None},
            'short_balance': {'as_of_date': ref, 'short_balance_qty': 600},
        }, **changes)
    rows = [
        short('2026-11-03'),
        short(None, market_date='2026-11-06'),
        short('2026-11-09', market_date='2026-11-07'),
        short('not-a-date', market_date='2026-11-08'),
    ]
    counts = import_flow(archive, lambda _: rows)
    assert counts['shorts'] == 4
    assert counts['balances'] == 1
    assert counts['undated_balances'] == 3
    assert archive.execute(
        'SELECT as_of_date, market_date, available_date, short_balance_qty FROM flow_balances'
    ).fetchall() == [('2026-11-03', '2026-11-05', '2026-11-06', 600)]
    assert archive.execute('SELECT DISTINCT short_volume,short_value FROM flow_shorts').fetchall() == [(0, None)]


def test_archive_filters_stale_sources_and_bad_shapes_without_losing_other_categories(archive):
    rows = [
        sample('sector_classification', {'sector_name': '반도체'}),
        sample('valuation_snapshot', {
            'eps': -130, 'per': 0.0, 'market_cap': 10_000_000_000,
            'valuation_availability_status': 'provider_reported_unavailable',
        }),
        sample('foreign_ownership', {'foreign_ownership_ratio_pct': 7.25}),
        sample('market_breadth', {'up_count': 51, 'flat_count': 0, 'missing_previous_close_count': 3},
               scope_type='market', scope_key='KOSPI', symbol_id=None, source='pykrx_derived'),
        sample('investor_flow_symbol', {
            'window_end_date': '2026-11-04', 'investor_groups': {'외국인': {'net_value': 1}},
        }),
        sample('sector_classification', {'sector_name': '과거 업종'}, source='pykrx_carry_forward'),
        sample('sector_classification', {'sector_name': '불일치'}, scope_key='123456'),
        sample('investor_flow_symbol', {'investor_groups': {'개인': {}}}),
        sample('short_selling', {'short_volume': {'short_volume': float('inf')}}),
        sample('foreign_ownership', {'foreign_holding_qty': -1}),
        sample('foreign_ownership', {'foreign_ownership_ratio_pct': 0}, captured_at='2026-11-05'),
        sample('valuation_snapshot', {'market': 'KOSDAQ', 'per': 22}),
        sample('valuation_snapshot', []),
    ]
    counts = import_flow(archive, lambda _: rows)
    assert counts['skipped'] == 9
    assert archive.execute('SELECT sector_name FROM flow_sectors').fetchall() == [('반도체',)]
    assert archive.execute(
        'SELECT eps, per, market_cap, valuation_availability_status FROM flow_valuations'
    ).fetchone() == (-130, 0, 10_000_000_000, 'provider_reported_unavailable')
    assert archive.execute('SELECT foreign_ownership_ratio_pct FROM flow_foreign').fetchone() == (7.25,)
    assert archive.execute(
        'SELECT up_count,flat_count,down_count,missing_previous_close_count FROM flow_breadth'
    ).fetchone() == (51, 0, None, 3)
