import sqlite3

import pytest

from app.krx_archive.history import import_instruments
from app.krx_archive.risk import import_risk


@pytest.fixture
def archive():
    db = sqlite3.connect(':memory:')
    import_instruments(db, lambda _: [{'id': '4', 'symbol': '000660', 'market': 'KOSPI'}])
    yield db
    db.close()


def sample(**changes):
    return {
        'symbol_id': '4', 'market_date': '2026-11-05', 'source': 'kis_quote2_snapshot_v1',
        'market_code': 'J', 'market_warning_code': '01', 'market_warning_name': '주의',
        'short_overheat_class_code': '02', 'vi_class_code': '00',
        'is_management_item': 'f', 'is_trade_halted': 't', 'is_investment_caution': None,
        'is_short_overheated': 't', 'is_short_sale_overheated': 'f',
        'is_vi_triggered': 'f', 'is_dishonest_disclosure': None,
        'captured_at': '2026-11-05 15:31:00+09', 'created_at': '2026-11-05 06:34:26+00',
        'updated_at': '2026-11-05 16:00:00+00', 'snapshot_payload': 'sensitive-raw-body',
        **changes,
    }


def test_risk_preserves_unknown_flags_and_latest_knowledge_time_without_raw_payload(archive):
    data = {'daily_market_risk_snapshots': [sample(), sample()]}
    counts = import_risk(archive, data.__getitem__)
    assert counts == {'risk_snapshots': 1, 'skipped': 0}
    assert archive.execute(
        'SELECT symbol, market_date, available_at, market_warning_code, short_overheat_class_code, '
        'vi_class_code, is_management_item, is_trade_halted, is_investment_caution, '
        'is_short_overheated, is_short_sale_overheated, is_vi_triggered, is_dishonest_disclosure '
        'FROM risk_snapshots'
    ).fetchall() == [('000660', '2026-11-05', '2026-11-06T01:00:00+09:00', '01', '02', '00',
                      0, 1, None, 1, 0, 0, None)]
    assert 'sensitive-raw-body' not in '\n'.join(archive.iterdump())
    assert archive.in_transaction


def test_risk_keeps_distinct_sources_and_skips_untrustworthy_observations(archive):
    rows = [
        sample(), sample(source='another_provider', updated_at=None),
        sample(source=' '), sample(symbol_id='999'), sample(is_trade_halted='falsey'),
        sample(captured_at='2026-11-05'), sample(updated_at='invalid'), sample(market_date='not-a-date'),
    ]
    counts = import_risk(archive, lambda _: rows)
    assert counts == {'risk_snapshots': 2, 'skipped': 6}
    assert archive.execute(
        "SELECT available_at FROM risk_snapshots WHERE source='another_provider'"
    ).fetchone() == ('2026-11-05T15:34:26+09:00',)
