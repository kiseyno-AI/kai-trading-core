import sqlite3
from contextlib import closing
from datetime import datetime

from app.analytics.signal_fundamentals import read_fundamentals
from tests.test_archive_earnings import filings

ISSUERS = {'005930': '00126380'}
CUTOFF = datetime.fromisoformat('2026-03-02T00:00:00+09:00')


def _filings(root, *versions):
    path = root / 'verify-1220/final'
    path.mkdir(parents=True)
    filings(path, *versions)
    with closing(sqlite3.connect(path / 'filings.sqlite3')) as db:
        db.execute("CREATE TABLE archive_metadata AS SELECT 'fixture' AS snapshot")
        db.execute("""
            INSERT INTO filing_highlights (snapshot_id, metric_key, current_amount, prior_amount,
                current_cumulative_amount, prior_cumulative_amount, currency, available_from)
            VALUES (1, 'revenue', 400, 350, 1100, 1000, 'KRW', '2026-03-02'),
                   (1, 'operating_cash_flow', 60, 55, NULL, NULL, 'KRW', '2026-03-02')
        """)
        db.commit()


def test_interim_uses_same_statement_ytd_and_only_after_capture(tmp_path):
    _filings(tmp_path, {'code': '11014', 'month': '09', 'ytd': '50', 'prior_ytd': '40'})
    before = datetime.fromisoformat('2026-03-01T14:59:59+00:00')
    assert read_fundamentals(tmp_path, ISSUERS, before)['005930']['filing'] is None
    item = read_fundamentals(tmp_path, ISSUERS, CUTOFF)['005930']
    report = item['filing']
    assert report['revenue_yoy_pct'] == 10
    assert report['operating_income_yoy_pct'] == 25
    assert report['cash_to_operating_income'] == 1.2
    assert report['period_end'] == '2025-09-30'
    assert item['estimate'] is None and 'estimate_revision' in item['missing']


def _consensus(root, *rows):
    from app.krx_archive.supplements import import_supplements

    path = root / 'expand-1220/consensus/v2/archive'
    path.mkdir(parents=True)
    with (path / 'consensus.csv').open('w', encoding='utf-8') as csv:
        csv.write('symbol,metric,period_end,value,unit,known_at,source\n')
        for row in rows:
            csv.write(
                '005930,{}:CFS:11011:operating_income,{},{},{},{},{}\n'.format(
                    row.get('corp', '00126380'),
                    row.get('period', '2026-12-31'),
                    row['value'],
                    row.get('unit', 'KRW'),
                    row['at'],
                    row.get('source', 'sample-median:hana+mirae'),
                )
            )
    with closing(sqlite3.connect(path / 'supplements.sqlite3')) as db:
        import_supplements(db, path)
        db.execute("CREATE TABLE archive_metadata AS SELECT 'fixture' AS snapshot")
        db.commit()


def test_estimate_compares_one_source_period_unit_and_issuer_before_cutoff(tmp_path):
    _filings(tmp_path, {})
    _consensus(
        tmp_path,
        {'value': '100', 'at': '2026-02-15T00:00:00Z'},
        {'value': '200', 'at': '2026-02-18T00:00:00Z', 'source': 'other'},
        {'value': '300', 'at': '2026-02-21T00:00:00Z', 'period': '2027-12-31'},
        {'value': '400', 'at': '2026-02-22T00:00:00Z', 'corp': '12345678'},
        {'value': '110', 'at': '2026-03-01T15:00:00Z'},
        {'value': '120', 'at': '2026-03-01T15:00:01Z'},
    )
    report = read_fundamentals(tmp_path, ISSUERS, CUTOFF)['005930']
    assert report['estimate']['revision_pct'] == 10
    assert report['estimate']['period_end'] == '2026-12-31'
    assert report['missing'] == []


def test_estimate_never_bridges_withdrawal_or_changed_unit(tmp_path):
    _filings(tmp_path, {})
    _consensus(
        tmp_path,
        {'value': '100', 'at': '2026-02-01T00:00:00Z'},
        {'value': '', 'at': '2026-02-02T00:00:00Z'},
        {'value': '101', 'at': '2026-02-03T00:00:00Z'},
        {'value': '101', 'at': '2026-02-04T00:00:00Z', 'unit': 'USD'},
        {'value': '110', 'at': '2026-02-05T00:00:00Z'},
    )
    for day in range(1, 6):
        cutoff = CUTOFF.replace(month=2, day=day, hour=10)
        item = read_fundamentals(tmp_path, ISSUERS, cutoff)['005930']
        assert 'estimate_revision' in item['missing']
        if day in (2, 4):
            assert item['estimate'] is None
        else:
            assert item['estimate']['revision_pct'] is None


def test_replay_requires_original_issuer_chronology_and_safe_fields(tmp_path):
    from app.analytics.signal_fundamentals import safe_fundamentals

    _filings(tmp_path, {})
    _consensus(tmp_path, {'value': '110', 'at': '2026-03-01T15:00:00Z'})
    item = read_fundamentals(tmp_path, ISSUERS, CUTOFF)['005930']
    assert safe_fundamentals(item, '00126380', CUTOFF, symbol='005930') == item
    assert safe_fundamentals(item, '00126380', CUTOFF, symbol='000660') is None
    assert safe_fundamentals(item, '00999999', CUTOFF) is None
    assert safe_fundamentals(item, '00126380', CUTOFF.replace(tzinfo=None)) is None
    assert safe_fundamentals({**item, 'extra': 'ignore'}, '00126380', CUTOFF) is None
    for section, field, value in [
        ('filing', 'available_from', '2026-03-03'),
        ('filing', 'receipt_no', '20260305000001'),
        ('filing', 'revenue_yoy_pct', 99),
        ('filing', 'revenue_krw', True),
        ('filing', 'comment', 'bad field'),
        ('estimate', 'source', 'other'),
        ('estimate', 'previous_known_at', '2026-03-01T15:00:00Z'),
        ('estimate', 'known_at', '2026-03-01T15:00:01Z'),
        ('estimate', 'revision_pct', 99),
    ]:
        changed = {**item, section: {**item[section], field: value}}
        assert safe_fundamentals(changed, '00126380', CUTOFF) is None


def test_never_splice_amended_or_conflicting_receipts(tmp_path):
    _filings(tmp_path, {}, {'day': '2026-03-03', 'amended': True, 'prior': '-1'})
    item = read_fundamentals(tmp_path, ISSUERS, CUTOFF.replace(day=4))['005930']
    assert item['filing']['revenue_krw'] is None
    assert item['filing']['operating_income_yoy_pct'] is None
    assert item['filing']['cash_to_operating_income'] is None
    assert read_fundamentals(tmp_path, {'005930': '00111111'}, CUTOFF)['005930']['filing'] is None
    _filings(tmp_path / 'ambiguous', {}, {'current': '900'})
    assert read_fundamentals(tmp_path / 'ambiguous', ISSUERS, CUTOFF)['005930']['filing'] is None


def test_no_absent_filing_or_conflicting_cash_as_evidence(tmp_path):
    from app.analytics.signal_fundamentals import safe_fundamentals

    missing = read_fundamentals(tmp_path, ISSUERS, CUTOFF)['005930']
    assert 'filing' in missing['missing']
    assert safe_fundamentals(missing, '00126380', CUTOFF) is None
    assert not list(tmp_path.iterdir())
    _filings(tmp_path, {})
    with closing(sqlite3.connect(tmp_path / 'verify-1220/final/filings.sqlite3')) as db:
        db.execute("UPDATE filing_highlights SET current_cumulative_amount = 61 WHERE metric_key='operating_cash_flow'")
        db.execute("UPDATE filing_highlights SET currency = 'USD' WHERE metric_key='revenue'")
        db.commit()
    item = read_fundamentals(tmp_path, ISSUERS, CUTOFF)['005930']
    assert item['filing']['operating_income_yoy_pct'] == 20
    assert item['filing']['revenue_krw'] is item['filing']['operating_cash_flow_krw'] is None
    assert safe_fundamentals(item, '00126380', CUTOFF) == item


def test_corrupt_forecast_never_erases_a_verified_statement(tmp_path):
    _filings(tmp_path, {})
    _consensus(tmp_path, {'value': '110', 'at': '2026-03-01T15:00:00Z'})
    path = tmp_path / 'expand-1220/consensus/v2/archive/supplements.sqlite3'
    for sql in ("UPDATE consensus SET value = 'bad'", 'DROP TABLE archive_metadata'):
        with closing(sqlite3.connect(path)) as db:
            db.execute(sql)
            db.commit()
        record = read_fundamentals(tmp_path, ISSUERS, CUTOFF)['005930']
        assert record['filing']['operating_income_krw'] == 120
        assert record['estimate'] is None
