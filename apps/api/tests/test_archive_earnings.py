from contextlib import closing
from datetime import date
import json
import sqlite3

from app.krx_archive.earnings import earnings_as_of
from app.krx_archive.filings import import_filings


def filings(root, *versions):
    events, snapshots, highlights = [], [], []
    for i, version in enumerate(versions, 1):
        received = version.get('day', '2026-03-01')
        receipt = received.replace('-', '') + f'{i:06}'
        events.append(dict(
            id=str(i), rcept_no=receipt, receipt_date=received, corp_code='00126380', stock_code='005930',
            report_nm='[정정]사업보고서' if version.get('amended') else '사업보고서',
        ))
        snapshots.append(dict(
            id=str(i), disclosure_event_id=str(i), rcept_no=receipt, corp_code='00126380', stock_code='005930',
            business_year='2025', period_end_month=version.get('month', '12'), source_status='000',
            report_code=version.get('code', '11011'), fs_div=version.get('fs', 'CFS'), currency='KRW',
            response_payload=json.dumps(dict(status='000', list=[
                dict(rcept_no=receipt, corp_code='00126380', bsns_year='2025', reprt_code=version.get('code', '11011')),
            ])),
            captured_at=version.get('seen', received) + 'T09:00:00+09:00',
        ))
        highlights.append(dict(
            snapshot_id=str(i), metric_key='operating_income', currency=version.get('currency', 'KRW'),
            current_amount=version.get('current', '120'), prior_amount=version.get('prior', '100'),
            current_cumulative_amount=version.get('ytd'), prior_cumulative_amount=version.get('prior_ytd'),
        ))
    tables = dict(dart_disclosure_events=events, dart_fundamentals_snapshots=snapshots,
                  dart_fundamentals_highlights=highlights)
    with closing(sqlite3.connect(root / 'filings.sqlite3')) as db:
        import_filings(db, tables.__getitem__)
        db.commit()


def test_revision_first_applies_after_capture_and_preserves_original_comparator(tmp_path):
    filings(tmp_path, {}, dict(day='2026-03-05', seen='2026-03-09', amended=True, current='90'))
    assert not list(earnings_as_of(tmp_path, date(2026, 3, 1)))
    before, = earnings_as_of(tmp_path, date(2026, 3, 9))
    assert before['actual'] == 120 and before['yoy_pct'] == 20
    assert before['amendment_change'] is None
    after, = earnings_as_of(tmp_path, date(2026, 3, 10))
    assert after['actual'] == 90 and after['yoy_pct'] == -10
    assert after['amendment_change'] == -30
    assert after['available_from'] == '2026-03-10'


def test_interim_is_same_period_ytd_and_never_mix_statements_or_currencies(tmp_path):
    filings(tmp_path, dict(code='11012', month='06', ytd='25', prior_ytd='50'),
            dict(code='11012', month='06', fs='OFS', ytd='75', prior_ytd='-20'),
            dict(code='11013', month='03'), dict(code='11014', month='09', currency='USD', ytd='5'),
            dict(current='0', prior='0'))
    rows = {(r['report_code'], r['fs_div']): r for r in earnings_as_of(tmp_path, date(2026, 3, 2))}
    assert len(rows) == 3
    annual, half, separate = rows['11011', 'CFS'], rows['11012', 'CFS'], rows['11012', 'OFS']
    assert half['period_end'] == '2025-06-30' and half['actual'] == 25 and half['yoy_pct'] == -50
    assert separate['actual'] == 75 and separate['yoy_change'] == 95 and separate['yoy_pct'] is None
    assert annual['yoy_change'] == 0 and annual['yoy_pct'] is None


def test_conflict_and_ambiguous_receipt_order_do_not_invent_revisions(tmp_path):
    filings(tmp_path, {}, dict(current='77', amended=True),
            dict(fs='OFS'), dict(day='2026-03-06', seen='2026-03-06', fs='OFS', amended=True,
                                 current='42'))
    separate, = earnings_as_of(tmp_path, date(2026, 3, 7))
    assert separate['fs_div'] == 'OFS' and separate['amendment_change'] == -78


def test_estimates_are_period_frozen_source_specific_and_never_replayed_for_amendments(tmp_path):
    from app.krx_archive.supplements import import_supplements

    filings(tmp_path, {}, dict(day='2026-03-05', amended=True, current='90'),
            dict(fs='OFS'), dict(code='11012', month='06', ytd='21', prior_ytd='18'))
    metric = '00126380:CFS:11011:operating_income'
    (tmp_path / 'consensus.csv').write_text(
        'symbol,metric,period_end,value,unit,known_at,source\n'
        f'005930,{metric},2025-12-31,90,KRW,2025-11-21T00:00:00Z,Vendor\n'
        f'005930,{metric},2025-12-31,100,KRW,2025-12-31T14:59:59Z,Vendor\n'
        f'005930,{metric},2025-12-31,115,KRW,2025-12-31T15:00:00Z,Vendor\n'
        f'005930,{metric},2025-12-31,20,KRW,2025-12-31T14:59:59Z,Other\n'
        '005930,00126380:OFS:11011:operating_income,2025-12-31,66,KRW,2025-12-01T00:00:00Z,Vendor\n'
        '005930,00126380:OFS:11011:operating_income,2025-12-31,,KRW,2025-12-30T00:00:00Z,Vendor\n'
        '005930,00126380:CFS:11012:operating_income,2025-06-30,11,USD,2025-06-01T00:00:00Z,Vendor\n'
    )
    with closing(sqlite3.connect(tmp_path / 'supplements.sqlite3')) as db:
        import_supplements(db, tmp_path)
        db.commit()
    rows = list(earnings_as_of(tmp_path, date(2026, 3, 2), source='Vendor'))
    assert len(rows) == 3
    matched, = [r for r in rows if r['surprise'] is not None]
    assert matched['estimate'] == 100 and matched['estimate_change'] == 10
    assert matched['surprise'] == 20 and matched['surprise_pct'] == 20
    assert all(r['surprise'] is None for r in earnings_as_of(tmp_path, date(2026, 3, 6), source='Vendor'))


def test_cli_preserves_inputs_and_reports_absent_estimates(tmp_path, capsys):
    import json

    from app.krx_archive.earnings import main

    filings(tmp_path, {}, dict(fs='OFS', current='33', prior=None))
    snapshot = (tmp_path / 'filings.sqlite3').read_bytes()
    args = ['--archive', str(tmp_path), '--as-of', '2026-03-02']
    main(args)
    counts = json.loads(capsys.readouterr().out)
    assert counts['facts'] == 2 and counts['symbols'] == 1
    assert counts['yoy_comparable'] == 1 and counts['surprises'] == 0
    main([*args, '--rows'])
    rows = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert len(rows) == 2 and all(r['estimate'] is None and r['surprise'] is None for r in rows)
    assert snapshot == (tmp_path / 'filings.sqlite3').read_bytes()


def test_do_not_compare_to_a_late_recapture_of_the_original_or_a_same_day_tie(tmp_path):
    filings(tmp_path, dict(seen='2026-03-06'), dict(day='2026-03-05', seen='2026-03-09',
                                                    amended=True, current='90'),
            dict(fs='OFS'), dict(fs='OFS', day='2026-03-03', amended=True, current='80'),
            dict(fs='OFS', day='2026-03-03', current='80'))
    rows = list(earnings_as_of(tmp_path, date(2026, 3, 10)))
    assert len(rows) == 2
    assert all(r['amendment_change'] is None for r in rows)
    assert sum(r['same_day_multiple'] for r in rows) == 1


def test_legacy_snapshot_archive_requires_rebuilding_from_the_sealed_dump(tmp_path):
    import pytest

    with closing(sqlite3.connect(tmp_path / 'filings.sqlite3')) as db:
        db.execute('CREATE TABLE filing_snapshots (snapshot_id INTEGER)')
    with pytest.raises(ValueError, match='rebuild'):
        list(earnings_as_of(tmp_path, date(2026, 3, 6)))
