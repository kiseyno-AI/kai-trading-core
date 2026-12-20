from datetime import date
import json
import sqlite3

from app.krx_archive.filings import filing_metrics_as_of, import_filings


def disclosure(key='1', receipt='20260402000001', title='사업보고서'):
    return dict(
        id=key, rcept_no=receipt, receipt_date='2026-04-02', corp_code='12345678', stock_code='0012A0',
        filing_category='annual_report', report_nm=title, filer_name='DO-NOT-COPY', payload='DO-NOT-COPY',
    )


def snapshot(key='11', event='1', receipt='20260402000001', captured='2026-04-02 09:00:00+09'):
    return dict(
        id=key, disclosure_event_id=event, rcept_no=receipt, corp_code='12345678', stock_code='0012A0',
        business_year='2025', report_code='11011', fs_div='CFS', currency='KRW', period_end_month='12',
        source_status='000', captured_at=captured,
        response_payload=json.dumps(dict(status='000', message='DO-NOT-COPY', list=[
            dict(rcept_no=receipt, corp_code='12345678', bsns_year='2025', reprt_code='11011'),
        ])),
    )


def highlight(key='11', amount='2300000'):
    return dict(
        snapshot_id=key, metric_key='operating_income', metric_type='account',
        current_amount=amount, prior_amount='-9', current_cumulative_amount='0', prior_cumulative_amount=None,
        detail_payload='DO-NOT-COPY',
    )


def source(events, snapshots, highlights):
    return {
        'dart_disclosure_events': events,
        'dart_fundamentals_snapshots': snapshots,
        'dart_fundamentals_highlights': highlights,
    }.__getitem__


def test_admits_receipts_only_after_both_publication_and_capture_in_seoul():
    rows = source(
        [disclosure(), dict(disclosure('2', '20260403000002', '[기재정정]사업보고서'), receipt_date='2026-04-03')],
        [snapshot(), snapshot('12', '2', '20260403000002', '2026-04-03 15:01:00+00')],
        [highlight(), highlight('12', '1800000')],
    )
    db = sqlite3.connect(':memory:')
    db.row_factory = sqlite3.Row
    db.execute('BEGIN')
    for _ in range(2):
        imported = import_filings(db, rows)
        assert imported['filing_events'] == imported['filing_highlights'] == 2
    assert db.in_transaction

    def available(day):
        return [dict(r) for r in filing_metrics_as_of(db, '0012A0', date(2026, 4, day))]

    assert not available(2)
    original, = available(3)
    assert original['receipt_no'] == '20260402000001'
    assert original['current_amount'] == 2300000 and original['prior_amount'] == -9
    assert original['current_cumulative_amount'] == 0 and original['prior_cumulative_amount'] is None
    assert available(4) == [original]
    assert [(m['is_amendment'], m['current_amount']) for m in available(5)] == [(0, 2300000), (1, 1800000)]
    assert 'DO-NOT-COPY' not in ''.join(db.iterdump())
    db.rollback()
    assert not db.execute("SELECT 1 FROM sqlite_master WHERE name = 'filing_events'").fetchall()


def test_corporate_actions_are_notices_only_and_missing_dates_are_not_inferred():
    db = sqlite3.connect(':memory:')
    events = [
        dict(disclosure(str(i), f'20260402{i:06d}', title), filing_category='other')
        for i, title in enumerate([
            '주권매매거래정지해제', '[정정] 주요사항보고서(회사합병결정)', '상장폐지 사유 발생',
            '주식분할 결정', '유상증자결정', '현금ㆍ현물배당 결정', '기타공시',
        ], 1)
    ]
    events[2]['receipt_date'] = None
    events[3]['remark'] = '정'
    counts = import_filings(db, source(events, [], []))
    assert counts['action_notices'] == 6
    assert db.execute("""
        SELECT action_notice, is_amendment, available_from FROM filing_events ORDER BY receipt_no
    """).fetchall() == [
        ('resumption', 0, '2026-04-03'), ('merger', 1, '2026-04-03'), ('delisting', 0, None),
        ('stock_split', 0, '2026-04-03'), ('rights_issue', 0, '2026-04-03'),
        ('dividend', 0, '2026-04-03'), (None, 0, '2026-04-03'),
    ]


def test_orphans_bad_receipts_or_ambiguous_sources_cannot_enter_as_of_read():
    db = sqlite3.connect(':memory:')
    snapshots = [
        snapshot(captured=None),
        dict(snapshot('12'), stock_code='999999'),
        dict(snapshot('13'), corp_code='99999999'),
        snapshot('14', receipt='20260402000002'),
        snapshot('15', event='2'),
        dict(snapshot('16'), source_status='013'),
        dict(snapshot('17'), updated_at='2026-04-04 00:00:00'),
    ]
    counts = import_filings(db, source([disclosure()], snapshots, [highlight(str(i)) for i in range(11,19)]))
    assert counts['filing_snapshots'] == counts['filing_highlights'] == 3
    assert counts['eligible_highlights'] == 0
    assert not list(filing_metrics_as_of(db, '0012A0', date(2030, 1, 1)))


def test_unverified_and_mixed_source_versions_are_retained_only_for_counts():
    db = sqlite3.connect(':memory:')
    item = json.loads(snapshot()['response_payload'])['list'][0]
    payloads = [None, '', 'invalid', 'null', '[]', '{"status":"000","list":[]}',
                json.dumps(dict(status='013', list=[item])),
                json.dumps(dict(status='000', list=[None]))]
    for field in item:
        payloads.append(json.dumps(dict(status='000', list=[item, {**item, field: '9'}])))
    for year in (2025, 2025.0, '2025.0', ' 2025'):
        payloads.append(json.dumps(dict(status='000', list=[{**item, 'bsns_year': year}])))
    payloads.append(json.dumps(dict(status='000', list=[{**item, 'rcept_no': '20260402000002'}])))
    records = [dict(snapshot(str(i)), response_payload=p) for i, p in enumerate(payloads, 1)]
    counts = import_filings(db, source([disclosure()], records, [highlight(r['id']) for r in records]))
    assert counts['filing_highlights'] == counts['unverified_responses'] == len(records)
    assert not list(filing_metrics_as_of(db, '0012A0', date(2030, 1, 1)))


def test_amounts_are_exact_and_late_corrections_never_backdate_missing_facts():
    db = sqlite3.connect(':memory:')
    rows = source([disclosure()], [snapshot()], [
        dict(highlight(), current_amount='9007199254740993', prior_amount='NaN', prior_cumulative_amount='-',
             updated_at='2026-05-05 23:55:00+09'),
        dict(highlight(), metric_key='operating_margin', metric_type='ratio', ratio_value='0.0000'),
        dict(highlight(), metric_key='net_income', current_amount='', prior_amount='', current_cumulative_amount=''),
        dict(highlight(), metric_key='DO-NOT-COPY', currency='DO-NOT-COPY'),
    ])
    counts = import_filings(db, rows)
    assert counts['filing_highlights'] == 3
    assert counts['eligible_highlights'] == 2
    db.row_factory = sqlite3.Row
    margin, = filing_metrics_as_of(db, '0012A0', date(2026, 5, 5))
    assert margin['current_amount'] is None and margin['ratio_value'] == '0.0000'
    profit, margin = sorted(filing_metrics_as_of(db, '0012A0', date(2026, 5, 6)), key=lambda r: r['metric_key'])
    assert profit['current_amount'] == 9007199254740993
    assert profit['prior_amount'] is None and profit['prior_cumulative_amount'] is None
    assert 'DO-NOT-COPY' not in ''.join(db.iterdump())


def test_invalid_period_and_later_created_records_do_not_leak():
    db = sqlite3.connect(':memory:')
    rows = source([disclosure()], [
        dict(snapshot(), business_year='2030'),
        dict(snapshot('12'), fs_div='OFS'),
    ], [highlight(), dict(highlight('12'), created_at='2026-04-06 11:00:00+09')])
    import_filings(db, rows)
    assert not list(filing_metrics_as_of(db, '0012A0', date(2026, 4, 6)))
    assert len(list(filing_metrics_as_of(db, '0012A0', date(2026, 4, 7)))) == 1


def test_bundled_statements_must_agree_and_unversioned_ratios_cannot_be_dated():
    db = sqlite3.connect(':memory:')
    payload = json.loads(snapshot()['response_payload'])
    bundle = dict(fnlttSinglAcntAll=payload, fnlttSinglAcnt=payload, fnlttSinglIndx={})
    mismatch = json.loads(snapshot('12', receipt='20260402000002')['response_payload'])
    sources = [bundle, {**bundle, 'fnlttSinglAcnt': mismatch}, {**bundle, **payload}]
    accounts = [dict(snapshot(str(i)), response_payload=json.dumps(p)) for i, p in enumerate(sources, 1)]
    values = [dict(highlight(r['id']), source_api='fnlttSinglAcntAll') for r in accounts]
    values.append(dict(highlight('1'), metric_key='operating_margin', ratio_value='0.25'))
    values.append(dict(highlight('1'), metric_key='net_margin', ratio_value='0.1', source_api='fnlttSinglAcntAll'))
    values.append(dict(highlight('1'), metric_key='revenue', source_api='fnlttSinglIndx'))
    values.append(dict(highlight('1'), metric_key='gross_margin', ratio_value='0.2', source_api='fnlttSinglIndx'))
    counts = import_filings(db, source([disclosure()], accounts, values))
    assert counts['eligible_highlights'] == 2 and counts['unverified_responses'] == 2
    db.row_factory = sqlite3.Row
    assert {(r['snapshot_id'], r['metric_key']) for r in filing_metrics_as_of(db, '0012A0', date(2026, 4, 5))} == {
        (1, 'operating_income'), (1, 'net_margin'),
    }
