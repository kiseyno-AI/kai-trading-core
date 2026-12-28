import json
from datetime import date, datetime, timedelta
from hashlib import sha256

import pytest

from app.analytics.short_disclosures import disclosure_panel
from app.krx_archive.access import KST

SESSION = date(2026, 12, 28)
BEFORE = datetime(2026, 12, 28, 8, 50, tzinfo=KST)
DAY = date(2026, 12, 24)
TITLE = '단일판매ㆍ공급계약체결'
ID = '20261224000001'
CORP = '12345678'


def store(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = json.dumps(payload).encode()
    path.write_bytes(raw)
    path.chmod(0o600)
    return sha256(raw).hexdigest()


def record(**changes):
    return dict(
        {
            'rcept_no': ID,
            'corp_code': CORP,
            'stock_code': '005930',
            'report_nm': TITLE,
            'receipt_date': DAY,
            'created_at': BEFORE - timedelta(hours=1),
            'updated_at': BEFORE - timedelta(minutes=15),
        },
        **changes,
    )


def clocks(root, rows=None, observed=BEFORE - timedelta(minutes=5)):
    if rows is None:
        rows = [{'receipt_no': ID, 'corp_code': CORP, 'displayed_minute_kst': '2026-12-24T15:48+09:00'}]
    folder = root / str(DAY) / 'dart'
    store(folder / 'clock.json', {'clocks': rows, 'spac_receipts': []})
    store(folder / 'receipt.json', {'clocks': len(rows), 'session': str(DAY), 'observed_at': observed.isoformat()})
    return rows[0]


def test_monday_uses_actual_previous_session_and_only_evidence_known_before_freeze(tmp_path):
    clocks(tmp_path)
    result = disclosure_panel(tmp_path, SESSION, BEFORE, [record()])
    (event,) = result['symbols']['005930']
    assert event['phase'] == 'after_close'
    assert event['kind'] == 'contract'
    assert event['basis'] == 'title'
    assert event['receipt_no'] == ID
    assert event['known_at'] == '2026-12-28T08:45:00+09:00'
    assert disclosure_panel(tmp_path, SESSION, BEFORE, [record(updated_at=BEFORE)])['symbols'] == {}
    clocks(tmp_path, observed=BEFORE)
    assert disclosure_panel(tmp_path, SESSION, BEFORE, [record()])['status'] == 'clock_unavailable'


def attach(root, clock, *, stamp=BEFORE - timedelta(minutes=3), **changes):
    folder = root / str(DAY) / ('material-' + ID)
    doc = dict(
        dict(
            **clock,
            report_name=TITLE,
            kind='contract',
            correction=False,
            text='계약금액(원)\n100,000\n매출액대비(%)\n12.40\n계약기간\n1년',
            sha256='7' * 64,
        ),
        **changes,
    )
    digest = store(folder / 'document.json', doc)
    store(
        folder / 'receipt.json',
        {'session': str(DAY), 'observed_at': stamp.isoformat(), 'sha256': doc['sha256'], 'document_sha256': digest},
    )
    return folder


def test_original_matching_exact_issuer_receipt_and_release_enables_a_sourced_ratio(tmp_path):
    clock = clocks(tmp_path)
    directory = attach(tmp_path, clock)

    def event():
        return disclosure_panel(tmp_path, SESSION, BEFORE, [record()])['symbols']['005930'][0]

    assert event()['basis'] == 'document'
    assert event()['sales_pct'] == '12.40'
    assert event()['known_at'] == '2026-12-28T08:47:00+09:00'
    assert len(event()['document_sha256']) == 64
    variants: list[dict] = [
        {'stamp': BEFORE},
        {'corp_code': '11111111'},
        {'displayed_minute_kst': '2026-12-24T15:47+09:00'},
        {'report_name': '[기재정정]' + TITLE},
    ]
    for change in variants:
        attach(tmp_path, clock, **change)
        assert event()['basis'] == 'title'
        assert 'excerpt' not in event()
    attach(tmp_path, clock)
    (directory / 'document.json').write_text('{}')
    assert event()['basis'] == 'title'


@pytest.mark.parametrize(
    'body',
    [
        '매출액대비(%)\n-',
        '계약금액\n12.3',
        '매출액대비(%)\n1\n매출액대비(%)\n2',
        '매출액대비(%)\n3~5',
        '매출액대비(%)\n0',
    ],
)
def test_ambiguous_or_inapplicable_ratio_is_absent(tmp_path, body):
    attach(tmp_path, clocks(tmp_path), text=body)
    (event,) = disclosure_panel(tmp_path, SESSION, BEFORE, [record()])['symbols']['005930']
    assert event['basis'] == 'document'
    assert event['sales_pct'] is None


def test_revision_missing_a_clock_cannot_make_an_original_look_uncontested(tmp_path):
    clocks(tmp_path)
    result = disclosure_panel(
        tmp_path, SESSION, BEFORE, [record(), record(rcept_no='20261224000002', report_nm='[기재정정]' + TITLE)]
    )
    assert result['status'] == 'partial'
    assert result['symbols'] == {}
    assert result['skipped'] == {'identity': 1, 'conflict': 1}


def test_newer_version_outside_cutoff_cannot_change_original_ex_ante(tmp_path):
    clocks(tmp_path)
    result = disclosure_panel(
        tmp_path,
        SESSION,
        BEFORE,
        [
            record(),
            record(rcept_no='20261224000002', report_nm='[기재정정]' + TITLE, created_at=BEFORE, updated_at=BEFORE),
        ],
    )
    assert len(result['symbols']['005930']) == 1
    assert result['skipped'] == {}


def test_no_assumption_of_new_business_for_corrections_or_distinct_same_day_deals(tmp_path):
    clocks(
        tmp_path,
        [
            {'receipt_no': n, 'corp_code': CORP, 'displayed_minute_kst': '2026-12-24T11:21+09:00'}
            for n in [ID, '20261224000002']
        ],
    )
    result = disclosure_panel(
        tmp_path, SESSION, BEFORE, [record(), record(rcept_no='20261224000002', report_nm='[기재정정]' + TITLE)]
    )
    first, second = result['symbols']['005930']
    assert first['phase'] == 'before_close'
    assert not first['correction'] and second['correction']


def test_missing_clock_zone_identity_and_untrusted_links_cannot_establish_evidence(tmp_path):
    for key, value in [
        ('corp_code', '87654321'),
        ('displayed_minute_kst', '2026-12-24T15:48'),
        ('displayed_minute_kst', '2026-12-23T15:48+09:00'),
        ('report_name', '[기재정정]' + TITLE),
    ]:
        row = clocks(tmp_path)
        clocks(tmp_path, [{**row, key: value}])
        assert disclosure_panel(tmp_path, SESSION, BEFORE, [record()])['symbols'] == {}
    clocks(tmp_path)
    path = tmp_path / str(DAY) / 'dart/clock.json'
    path.rename(tmp_path / 'outside')
    path.symlink_to(tmp_path / 'outside')
    assert disclosure_panel(tmp_path, SESSION, BEFORE, [record()])['status'] == 'clock_unavailable'
    with pytest.raises(ValueError):
        disclosure_panel(tmp_path, SESSION, BEFORE + timedelta(hours=1), [record()])


def test_unmatched_clock_revision_and_morning_update_quarantine_only_its_issuer(tmp_path):
    original = clocks(tmp_path)
    other = {**original, 'receipt_no': '20261224000003', 'corp_code': '88888888'}
    revision = {**original, 'receipt_no': '20261224000002', 'report_name': '[기재정정]' + TITLE}
    rows = [record(), record(rcept_no=other['receipt_no'], corp_code=other['corp_code'], stock_code='000660')]
    clocks(tmp_path, [original, other, revision])
    assert set(disclosure_panel(tmp_path, SESSION, BEFORE, rows)['symbols']) == {'000660'}
    clocks(tmp_path, [original, other])
    morning = record(
        receipt_date=SESSION, rcept_no='20261228000001', stock_code=None, report_nm='[기재정정]' + TITLE
    )
    assert set(disclosure_panel(tmp_path, SESSION, BEFORE, [*rows, morning])['symbols']) == {'000660'}
    assert set(
        disclosure_panel(
            tmp_path, SESSION, BEFORE, [*rows, {**morning, 'created_at': BEFORE, 'updated_at': BEFORE}]
        )['symbols']
    ) == {'000660', '005930'}


def test_known_withdrawals_and_unverifiable_vintages_are_not_active(tmp_path):
    clocks(tmp_path)
    cases: list[dict] = [{'remark': '철'}, {'remark': '정'}, {'remark': '정', 'updated_at': datetime(2026, 12, 27)}]
    for patch in cases:
        assert not disclosure_panel(tmp_path, SESSION, BEFORE, [record(**patch)])['symbols']


def test_repeat_context_uses_only_known_same_issuer_and_same_channel_originals(tmp_path):
    clocks(tmp_path)
    prior = record(receipt_date=date(2026, 12, 23), rcept_no='20261223000001')
    other = {**prior, 'rcept_no': '20261223000002'}
    variants: list[dict] = [
        {'updated_at': BEFORE}, {'corp_code': '88888888'}, {'stock_code': '000660'},
        {'report_nm': '[기재정정]' + TITLE}, {'report_nm': '주식소각결정'},
        {'receipt_date': date(2026, 10, 13), 'rcept_no': '20261013000003'},
    ]
    for changes in variants:
        panel = disclosure_panel(tmp_path, SESSION, BEFORE, [record(), prior, {**other, **changes}])
        assert panel['symbols']['005930'][0]['prior_same_kind_20'] == {
            'observed': 1, 'last_date': '2026-12-23', 'last_receipt': '20261223000001'}
    panel = disclosure_panel(tmp_path, SESSION, BEFORE, [record()])
    assert panel['symbols']['005930'][0]['prior_same_kind_20'] is None


def test_updated_morning_title_cannot_change_an_earlier_review(tmp_path):
    clocks(tmp_path)
    morning = record(receipt_date=SESSION, rcept_no='20261228000001', updated_at=BEFORE)
    ordinary = disclosure_panel(tmp_path, SESSION, BEFORE, [record(), {**morning, 'report_nm': '기타안내'}])
    corrected = disclosure_panel(tmp_path, SESSION, BEFORE, [record(), {**morning, 'report_nm': '[정정]' + TITLE}])
    assert ordinary == corrected
    assert ordinary['status'] == 'partial'
    assert ordinary['skipped']['vintage'] == 1


def test_limited_document_slots_keep_a_broad_sample_then_cover_single_originals():
    from app.krx_archive.filing_documents import material_events

    receipts = sorted((f'20261224{i:06}' for i in range(32)), key=lambda n: sha256(n.encode()).digest())
    clocks = [
        {
            'receipt_no': number, 'corp_code': f'{i % 10 if i < 20 else i:08}',
            'displayed_minute_kst': '2026-12-24T11:00+09:00',
            'report_name': '[기재정정]' + TITLE if i < 10 else TITLE,
        }
        for i, number in enumerate(receipts)
    ]
    # The second ten originals have a correction by the same issuer.
    sample = material_events(clocks, DAY, set())
    assert [e['receipt_no'] for e in sample] == receipts[:10] + receipts[20:30]
    assert sample == material_events([clocks[20], *reversed(clocks)], DAY, set())
    # Backfill unused priority slots without duplicates or extra requests.
    sparse = material_events(clocks[:22], DAY, set())
    assert [e['receipt_no'] for e in sparse] == receipts[:10] + receipts[20:22] + receipts[10:18]
