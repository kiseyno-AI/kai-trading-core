from contextlib import closing
import sqlite3

import pytest

from app.krx_archive.disclosure_clock import audit_clocks
from app.krx_archive.filings import import_filings


def archive(root, receipt='20261218000001', day='2026-12-18'):
    tables = {
        'dart_disclosure_events': [dict(
            id='1', rcept_no=receipt, receipt_date=day,
            corp_code='00126380', stock_code='005930', report_nm='분기보고서',
        )],
        'dart_fundamentals_snapshots': [],
        'dart_fundamentals_highlights': [],
    }
    with closing(sqlite3.connect(root / 'filings.sqlite3')) as db:
        import_filings(db, tables.__getitem__)
        db.commit()
    return root


def page(root):
    path = root / 'list.html'
    path.write_text("""
        <h4>전체 &nbsp;<span>1</span>건 (2026년 12월 18일)</h4>
        <table class="tbList"><thead><tr>
        <th>시간</th><th>공시대상회사</th><th>보고서명</th><th>제출인</th><th>접수일자</th><th>비고</th>
        </tr></thead><tbody><tr>
        <td>15:29</td>
        <td><a href="javascript:openCorpInfoNew('00126380', 'winCorpInfo', '/dsae001/selectPopup.ax');">회사</a></td>
        <td><a href="/dsaf001/main.do?rcpNo=20261218000001">분기보고서</a></td>
        <td>Unneeded personal data</td><td>2026.12.18</td><td></td>
        </tr></tbody></table><div class="pageInfo">[1/1] [총 1건]</div>
    """, encoding='utf-8')
    return path


def test_matches_direct_dart_list_minute_without_changing_the_earnings_cutoff(tmp_path):
    result = audit_clocks(archive(tmp_path), [page(tmp_path)])
    assert result['matches'] == [{
        'receipt_no': '20261218000001', 'corp_code': '00126380', 'symbol': '005930',
        'displayed_minute_kst': '2026-12-18T15:29+09:00',
    }]
    assert 'Unneeded personal data' not in str(result)


def test_officer_reports_need_their_own_list(tmp_path):
    listing = page(tmp_path)
    listing.write_text(listing.read_text().replace('전체', '5%ㆍ임원보고'))
    result = audit_clocks(archive(tmp_path), [listing])
    assert result['pages'][0]['section'] == '5%ㆍ임원보고'
    assert len(result['matches']) == 1


@pytest.mark.parametrize(('prefix', 'day', 'hm', 'matched'), [
    ('20261217', '2026-12-18', '07:30', True),
    ('20261218', '2026-12-21', '07:30', True),
    ('20261217', '2026-12-18', '07:31', False),
    ('20261216', '2026-12-18', '07:30', False),
    ('20261219', '2026-12-21', '07:30', False),
    ('20261221', '2026-12-18', '07:30', False),
    ('20260231', '2026-12-18', '07:30', False),
])
def test_mailbox_requires_previous_session_and_verified_publication_minute(tmp_path, prefix, day, hm, matched):
    listing = page(tmp_path)
    receipt = prefix + '000001'
    listing.write_text(listing.read_text().replace('20261218000001', receipt).replace('15:29', hm)
                       .replace('18일', day[-2:] + '일').replace('2026.12.18', day.replace('-', '.')))
    result = audit_clocks(archive(tmp_path, receipt, day), [listing])
    if matched:
        assert result['matches'][0]['displayed_minute_kst'] == f'{day}T07:30+09:00'
        assert result['matches'][0]['previous_session_prefix'] is True
    else:
        assert result['skipped'] == {'date_conflict': 1}


@pytest.mark.parametrize(('old', 'new', 'reason'), [
    ('2026.12.18', '2026.12.21', 'date_conflict'),
    ('20261218000001', '20261217000001', 'date_conflict'),
    ('00126380', '00126381', 'unmatched'),
    ('20261218000001', '20261218000002', 'unmatched'),
])
def test_does_not_infer_a_time_for_an_unverified_filing(tmp_path, old, new, reason):
    listing = page(tmp_path)
    listing.write_text(listing.read_text().replace(old, new))
    result = audit_clocks(archive(tmp_path), [listing])
    assert not result['matches']
    assert result['skipped'] == {reason: 1}


@pytest.mark.parametrize(('old', 'new'), [
    ('[1/1] [총 1건]', '[1/1] [총 2건]'),
    ('[1/1] [총 1건]', ''),
    ('15:29', '24:00'),
    ('15:29', '1529'),
    ('15:29', '15:29+00:00'),
    ('<span>1</span>', '<span>,1</span>'),
    ('<tr>', '<td>'),
    ('접수일자', '제출일자'),
    ('</table>', ''),
    ('/main.do?', '/mainXdo?'),
    ('<tr>', '<tr><td>0</td>'),
])
def test_rejects_bad_pages(tmp_path, old, new):
    listing = page(tmp_path)
    listing.write_text(listing.read_text().replace(old, new))
    with pytest.raises(ValueError):
        audit_clocks(archive(tmp_path), [listing])


def test_duplicate_receipts_cannot_double_count_a_filing(tmp_path):
    listing = page(tmp_path)
    other = tmp_path / 'officers.html'
    other.write_text(listing.read_text().replace('전체', '5%ㆍ임원보고'))
    with pytest.raises(ValueError, match='duplicate receipt'):
        audit_clocks(archive(tmp_path), [listing, other])


def test_changed_page_in_same_batch_is_ambiguous_even_with_distinct_receipts(tmp_path):
    first = page(tmp_path)
    second = tmp_path / 'updated.html'
    second.write_text(first.read_text().replace('20261218000001', '20261218000002'))
    with pytest.raises(ValueError, match='duplicate'):
        audit_clocks(archive(tmp_path), [first, second])
