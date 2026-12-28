import json
from datetime import date
from urllib.parse import parse_qs, urlsplit

import pytest

from app.krx_archive import daily_public
from app.krx_archive.history import read_archive

DAY = date(2025, 12, 18)


def _export(url):
    parsed = urlsplit(url)
    params = parse_qs(parsed.query)
    assert parsed.hostname == 'kind.krx.co.kr'
    assert params['fromDate'] == ['2025-11-19']
    assert params['toDate'] == ['2025-12-18']
    headers, row = {
        'listingtype_down': ('회사명 종목코드 상장일 상장유형 증권구분 업종 국적 상장주선인/지정자문인',
                             'A 005930 2025-11-19 신규상장 주권 기타 한국 C'),
        'delcompany_down': ('번호 회사명 종목코드 폐지일자 폐지사유 비고', '1 B 000001 2025-12-18 해산 기타'),
        'download': ('회사명 종목코드 상장(예정)일 상장방식 발행주식수 액면가 발행사유',
                     'A 005930 2025-12-02 변경상장 -1,000 500 액면병합'),
    }[params['forward'][0]]
    return (f"<table><tr><th>{'</th><th>'.join(headers.split())}</th></tr>"
            f"<tr><td>{'</td><td>'.join(row.split())}</td></tr></table>").encode('euc-kr')


def test_kind_collects_rolling_evidence_without_guessing_settlement(tmp_path):
    counts = daily_public.collect_kind(tmp_path, DAY, _export)
    assert counts == {'actions': 2, 'transfers': 0, 'proposed_changes': 1}
    with read_archive(tmp_path / 'actions.sqlite3') as db:
        assert db.execute("SELECT symbol, value FROM actions WHERE event='delisting'").fetchone() == ('000001', None)


@pytest.mark.parametrize('stamp', [b'2025-11-19', b'2025-12-02', b'2025-12-18'])
def test_kind_rejects_export_for_another_window(tmp_path, stamp):
    with pytest.raises(ValueError, match='outside'):
        daily_public.collect_kind(tmp_path, DAY, lambda url: _export(url).replace(stamp, b'2025-11-18'))


def _page(url):
    query = parse_qs(urlsplit(url).query)
    assert query['selectDate'] == ['2025.12.18']
    officer = query.get('pageGrouping') == ['O']
    section = '5%ㆍ임원보고' if officer else '전체'
    index = int(query['currentPage'][0])
    total = 1 if officer else 101
    rows = ''.join(f"""<tr><td>15:29</td><td><a href="javascript:openCorpInfoNew('00126380', 'x');">A</a></td>
        <td><a href="/dsaf001/main.do?rcpNo=20251218{n:06}">보고서</a></td>
        <td>private-name</td><td>2025.12.18</td><td></td></tr>"""
        for n in ([102] if officer else range((index - 1) * 100 + 1, min(index * 100, total) + 1)))
    return f"""<h4>{section} <span>{total}</span>건 (2025년 12월 18일)</h4>
        <table class="tbList"><tr><th>시간</th><th>공시대상회사</th><th>보고서명</th>
        <th>제출인</th><th>접수일자</th><th>비고</th></tr>{rows}</table>
        <div class="pageInfo">[{index}/{1 if officer else 2}] [총 {total}건]</div>""".encode()


def test_dart_collects_every_page_in_both_sections_without_personal_data(tmp_path):
    counts = daily_public.collect_dart(tmp_path, DAY, _page)
    assert counts == {'pages': 3, 'clocks': 102, 'date_conflicts': 0}
    data = json.loads((tmp_path / 'clock.json').read_bytes())
    assert data['clocks'][-1] == {'receipt_no': '20251218000102', 'corp_code': '00126380',
                                  'displayed_minute_kst': '2025-12-18T15:29+09:00'}
    assert 'private-name' not in str(data)


def test_only_valid_spac_periodic_report_ids_are_queued(tmp_path):
    def get(url):
        contents = _page(url).decode()
        for issuer, title in [
            ('신한제13호기업인수목적', '분기보고서 (2025.09)'),
            ('삼성스팩3호', '[기재정정] 반기보고서 (2025.06)'),
            ('아인스팩씨엔에스', '사업보고서'),
            ('신한제13호스팩', '사업보고서제출기한연장신고서'),
        ]:
            contents = contents.replace('>A</a>', f'>{issuer}</a>', 1).replace('>보고서</a>', f'>{title}</a>', 1)
        return contents.encode() if 'currentPage=1' in url and 'pageGrouping=O' not in url else _page(url)

    daily_public.collect_dart(tmp_path, DAY, get)
    data = json.loads((tmp_path / 'clock.json').read_bytes())
    assert data['spac_receipts'] == ['20251218000001', '20251218000002']


@pytest.mark.parametrize(('old', 'new'), [
    ('18일', '17일'),
    ('5%ㆍ임원보고', '전체'),
    ('[2/2]', '[1/2]'),
])
def test_dart_never_publishes_an_incomplete_or_mismatched_batch(tmp_path, old, new):
    with pytest.raises(ValueError):
        daily_public.collect_dart(tmp_path, DAY, lambda url: _page(url).decode().replace(old, new).encode())
    assert not (tmp_path / 'clock.json').exists()


def test_dart_stops_before_paging_an_oversized_list(tmp_path):
    def oversized(url):
        assert 'currentPage=1&' in url
        return _page(url).decode().replace('101', '6,301').replace('[1/2]', '[1/64]').encode()

    with pytest.raises(ValueError, match='page budget'):
        daily_public.collect_dart(tmp_path, DAY, oversized)
    assert not (tmp_path / 'clock.json').exists()


def test_empty_ownership_section_preserves_general_clocks_only_on_explicit_zero(tmp_path):
    empty = """<h4>5%ㆍ임원보고 &nbsp;<span id="txtCB">0</span>건</h4>
        <table class="tbList"><tr><th>시간</th><th>공시대상회사</th><th>보고서명</th>
        <th>제출인</th><th>접수일자</th><th>비고</th></tr>
        <tr><td class="no_data end" colspan="6">검색된 자료가 없습니다.</td></tr>
        <input type="hidden" name="totalCnt" id="totalCnt" value="0"></table>"""
    def get(url):
        return empty.encode() if 'pageGrouping=O' in url else _page(url)
    assert daily_public.collect_dart(tmp_path, DAY, get)['clocks'] == 101
    info = json.loads((tmp_path / 'clock.json').read_text())['pages'][-1]
    assert info['total'] == info['rows'] == 0
    empty = empty.replace('value="0"', 'value="4"')
    with pytest.raises(ValueError):
        daily_public.collect_dart(tmp_path, DAY, get)


def test_material_receipts_keep_only_approved_titles_with_the_original_identity(tmp_path):
    def get(url):
        return (_page(url).decode()
                .replace('000001">보고서', '000001">[기재정정] 단일판매ㆍ공급계약체결')
                .replace('000002">보고서', '000002">주요사항보고서(유상증자결정)')
                .replace('000003">보고서', '000003">단일판매ㆍ공급계약체결설에대한조회공시').encode())

    daily_public.collect_dart(tmp_path, DAY, get)
    data = json.loads((tmp_path / 'clock.json').read_bytes())
    assert [(row['receipt_no'], row['report_name']) for row in data['clocks'] if 'report_name' in row] == [
        ('20251218000001', '[기재정정]단일판매ㆍ공급계약체결'),
        ('20251218000002', '주요사항보고서(유상증자결정)'),
    ]
    assert not data['spac_receipts']
