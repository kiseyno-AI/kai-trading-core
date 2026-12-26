from hashlib import sha256
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from app.analytics.filing_notes import filing_notes

RECEIPT = '20261116001296'
DIVIDEND = """
<TABLE><THEAD><TR><TH>구분</TH><TH>주식의 종류</TH><TH>당기</TH><TH>전기</TH><TH>전전기</TH></TR>
<TR><TH>제41기 3분기</TH><TH>제40기</TH><TH>제39기</TH></TR></THEAD>
<TBODY><TR><TD ROWSPAN="2">주당 현금배당금(원)</TD><TE ACODE="XQ3">보통주</TE>
<TE ACODE="X33" ADELIM="1">-</TE><TE ACODE="X33" ADELIM="2">560</TE><TE ACODE="X33" ADELIM="3">500</TE></TR>
<TR><TE ACODE="XQ3">우선주</TE><TE ACODE="X33" ADELIM="1">-</TE>
<TE ACODE="X33" ADELIM="2">700</TE><TE ACODE="X33" ADELIM="3">625</TE></TR></TBODY></TABLE>
"""


def archive(tmp_path, body, *, title='분기보고서', member=RECEIPT + '.xml', encoding='utf-8'):
    path = tmp_path / f'{RECEIPT}.zip'
    xml = f'<DOCUMENT><DOCUMENT-NAME>{title}</DOCUMENT-NAME>\n{body}</DOCUMENT>'
    with ZipFile(path, 'w', ZIP_DEFLATED) as file:
        file.writestr(member, xml.encode(encoding))
    return path


def test_only_labeled_prior_fiscal_years_of_common_cash_dps_are_amounts(tmp_path):
    path = archive(tmp_path, DIVIDEND)
    report = filing_notes(path, RECEIPT)
    assert report['status'] == 'available'
    assert report['sha256'] == sha256(path.read_bytes()).hexdigest()
    assert report['metrics'] == {
        'previous_common_dps_krw': 560,
        'preprevious_common_dps_krw': 500,
    }
    assert report['evidence']['common_dps']['line'] == 5
    assert report['evidence']['member'] == f'{RECEIPT}.xml'


def test_note_leads_are_locatable_and_never_supply_model_amounts(tmp_path):
    text = """<P>연결실체의 외화민감도 분석 USD에 대한 원화 환율이 10% 변동하는 경우입니다.</P>
<P>변동금리 차입금의 이자율이 1% 상승할 경우 손익에 미치는 영향입니다.</P>
<P>금융부채의 계약 만기별 분석은 다음과 같습니다.</P>"""
    result = filing_notes(archive(tmp_path, text, title='반기보고서', encoding='cp949'), RECEIPT)
    assert result['metrics'] == {}
    for n, field in enumerate(('fx_sensitivity', 'interest_sensitivity', 'maturity_schedule'), 2):
        item = result['evidence'][field]
        assert item['line'] == n and item['extract'] in text
    vague = filing_notes(
        archive(tmp_path, '<P>달러 USD 도입, 환율, 금리 위험과 만기 대응 계획</P>'),
        RECEIPT,
    )
    assert vague['evidence']['fx_sensitivity'] is None
    assert vague['evidence']['interest_sensitivity'] is None
    assert vague['evidence']['maturity_schedule'] is None


@pytest.mark.parametrize(
    'body',
    [
        DIVIDEND + DIVIDEND,
        DIVIDEND.replace('주당 현금배당금(원)', '주당 현금배당금(천원)'),
        DIVIDEND.replace('보통주', '우선주'),
        DIVIDEND.replace('우선주', '보통주'),
        DIVIDEND.replace('제39기', '제39기 3분기'),
        DIVIDEND.replace('제39기', '제40기'),
        DIVIDEND.replace('560', '-'),
        DIVIDEND.replace('560', '5,6'),
        DIVIDEND.replace('560', '5 60'),
        '<!--' + DIVIDEND + '-->',
        DIVIDEND.replace('ADELIM="3"', 'ADELIM="2"'),
    ],
)
def test_ambiguous_or_incomplete_dividends_are_unknown(tmp_path, body):
    assert filing_notes(archive(tmp_path, body), RECEIPT)['metrics'] == {}


def test_require_matching_receipt_document_and_size_limits(tmp_path):
    path = tmp_path / f'{RECEIPT}.zip'
    assert filing_notes(path, RECEIPT)['status'] == 'missing'
    assert filing_notes(archive(tmp_path, DIVIDEND, member='20261116001297.xml'), RECEIPT)['status'] == 'invalid'
    assert filing_notes(archive(tmp_path, DIVIDEND, title='사업보고서'), RECEIPT)['status'] == 'invalid'
    assert filing_notes(archive(tmp_path, DIVIDEND), 'other')['status'] == 'invalid'
    path.write_bytes(b'invalid')
    assert filing_notes(path, RECEIPT)['status'] == 'invalid'
    assert filing_notes(archive(tmp_path, 'a' * (8 * 1024 * 1024)), RECEIPT)['status'] == 'invalid'


def test_fx_anchor_can_use_immediately_following_sensitivity_table(tmp_path):
    body = '<P></P>\n<P>외화에 대한 원화 환율 10% 변동시 영향입니다.</P>\n<TABLE><TR><TD>USD</TD></TR></TABLE>'
    found = filing_notes(archive(tmp_path, body), RECEIPT)['evidence']['fx_sensitivity']
    assert found['line'] == 3 and 'USD' in found['extract']
    assert filing_notes(archive(tmp_path, body.replace('USD', 'JPY')), RECEIPT)['evidence']['fx_sensitivity'] is None


USD_TABLE = """<P>보고기간말 현재 다른 모든 변수가 일정하고 각 외화에 따른 원화의 환율 10% 변동 시 환율 변동이 법인세차감전순이익에 미치는 영향은 다음과 같습니다.</P>
<TABLE><THEAD>
<TR><TH COLSPAN="5">(단위 : 천원)</TH></TR>
<TR><TH ROWSPAN="2">구 분</TH><TH COLSPAN="2">당반기말</TH><TH COLSPAN="2">전기말</TH></TR>
<TR><TH>10% 상승시</TH><TH>10% 하락시</TH><TH>10% 상승시</TH><TH>10% 하락시</TH></TR>
</THEAD><TBODY>
<TR><TD>USD</TD><TD>472,478 </TD><TD>(472,478)</TD><TD>634,531</TD><TD>(634,531)</TD></TR>
</TBODY></TABLE>"""


def test_reported_usd_sensitivity_uses_current_signed_figures_and_explicit_unit(tmp_path):
    result = filing_notes(archive(tmp_path, USD_TABLE, title='반기보고서'), RECEIPT)
    assert result['metrics']['reported_usd_sensitivity'] == {
        'line': 2,
        'extract': 'USD 472,478 (472,478)',
        'period': '당반기말',
        'profit_basis': '법인세차감전순이익',
        'source_unit': '천원',
        'shock_pct': 10,
        'up_krw': 472478000,
        'down_krw': -472478000,
    }


@pytest.mark.parametrize(
    'body',
    [
        USD_TABLE + USD_TABLE,
        USD_TABLE.replace('당반기말', '전기말'),
        USD_TABLE.replace('원화의', '기능통화의'),
        USD_TABLE.replace('천원', '천달러'),
        USD_TABLE.replace('법인세차감전순이익', '자본'),
        USD_TABLE.replace('10% 하락시', '5% 하락시'),
        USD_TABLE.replace('10% 변동', '5% 변동'),
        USD_TABLE.replace('COLSPAN="2"', 'COLSPAN="3"'),
        USD_TABLE.replace('(472,478)', '-'),
        USD_TABLE.replace('472,478 ', '47,2,478 '),
        USD_TABLE.replace('<TABLE>', '<P>다른 표</P><TABLE>'),
    ],
)
def test_dont_infer_usd_amounts_from_ambiguous_or_incomplete_disclosures(tmp_path, body):
    assert filing_notes(archive(tmp_path, body, title='반기보고서'), RECEIPT)['metrics'] == {}


def test_amounts_are_read_independently_and_must_match_the_report_period(tmp_path):
    body = USD_TABLE.replace('천원', '원').replace('472,478 ', '(701) ').replace('(472,478)', '699')
    assert filing_notes(archive(tmp_path, body), RECEIPT)['metrics'] == {}
    body = body.replace('당반기말', '당분기말')
    result = filing_notes(archive(tmp_path, body), RECEIPT)['metrics']['reported_usd_sensitivity']
    assert (result['up_krw'], result['down_krw']) == (-701, 699)
