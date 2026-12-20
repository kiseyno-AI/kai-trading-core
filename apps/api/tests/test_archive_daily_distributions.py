from io import BytesIO
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from app.krx_archive.daily_distributions import distribution_rows


def _filing(notes: str) -> bytes:
    return f"""<HTML><P>&lt;해산 현황&gt;</P><P>(단위 : 원, 건)</P>
    <TABLE><TR><TH>회사명</TH><TH>모집총액</TH><TH>가중평균발행가격</TH>
    <TH>합병시도횟수</TH><TH>주당 예치금<BR/>분배금액</TH></TR>
    <TR><TD>교보5호스팩</TD><TD>10,200,000,000</TD><TD>1,739</TD><TD>1</TD><TD>2,066</TD></TR>
    <TR><TD>교보13호스팩</TD><TD>7,600,000,000</TD><TD>1,613</TD><TD>1</TD><TD>2,194</TD></TR>
    </TABLE><P>{notes}</P></HTML>""".encode()


def test_only_the_named_spac_gets_the_explicit_start_date():
    filing = _filing('공모주주에게 분배된 주당 예치금 분배금액을 기재하였습니다. '
                     '교보13호스팩의 분배금 지급개시일은 2025년 10월 13일입니다.')
    assert distribution_rows(filing) == [
        {'as_filed': '교보5호스팩', 'disclosed_krw_per_share': 2066,
         'distribution_start': None, 'status': 'distribution_reported'},
        {'as_filed': '교보13호스팩', 'disclosed_krw_per_share': 2194,
         'distribution_start': '2025-10-13', 'status': 'distribution_reported'},
    ]


def test_estimate_and_unknown_amount_are_never_distributions():
    filing = _filing('해산시 공모주주를 대상으로 분배된 주당예치금 분배예상금액입니다.')
    rows = distribution_rows(filing.replace(b'2,066', b'-'))
    assert [(r['disclosed_krw_per_share'], r['status']) for r in rows] == [
        (None, 'unconfirmed'), (2194, 'estimated')]
    assert distribution_rows(_filing('해산 절차를 완료하였습니다.'))[0]['status'] == 'amount_only'


def _zip(body: bytes) -> bytes:
    output = BytesIO()
    with ZipFile(output, 'w', compression=ZIP_DEFLATED) as archive:
        archive.writestr('20261116002127.xml', body)
    return output.getvalue()


def test_dart_zip_keeps_each_tables_notes_local():
    estimated = _filing('주당 예치금 분배예상금액입니다.')
    reported = _filing('공모주주를 대상으로 분배된 주당예치금분배금액입니다.')
    doc = b'<DOCUMENT>' + _filing('') + estimated + reported + b'</DOCUMENT>'
    assert [r['status'] for r in distribution_rows(_zip(doc))] == [
        'amount_only', 'amount_only', 'estimated', 'estimated',
        'distribution_reported', 'distribution_reported']


@pytest.mark.parametrize(('original', 'replacement'), [
    ('단위 : 원', '단위 : 천원'), ('해산 현황', '합병 현황'), ('2,194', '21,94'),
    ('교보13호스팩', ''), ('<TD>1,613</TD>', ''), ('</TABLE>', ''),
])
def test_uncertain_table_cannot_publish_facts(original, replacement):
    with pytest.raises(ValueError):
        distribution_rows(_filing('').replace(original.encode(), replacement.encode()))


def test_archive_error_is_distinct_from_no_history():
    assert not distribution_rows(_zip('<DOCUMENT>해당사항 없음</DOCUMENT>'.encode()))
    for bad in [b'PK-invalid', b'<result><status>020</status></result>', _zip(b'x' * (8 * 1024**2 + 1))]:
        with pytest.raises(ValueError):
            distribution_rows(bad)


def test_provider_identity_requires_its_matching_main_xml():
    doc = _zip(_filing(''))
    assert len(distribution_rows(doc, receipt_no='20261116002127')) == 2
    with pytest.raises(ValueError):
        distribution_rows(doc, receipt_no='20261116002128')
    with pytest.raises(ValueError):
        distribution_rows(b'<html>blocked</html>', receipt_no='20261116002127')


def test_negation_or_another_issuers_name_cannot_confirm_payment():
    denied = _filing('공모주주에게 분배된 주당 예치금 분배금액이 아닙니다.')
    assert distribution_rows(denied)[0]['status'] == 'amount_only'
    other = _filing('공모주주에게 분배된 주당 예치금 분배금액입니다. '
                    '다른교보13호스팩의 분배금 지급개시일은 2025년 10월 13일입니다.')
    assert distribution_rows(other)[1]['distribution_start'] is None


def test_won_suffix_and_pending_footnote_from_dart():
    doc = _filing('주당 예치금 분배예상금액입니다. 주5) 청산 절차가 진행 중입니다.')
    doc = doc.replace(b'2,066', '2,189원'.encode()).replace(b'2,194', '(주5)'.encode())
    assert [(r['disclosed_krw_per_share'], r['status']) for r in distribution_rows(_zip(doc))] == [
        (2189, 'estimated'), (None, 'unconfirmed')]


@pytest.mark.parametrize('last', ['0', '1'])
def test_unlabelled_date_can_shift_attempt_count_into_distribution_column(last):
    # OpenDART 20261116000059. The header has no date column, but only the second row contains a date.
    body = _filing('공모주주에게 분배된 주당 예치금 분배금액입니다.')
    body = body.replace(b'<TD>7,600,000,000</TD><TD>1,613</TD><TD>1</TD><TD>2,194</TD>',
                        f'<TD>25.10.23</TD><TD>70,000,000,000</TD><TD>8,500</TD><TD>{last}</TD>'.encode())
    assert [(r['disclosed_krw_per_share'], r['status']) for r in distribution_rows(_zip(body))] == [
        (2066, 'distribution_reported'), (None, 'unconfirmed')]
    assert distribution_rows(_filing('').replace(b'2,194', b'0'))[1]['disclosed_krw_per_share'] is None


def test_caption_update_marker_preserves_won_unit_check():
    body = _filing('').replace(b'&gt;</P>', '&gt;##업데이트</P>'.encode())
    assert distribution_rows(_zip(body))[1]['disclosed_krw_per_share'] == 2194
    with pytest.raises(ValueError):
        distribution_rows(body.replace('단위 : 원'.encode(), '단위 : 천원'.encode()))


def test_only_explicitly_omitted_all_dash_table_is_empty():
    note = '해산 현황&gt; 해산일자가 속해있는 기업인수목적회사가 없어 기재를 생략합니다.'
    body = _filing('').decode().replace('해산 현황&gt;', note)
    omission = body[:body.index('<TR><TD>')] + '<TR>' + '<TD>-</TD>' * 5 + '</TR></TABLE></HTML>'
    assert not distribution_rows(_zip(omission.encode()))
    after = omission.replace(note, '해산 현황&gt;').replace(
        '</TABLE>', '</TABLE>주1. 해산일자가 속해있는 기업인수목적회사가 없어 기재를 생략합니다.')
    assert not distribution_rows(_zip(after.encode()))
    for variant in [omission.replace(note, '해산 현황&gt;'), omission.replace('<TD>-', '<TD>2,194', 1)]:
        with pytest.raises(ValueError):
            distribution_rows(variant.encode())


def test_trailing_all_dash_padding_cannot_erase_a_real_row():
    body = _filing('')
    padded = body[:body.index('<TR><TD>교보13'.encode())] + b'<TR>' + b'<TD>-</TD>' * 5 + b'</TR></TABLE></HTML>'
    assert [row['as_filed'] for row in distribution_rows(_zip(padded))] == ['교보5호스팩']
