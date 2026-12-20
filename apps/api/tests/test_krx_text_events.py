from datetime import datetime, timedelta, timezone

import pytest

from app.krx_archive.text_events import available_at, classify_event, normalize_title


def test_first_availability_includes_the_last_observation_in_any_time_zone():
    publication = datetime(2026, 12, 6, 21, tzinfo=timezone.utc)
    association = datetime(2026, 12, 7, 8, tzinfo=timezone(timedelta(hours=9)))
    stamps = (publication, publication + timedelta(minutes=10), association, publication + timedelta(hours=1))
    assert available_at(*stamps) == association
    for idx in range(4):
        assert available_at(*stamps[:idx], None, *stamps[idx + 1:]) is None
    with pytest.raises(ValueError):
        available_at(publication, publication, association.replace(tzinfo=None), publication)


def test_reprints_share_a_key_without_erasing_a_revision_or_financial_sign():
    base = normalize_title('[속보] <b>Ａ사</b>, 영업이익 &quot;+1.2%&quot;')
    assert base == normalize_title('a사 영업 이익 +1.2%')
    assert base != normalize_title('[기재정정] A사 영업이익 +1.2%')
    assert base != normalize_title('A사 영업이익 -1.2%')
    assert base != normalize_title('A사 영업이익 +12%')
    assert not normalize_title(' … ')


@pytest.mark.parametrize(('title', 'kind', 'direction'), [
    ('최대주주 변경을 수반하는 주식담보제공계약 체결', 'collateral', 0),
    ('최대주주 주식 담보 차입금 줄어', 'collateral', 0),
    ('주식담보대출 계약 해지', 'collateral_release', 0),
    ('담보권 실행으로 보유 지분 급감', 'collateral_execution', -1),
    ('반대매매로 최대주주 변경', 'collateral_execution', -1),
    ('단일판매ㆍ공급계약체결', 'contract', 1),
    ('A사, 300억원 규모 수주 계약 체결', 'contract', 1),
    ('단일판매ㆍ공급계약해지', 'termination', -1),
    ('기존 공급계약 취소 결정', 'termination', -1),
    ('신규 계약 체결', 'unknown', 0),
])
def test_stock_pledges_cannot_be_revenue_or_order_cancellations(title, kind, direction):
    event = classify_event(title)
    assert (event.kind, event.direction) == (kind, direction)
    assert 0 <= event.confidence <= 1
    assert 0 <= event.risk <= 1
    if direction < 0:
        assert event.risk > 0


@pytest.mark.parametrize(('title', 'kind'), [
    ('제14회 CB 기한이익상실 통보', 'default'),
    ('대출원리금연체사실발생', 'default'),
    ('채무불이행 발생', 'default'),
    ('최종 부도 발생', 'default'),
    ('주요사항보고서(회생절차개시신청)', 'rehabilitation'),
    ('주권매매거래정지(회생절차개시신청)', 'rehabilitation'),
    ('주권매매거래정지(조회공시 요구)', 'suspension'),
    ('상장폐지 결정', 'delisting'),
])
def test_credit_and_tradability_alerts_take_priority_over_financing(title, kind):
    event = classify_event(title)
    assert (event.kind, event.direction) == (kind, -1)
    assert event.risk >= 0.8


@pytest.mark.parametrize(('title', 'kind', 'direction'), [
    ('소송등의제기ㆍ신청(경영권분쟁소송)', 'lawsuit', 0),
    ('최대주주, 보유 지분 5% 매각', 'ownership_sale', -1),
    ('최대주주 보유비율 7.54%에서 1.40%로 감소', 'ownership_sale', -1),
    ('주요사항보고서(자기주식처분결정)', 'ownership_sale', -1),
    ('주요사항보고서(전환사채권발행결정)', 'financing', 0),
    ('유상증자결정', 'financing', 0),
    ('단기차입금증가결정', 'financing', 0),
    ('주요사항보고서(자기주식취득신탁계약체결결정)', 'buyback', 1),
    ('자기주식취득결정', 'buyback', 1),
    ('자사주 100억원 매입 결정', 'buyback', 1),
    ('연결재무제표기준영업(잠정)실적(공정공시)', 'earnings', 0),
    ('영업이익 300억원 전년 대비 20% 증가', 'earnings', 1),
    ('2분기 영업이익 80% 급감', 'earnings', -1),
    ('역대 최대 매출에도 적자전환', 'earnings', -1),
    ('영업이익 개선에도 순이익 감소', 'earnings', 0),
    ('A사 주가 상한가…1만원 돌파', 'commentary', 0),
    ('정부도 반도체 시장 주목', 'unknown', 0),
    ('', 'unknown', 0),
])
def test_capital_and_operating_disclosures_need_explicit_evidence(title, kind, direction):
    event = classify_event(title)
    assert (event.kind, event.direction) == (kind, direction)
    assert 0 <= event.risk <= 1 and 0 <= event.confidence <= 1


@pytest.mark.parametrize(('title', 'kind'), [
    ('[기재정정]단일판매·공급계약체결', 'correction'),
    ('최대주주 주식담보 차입액 50억원으로 정정', 'correction'),
    ('제14회 CB 기한이익상실 통지설 부인', 'denial'),
    ('회생절차 개시 신청, 사실무근', 'denial'),
    ('공급계약 체결설, 사실이 아니다', 'denial'),
])
def test_revisions_and_denials_are_not_fresh_confirmations(title, kind):
    event = classify_event(title)
    assert (event.kind, event.direction) == (kind, 0)


@pytest.mark.parametrize('title', [
    '주권매매거래정지해제',
    '회생절차 종결 결정',
    '상장폐지 위기 탈출',
    '회생절차개시신청 취하',
    '주식 담보권 실행 가능성',
    '공급계약 체결 예정',
    '공급계약 체결 여부 미확정',
    '자사주 매입 결정 철회',
    '자기주식취득신탁계약해지결정',
    '영업이익 증가 전망',
    '주가 급등, 대규모 수주 기대',
    '공급계약 체결에도 영업손실 확대',
    '상장폐지 되나?',
    '유상증자 철회',
])
def test_reversals_or_possibilities_cannot_be_traded_as_facts(title):
    assert classify_event(title).direction == 0


@pytest.mark.parametrize('title', [
    '주식담보대출 반대매매 우려',
    '반대매매 리스크 해소',
    '반대매매 3000억원, 증시 불안',
    '회생절차 개시신청 기각',
    '법원, 파산 신청 기각',
    '부도설 확산',
    '기한이익상실설 관련 조회공시 요구',
    '채무불이행 위기 모면',
    '신주인수권증권 매매거래정지 및 상장폐지',
    '상장폐지 여부 심의',
    '가상전자 거래정지, 가상산업 투자경고',
    '가상전자 거래정지, 가상산업 공매도 금지',
    '외국인 주식 순매도',
    '타법인주식및출자증권처분결정',
    '주식 분할에 따른 매매거래정지',
])
def test_market_commentary_instrument_changes_and_resolved_risks_cannot_imply_distress(title):
    event = classify_event(title)
    assert event.direction == 0 and event.risk < 0.8


def test_a_question_must_not_suppress_a_later_confirmation():
    asserted = '신규 공급계약 체결'
    question = asserted + '？'
    assert normalize_title(asserted) != normalize_title(question)
    assert classify_event(question).direction == 0
    assert classify_event(asserted).direction == 1


def test_pledge_release_does_not_reopen_a_collateral_event():
    event = classify_event('최대주주변경을수반하는주식담보제공계약해제ㆍ취소등')
    assert event.risk == 0 and event.direction == 0
