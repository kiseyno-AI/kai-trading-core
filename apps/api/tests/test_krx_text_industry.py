from datetime import date, datetime, timedelta

import pytest

from app.krx_archive.text_industry import classify_headline, industry_features


def test_distinguishes_military_threat_action_and_truce_from_price_war():
    assert classify_headline('미사일 공격 위협 고조') == {'war_threat', 'market_risk'}
    assert classify_headline('접경지에 미사일 발사') == {'war_action', 'market_risk'}
    assert classify_headline('전쟁 당사국, 휴전 합의') == {'ceasefire', 'market_relief'}
    assert 'market_relief' not in classify_headline('휴전 합의 불발')
    assert not classify_headline('가격 전쟁 돌입', 'global_geopolitics')


def test_global_direction_exposure_and_ambiguity():
    for title, required in [
        ('미국, 자동차 관세 인상', {'tariff', 'market_risk', 'pressure_091180'}),
        ('철강 관세 인하 발표', {'tariff_relief', 'market_relief', 'opportunity_117680'}),
        ('국제 유가 5% 급등', {'oil_up', 'pressure_140710'}),
        ('브렌트유 가격 하락', {'oil_down', 'opportunity_140710'}),
        ('원/달러 환율 상승', {'fx_up', 'pressure_140710'}),
        ('원화 강세 전환', {'fx_down', 'opportunity_140710'}),
    ]:
        assert required <= classify_headline(title)
    assert 'opportunity_117460' not in classify_headline('국제 유가 폭등')
    assert 'tariff_relief' not in classify_headline('관세 인하 기대감')
    assert 'market_risk' not in classify_headline('휴전 합의 불발설 부인')
    assert 'tariff' not in classify_headline('관세 인상 철회')
    assert 'fx_up' not in classify_headline('달러/엔 환율 상승')
    assert 'oil_up' not in classify_headline('국제유가 하락에 항공주 상승')
    assert classify_headline('[정정] 철강 관세 인상') == {'correction'}


def test_sector_uses_business_activity_and_does_not_infer_from_price_or_query_alone():
    assert {'semiconductor', 'opportunity_091160'} <= classify_headline('반도체 수출 30% 증가')
    assert 'pressure_091160' in classify_headline('HBM 수요 감소')
    assert 'opportunity_091160' not in classify_headline('반도체주 주가 상승')
    assert 'opportunity_091160' not in classify_headline('가전 수출 증가', 'line_hbm')
    assert 'opportunity_091160' not in classify_headline('반도체 수출 감소폭 축소')


def article(url, title, stamp, **updates):
    return {'url_hash': url, 'title': title, 'topic_key': 'global_oil',
                'published_at': stamp, 'first_seen_at': stamp} | updates


def test_day_ends_before_0800_seoul_and_excludes_stale_or_unverifiable_news():
    day = date(2026, 11, 24)
    after = day + timedelta(days=1)
    before = day - timedelta(days=1)
    early = '2026-11-24T07:59:59+09:00'
    cutoff = datetime.fromisoformat('2026-11-23T23:00:00Z')
    rows = [
        article('first', '국제유가 급등', early),
        article('late', '유가 하락', early, first_seen_at=cutoff),
        article('update', '철강 관세 부과', early, observed_at=cutoff),
        article('stale', '휴전 합의', '2026-11-21T08:00:00+09:00', first_seen_at=early),
        article('unknown', '미사일 발사', early, first_seen_at=None),
        article('bad', '군사 공격', early, first_seen_at='2026-11-24T07:30:00'),
    ]
    report = industry_features(rows, [before, day, after])
    assert report[before]['count'] == 0
    assert report[before]['oil_up'] is None
    assert report[day]['count'] == 1
    assert report[day]['oil_up'] == 1
    assert report[day]['oil_down'] == 0
    assert report[day]['market_risk_7d'] is None
    assert report[after]['count'] == 2
    assert report[after]['tariff'] == report[after]['oil_down'] == 0.5


def test_news_reprints_and_corrections_do_not_rewrite_the_past():
    stamp = '2026-11-24T07:20:00+09:00'
    correction = '2026-11-24T08:20:00+09:00'
    day, tomorrow = date(2026, 11, 24), date(2026, 11, 25)
    rows = [
        article('url1', '미사일 발사', stamp),
        article('url1', '미사일 발사', stamp, topic_key='global_geopolitics'),
        article('url2', '[속보] 미사일 발사!', stamp),
        article('url3', '철강 수출 증가', stamp),
        article('url3', '[정정] 철강 수출 증가', stamp, observed_at='2026-11-24T07:50:00+09:00'),
        article('url1', '[정정] 미사일 발사', stamp, observed_at=correction),
        article('url2', '[속보] 미사일 발사!', stamp, first_seen_at=correction),
    ]
    report = industry_features(reversed(rows), [day, tomorrow])
    assert report[day] == industry_features(rows[:5], [day])[day]
    assert report[day]['count'] == 2
    assert report[day]['war_action'] == report[day]['correction'] == 0.5
    assert report[day]['opportunity_117680'] == 0
    assert report[tomorrow]['count'] == report[tomorrow]['correction'] == 1
    assert report[tomorrow]['war_action'] == 0


def test_trailing_deltas_use_counts_not_daily_averages_and_require_full_history():
    day = date(2026, 11, 24)
    rows = []
    for offset in range(31):
        stamp = (day - timedelta(days=offset)).isoformat() + 'T07:00:00+09:00'
        rows.append(article(f'a{offset}', f'미사일 발사 {offset}호', stamp))
        if offset == 1:
            rows.extend(article(f'b{i}', f'소식 {i}', stamp) for i in range(3))
    result = industry_features(rows, [day])[day]
    assert result['market_risk_7d'] == pytest.approx(1 - 7 / 10)
    assert result['market_risk_30d'] == pytest.approx(1 - 30 / 33)
    assert industry_features(rows[:-1], [day])[day]['market_risk_30d'] is None


@pytest.mark.parametrize('title', [
    '중국산 저가 전기차 공습', '美·中 무역 휴전 합의', '관세청 검사 강화',
    '휴전 합의 가능성', '이란 재공습 희박', '미사일 발사대 전시',
    '유가증권시장 주가 상승', '관세 인상 철회 무산',
])
def test_competition_metaphors_denials_and_unconfirmed_events_are_not_confirmed_signals(title):
    assert not classify_headline(title) & {'war_action', 'ceasefire', 'oil_up', 'tariff_relief', 'tariff'}


def test_real_airstrikes_remain_visible():
    assert 'war_action' in classify_headline('이란 수도에 공습…사상자 속출')


def test_snapshot_availability_and_delayed_source_revisions_override_old_seen_time():
    stamp = '2026-11-24T06:00:00+09:00'
    cutoff = '2026-11-24T08:00:00+09:00'
    day, tomorrow = date(2026, 11, 24), date(2026, 11, 25)
    rows = [
        article('late', '유가 폭등', stamp, available_at=cutoff),
        article('rev', '관세 인하', stamp, source_available_at=cutoff),
        article('unknown', '관세 인상', stamp, available_at=None),
        article('empty', '   ', stamp),
    ]
    report = industry_features(rows, [day, tomorrow])
    assert report[day]['count'] == 0
    assert report[tomorrow]['count'] == 2


def test_revised_url_and_reprint_with_same_title_are_order_independent():
    stamp = '2026-11-24T07:00:00+09:00'
    later = '2026-11-24T09:00:00+09:00'
    day = date(2026, 11, 25)
    rows = [
        article('abc', '반도체 수출 개선', stamp),
        article('def', '반도체 수출 악화', later),
        article('abc', '반도체 수출 악화', stamp, observed_at=later),
    ]
    report = industry_features(rows, [day])[day]
    assert report == industry_features(reversed(rows), [day])[day]
    assert report['count'] == report['correction'] == 1
    assert report['pressure_091160'] == 0
