from datetime import date, datetime, timedelta, timezone

from app.krx_archive.text_panel import Observation, daily_events


def test_first_visible_morning_deduplication_and_delayed_proof():
    day = date(2026, 12, 4)
    first = datetime(2026, 12, 4, 7, 59, tzinfo=timezone(timedelta(hours=9)))
    rows = [
        Observation('000001', '최대주주 담보권 실행', first, 'a'),
        Observation('000001', '[속보] 최대주주 담보권 실행', first, 'b'),
        Observation('000002', '주식담보대출', first + timedelta(minutes=1), 'c'),
    ]
    result = daily_events(rows, [day, day + timedelta(days=3)])
    assert result[day]['000001'].count == 1
    assert result[day]['000001'].risk > 0
    assert '000002' not in result[day]
    assert result[day + timedelta(days=3)]['000002'].count == 1


def test_pledge_risk_persists_and_decays_without_turning_into_an_order():
    from app.krx_archive.text_panel import stock_features
    first = datetime(2026, 12, 1, 7, 20, tzinfo=timezone(timedelta(hours=9)))
    rows = [Observation('000001', '최대주주 주식담보대출', first, 'first')]
    days = [first.date() + timedelta(days=i) for i in range(7)]
    p = stock_features(daily_events(rows, days))
    assert p[days[0]]['000001'][1] > p[days[2]]['000001'][1] > 0
    assert p[days[0]]['000001'][3] == 0
    assert not p[days[5]]


def test_revised_macro_series_is_not_backdated():
    from app.krx_archive.text_panel import asof_series
    dates = [date(2026, 1, 5), date(2026, 1, 6), date(2026, 1, 7)]
    rows = [
        {'day': '2025-12-29', 'available_day': '2026-01-06', 'series': 'GPRD', 'value': '20'},
        {'day': '2025-12-30', 'available_day': '2026-01-07', 'series': 'GPRD', 'value': '2000'},
    ]
    v = asof_series(rows, dates, ('GPRD',))
    assert v[dates[0]]['GPRD'] is None
    assert v[dates[1]]['GPRD'] == 20
    assert v[dates[2]]['GPRD'] > 20
