"""Check the default KIS calendar provider across fresh process caches."""
import asyncio
from datetime import date, datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import pytest
from sqlalchemy import delete
from sqlalchemy.orm import sessionmaker

from app.db import engine
from app.db_models import KrxCalendarDayRecord
from app.market.session import KisKrxTradingCalendarProvider, KrxCalendarUnavailableError
from app.repositories import krx_calendar_repository as calendar

DAY = date(2017, 6, 2)
NEXT = date(2017, 6, 3)
PAGE = {'output': [
    {'bass_dt': '20170602', 'opnd_yn': 'Y'},
    {'bass_dt': '20170603', 'opnd_yn': 'N'},
]}


@pytest.fixture
def fetch(monkeypatch):
    # One external transaction across independent sessions. Closing it rolls
    # back these two fixture dates, even on assertion failure.
    with engine.connect() as connection, patch('app.market.session.KISClient') as client:
        connection.execute(delete(KrxCalendarDayRecord).where(KrxCalendarDayRecord.calendar_date.in_([DAY, NEXT])))
        monkeypatch.setattr('app.db.SessionLocal', sessionmaker(bind=connection, join_transaction_mode='rollback_only'))
        client.return_value.fetch_krx_holiday_calendar = AsyncMock(return_value=PAGE)
        yield client.return_value.fetch_krx_holiday_calendar


def test_cold_provider_reuses_full_kis_page_for_open_and_closed_dates(fetch):
    original = KisKrxTradingCalendarProvider()
    assert original.lookup_day(DAY, allow_fallback=False).is_open
    restarted = KisKrxTradingCalendarProvider()
    with patch.object(calendar, 'load_days', wraps=calendar.load_days) as reads:
        assert not restarted.lookup_day(NEXT, allow_fallback=False).is_open
        assert restarted.lookup_day(DAY, allow_fallback=False).is_open
        reads.assert_called_once()
    fetch.assert_awaited_once()


def test_past_observations_survive_but_expired_forecasts_do_not(fetch):
    # At 15:00 UTC Korea has already crossed into June 2.
    observed = datetime(2017, 6, 1, 15, tzinfo=timezone.utc)
    calendar.store_days({DAY: True, NEXT: True}, observed)
    calendar.store_days({DAY: False}, observed - timedelta(minutes=1))
    provider = KisKrxTradingCalendarProvider()
    assert provider.lookup_day(DAY, allow_fallback=False).is_open
    fetch.assert_not_awaited()
    assert not provider.lookup_day(NEXT, allow_fallback=False).is_open
    fetch.assert_awaited_once_with(base_date='20170603', max_pages=1)


def test_restart_does_not_extend_current_or_future_ttl(fetch):
    observed = datetime(2017, 6, 2, tzinfo=timezone.utc)
    calendar.store_days({DAY: False, NEXT: True}, observed)

    class Clock(datetime):
        elapsed = timedelta(hours=5, minutes=59)

        @classmethod
        def now(cls, tz=None):
            return (observed + cls.elapsed).astimezone(tz)

    with patch('app.market.session.datetime', Clock):
        provider = KisKrxTradingCalendarProvider()
        assert not provider.lookup_day(DAY, allow_fallback=False).is_open
        assert provider.lookup_day(NEXT, allow_fallback=False).is_open
        fetch.assert_not_awaited()
        Clock.elapsed = timedelta(hours=6)
        assert provider.lookup_day(DAY, allow_fallback=False).is_open
        assert not provider.lookup_day(NEXT, allow_fallback=False).is_open
        fetch.assert_awaited_once()


def test_fallback_conflicts_and_malformed_rows_cannot_authorize_later_calls(fetch):
    fetch.return_value = {'output': [
        {'bass_dt': '20170602', 'opnd_yn': 'Y'},
        {'bass_dt': '20170602', 'opnd_yn': 'N'},
        {'bass_dt': '20170603', 'opnd_yn': '?'},
    ]}
    assert KisKrxTradingCalendarProvider().lookup_day(DAY).calendar_source_status == 'missing_date'
    fetch.side_effect = TimeoutError
    for target in (DAY, NEXT):
        with pytest.raises(KrxCalendarUnavailableError):
            KisKrxTradingCalendarProvider().lookup_day(target, allow_fallback=False)
    assert fetch.await_count == 3


def test_injected_clients_cannot_mix_with_persisted_authority(fetch):
    assert KisKrxTradingCalendarProvider().lookup_day(DAY).is_open
    custom = AsyncMock()
    custom.fetch_krx_holiday_calendar.return_value = {'output': [{'bass_dt': '20170602', 'opnd_yn': 'N'}]}
    assert not KisKrxTradingCalendarProvider(client=custom).lookup_day(DAY).is_open
    assert KisKrxTradingCalendarProvider().lookup_day(DAY).is_open
    fetch.assert_awaited_once()


def test_database_faults_leave_single_flight_and_live_confirmation_intact(fetch):
    async def scenario():
        provider = KisKrxTradingCalendarProvider()
        return await asyncio.gather(*(provider.lookup_day_async(DAY, allow_fallback=False) for _ in range(8)))

    with (
        patch.object(calendar, 'load_days', side_effect=TimeoutError) as reads,
        patch.object(calendar, 'store_days', side_effect=TimeoutError) as writes,
    ):
        assert all(day.is_open for day in asyncio.run(scenario()))
    reads.assert_called_once()
    writes.assert_called_once()
    fetch.assert_awaited_once()


def test_reference_probe_reuses_matching_confirmed_day_and_provider_bar(fetch):
    from app.db import session_scope
    from app.db_models import DailyPriceBar, Symbol
    from app.eod.pykrx_backfill import PykrxBackfillService

    code = 'CALENDAR_TEST'
    assert KisKrxTradingCalendarProvider().lookup_day(DAY).is_open
    with session_scope() as session:
        symbol = Symbol(symbol=code, name_ko='Calendar', market='KOSPI')
        session.add(symbol)
        session.flush()
        for day in (DAY, NEXT):
            session.add(DailyPriceBar(
                symbol_id=symbol.id, trade_date=day, source='pykrx', open_price=10,
                high_price=11, low_price=10, close_price=10, volume=10, turnover=100,
            ))
    service = PykrxBackfillService()
    with (
        patch('app.eod.pykrx_backfill._get_market_ohlcv_by_date', side_effect=TimeoutError) as probe,
        patch('app.eod.pykrx_backfill.latest_krx_trading_date', return_value=DAY),
    ):
        assert service.resolve_latest_trade_date(end_date='20170602', probe_symbol=code) == DAY.isoformat()
        probe.assert_not_called()
        service.resolve_latest_trade_date(end_date='20170603', probe_symbol=code)
        service.resolve_latest_trade_date(end_date='20170602', probe_symbol='OTHER')
        assert probe.call_count == 2


def test_calendar_range_reads_both_boundaries_only(fetch):
    days = {DAY + timedelta(days=i): True for i in (-32, -31, 31, 32)}
    calendar.store_days(days, datetime.now(timezone.utc))
    stored = {day for day, _, _ in calendar.load_days(DAY)}
    assert stored.intersection(days) == {DAY - timedelta(days=31), DAY + timedelta(days=31)}
    fetch.assert_not_called()
