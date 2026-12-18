"""Only same-provider, same-date cold calendar reads can share a request."""
import asyncio
from datetime import date
from threading import Event

import pytest

from app.market.session import (
    CALENDAR_SOURCE_KIS_CHK_HOLIDAY,
    KisKrxTradingCalendarProvider,
    KrxCalendarUnavailableError,
)


DAY = date(2026, 12, 18)


class HeldCalendar:
    def __init__(self, *, fail_first=False):
        self.fail_first = fail_first
        self.calls = []
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def fetch_krx_holiday_calendar(self, *, base_date, max_pages):
        self.calls.append(base_date)
        first = len(self.calls) == 1
        if first:
            self.started.set()
            await self.release.wait()
            if self.fail_first:
                raise TimeoutError('unavailable')
        return {'output': [{'bass_dt': base_date, 'opnd_yn': 'Y' if first else 'N'}]}


def test_concurrent_reads_keep_dates_and_providers_separate():
    async def scenario():
        client = HeldCalendar()
        provider = KisKrxTradingCalendarProvider(client=client)
        leader = asyncio.create_task(provider.lookup_day_async(DAY, allow_fallback=False))
        await client.started.wait()
        readers = [asyncio.create_task(provider.lookup_day_async(DAY)) for _ in range(12)]
        await asyncio.sleep(0)
        daily = await provider.lookup_day_async(date(2026, 12, 19))
        other = HeldCalendar()
        other.release.set()
        isolated = await KisKrxTradingCalendarProvider(client=other).lookup_day_async(DAY)
        client.release.set()
        results = await asyncio.gather(leader, *readers)
        assert client.calls == ['20261218', '20261219']
        assert not daily.is_open
        assert isolated.is_open and other.calls == ['20261218']
        assert all(r.is_open and r.calendar_source == CALENDAR_SOURCE_KIS_CHK_HOLIDAY for r in results)

    asyncio.run(asyncio.wait_for(scenario(), 3))


def test_failure_preserves_per_caller_fallback_policy_and_retry_after_clear():
    async def scenario():
        client = HeldCalendar(fail_first=True)
        provider = KisKrxTradingCalendarProvider(client=client)
        leader = asyncio.create_task(provider.lookup_day_async(DAY))
        await client.started.wait()
        strict = asyncio.create_task(provider.lookup_day_async(DAY, allow_fallback=False))
        await asyncio.sleep(0)
        client.release.set()
        assert (await leader).calendar_source_status == 'fallback'
        with pytest.raises(KrxCalendarUnavailableError):
            await strict
        assert client.calls == ['20261218']
        provider.clear_cache()
        assert not (await provider.lookup_day_async(DAY, allow_fallback=False)).is_open
        assert client.calls == ['20261218', '20261218']

    asyncio.run(asyncio.wait_for(scenario(), 3))


def test_clear_during_request_prevents_late_result_replacing_newer_authority():
    async def scenario():
        client = HeldCalendar()
        provider = KisKrxTradingCalendarProvider(client=client)
        first = asyncio.create_task(provider.lookup_day_async(DAY))
        await client.started.wait()
        waiter = asyncio.create_task(provider.lookup_day_async(DAY))
        await asyncio.sleep(0)
        provider.clear_cache()
        assert not (await provider.lookup_day_async(DAY)).is_open
        assert not (await asyncio.wait_for(waiter, 1)).is_open
        client.release.set()
        await first
        assert not provider.lookup_day(DAY, allow_fallback=False).is_open
        assert len(client.calls) == 2

    asyncio.run(asyncio.wait_for(scenario(), 3))


def test_cancellation_releases_waiters_without_cancelling_other_callers():
    async def scenario():
        client = HeldCalendar()
        provider = KisKrxTradingCalendarProvider(client=client)
        first = asyncio.create_task(provider.lookup_day_async(DAY))
        await client.started.wait()
        waiter = asyncio.create_task(provider.lookup_day_async(DAY))
        survivor = asyncio.create_task(provider.lookup_day_async(DAY))
        await asyncio.sleep(0)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        assert not (await survivor).is_open
        assert len(client.calls) == 2

    asyncio.run(asyncio.wait_for(scenario(), 3))


def test_background_sync_worker_and_api_loop_share_one_request():
    async def scenario():
        started = asyncio.Event()
        release = Event()
        loop = asyncio.get_running_loop()
        calls = []

        class BackgroundCalendar:
            async def fetch_krx_holiday_calendar(self, *, base_date, max_pages):
                calls.append(base_date)
                loop.call_soon_threadsafe(started.set)
                await asyncio.to_thread(release.wait, 2)
                return {'output': [{'bass_dt': base_date, 'opnd_yn': 'Y'}]}

        provider = KisKrxTradingCalendarProvider(client=BackgroundCalendar())
        worker = asyncio.create_task(asyncio.to_thread(provider.lookup_day, DAY))
        await started.wait()
        reader = asyncio.create_task(provider.lookup_day_async(DAY))
        await asyncio.sleep(0)
        release.set()
        assert (await worker).is_open
        assert (await reader).is_open
        assert calls == ['20261218']

    asyncio.run(asyncio.wait_for(scenario(), 3))
