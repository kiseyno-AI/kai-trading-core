import asyncio
from datetime import date, datetime, timedelta, timezone
from time import perf_counter
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from zoneinfo import ZoneInfo

from app.api.routes_market import market_status
from app.brokers.kis.client import KISClient
from app.market.clock import async_get_market_state, get_market_state
from app.market.session import (
    CALENDAR_SOURCE_EXCHANGE_CALENDARS,
    CALENDAR_SOURCE_KIS_CHK_HOLIDAY,
    get_krx_exchange_calendar_day,
    InMemoryKrxCalendarCache,
    KRX_EXCHANGE_CALENDAR,
    RECOMMENDATION_BASIS_LATEST_COMPLETED_EOD,
    RECOMMENDATION_BASIS_LIVE_INTRADAY,
    build_market_session_metadata,
    is_krx_trading_day,
    KisKrxTradingCalendarProvider,
    KrxCalendarUnavailableError,
    latest_krx_trading_date,
    next_krx_trading_date,
    previous_krx_trading_date,
    reset_krx_calendar_provider,
    set_krx_calendar_provider,
    market_session_status_for_date,
)

KST = ZoneInfo('Asia/Seoul')


def fixed_datetime_class(value: datetime):
    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            if tz is None:
                return value.replace(tzinfo=None)
            return value.astimezone(tz)

    return FixedDateTime


class FakeCalendarClient:
    def __init__(
        self,
        payload: dict | None = None,
        error: Exception | None = None,
        delay_seconds: float = 0,
    ) -> None:
        self.payload = payload or {'output': []}
        self.error = error
        self.delay_seconds = delay_seconds
        self.calls: list[dict] = []

    async def fetch_krx_holiday_calendar(self, **kwargs):
        self.calls.append(kwargs)
        if self.delay_seconds:
            await asyncio.sleep(self.delay_seconds)
        if self.error is not None:
            raise self.error
        return self.payload


class FakePagedKISClient(KISClient):
    def __init__(self) -> None:
        self.calls: list[dict] = []
        self.pages = [
            (
                {
                    'output': [{'bass_dt': '20260603', 'opnd_yn': 'N'}],
                    'ctx_area_fk': 'FK-PAGE-2',
                    'ctx_area_nk': 'NK-PAGE-2',
                },
                'M',
            ),
            (
                {
                    'output': [{'bass_dt': '20260604', 'opnd_yn': 'Y'}],
                    'ctx_area_fk': '',
                    'ctx_area_nk': '',
                },
                '',
            ),
        ]

    async def _get_response(self, path, *, tr_id, params, tr_cont=''):
        self.calls.append(
            {
                'path': path,
                'tr_id': tr_id,
                'params': dict(params),
                'tr_cont': tr_cont,
            }
        )
        return self.pages.pop(0)


class MarketSessionTests(unittest.TestCase):
    def tearDown(self) -> None:
        reset_krx_calendar_provider()

    def test_exchange_calendar_excludes_confirmed_2026_closures(self):
        for first, last, expected in [
            ('2026-06-02', '2026-06-04', ['2026-06-02', '2026-06-04']),
            ('2026-07-16', '2026-07-20', ['2026-07-16', '2026-07-20']),
        ]:
            with self.subTest(first=first):
                sessions = KRX_EXCHANGE_CALENDAR.sessions_in_range(first, last)
                self.assertEqual([item.date().isoformat() for item in sessions], expected)

    def test_kis_failure_fallback_excludes_confirmed_2026_closures(self):
        for target_date in [date(2026, 6, 3), date(2026, 7, 17)]:
            with self.subTest(target_date=target_date):
                client = FakeCalendarClient(error=RuntimeError('kis down'))
                provider = KisKrxTradingCalendarProvider(client=client)

                result = provider.lookup_day(target_date, allow_fallback=True)

                self.assertFalse(result.is_open)
                self.assertEqual(result.calendar_source, CALENDAR_SOURCE_EXCHANGE_CALENDARS)
                self.assertEqual(result.calendar_source_status, 'fallback')
                with self.assertRaises(KrxCalendarUnavailableError):
                    provider.lookup_day(target_date, allow_fallback=False)
                self.assertEqual(len(client.calls), 1)

    def test_kis_client_fetches_chk_holiday_pages_with_context_keys(self):
        client = FakePagedKISClient()

        result = self.loop_run(client.fetch_krx_holiday_calendar(base_date='20260603'))

        self.assertEqual(
            [row['bass_dt'] for row in result['output']],
            ['20260603', '20260604'],
        )
        self.assertEqual(client.calls[0]['path'], '/uapi/domestic-stock/v1/quotations/chk-holiday')
        self.assertEqual(client.calls[0]['tr_id'], 'CTCA0903R')
        self.assertEqual(client.calls[0]['params']['BASS_DT'], '20260603')
        self.assertEqual(client.calls[0]['params']['CTX_AREA_FK'], '')
        self.assertEqual(client.calls[0]['params']['CTX_AREA_NK'], '')
        self.assertEqual(client.calls[1]['tr_cont'], 'N')
        self.assertEqual(client.calls[1]['params']['CTX_AREA_FK'], 'FK-PAGE-2')
        self.assertEqual(client.calls[1]['params']['CTX_AREA_NK'], 'NK-PAGE-2')

    def test_kis_provider_limits_point_lookup_to_one_page_by_default(self):
        client = FakeCalendarClient(
            {'output': [{'bass_dt': '20260604', 'opnd_yn': 'Y'}]}
        )
        provider = KisKrxTradingCalendarProvider(client=client)

        result = provider.lookup_day(date(2026, 6, 4), allow_fallback=False)

        self.assertTrue(result.is_open)
        self.assertEqual(client.calls[0]['max_pages'], 1)

    def test_kis_provider_preserves_explicit_point_lookup_page_limit(self):
        client = FakeCalendarClient(
            {'output': [{'bass_dt': '20260604', 'opnd_yn': 'Y'}]}
        )
        provider = KisKrxTradingCalendarProvider(client=client, max_pages=3)

        result = provider.lookup_day(date(2026, 6, 4), allow_fallback=False)

        self.assertTrue(result.is_open)
        self.assertEqual(client.calls[0]['max_pages'], 3)

    def test_kis_provider_uses_opnd_yn_and_caches_rows(self):
        client = FakeCalendarClient(
            {
                'output': [
                    {'bass_dt': '20260602', 'opnd_yn': 'Y'},
                    {'bass_dt': '20260603', 'opnd_yn': 'N'},
                    {'bass_dt': '20260604', 'opnd_yn': 'Y'},
                ]
            }
        )
        provider = KisKrxTradingCalendarProvider(client=client)
        set_krx_calendar_provider(provider)

        self.assertFalse(is_krx_trading_day(date(2026, 6, 3)))
        self.assertTrue(is_krx_trading_day(date(2026, 6, 4)))
        self.assertEqual(latest_krx_trading_date(date(2026, 6, 3)), date(2026, 6, 2))
        self.assertEqual(previous_krx_trading_date(date(2026, 6, 3)), date(2026, 6, 2))
        self.assertEqual(next_krx_trading_date(date(2026, 6, 3)), date(2026, 6, 4))
        self.assertEqual(len(client.calls), 1)

    def test_kis_provider_falls_back_with_metadata_on_upstream_failure(self):
        client = FakeCalendarClient(error=RuntimeError('kis down'))
        provider = KisKrxTradingCalendarProvider(client=client)

        result = provider.lookup_day(date(2026, 4, 29), allow_fallback=True)

        self.assertTrue(result.is_open)
        self.assertEqual(result.calendar_source, CALENDAR_SOURCE_EXCHANGE_CALENDARS)
        self.assertEqual(result.calendar_source_status, 'fallback')
        self.assertIn('kis down', result.calendar_source_error or '')
        with self.assertRaises(KrxCalendarUnavailableError):
            provider.lookup_day(date(2026, 4, 29), allow_fallback=False)
        self.assertEqual(len(client.calls), 1)

    def test_kis_provider_refetches_non_authoritative_primary_cache(self):
        target_date = date(2026, 4, 29)
        cache = InMemoryKrxCalendarCache()
        cache.store_days(
            [
                get_krx_exchange_calendar_day(
                    target_date,
                    status='fallback',
                    error='seeded fallback',
                )
            ]
        )
        client = FakeCalendarClient(
            {'output': [{'bass_dt': '20260429', 'opnd_yn': 'Y'}]}
        )
        provider = KisKrxTradingCalendarProvider(client=client, cache=cache)

        permissive = provider.lookup_day(target_date, allow_fallback=True)

        self.assertEqual(
            permissive.calendar_source,
            CALENDAR_SOURCE_KIS_CHK_HOLIDAY,
        )
        self.assertEqual(permissive.calendar_source_status, 'ok')
        strict = provider.lookup_day(target_date, allow_fallback=False)
        self.assertEqual(strict.calendar_source, CALENDAR_SOURCE_KIS_CHK_HOLIDAY)
        self.assertEqual(strict.calendar_source_status, 'ok')
        self.assertEqual(len(client.calls), 1)

    def test_kis_provider_revalidates_primary_cache_after_fetch(self):
        target_date = date(2026, 4, 29)
        cache = InMemoryKrxCalendarCache()

        class CacheSeedingCalendarClient:
            def __init__(self) -> None:
                self.calls: list[dict] = []

            async def fetch_krx_holiday_calendar(self, **kwargs):
                self.calls.append(kwargs)
                cache.store_days(
                    [
                        get_krx_exchange_calendar_day(
                            target_date,
                            status='fallback',
                            error='concurrent seeded fallback',
                        )
                    ]
                )
                return {'output': []}

        client = CacheSeedingCalendarClient()
        provider = KisKrxTradingCalendarProvider(client=client, cache=cache)

        with self.assertRaises(KrxCalendarUnavailableError):
            provider.lookup_day(target_date, allow_fallback=False)
        permissive = provider.lookup_day(target_date, allow_fallback=True)

        self.assertEqual(
            permissive.calendar_source,
            CALENDAR_SOURCE_EXCHANGE_CALENDARS,
        )
        self.assertEqual(permissive.calendar_source_status, 'missing_date')
        self.assertEqual(len(client.calls), 1)

    def test_async_market_state_reuses_failure_fallback_within_retry_ttl(self):
        async def scenario():
            client = FakeCalendarClient(error=RuntimeError('kis down'))
            set_krx_calendar_provider(
                KisKrxTradingCalendarProvider(client=client)
            )
            current_time = datetime(2026, 4, 29, 12, 0, tzinfo=KST)

            first = await async_get_market_state(current_time)
            second = await async_get_market_state(current_time)

            self.assertEqual(first.calendar_source, CALENDAR_SOURCE_EXCHANGE_CALENDARS)
            self.assertEqual(first.calendar_source_status, 'fallback')
            self.assertIn('kis down', first.calendar_source_error or '')
            self.assertEqual(second.calendar_source, CALENDAR_SOURCE_EXCHANGE_CALENDARS)
            self.assertEqual(second.calendar_source_status, 'fallback')
            self.assertIn('kis down', second.calendar_source_error or '')
            self.assertEqual(len(client.calls), 1)

        self.loop_run(scenario())

    def test_kis_provider_reuses_missing_date_fallback_within_retry_ttl(self):
        async def scenario():
            client = FakeCalendarClient({'output': []})
            provider = KisKrxTradingCalendarProvider(client=client)

            first = await provider.lookup_day_async(
                date(2026, 4, 29),
                allow_fallback=True,
            )
            second = await provider.lookup_day_async(
                date(2026, 4, 29),
                allow_fallback=True,
            )

            self.assertEqual(first.calendar_source_status, 'missing_date')
            self.assertEqual(second.calendar_source_status, 'missing_date')
            self.assertEqual(len(client.calls), 1)

        self.loop_run(scenario())

    def test_fallback_cache_expires_and_recovers_authoritative_kis(self):
        async def scenario():
            cache_time = datetime(2026, 4, 29, tzinfo=timezone.utc)
            client = FakeCalendarClient(error=RuntimeError('kis down'))
            provider = KisKrxTradingCalendarProvider(
                client=client,
                fallback_cache=InMemoryKrxCalendarCache(
                    ttl=timedelta(seconds=60)
                ),
            )

            with patch(
                'app.market.session.datetime',
                fixed_datetime_class(cache_time),
            ):
                first = await provider.lookup_day_async(
                    date(2026, 4, 29),
                    allow_fallback=True,
                )

            client.error = None
            client.payload = {
                'output': [{'bass_dt': '20260429', 'opnd_yn': 'Y'}]
            }
            with patch(
                'app.market.session.datetime',
                fixed_datetime_class(cache_time + timedelta(seconds=59)),
            ):
                cached = await provider.lookup_day_async(
                    date(2026, 4, 29),
                    allow_fallback=True,
                )
            with patch(
                'app.market.session.datetime',
                fixed_datetime_class(cache_time + timedelta(seconds=61)),
            ):
                recovered = await provider.lookup_day_async(
                    date(2026, 4, 29),
                    allow_fallback=True,
                )

            self.assertEqual(first.calendar_source_status, 'fallback')
            self.assertEqual(cached.calendar_source_status, 'fallback')
            self.assertEqual(recovered.calendar_source, CALENDAR_SOURCE_KIS_CHK_HOLIDAY)
            self.assertEqual(recovered.calendar_source_status, 'ok')
            self.assertIsNone(recovered.calendar_source_error)
            self.assertEqual(len(client.calls), 2)

        self.loop_run(scenario())

    def test_kis_provider_clear_cache_clears_authoritative_and_fallback_rows(self):
        async def scenario():
            client = FakeCalendarClient(
                {'output': [{'bass_dt': '20260429', 'opnd_yn': 'Y'}]}
            )
            provider = KisKrxTradingCalendarProvider(client=client)

            authoritative = await provider.lookup_day_async(
                date(2026, 4, 29),
                allow_fallback=True,
            )
            client.error = RuntimeError('kis down')
            fallback = await provider.lookup_day_async(
                date(2026, 4, 30),
                allow_fallback=True,
            )
            provider.clear_cache()
            formerly_authoritative = await provider.lookup_day_async(
                date(2026, 4, 29),
                allow_fallback=True,
            )
            formerly_fallback = await provider.lookup_day_async(
                date(2026, 4, 30),
                allow_fallback=True,
            )

            self.assertEqual(authoritative.calendar_source_status, 'ok')
            self.assertEqual(fallback.calendar_source_status, 'fallback')
            self.assertEqual(formerly_authoritative.calendar_source_status, 'fallback')
            self.assertEqual(formerly_fallback.calendar_source_status, 'fallback')
            self.assertEqual(len(client.calls), 4)

        self.loop_run(scenario())

    def test_sync_provider_still_resolves_async_client_outside_running_loop(self):
        client = FakeCalendarClient({'output': [{'bass_dt': '20260604', 'opnd_yn': 'Y'}]})
        provider = KisKrxTradingCalendarProvider(client=client)

        result = provider.lookup_day(date(2026, 6, 4), allow_fallback=False)

        self.assertTrue(result.is_open)
        self.assertEqual(result.calendar_source, CALENDAR_SOURCE_KIS_CHK_HOLIDAY)
        self.assertEqual(len(client.calls), 1)

    def test_sync_fallback_inside_running_loop_does_not_poison_async_lookup(self):
        async def scenario():
            target_date = date(2026, 4, 30)
            client = FakeCalendarClient(
                {'output': [{'bass_dt': '20260430', 'opnd_yn': 'Y'}]}
            )
            provider = KisKrxTradingCalendarProvider(client=client)

            fallback = provider.lookup_day(target_date, allow_fallback=True)
            recovered = await provider.lookup_day_async(
                target_date,
                allow_fallback=True,
            )

            self.assertEqual(
                fallback.calendar_source,
                CALENDAR_SOURCE_EXCHANGE_CALENDARS,
            )
            self.assertEqual(fallback.calendar_source_status, 'fallback')
            self.assertIn(
                'must be awaited from async callers',
                fallback.calendar_source_error or '',
            )
            self.assertEqual(
                recovered.calendar_source,
                CALENDAR_SOURCE_KIS_CHK_HOLIDAY,
            )
            self.assertEqual(recovered.calendar_source_status, 'ok')
            self.assertIsNone(recovered.calendar_source_error)
            self.assertEqual(len(client.calls), 1)

        self.loop_run(scenario())

    def test_get_market_state_uses_kis_holiday_truth(self):
        provider = KisKrxTradingCalendarProvider(
            client=FakeCalendarClient(
                {
                    'output': [
                        {'bass_dt': '20260505', 'opnd_yn': 'N'},
                        {'bass_dt': '20260504', 'opnd_yn': 'Y'},
                    ]
                }
            )
        )
        set_krx_calendar_provider(provider)

        result = get_market_state(datetime(2026, 5, 5, 12, 0, tzinfo=KST))

        self.assertEqual(result.state, 'HOLIDAY')
        self.assertFalse(result.is_trading_day)
        self.assertEqual(result.latest_valid_trading_date, '2026-05-04')
        self.assertEqual(result.calendar_source, CALENDAR_SOURCE_KIS_CHK_HOLIDAY)
        self.assertEqual(result.calendar_source_status, 'ok')

    def test_market_state_names_the_next_session_open_including_special_late_opens(self):
        set_krx_calendar_provider(
            KisKrxTradingCalendarProvider(client=FakeCalendarClient(error=RuntimeError('kis down')))
        )
        weekend = get_market_state(datetime(2026, 12, 5, 12, 0, tzinfo=KST))
        new_year = get_market_state(datetime(2026, 12, 31, 16, 0, tzinfo=KST))
        preopen = get_market_state(datetime(2026, 12, 7, 8, 0, tzinfo=KST))
        opened = get_market_state(datetime(2026, 12, 7, 10, 0, tzinfo=KST))

        self.assertEqual(weekend.next_session_open_at, '2026-12-07T09:00:00+09:00')
        self.assertEqual(new_year.next_session_open_at, '2027-01-04T10:00:00+09:00')
        self.assertEqual(preopen.next_session_open_at, '2026-12-07T09:00:00+09:00')
        self.assertEqual(opened.next_session_open_at, '2026-12-08T09:00:00+09:00')

    def test_new_year_current_and_fallback_clocks_follow_late_open(self):
        set_krx_calendar_provider(KisKrxTradingCalendarProvider(
            client=FakeCalendarClient({'output': [{'bass_dt': '20270104', 'opnd_yn': 'Y'}]})
        ))
        for hour, minute, state in [(9, 5, 'PREOPEN'), (9, 59, 'PREOPEN'), (10, 0, 'OPEN'),
                                    (15, 30, 'OPEN'), (15, 31, 'CLOSED')]:
            at = datetime(2027, 1, 4, hour, minute, tzinfo=KST)
            actual = get_market_state(at)
            self.assertEqual((actual.state, actual.is_open), (state, state == 'OPEN'))
            self.assertEqual(actual.session_open_at, '2027-01-04T10:00:00+09:00')
            self.assertEqual(actual.session_close_at, '2027-01-04T15:30:00+09:00')
            with patch('app.api.routes_market.datetime', fixed_datetime_class(at)), patch(
                'app.api.routes_market.async_get_market_state', side_effect=TimeoutError
            ):
                fallback = asyncio.run(market_status())
            for key in ('state', 'is_open', 'session_open_at', 'session_close_at', 'next_session_open_at'):
                self.assertEqual(fallback[key], getattr(actual, key))

    def test_kis_closure_unknown_to_the_exchange_calendar_skips_today_open(self):
        provider = KisKrxTradingCalendarProvider(
            client=FakeCalendarClient(
                {'output': [{'bass_dt': '20261208', 'opnd_yn': 'N'}, {'bass_dt': '20261207', 'opnd_yn': 'Y'}]}
            )
        )
        set_krx_calendar_provider(provider)

        result = get_market_state(datetime(2026, 12, 8, 8, 0, tzinfo=KST))

        self.assertEqual(result.state, 'HOLIDAY')
        self.assertEqual(result.next_session_open_at, '2026-12-09T09:00:00+09:00')

    def test_market_state_recomputes_preopen_to_open_with_hot_authoritative_day(self):
        async def scenario():
            client = FakeCalendarClient(
                {'output': [{'bass_dt': '20260429', 'opnd_yn': 'Y'}]}
            )
            set_krx_calendar_provider(
                KisKrxTradingCalendarProvider(client=client)
            )

            preopen = await async_get_market_state(
                datetime(2026, 4, 29, 8, 59, 59, tzinfo=KST)
            )
            opened = await async_get_market_state(
                datetime(2026, 4, 29, 9, 0, 1, tzinfo=KST)
            )

            self.assertEqual(preopen.state, 'PREOPEN')
            self.assertFalse(preopen.is_open)
            self.assertEqual(opened.state, 'OPEN')
            self.assertTrue(opened.is_open)
            self.assertEqual(len(client.calls), 1)

        self.loop_run(scenario())

    def test_closed_fallback_does_not_suppress_next_date_open(self):
        async def scenario():
            client = FakeCalendarClient(error=RuntimeError('kis down'))
            set_krx_calendar_provider(
                KisKrxTradingCalendarProvider(client=client)
            )

            closed = await async_get_market_state(
                datetime(2026, 4, 29, 15, 31, tzinfo=KST)
            )
            client.error = None
            client.payload = {
                'output': [{'bass_dt': '20260430', 'opnd_yn': 'Y'}]
            }
            opened = await async_get_market_state(
                datetime(2026, 4, 30, 9, 0, 1, tzinfo=KST)
            )

            self.assertEqual(closed.state, 'CLOSED')
            self.assertEqual(closed.calendar_source_status, 'fallback')
            self.assertEqual(opened.state, 'OPEN')
            self.assertEqual(opened.calendar_source, CALENDAR_SOURCE_KIS_CHK_HOLIDAY)
            self.assertEqual(opened.calendar_source_status, 'ok')
            self.assertEqual(len(client.calls), 2)

        self.loop_run(scenario())

    def test_async_get_market_state_does_not_block_loop_on_slow_calendar_lookup(self):
        async def scenario():
            client = FakeCalendarClient(
                {
                    'output': [
                        {'bass_dt': '20260603', 'opnd_yn': 'N'},
                        {'bass_dt': '20260602', 'opnd_yn': 'Y'},
                    ]
                },
                delay_seconds=0.15,
            )
            set_krx_calendar_provider(KisKrxTradingCalendarProvider(client=client))

            started = perf_counter()
            task = asyncio.create_task(
                async_get_market_state(datetime(2026, 6, 3, 12, 0, tzinfo=KST))
            )
            await asyncio.sleep(0.02)

            self.assertLess(perf_counter() - started, 0.10)
            self.assertFalse(task.done())
            result = await task
            self.assertEqual(result.state, 'HOLIDAY')
            self.assertEqual(result.latest_valid_trading_date, '2026-06-02')
            self.assertEqual(len(client.calls), 1)

        self.loop_run(scenario())

    def test_market_status_route_does_not_block_loop_on_slow_calendar_lookup(self):
        async def scenario():
            client = FakeCalendarClient(
                {
                    'output': [
                        {'bass_dt': '20260605', 'opnd_yn': 'Y'},
                    ]
                },
                delay_seconds=0.15,
            )
            set_krx_calendar_provider(KisKrxTradingCalendarProvider(client=client))

            async def fixed_market_state():
                return await async_get_market_state(datetime(2026, 6, 5, 12, 0, tzinfo=KST))

            with patch('app.api.routes_market.persist_market_status_snapshot'), patch(
                'app.api.routes_market.async_get_market_state',
                side_effect=fixed_market_state,
            ):
                started = perf_counter()
                task = asyncio.create_task(market_status())
                await asyncio.sleep(0.02)

                self.assertLess(perf_counter() - started, 0.10)
                self.assertFalse(task.done())
                payload = await task

            self.assertEqual(payload['market'], 'KRX')
            self.assertEqual(payload['calendar_source'], CALENDAR_SOURCE_KIS_CHK_HOLIDAY)
            self.assertEqual(len(client.calls), 1)

        self.loop_run(scenario())

    def test_market_status_route_falls_back_when_state_lookup_times_out(self):
        async def scenario():
            async def slow_market_state():
                await asyncio.sleep(0.05)

            fixed_datetime = fixed_datetime_class(datetime(2026, 4, 29, 12, 0, tzinfo=KST))
            with patch('app.api.routes_market.datetime', fixed_datetime), patch(
                'app.api.routes_market.MARKET_STATUS_TIMEOUT_SECONDS',
                0.01,
            ), patch('app.api.routes_market.persist_market_status_snapshot') as persist, patch(
                'app.api.routes_market.async_get_market_state',
                side_effect=slow_market_state,
            ):
                payload = await market_status()

            self.assertEqual(payload['market'], 'KRX')
            self.assertEqual(payload['state'], 'OPEN')
            self.assertTrue(payload['is_trading_day'])
            self.assertTrue(payload['is_open'])
            self.assertEqual(payload['latest_valid_trading_date'], '2026-04-29')
            self.assertEqual(payload['calendar_source'], CALENDAR_SOURCE_EXCHANGE_CALENDARS)
            self.assertEqual(payload['calendar_source_status'], 'fallback')
            self.assertIn('TimeoutError', payload['calendar_source_error'])
            self.assertEqual(payload['reason'], 'market_status_fallback')
            persist.assert_not_called()

        self.loop_run(scenario())

    def test_market_status_route_fallback_uses_exchange_calendar_for_weekday_holiday(self):
        async def scenario():
            client = FakeCalendarClient(
                {
                    'output': [
                        {'bass_dt': '20260505', 'opnd_yn': 'Y'},
                    ]
                }
            )
            set_krx_calendar_provider(KisKrxTradingCalendarProvider(client=client))

            async def failed_market_state():
                raise RuntimeError('state unavailable')

            fixed_datetime = fixed_datetime_class(datetime(2026, 5, 5, 12, 0, tzinfo=KST))
            with patch('app.api.routes_market.datetime', fixed_datetime), patch(
                'app.api.routes_market.persist_market_status_snapshot'
            ) as persist, patch(
                'app.api.routes_market.async_get_market_state',
                side_effect=failed_market_state,
            ):
                payload = await market_status()

            self.assertEqual(payload['market'], 'KRX')
            self.assertEqual(payload['state'], 'HOLIDAY')
            self.assertFalse(payload['is_trading_day'])
            self.assertFalse(payload['is_open'])
            self.assertIsNone(payload['session_open_at'])
            self.assertIsNone(payload['session_close_at'])
            self.assertEqual(payload['current_calendar_date'], '2026-05-05')
            self.assertEqual(payload['latest_valid_trading_date'], '2026-05-04')
            self.assertEqual(payload['market_session'], 'holiday')
            self.assertEqual(payload['next_session_open_at'], '2026-05-06T09:00:00+09:00')
            self.assertEqual(payload['calendar_source'], CALENDAR_SOURCE_EXCHANGE_CALENDARS)
            self.assertEqual(payload['calendar_source_status'], 'fallback')
            self.assertIn('state unavailable', payload['calendar_source_error'])
            self.assertEqual(client.calls, [])
            persist.assert_not_called()

        self.loop_run(scenario())

    @staticmethod
    def loop_run(awaitable):
        return asyncio.run(awaitable)

    def test_build_market_session_metadata_marks_weekend_as_latest_completed_eod(self):
        current_state = SimpleNamespace(
            state='WEEKEND',
            is_trading_day=False,
            is_open=False,
            reason='weekend',
            server_time='2026-04-11T12:00:00+09:00',
            current_calendar_date='2026-04-11',
            latest_valid_trading_date='2026-04-10',
            market_session='weekend',
        )

        result = build_market_session_metadata(
            requested_date='2026-04-11',
            current_state=current_state,
        )

        self.assertEqual(result['status'], 'weekend')
        self.assertEqual(result['requested_date'], '2026-04-11')
        self.assertEqual(result['latest_valid_trading_date'], '2026-04-10')
        self.assertFalse(result['is_trading_day'])
        self.assertFalse(result['intraday_data_expected'])
        self.assertFalse(result['quote_data_expected'])
        self.assertEqual(result['recommendation_basis'], RECOMMENDATION_BASIS_LATEST_COMPLETED_EOD)

    def test_get_market_state_marks_real_holiday_as_holiday(self):
        result = get_market_state(datetime(2026, 5, 5, 12, 0, tzinfo=KST))

        self.assertEqual(result.state, 'HOLIDAY')
        self.assertEqual(result.reason, 'holiday')
        self.assertEqual(result.current_calendar_date, '2026-05-05')
        self.assertEqual(result.latest_valid_trading_date, '2026-05-04')
        self.assertEqual(result.market_session, 'holiday')

    def test_market_session_helpers_recognize_real_holiday_and_open_session(self):
        self.assertFalse(is_krx_trading_day(date(2026, 5, 5)))
        self.assertEqual(market_session_status_for_date('2026-05-05'), 'holiday')

        open_state = SimpleNamespace(
            state='OPEN',
            is_trading_day=True,
            is_open=True,
            reason=None,
            server_time='2026-04-29T10:05:00+09:00',
            current_calendar_date='2026-04-29',
            latest_valid_trading_date='2026-04-29',
            market_session='open',
        )
        result = build_market_session_metadata(
            requested_date='2026-04-29',
            current_state=open_state,
        )

        self.assertTrue(result['is_trading_day'])
        self.assertEqual(result['status'], 'open')
        self.assertTrue(result['intraday_data_expected'])
        self.assertTrue(result['quote_data_expected'])
        self.assertEqual(result['recommendation_basis'], RECOMMENDATION_BASIS_LIVE_INTRADAY)

    def test_historical_trading_day_uses_completed_eod_not_live_intraday(self):
        current_state = SimpleNamespace(
            state='OPEN',
            is_trading_day=True,
            is_open=True,
            reason=None,
            server_time='2026-04-30T10:05:00+09:00',
            current_calendar_date='2026-04-30',
            latest_valid_trading_date='2026-04-30',
            market_session='open',
        )

        result = build_market_session_metadata(
            requested_date='2026-04-29',
            current_state=current_state,
        )

        self.assertEqual(result['status'], 'closed')
        self.assertFalse(result['requested_date_is_current_calendar_date'])
        self.assertTrue(result['requested_date_is_trading_day'])
        self.assertFalse(result['intraday_data_expected'])
        self.assertFalse(result['quote_data_expected'])
        self.assertEqual(result['recommendation_basis'], RECOMMENDATION_BASIS_LATEST_COMPLETED_EOD)


if __name__ == '__main__':
    unittest.main()


def test_intraday_evidence_excludes_closures_and_respects_close_boundary():
    from app.market.session import during_krx_hours

    assert not during_krx_hours(datetime(2027, 1, 4, 11))
    assert not during_krx_hours(datetime(2027, 1, 1, 11, tzinfo=KST))
    assert not during_krx_hours(datetime(2026, 12, 31, 11, tzinfo=KST))
    assert not during_krx_hours(datetime(2027, 1, 4, 9, 59, tzinfo=KST))
    end = datetime(2027, 1, 4, 15, 30, tzinfo=KST)
    assert during_krx_hours(end)
    assert not during_krx_hours(end, include_close=False)
