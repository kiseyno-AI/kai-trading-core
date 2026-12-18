import asyncio
import hashlib
import unittest
from copy import deepcopy
from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import routes_market
from app.market.live_sector_projection import LiveSectorProjectionService


SESSION_DATE = date(2026, 11, 5)
SOURCE_DATE = date(2026, 11, 4)
CHECKED_AT = datetime(2026, 11, 5, 1, 0, tzinfo=UTC)


def _membership_sha256(symbols: list[str]) -> str:
    return hashlib.sha256('\n'.join(sorted(symbols)).encode('utf-8')).hexdigest()


def _sector_rows(
    *,
    complete: bool = True,
    market_caps: tuple[int, ...] = (50, 30, 20),
) -> list[dict]:
    symbols = [f'{index:06d}' for index in range(1, len(market_caps) + 1)]
    membership_sha = _membership_sha256(symbols)
    rows = []
    for symbol, market_cap in zip(symbols, market_caps, strict=True):
        rows.append(
            {
                'market_date': SOURCE_DATE.isoformat(),
                'market': 'KOSPI',
                'category': 'sector_classification',
                'scope_type': 'symbol',
                'scope_key': symbol,
                'source': 'pykrx',
                'symbol': symbol,
                'captured_at': '2026-11-04T16:10:00+09:00',
                'payload': {
                    'sector_name': '검증업종',
                    'market_cap': market_cap,
                    # Deliberately extreme: live projection must never reuse it.
                    'change_pct': 99.0,
                    'universe_market_complete': complete,
                    'universe_reference_source': 'pykrx_market_ticker_list',
                    'universe_reference_count': len(symbols),
                    'universe_reference_sha256': membership_sha,
                },
            }
        )
    return rows


class FakeRowsLoader:
    def __init__(self, rows: list[dict]) -> None:
        self.rows = rows

    def __call__(self, **kwargs) -> list[dict]:
        rows = [
            row
            for row in self.rows
            if row['market_date'] == kwargs['market_date'].isoformat()
        ]
        if kwargs.get('markets'):
            rows = [row for row in rows if row['market'] in kwargs['markets']]
        if kwargs.get('symbols'):
            rows = [row for row in rows if row['symbol'] in kwargs['symbols']]
        return deepcopy(rows)


class FakeRealtimePriceService:
    def __init__(self, quotes: dict[str, dict]) -> None:
        self.client = SimpleNamespace(use_mock=False)
        self.quotes = quotes
        self.calls: list[str] = []

    def price_fields_for_symbol(self, symbol: str) -> dict:
        self.calls.append(symbol)
        return deepcopy(self.quotes.get(symbol) or {})


class FakeQuoteClient:
    use_mock = False

    def __init__(self, quotes: dict[str, dict] | None = None) -> None:
        self.quotes = quotes or {}
        self.calls: list[str] = []

    async def fetch_domestic_intraday_prices(self, symbol: str) -> dict:
        self.calls.append(symbol)
        return deepcopy(self.quotes.get(symbol) or {})


def _market_state(state: str = 'OPEN', *, is_open: bool = True) -> SimpleNamespace:
    return SimpleNamespace(
        state=state,
        is_open=is_open,
        current_calendar_date=SESSION_DATE.isoformat(),
        server_time='2026-11-05T10:00:00+09:00',
    )


def _snapshot() -> dict:
    observed_at = '2026-11-05T09:59:55+09:00'
    return {
        # Top-level staleness can come from the independent FX leg. The fresh,
        # same-session KIS index leg remains valid benchmark evidence.
        'status': 'stale',
        'markets': {
            'kospi': {
                'label': 'KOSPI',
                'provider_business_date': SESSION_DATE.isoformat(),
                'provider_observed_at': observed_at,
                'change_percent': 0.5,
                'index_leg': {
                    'status': 'ready',
                    'observation_source': 'kis_index_intraday_bar',
                    'provider_observed_at': observed_at,
                },
            }
        },
    }


def _realtime_quotes() -> dict[str, dict]:
    return {
        '000001': {
            'price_status': 'available',
            'price_source': 'kis_realtime_ws',
            'price_as_of': '2026-11-05T09:59:40+09:00',
            'current_price': 1000,
            'change_pct': 2.0,
        },
        '000002': {
            'price_status': 'available',
            'price_source': 'kis_realtime_ws',
            'price_as_of': '2026-11-05T09:59:45+09:00',
            'current_price': 2000,
            'change_pct': 0.0,
        },
        '000003': {
            'price_status': 'available',
            'price_source': 'kis_realtime_ws',
            'price_as_of': '2026-11-05T09:59:50+09:00',
            'current_price': 3000,
            'change_pct': -1.0,
        },
    }


def _uniform_realtime_quotes(count: int) -> dict[str, dict]:
    quote = _realtime_quotes()['000001']
    return {f'{index:06d}': deepcopy(quote) for index in range(1, count + 1)}


def _minute_quote(
    *,
    current_price: str = '1020',
    prior_close: str = '1000',
    business_date: str = '20261105',
    quote_time: str = '095900',
) -> dict:
    return {
        'output1': {
            'stck_prdy_clpr': prior_close,
            'stck_prpr': '9999',
            'prdy_ctrt': '88.0',
        },
        'output2': [{
            'stck_bsop_date': business_date,
            'stck_cntg_hour': quote_time,
            'stck_prpr': current_price,
        }],
    }


class LiveSectorProjectionServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_long_cold_build_retries_failures_and_expired_minutes_only(self) -> None:
        checked_at = CHECKED_AT

        class SlowClient(FakeQuoteClient):
            async def fetch_domestic_intraday_prices(self, symbol: str) -> dict:
                nonlocal checked_at
                self.calls.append(symbol)
                if len(self.calls) == 9:
                    checked_at += timedelta(seconds=77)
                if len(self.calls) in (29, 30):
                    raise TimeoutError
                return _minute_quote()

        rest = SlowClient()
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows(market_caps=(1,) * 50)),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=FakeRealtimePriceService({}),
            quote_client=rest,
            now=lambda: checked_at,
        )
        with patch('app.market.live_sector_projection.LIVE_SECTOR_REST_START_INTERVAL_SECONDS', 0):
            first = await service.get_projection(symbol='1', source_market_date=SOURCE_DATE)
            self.assertEqual(first['status'], 'unavailable')
            self.assertEqual(first['cohort']['live_market_cap_coverage_ratio'], 0.56)
            checked_at += timedelta(seconds=5)
            retry = await service.get_projection(symbol='2', source_market_date=SOURCE_DATE)
            self.assertEqual(retry['status'], 'ready')
            self.assertEqual(retry['cohort']['live_market_cap_coverage_ratio'], 0.6)
            self.assertEqual(rest.calls[30:], rest.calls[:8] + ['000029', '000030'])

    async def test_distinct_sectors_share_the_slow_lane_and_do_not_build_a_backlog(self) -> None:
        rows = _sector_rows()
        for row in rows:
            row['payload']['sector_name'] = row['symbol']
        starts = []
        release = asyncio.Event()

        class SlowClient(FakeQuoteClient):
            async def fetch_domestic_intraday_prices(self, symbol: str) -> dict:
                starts.append(asyncio.get_running_loop().time())
                await release.wait()
                return _minute_quote()

        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(rows),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=FakeRealtimePriceService({}),
            quote_client=SlowClient(),
            max_cohort_symbols=1,
            now=lambda: CHECKED_AT,
        )
        requests = [
            asyncio.create_task(service.get_projection(symbol=row['symbol'], source_market_date=SOURCE_DATE))
            for row in rows
        ]
        await asyncio.wait(requests, timeout=2, return_when=asyncio.FIRST_COMPLETED)
        release.set()
        results = await asyncio.gather(*requests)
        self.assertEqual(len(starts), 2)
        self.assertGreaterEqual(starts[1] - starts[0], 0.49)
        self.assertEqual(sorted(row['status'] for row in results), ['ready', 'ready', 'unavailable'])

    async def test_slow_snapshot_does_not_extend_minute_quote_reuse(self) -> None:
        checked_at = CHECKED_AT

        async def snapshot() -> dict:
            nonlocal checked_at
            if checked_at != CHECKED_AT:
                checked_at += timedelta(seconds=45)
                result = _snapshot()
                market = result['markets']['kospi']
                for row in (market, market['index_leg']):
                    row['provider_observed_at'] = '2026-11-05T10:01:15+09:00'
                return result
            return _snapshot()

        rest = FakeQuoteClient({'000001': _minute_quote()})
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows(market_caps=(100,))),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=snapshot,
            realtime_price_service=FakeRealtimePriceService({}),
            quote_client=rest,
            now=lambda: checked_at,
        )
        first = await service.get_projection(symbol='1', source_market_date=SOURCE_DATE)
        self.assertEqual(first['status'], 'ready')
        checked_at += timedelta(seconds=31)
        rest.quotes.clear()
        refreshed = await service.get_projection(symbol='1', source_market_date=SOURCE_DATE)
        self.assertEqual(refreshed['status'], 'unavailable')
        self.assertEqual(refreshed['reason'], 'current_session_sector_quote_coverage_below_threshold')
        self.assertEqual(len(rest.calls), 2)

    async def test_slow_peer_cannot_extend_expiring_evidence(self) -> None:
        checked_at = CHECKED_AT
        realtime = _realtime_quotes()
        realtime['000001']['price_as_of'] = '2026-11-05T09:54:02+09:00'
        del realtime['000002']

        class SlowPeer(FakeQuoteClient):
            async def fetch_domestic_intraday_prices(self, symbol: str) -> dict:
                nonlocal checked_at
                checked_at += timedelta(seconds=6)
                return _minute_quote()

        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows()),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=FakeRealtimePriceService(realtime),
            quote_client=SlowPeer(),
            now=lambda: checked_at,
        )
        result = await service.get_projection(symbol='1', source_market_date=SOURCE_DATE)
        self.assertEqual(result['status'], 'unavailable')
        self.assertEqual(result['cohort']['live_market_cap_coverage_ratio'], 0.5)

    async def test_concurrent_sectors_share_one_rest_concurrency_limit(self) -> None:
        rows = _sector_rows(market_caps=(50, 50))
        rows[-1]['payload']['sector_name'] = 'another sector'
        first_started = asyncio.Event()
        release = asyncio.Event()
        second_snapshot = asyncio.Event()
        snapshots = 0

        async def snapshot() -> dict:
            nonlocal snapshots
            snapshots += 1
            if snapshots == 2:
                second_snapshot.set()
            return _snapshot()

        class SlowClient(FakeQuoteClient):
            async def fetch_domestic_intraday_prices(self, symbol: str) -> dict:
                self.calls.append(symbol)
                first_started.set()
                await release.wait()
                return _minute_quote()

        rest = SlowClient()
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(rows),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=snapshot,
            realtime_price_service=FakeRealtimePriceService({}),
            quote_client=rest,
            quote_concurrency=1,
            now=lambda: CHECKED_AT,
        )
        first = asyncio.create_task(service.get_projection(symbol='1', source_market_date=SOURCE_DATE))
        await asyncio.wait_for(first_started.wait(), timeout=2)
        second = asyncio.create_task(service.get_projection(symbol='2', source_market_date=SOURCE_DATE))
        await asyncio.wait_for(second_snapshot.wait(), timeout=2)
        await asyncio.sleep(0)
        calls_before_release = list(rest.calls)
        release.set()
        results = await asyncio.gather(first, second)
        self.assertEqual(calls_before_release, ['000001'])
        self.assertEqual([row['status'] for row in results], ['ready', 'ready'])

    async def test_ready_partial_can_fill_its_missing_member_after_five_seconds(self) -> None:
        checked_at = CHECKED_AT
        rest = FakeQuoteClient({'000001': _minute_quote()})
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows(market_caps=(70, 30))),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=FakeRealtimePriceService({}),
            quote_client=rest,
            now=lambda: checked_at,
        )
        first = await service.get_projection(symbol='1', source_market_date=SOURCE_DATE)
        self.assertEqual(first['status'], 'ready')
        self.assertEqual(first['cohort']['live_symbol_count'], 1)
        rest.quotes['000002'] = _minute_quote()
        checked_at += timedelta(seconds=4)
        cached = await service.get_projection(symbol='1', source_market_date=SOURCE_DATE)
        self.assertTrue(cached['served_from_cache'])
        checked_at += timedelta(seconds=1)
        refreshed = await service.get_projection(symbol='1', source_market_date=SOURCE_DATE)
        self.assertEqual(refreshed['cohort']['live_symbol_count'], 2)
        self.assertEqual(rest.calls, ['000001', '000002', '000002'])

    async def test_retry_only_fetches_missing_minutes_and_prefers_new_ticks(self) -> None:
        checked_at = CHECKED_AT
        realtime = FakeRealtimePriceService({})
        rest = FakeQuoteClient({'000002': _minute_quote(), '000003': _minute_quote()})
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows()),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=realtime,
            quote_client=rest,
            now=lambda: checked_at,
        )
        first = await service.get_projection(symbol='000001', source_market_date=SOURCE_DATE)
        self.assertEqual(first['status'], 'unavailable')
        self.assertEqual(len(rest.calls), 3)

        rest.quotes['000001'] = _minute_quote()
        realtime.quotes['000002'] = _realtime_quotes()['000002']
        checked_at += timedelta(seconds=1)
        waiting = await service.get_projection(symbol='000002', source_market_date=SOURCE_DATE)
        self.assertEqual(waiting['status'], 'unavailable')
        self.assertEqual(len(rest.calls), 3)
        checked_at += timedelta(seconds=4)
        retry = await service.get_projection(symbol='000002', source_market_date=SOURCE_DATE)
        self.assertEqual(retry['status'], 'ready')
        self.assertEqual(rest.calls[3:], ['000001'])
        self.assertEqual(retry['cohort']['symbols'][1]['quote_source'], 'kis_realtime_ws')

        checked_at += timedelta(seconds=31)
        refreshed = await service.get_projection(symbol='000001', source_market_date=SOURCE_DATE)
        self.assertEqual(refreshed['status'], 'ready')
        self.assertEqual(len(rest.calls), 4)
        checked_at += timedelta(seconds=31)
        await service.get_projection(symbol='000001', source_market_date=SOURCE_DATE)
        self.assertEqual(rest.calls[4:], ['000001', '000003'])

    async def test_cancelled_waiter_does_not_leave_a_reusable_stale_projection(self) -> None:
        checked_at = CHECKED_AT
        started = asyncio.Event()
        release = asyncio.Event()
        builds = []

        async def load_snapshot() -> dict:
            builds.append(asyncio.current_task())
            started.set()
            await release.wait()
            return _snapshot()

        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows()),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=load_snapshot,
            realtime_price_service=FakeRealtimePriceService(_realtime_quotes()),
            quote_client=FakeQuoteClient(),
            now=lambda: checked_at,
        )
        request = asyncio.create_task(
            service.get_projection(symbol='000001', source_market_date=SOURCE_DATE)
        )
        await asyncio.wait_for(started.wait(), timeout=5)
        request.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await request
        release.set()
        self.assertEqual((await builds[0])['status'], 'ready')

        # A caller timing out during prefetch must not trigger a second cold build.
        checked_at += timedelta(seconds=5)
        retry = await service.get_projection(symbol='000002', source_market_date=SOURCE_DATE)
        self.assertTrue(retry['served_from_cache'])
        self.assertEqual(len(builds), 1)

        checked_at += timedelta(minutes=7)
        result = await service.get_projection(
            symbol='000001', source_market_date=SOURCE_DATE,
        )

        self.assertEqual(result['status'], 'unavailable')
        self.assertEqual(result['reason'], 'current_session_market_benchmark_unavailable')
        self.assertEqual(len(builds), 2)
        self.assertIsNone(result['projection']['sector_return_pct'])

    async def test_completed_request_keeps_the_existing_projection_cache(self) -> None:
        checked_at = CHECKED_AT
        snapshots_loaded = []

        async def load_snapshot() -> dict:
            snapshots_loaded.append(checked_at)
            return _snapshot()

        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows()),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=load_snapshot,
            realtime_price_service=FakeRealtimePriceService(_realtime_quotes()),
            quote_client=FakeQuoteClient(),
            now=lambda: checked_at,
        )
        first = await service.get_projection(
            symbol='000001', source_market_date=SOURCE_DATE,
        )
        cached = await service.get_projection(
            symbol='000002', source_market_date=SOURCE_DATE,
        )

        self.assertEqual(first['projection'], cached['projection'])
        self.assertTrue(cached['served_from_cache'])
        self.assertEqual(len(snapshots_loaded), 1)

        checked_at += timedelta(seconds=31)
        refreshed = await service.get_projection(
            symbol='000001', source_market_date=SOURCE_DATE,
        )
        self.assertEqual(refreshed['projection'], first['projection'])
        self.assertFalse(refreshed['served_from_cache'])
        self.assertEqual(len(snapshots_loaded), 2)

    async def test_ready_projection_uses_only_current_session_evidence(self) -> None:
        realtime = FakeRealtimePriceService(_realtime_quotes())
        rest = FakeQuoteClient()
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows()),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=realtime,
            quote_client=rest,
            now=lambda: CHECKED_AT,
            cache_ttl_seconds=0,
        )

        result = await service.get_projection(
            symbol='1',
            source_market_date=SOURCE_DATE,
        )

        self.assertEqual(result['status'], 'ready')
        self.assertEqual(result['symbol'], '000001')
        self.assertEqual(result['projection']['sector_return_pct'], 0.8)
        self.assertEqual(result['projection']['benchmark_return_pct'], 0.5)
        self.assertEqual(result['projection']['relative_return_pct'], 0.3)
        self.assertEqual(result['observed_at'], '2026-11-05T09:59:40+09:00')
        self.assertEqual(result['cohort']['live_market_cap_coverage_ratio'], 1.0)
        self.assertEqual(rest.calls, [])
        self.assertNotEqual(result['projection']['sector_return_pct'], 99.0)

    async def test_adaptive_cohort_expands_only_until_required_coverage(self) -> None:
        realtime = FakeRealtimePriceService(_uniform_realtime_quotes(20))
        rest = FakeQuoteClient()
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows(market_caps=(10,) * 20)[::-1]),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=realtime,
            quote_client=rest,
            now=lambda: CHECKED_AT,
        )

        result = await service.get_projection(symbol='000020', source_market_date=SOURCE_DATE)

        self.assertEqual(result['status'], 'ready')
        self.assertEqual(result['cohort']['selected_symbol_count'], 12)
        self.assertEqual(result['cohort']['market_cap_coverage_ratio'], 0.6)
        self.assertEqual(result['cohort']['max_symbols'], 33)
        self.assertEqual(realtime.calls, [f'{index:06d}' for index in range(1, 13)])
        self.assertEqual(rest.calls, [])
        self.assertEqual(result['projection']['sector_return_pct'], 2.0)
        self.assertEqual(result['projection']['relative_return_pct'], 1.5)

    async def test_adaptive_cohort_keeps_existing_eight_when_already_covered(self) -> None:
        realtime = FakeRealtimePriceService(_uniform_realtime_quotes(20))
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows(market_caps=(91,) + (1,) * 19)),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=realtime,
            quote_client=FakeQuoteClient(),
            now=lambda: CHECKED_AT,
        )

        result = await service.get_projection(symbol='000001', source_market_date=SOURCE_DATE)

        self.assertEqual(result['status'], 'ready')
        self.assertEqual(result['cohort']['selected_symbol_count'], 8)
        self.assertEqual(realtime.calls, [f'{index:06d}' for index in range(1, 9)])

    async def test_one_extra_member_can_complete_coverage_but_never_waives_live_proof(self) -> None:
        # 32 of 55 equally weighted members fall short. The 33rd reaches exactly 60%.
        rest = FakeQuoteClient()
        options = dict(
            sector_rows_loader=FakeRowsLoader(_sector_rows(market_caps=(1,) * 55)),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=FakeRealtimePriceService(_uniform_realtime_quotes(32)),
            quote_client=rest,
            now=lambda: CHECKED_AT,
        )
        capped = await LiveSectorProjectionService(**options, max_cohort_symbols=32).get_projection(
            symbol='1', source_market_date=SOURCE_DATE,
        )
        self.assertEqual(capped['reason'], 'sector_cohort_market_cap_coverage_below_threshold')
        self.assertEqual(rest.calls, [])
        saturated = LiveSectorProjectionService(**options)
        saturated._pending_rest = 64
        queued = await saturated.get_projection(symbol='1', source_market_date=SOURCE_DATE)
        self.assertEqual(queued['cohort']['symbols'][-1]['missing_reason'], 'kis_quote_queue_full')
        self.assertEqual(rest.calls, [])
        missing = await LiveSectorProjectionService(**options).get_projection(symbol='1', source_market_date=SOURCE_DATE)
        self.assertEqual(missing['reason'], 'current_session_sector_quote_coverage_below_threshold')
        self.assertEqual(rest.calls, ['000033'])
        rest.quotes['000033'] = _minute_quote()
        ready = await LiveSectorProjectionService(**options).get_projection(symbol='1', source_market_date=SOURCE_DATE)
        self.assertEqual(ready['status'], 'ready')
        self.assertEqual(ready['cohort']['live_market_cap_coverage_ratio'], 0.6)
        self.assertEqual(ready['cohort']['live_symbol_count'], 33)

    async def test_adaptive_cohort_still_blocks_when_default_hard_cap_cannot_cover(self) -> None:
        realtime = FakeRealtimePriceService(_uniform_realtime_quotes(60))
        rest = FakeQuoteClient()
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows(market_caps=(1,) * 60)),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=realtime,
            quote_client=rest,
            now=lambda: CHECKED_AT,
        )

        result = await service.get_projection(symbol='000001', source_market_date=SOURCE_DATE)

        self.assertEqual(result['status'], 'unavailable')
        self.assertEqual(result['reason'], 'sector_cohort_market_cap_coverage_below_threshold')
        self.assertEqual(result['cohort']['selected_symbol_count'], 33)
        self.assertEqual(realtime.calls, [])
        self.assertEqual(rest.calls, [])

    async def test_adaptive_cohort_still_requires_live_quote_coverage(self) -> None:
        realtime = FakeRealtimePriceService(_uniform_realtime_quotes(11))
        rest = FakeQuoteClient()
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows(market_caps=(10,) * 20)),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=realtime,
            quote_client=rest,
            now=lambda: CHECKED_AT,
        )

        result = await service.get_projection(symbol='000001', source_market_date=SOURCE_DATE)

        self.assertEqual(result['status'], 'unavailable')
        self.assertEqual(result['reason'], 'current_session_sector_quote_coverage_below_threshold')
        self.assertEqual(result['cohort']['selected_symbol_count'], 12)
        self.assertEqual(result['cohort']['live_market_cap_coverage_ratio'], 0.55)
        self.assertIsNone(result['projection']['sector_return_pct'])
        self.assertEqual(rest.calls, ['000012'])

    async def test_preopen_reports_pending_without_loading_live_evidence(self) -> None:
        async def unexpected_snapshot() -> dict:
            self.fail('PREOPEN must not load live benchmark evidence')

        realtime = FakeRealtimePriceService({})
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows()),
            market_state_loader=lambda: _async_value(
                _market_state('PREOPEN', is_open=False)
            ),
            market_snapshot_loader=unexpected_snapshot,
            realtime_price_service=realtime,
            quote_client=FakeQuoteClient(),
            now=lambda: CHECKED_AT,
            cache_ttl_seconds=0,
        )

        result = await service.get_projection(
            symbol='000001',
            source_market_date=SOURCE_DATE,
        )

        self.assertEqual(result['status'], 'pending_current_session')
        self.assertIsNone(result['projection']['sector_return_pct'])
        self.assertEqual(realtime.calls, [])

    async def test_stale_quotes_fail_closed_without_eod_performance_fallback(self) -> None:
        stale_realtime = {
            symbol: {
                **fields,
                'price_as_of': '2026-11-04T15:29:00+09:00',
            }
            for symbol, fields in _realtime_quotes().items()
        }
        prior_day_rest = {
            symbol: _minute_quote(business_date='20261104', quote_time='152900')
            for symbol in stale_realtime
        }
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows()),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=FakeRealtimePriceService(stale_realtime),
            quote_client=FakeQuoteClient(prior_day_rest),
            now=lambda: CHECKED_AT,
            cache_ttl_seconds=0,
        )

        result = await service.get_projection(
            symbol='000001',
            source_market_date=SOURCE_DATE,
        )

        self.assertEqual(result['status'], 'unavailable')
        self.assertEqual(
            result['reason'],
            'current_session_sector_quote_coverage_below_threshold',
        )
        self.assertIsNone(result['projection']['sector_return_pct'])
        self.assertIsNone(result['projection']['relative_return_pct'])
        self.assertEqual(result['cohort']['live_market_cap_coverage_ratio'], 0.0)

    async def test_unverified_market_membership_is_unavailable(self) -> None:
        realtime = FakeRealtimePriceService(_realtime_quotes())
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows(complete=False)),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=realtime,
            quote_client=FakeQuoteClient(),
            now=lambda: CHECKED_AT,
            cache_ttl_seconds=0,
        )

        result = await service.get_projection(
            symbol='000001',
            source_market_date=SOURCE_DATE,
        )

        self.assertEqual(result['status'], 'unavailable')
        self.assertEqual(result['reason'], 'pykrx_sector_market_membership_unverified')
        self.assertEqual(realtime.calls, [])

    async def test_top_market_cap_cohort_must_cover_sixty_percent(self) -> None:
        realtime = FakeRealtimePriceService(_realtime_quotes())
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(
                _sector_rows(market_caps=(10, 10, 10, 10, 10))
            ),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=realtime,
            quote_client=FakeQuoteClient(),
            now=lambda: CHECKED_AT,
            max_cohort_symbols=2,
            cache_ttl_seconds=0,
        )

        result = await service.get_projection(
            symbol='000001',
            source_market_date=SOURCE_DATE,
        )

        self.assertEqual(result['status'], 'unavailable')
        self.assertEqual(
            result['reason'],
            'sector_cohort_market_cap_coverage_below_threshold',
        )
        self.assertEqual(result['cohort']['selected_symbol_count'], 2)
        self.assertEqual(result['cohort']['market_cap_coverage_ratio'], 0.4)
        self.assertEqual(realtime.calls, [])

    async def test_rest_fallback_uses_dated_minute_price_and_same_response_prior_close(self) -> None:
        rest_quotes = {
            symbol: _minute_quote(current_price=current_price, prior_close=prior_close)
            for symbol, current_price, prior_close in (
                ('000001', '1020', '1000'),
                ('000002', '2000', '2000'),
                ('000003', '2970', '3000'),
            )
        }
        rest_quotes['000001']['output2'].insert(0, {
            'stck_bsop_date': '20261105',
            'stck_cntg_hour': '095800',
            'stck_prpr': '9999',
        })
        rest = FakeQuoteClient(rest_quotes)
        service = LiveSectorProjectionService(
            sector_rows_loader=FakeRowsLoader(_sector_rows()),
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=lambda: _async_value(_snapshot()),
            realtime_price_service=FakeRealtimePriceService({}),
            quote_client=rest,
            now=lambda: CHECKED_AT,
            cache_ttl_seconds=0,
        )

        result = await service.get_projection(
            symbol='000001',
            source_market_date=SOURCE_DATE,
        )

        self.assertEqual(result['status'], 'ready')
        self.assertEqual(result['projection']['sector_return_pct'], 0.8)
        self.assertEqual(result['observed_at'], '2026-11-05T09:59:00+09:00')
        self.assertEqual(result['cohort']['symbols'][0]['current_price'], 1020)
        self.assertEqual(rest.calls, ['000001', '000002', '000003'])
        self.assertEqual(
            {member['quote_source'] for member in result['cohort']['symbols']},
            {'kis_rest_inquire_time_itemchartprice'},
        )

    async def test_rest_fallback_rejects_invalid_provider_evidence(self) -> None:
        invalid_fields = (
            ('output1', 'stck_prdy_clpr', None),
            ('output1', 'stck_prdy_clpr', '0'),
            ('output1', 'stck_prdy_clpr', '-1'),
            ('output1', 'stck_prdy_clpr', 'NaN'),
            ('output1', 'stck_prdy_clpr', 'Infinity'),
            ('output2', 'stck_prpr', None),
            ('output2', 'stck_prpr', '0'),
            ('output2', 'stck_prpr', '-1'),
            ('output2', 'stck_prpr', 'NaN'),
            ('output2', 'stck_prpr', 'Infinity'),
            ('output2', 'stck_bsop_date', None),
            ('output2', 'stck_bsop_date', '20260230'),
            ('output2', 'stck_bsop_date', '20261104'),
            ('output2', 'stck_cntg_hour', None),
            ('output2', 'stck_cntg_hour', '250000'),
            ('output2', 'stck_cntg_hour', '095900invalid'),
            ('output2', 'stck_cntg_hour', '085900'),
            ('output2', 'stck_cntg_hour', '153100'),
            ('output2', 'stck_cntg_hour', '095359'),
            ('output2', 'stck_cntg_hour', '100031'),
        )
        for section, field, value in invalid_fields:
            with self.subTest(section=section, field=field, value=value):
                quote = _minute_quote()
                output = quote[section][0] if section == 'output2' else quote[section]
                output[field] = value
                service = LiveSectorProjectionService(
                    sector_rows_loader=FakeRowsLoader(_sector_rows(market_caps=(100,))),
                    market_state_loader=lambda: _async_value(_market_state()),
                    market_snapshot_loader=lambda: _async_value(_snapshot()),
                    realtime_price_service=FakeRealtimePriceService({}),
                    quote_client=FakeQuoteClient({'000001': quote}),
                    now=lambda: CHECKED_AT,
                    cache_ttl_seconds=0,
                )

                result = await service.get_projection(
                    symbol='000001', source_market_date=SOURCE_DATE,
                )

                self.assertEqual(result['status'], 'unavailable')
                self.assertEqual(result['cohort']['live_market_cap_coverage_ratio'], 0.0)
                self.assertIsNone(result['projection']['sector_return_pct'])
                self.assertIsNone(result['observed_at'])

    async def test_rest_fallback_rejects_mock_and_unverified_clients(self) -> None:
        for use_mock in (True, None):
            with self.subTest(use_mock=use_mock):
                rest = FakeQuoteClient({'000001': _minute_quote()})
                rest.use_mock = use_mock
                service = LiveSectorProjectionService(
                    sector_rows_loader=FakeRowsLoader(_sector_rows(market_caps=(100,))),
                    market_state_loader=lambda: _async_value(_market_state()),
                    market_snapshot_loader=lambda: _async_value(_snapshot()),
                    realtime_price_service=FakeRealtimePriceService({}),
                    quote_client=rest,
                    now=lambda: CHECKED_AT,
                )

                result = await service.get_projection(
                    symbol='000001', source_market_date=SOURCE_DATE,
                )

                self.assertEqual(result['status'], 'unavailable')
                self.assertEqual(rest.calls, [])
                self.assertEqual(
                    result['cohort']['symbols'][0]['missing_reason'],
                    'real_kis_quote_client_unavailable',
                )


class FakeLiveSectorProjectionService:
    async def get_projection(self, *, symbol: str, source_market_date: date, identity_only: bool = False) -> dict:
        assert not identity_only
        return {
            'schema_version': 'live_sector_projection_v1',
            'status': 'pending_current_session',
            'reason': 'current_session_sector_performance_pending_market_open',
            'symbol': symbol.zfill(6),
            'market': 'KOSPI',
            'market_date': '2026-11-05',
            'source_market_date': source_market_date.isoformat(),
            'observed_at': None,
            'source': 'core_verified_pykrx_sector_plus_kis_current_session',
            'sector_identity': {'sector_name': '검증업종'},
            'cohort': {'symbols': []},
            'benchmark': None,
            'projection': {
                'status': 'pending_current_session',
                'sector_return_pct': None,
            },
            'missing_fields': ['current_session_quotes'],
            'served_from_cache': False,
        }


class LiveSectorProjectionRouteTests(unittest.TestCase):
    def setUp(self) -> None:
        self.app = FastAPI()
        self.app.include_router(routes_market.router)
        self.original_service = routes_market.live_sector_projection_service

    def tearDown(self) -> None:
        routes_market.live_sector_projection_service = self.original_service

    def test_identity_only_checks_membership_without_warming_market_or_peer_quotes(self) -> None:
        rows = FakeRowsLoader(_sector_rows())
        snapshot = AsyncMock(return_value=_snapshot())
        quotes = FakeRealtimePriceService(_realtime_quotes())
        rest = FakeQuoteClient()
        routes_market.live_sector_projection_service = LiveSectorProjectionService(
            sector_rows_loader=rows,
            market_state_loader=lambda: _async_value(_market_state()),
            market_snapshot_loader=snapshot,
            realtime_price_service=quotes,
            quote_client=rest,
            now=lambda: CHECKED_AT,
        )
        path = '/market/live-sector-projection'
        params = {'symbol': '1', 'source_market_date': SOURCE_DATE.isoformat()}
        with TestClient(self.app) as client:
            identity = client.get(path, params={**params, 'identity_only': 'true'}).json()
            self.assertEqual(identity['status'], 'identity_only')
            self.assertEqual(identity['source'], 'core_verified_pykrx_sector_identity')
            self.assertEqual(identity['sector_identity']['sector_name'], '검증업종')
            self.assertIsNone(identity['observed_at'])
            self.assertIsNone(identity['projection']['relative_return_pct'])
            self.assertIsNone(identity['benchmark'])
            snapshot.assert_not_awaited()
            self.assertEqual(quotes.calls, [])
            self.assertEqual(rest.calls, [])

            full = client.get(path, params=params).json()
            self.assertEqual(full['status'], 'ready')
            self.assertEqual(full['sector_identity'], identity['sector_identity'])
            snapshot.assert_awaited_once()
            self.assertEqual(len(quotes.calls), 3)

            rows.rows.pop()
            missing = client.get(path, params={**params, 'identity_only': 'true'}).json()
            self.assertEqual(missing['status'], 'unavailable')
            self.assertIsNone(missing['sector_identity'])
            self.assertEqual(missing['reason'], 'pykrx_sector_market_membership_unverified')

    def test_route_parses_exact_source_date_and_returns_projection(self) -> None:
        routes_market.live_sector_projection_service = (
            FakeLiveSectorProjectionService()
        )

        response = TestClient(self.app).get(
            '/market/live-sector-projection',
            params={'symbol': '1', 'source_market_date': SOURCE_DATE.isoformat()},
        )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()['symbol'], '000001')
        self.assertEqual(response.json()['status'], 'pending_current_session')

    def test_route_requires_source_market_date(self) -> None:
        response = TestClient(self.app).get(
            '/market/live-sector-projection',
            params={'symbol': '000001'},
        )

        self.assertEqual(response.status_code, 422)


async def _async_value(value):
    return value


if __name__ == '__main__':
    unittest.main()
