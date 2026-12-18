import asyncio
import unittest
from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app.brokers.kis.client import KISClientError
from app.core.settings import settings
from app.orders.account_inquiry_service import TradingAccountInquiryService, TradingAccountInquiryUpstreamError
from app.orders.portfolio_summary_service import PortfolioSummaryService


class FakePortfolioInquiryService:
    def __init__(self) -> None:
        self.summary_calls: list[dict] = []
        self.positions_calls: list[dict] = []
        self.summary_results: dict[str, dict] = {}
        self.positions_results: dict[str, dict] = {}
        self.summary_exceptions: dict[str, Exception] = {}
        self.positions_exceptions: dict[str, Exception] = {}

    async def get_portfolio_snapshot(self, **kwargs):
        positions = await self.get_positions(**kwargs)
        try:
            return await self.get_account_summary(**kwargs), positions
        except TradingAccountInquiryUpstreamError as exc:
            return exc, positions

    async def get_account_summary(self, **kwargs):
        account_reference = kwargs['account_reference']
        self.summary_calls.append(kwargs)
        if account_reference in self.summary_exceptions:
            raise self.summary_exceptions[account_reference]
        return self.summary_results[account_reference]

    async def get_positions(self, **kwargs):
        account_reference = kwargs['account_reference']
        self.positions_calls.append(kwargs)
        if account_reference in self.positions_exceptions:
            raise self.positions_exceptions[account_reference]
        return self.positions_results[account_reference]


class FakePortfolioOrderService:
    def __init__(self) -> None:
        self.list_calls: list[dict] = []
        self.order_lists: dict[str, dict] = {}
        self.order_errors: dict[str, Exception] = {}

    def list_orders(self, **kwargs):
        account_reference = kwargs['account_reference']
        self.list_calls.append(kwargs)
        if account_reference in self.order_errors:
            raise self.order_errors[account_reference]
        return self.order_lists.get(account_reference, {'count': 0, 'items': []})


class PortfolioSummaryServiceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.inquiry_service = FakePortfolioInquiryService()
        self.order_service = FakePortfolioOrderService()
        self.original_settings = {
            'app_env': settings.app_env,
            'kis_app_key': settings.kis_app_key,
            'kis_app_secret': settings.kis_app_secret,
            'kis_use_mock': settings.kis_use_mock,
            'portfolio_summary_cache_ttl_seconds': settings.portfolio_summary_cache_ttl_seconds,
        }
        settings.app_env = 'development'
        settings.kis_app_key = 'test-kis-key'
        settings.kis_app_secret = 'test-kis-secret'
        settings.kis_use_mock = True
        settings.portfolio_summary_cache_ttl_seconds = 60

    def tearDown(self) -> None:
        for field_name, value in self.original_settings.items():
            setattr(settings, field_name, value)

    def _build_service(
        self,
        *,
        portfolio_account_references: str = 'Main=KIS:12345678-01',
        cache_ttl_seconds: int = 60,
        market_state: str = 'OPEN',
    ) -> PortfolioSummaryService:
        return PortfolioSummaryService(
            account_inquiry_service=self.inquiry_service,
            order_service=self.order_service,
            portfolio_account_references=portfolio_account_references,
            cache_ttl_seconds=cache_ttl_seconds,
            market_state_loader=AsyncMock(
                return_value=SimpleNamespace(state=market_state)
            ),
        )

    def _seed_synced_account(
        self,
        *,
        account_reference: str = 'KIS:12345678-01',
        as_of: str = '2026-04-29T01:23:45+00:00',
        total_asset_value: int = 3072000,
        market_value: int = 572000,
        pnl_amount: int = 22000,
        pnl_pct: float = 0.04,
        day_pnl_amount: int | None = None,
        day_pnl_pct: float | None = None,
        holdings: list[dict] | None = None,
        recent_order_side: str = 'buy',
    ) -> None:
        valuation = {
            'securities_value': market_value,
            'total_asset_value': total_asset_value,
            'pnl_amount': pnl_amount,
            'pnl_pct': pnl_pct,
        }
        if day_pnl_amount is not None:
            valuation['day_pnl_amount'] = day_pnl_amount
        if day_pnl_pct is not None:
            valuation['day_pnl_pct'] = day_pnl_pct

        if holdings is None:
            holdings = [
                {
                    'symbol': '005930',
                    'name': 'Samsung Electronics',
                    'quantity': 10,
                    'average_price': 55000,
                    'last_price': 57200,
                    'market_value': market_value,
                    'pnl_amount': pnl_amount,
                    'pnl_pct': pnl_pct,
                    'weight_pct': 0.1862,
                }
            ]

        self.inquiry_service.summary_results[account_reference] = {
            'account_reference': account_reference,
            'as_of': as_of,
            'cash': {
                'settled_cash': 2500000,
                'withdrawable_cash': 2400000,
                'orderable_cash': 2500000,
            },
            'valuation': valuation,
        }
        self.inquiry_service.positions_results[account_reference] = {
            'account_reference': account_reference,
            'as_of': as_of,
            'items': holdings,
        }
        self.order_service.order_lists[account_reference] = {
            'count': 1,
            'items': [
                {
                    'id': 11,
                    'client_order_id': 'ORDER-1',
                    'symbol': '005930',
                    'side': recent_order_side,
                    'current_status': 'filled',
                    'requested_quantity': 5,
                    'filled_quantity': 5,
                    'average_fill_price': 57100,
                    'first_submitted_at': '2026-04-29T01:20:00+00:00',
                    'last_broker_update_at': '2026-04-29T01:21:00+00:00',
                }
            ],
        }

    async def test_portfolio_summary_normalizes_synced_account_payload_and_freshness(self) -> None:
        self._seed_synced_account()
        service = self._build_service()

        result = await service.get_portfolio_summary()

        self.assertEqual(result['sync']['status'], 'synced')
        self.assertEqual(result['source'], 'kis_portfolio_summary_v1')
        self.assertEqual(result['freshness']['servedFromCache'], False)
        self.assertEqual(result['freshness']['lastRefreshStatus'], 'success')
        self.assertFalse(result['freshness']['isStale'])
        self.assertEqual(len(result['accounts']), 1)
        account = result['accounts'][0]
        self.assertEqual(account['label'], 'Main')
        self.assertEqual(account['status'], 'synced')
        self.assertEqual(account['summary']['totalAssets']['amount'], 3072000)
        self.assertEqual(account['summary']['cash']['amount'], 2400000)
        self.assertEqual(account['summary']['buyingPower']['amount'], 2500000)
        self.assertEqual(account['summary']['pnl']['day']['amount'], 22000)
        self.assertEqual(account['summary']['pnl']['total']['amount'], 22000)
        self.assertEqual(account['summary']['pnl']['totalPercent'], 4.0)
        self.assertEqual(account['holdings'][0]['unrealizedPnlPercent'], 4.0)
        self.assertEqual(account['holdings'][0]['allocationPercent'], 18.62)
        self.assertEqual(account['allocation'][0]['percent'], 18.62)
        self.assertEqual(account['recentActivity'][0]['id'], 'ORDER-1')
        self.assertEqual(account['recentActivity'][0]['status'], 'filled')
        self.assertEqual(result['notices'], [])
        self.assertEqual(
            result['accountCoverage'],
            {
                'status': 'complete',
                'configuredCount': 1,
                'returnedCount': 1,
            },
        )

    async def test_dashboard_uses_one_fresh_balance_per_account_even_when_assets_fail(self) -> None:
        client = SimpleNamespace(
            fetch_domestic_account_balance=AsyncMock(return_value={
                'output1': [{'pdno': '005930', 'hldg_qty': '10', 'prpr': '57200'}],
                'output2': {'tot_evlu_amt': '3072000'},
            }),
            fetch_domestic_account_asset_summary=AsyncMock(return_value={'output2': {}}),
        )
        service = self._build_service()
        service.account_inquiry_service = TradingAccountInquiryService(client=client)
        first = await service.get_portfolio_summary()
        self.assertEqual(client.fetch_domestic_account_balance.await_count, 1)
        self.assertEqual(first['accounts'][0]['status'], 'synced')
        self.assertEqual(first['accounts'][0]['holdings'][0]['symbol'], '005930')

        client.fetch_domestic_account_asset_summary.side_effect = KISClientError('asset unavailable')
        service = self._build_service()
        service.account_inquiry_service = TradingAccountInquiryService(client=client)
        partial = await service.get_portfolio_summary()
        self.assertEqual(client.fetch_domestic_account_balance.await_count, 2)
        account = partial['accounts'][0]
        self.assertNotEqual(account['status'], 'synced')
        self.assertNotIn('summary', account)
        self.assertEqual(account['holdings'][0]['symbol'], '005930')
        sizing, _ = await service.account_inquiry_service.get_sizing_snapshot(account_reference=account['id'])
        self.assertEqual(sizing['valuation']['total_asset_value'], 3072000)

        client.fetch_domestic_account_balance.side_effect = KISClientError('balance unavailable')
        service = self._build_service()
        service.account_inquiry_service = TradingAccountInquiryService(client=client)
        failed = await service.get_portfolio_summary()
        self.assertEqual(client.fetch_domestic_account_balance.await_count, 4)
        self.assertEqual(client.fetch_domestic_account_asset_summary.await_count, 2)
        self.assertNotIn('holdings', failed['accounts'][0])
        self.assertNotIn('summary', failed['accounts'][0])
        self.assertNotEqual(failed['accounts'][0]['status'], 'synced')

    async def test_incomplete_holdings_coverage_degrades_authoritative_snapshot(self) -> None:
        account_reference = 'KIS:12345678-01'
        self._seed_synced_account(account_reference=account_reference)
        self.inquiry_service.positions_results[account_reference]['completeness'] = {
            'status': 'incomplete',
            'source_row_count': 2,
            'valid_source_row_count': 1,
            'returned_row_count': 1,
            'malformed_row_count': 1,
            'issues': [
                {
                    'code': 'positive_position_symbol_invalid',
                    'row_index': 1,
                }
            ],
        }
        service = self._build_service()

        result = await service.get_portfolio_summary()

        self.assertEqual(result['sync']['status'], 'unavailable')
        self.assertEqual(result['freshness']['lastRefreshStatus'], 'degraded')
        account = result['accounts'][0]
        self.assertEqual(account['status'], 'stale')
        self.assertNotIn('holdings', account)
        self.assertEqual(account['observedHoldings'][0]['symbol'], '005930')
        self.assertEqual(account['holdingsCompleteness']['status'], 'incomplete')
        self.assertTrue(
            any('holdings incomplete' in notice.lower() for notice in result['notices'])
        )

    async def test_portfolio_summary_uses_kis_day_pnl_and_keeps_unrealized_separate(self) -> None:
        self._seed_synced_account(
            pnl_amount=-5000,
            pnl_pct=-0.01,
            day_pnl_amount=20366,
            day_pnl_pct=0.0066,
            recent_order_side='sell',
        )
        service = self._build_service()

        result = await service.get_portfolio_summary()

        account = result['accounts'][0]
        self.assertEqual(account['summary']['pnl']['unrealized']['amount'], -5000)
        self.assertEqual(account['summary']['pnl']['day']['amount'], 20366)
        self.assertEqual(account['summary']['pnl']['total']['amount'], 20366)
        self.assertEqual(account['summary']['pnl']['totalPercent'], 0.66)
        self.assertEqual(account['holdings'][0]['unrealizedPnl']['amount'], -5000)
        self.assertEqual(account['recentActivity'][0]['side'], 'sell')

    async def test_sold_position_missing_from_holdings_does_not_drive_day_pnl_negative(self) -> None:
        self._seed_synced_account(
            market_value=0,
            pnl_amount=-12000,
            pnl_pct=-0.03,
            day_pnl_amount=20366,
            day_pnl_pct=0.0066,
            holdings=[],
            recent_order_side='sell',
        )
        service = self._build_service()

        result = await service.get_portfolio_summary()

        account = result['accounts'][0]
        self.assertEqual(account['holdings'], [])
        self.assertEqual(account['allocation'], [])
        self.assertEqual(account['summary']['pnl']['unrealized']['amount'], -12000)
        self.assertEqual(account['summary']['pnl']['day']['amount'], 20366)
        self.assertEqual(account['summary']['pnl']['total']['amount'], 20366)

    async def test_portfolio_summary_falls_back_to_unrealized_pnl_when_day_pnl_absent(self) -> None:
        self._seed_synced_account(pnl_amount=22000, pnl_pct=0.04)
        service = self._build_service()

        result = await service.get_portfolio_summary()

        pnl = result['accounts'][0]['summary']['pnl']
        self.assertEqual(pnl['unrealized']['amount'], 22000)
        self.assertEqual(pnl['day']['amount'], 22000)
        self.assertEqual(pnl['total']['amount'], 22000)
        self.assertEqual(pnl['totalPercent'], 4.0)

    async def test_repeated_reads_use_cached_summary_until_ttl_expires(self) -> None:
        self._seed_synced_account()
        service = self._build_service(cache_ttl_seconds=60)

        first = await service.get_portfolio_summary()
        second = await service.get_portfolio_summary()

        self.assertFalse(first['freshness']['servedFromCache'])
        self.assertTrue(second['freshness']['servedFromCache'])
        self.assertFalse(second['freshness']['isStale'])
        self.assertEqual(len(self.inquiry_service.summary_calls), 1)
        self.assertEqual(len(self.inquiry_service.positions_calls), 1)
        self.assertEqual(len(self.order_service.list_calls), 1)

    async def test_concurrent_cold_reads_share_one_snapshot_but_explicit_refresh_reads_again(self) -> None:
        self._seed_synced_account()
        service = self._build_service()

        results = await asyncio.gather(*(service.get_portfolio_summary() for _ in range(3)))

        self.assertEqual(len(self.inquiry_service.positions_calls), 1)
        self.assertEqual(len(self.inquiry_service.summary_calls), 1)
        self.assertEqual(len(self.order_service.list_calls), 1)
        self.assertCountEqual(
            [result['freshness']['servedFromCache'] for result in results], [False, True, True],
        )

        refreshed = await service.get_portfolio_summary(refresh=True)
        self.assertFalse(refreshed['freshness']['servedFromCache'])
        self.assertEqual(len(self.inquiry_service.positions_calls), 2)
        self.assertEqual(len(self.inquiry_service.summary_calls), 2)
        self.assertEqual(len(self.order_service.list_calls), 2)

    async def test_foreground_refresh_marks_concurrent_cache_read_in_flight_and_completed_response_clear(
        self,
    ) -> None:
        self._seed_synced_account(holdings=[])
        service = self._build_service(cache_ttl_seconds=60)
        await service.get_portfolio_summary()

        refresh_started = asyncio.Event()
        release_refresh = asyncio.Event()
        original_build = service._build_live_portfolio_summary

        async def blocked_build() -> dict:
            refresh_started.set()
            await release_refresh.wait()
            return await original_build()

        service._build_live_portfolio_summary = blocked_build
        refresh_task = asyncio.create_task(
            service.get_portfolio_summary(refresh=True)
        )
        try:
            await asyncio.wait_for(refresh_started.wait(), timeout=1)

            concurrent = await service.get_portfolio_summary(refresh=False)

            self.assertTrue(service._refresh_lock.locked())
            self.assertTrue(concurrent['freshness']['refreshInFlight'])
        finally:
            release_refresh.set()

        completed = await asyncio.wait_for(refresh_task, timeout=1)
        self.assertFalse(completed['freshness']['refreshInFlight'])

    async def test_stale_cache_returns_cached_payload_and_revalidates_in_background(self) -> None:
        account_reference = 'KIS:12345678-01'
        self._seed_synced_account(account_reference=account_reference)
        service = self._build_service(cache_ttl_seconds=60)

        initial = await service.get_portfolio_summary()
        self.assertEqual(initial['accounts'][0]['summary']['totalAssets']['amount'], 3072000)
        assert service._cache is not None
        service._cache.cached_at -= timedelta(minutes=5)
        service._cache.last_refresh_attempted_at = service._cache.cached_at
        service._cache.last_refresh_succeeded_at = service._cache.cached_at

        self._seed_synced_account(
            account_reference=account_reference,
            as_of='2026-04-29T01:25:45+00:00',
            total_asset_value=4072000,
            market_value=1572000,
        )

        stale = await service.get_portfolio_summary()

        self.assertTrue(stale['freshness']['servedFromCache'])
        self.assertTrue(stale['freshness']['isStale'])
        self.assertEqual(stale['freshness']['staleReason'], 'refresh_due')
        self.assertTrue(stale['freshness']['refreshInFlight'])
        self.assertEqual(stale['sync']['status'], 'stale')
        self.assertEqual(stale['accounts'][0]['summary']['totalAssets']['amount'], 3072000)

        refresh_task = service._refresh_task
        self.assertIsNotNone(refresh_task)
        await refresh_task

        refreshed = await service.get_portfolio_summary()
        self.assertEqual(refreshed['sync']['status'], 'synced')
        self.assertEqual(refreshed['accounts'][0]['summary']['totalAssets']['amount'], 4072000)
        self.assertEqual(refreshed['accounts'][0]['holdings'][0]['marketValue']['amount'], 1572000)
        self.assertEqual(len(self.inquiry_service.summary_calls), 2)
        self.assertEqual(len(self.inquiry_service.positions_calls), 2)
        self.assertEqual(len(self.order_service.list_calls), 2)

    async def test_stale_cache_on_non_trading_day_never_refreshes_upstream(self) -> None:
        for market_state in ('WEEKEND', 'HOLIDAY'):
            with self.subTest(market_state=market_state):
                account_reference = 'KIS:12345678-01'
                self._seed_synced_account(account_reference=account_reference)
                service = self._build_service(
                    cache_ttl_seconds=60,
                    market_state='OPEN',
                )
                await service.get_portfolio_summary()
                service.market_state_loader = AsyncMock(
                    return_value=SimpleNamespace(state=market_state)
                )
                summary_call_count = len(self.inquiry_service.summary_calls)
                positions_call_count = len(self.inquiry_service.positions_calls)
                order_call_count = len(self.order_service.list_calls)
                assert service._cache is not None
                service._cache.cached_at -= timedelta(minutes=5)
                service._cache.last_refresh_attempted_at = service._cache.cached_at
                service._cache.last_refresh_succeeded_at = service._cache.cached_at

                cached = await service.get_portfolio_summary()

                self.assertTrue(cached['freshness']['servedFromCache'])
                self.assertTrue(cached['freshness']['isStale'])
                self.assertEqual(
                    cached['freshness']['staleReason'],
                    'market_closed_cache',
                )
                self.assertEqual(
                    cached['freshness']['marketState'],
                    market_state,
                )
                self.assertFalse(cached['freshness']['refreshInFlight'])
                self.assertIsNone(service._refresh_task)
                self.assertEqual(
                    len(self.inquiry_service.summary_calls),
                    summary_call_count,
                )
                self.assertEqual(
                    len(self.inquiry_service.positions_calls),
                    positions_call_count,
                )
                self.assertEqual(
                    len(self.order_service.list_calls),
                    order_call_count,
                )

    async def test_non_trading_cache_miss_and_startup_never_refresh_upstream(
        self,
    ) -> None:
        self._seed_synced_account()
        for market_state in ('WEEKEND', 'HOLIDAY'):
            with self.subTest(market_state=market_state):
                service = self._build_service(market_state=market_state)
                summary_call_count = len(self.inquiry_service.summary_calls)
                positions_call_count = len(self.inquiry_service.positions_calls)
                order_call_count = len(self.order_service.list_calls)

                cache_miss = await service.get_portfolio_summary()
                startup = await service.refresh_portfolio_summary_if_due(
                    trigger='startup',
                    force=True,
                )

                for result in (cache_miss, startup):
                    self.assertEqual(result['sync']['status'], 'unavailable')
                    self.assertEqual(
                        result['freshness']['marketState'],
                        market_state,
                    )
                    self.assertFalse(result['freshness']['hasCachedSnapshot'])
                    self.assertFalse(result['freshness']['refreshInFlight'])
                self.assertIsNone(service._cache)
                self.assertEqual(
                    len(self.inquiry_service.summary_calls),
                    summary_call_count,
                )
                self.assertEqual(
                    len(self.inquiry_service.positions_calls),
                    positions_call_count,
                )
                self.assertEqual(
                    len(self.order_service.list_calls),
                    order_call_count,
                )

    async def test_stale_cache_fails_closed_when_market_state_is_unavailable(
        self,
    ) -> None:
        self._seed_synced_account()
        service = self._build_service(cache_ttl_seconds=60)
        await service.get_portfolio_summary()
        assert service._cache is not None
        service._cache.cached_at -= timedelta(minutes=5)
        service._cache.last_refresh_attempted_at = service._cache.cached_at
        service._cache.last_refresh_succeeded_at = service._cache.cached_at
        summary_call_count = len(self.inquiry_service.summary_calls)
        positions_call_count = len(self.inquiry_service.positions_calls)
        order_call_count = len(self.order_service.list_calls)
        service.market_state_loader = AsyncMock(
            side_effect=RuntimeError('calendar unavailable')
        )

        cached = await service.get_portfolio_summary()

        self.assertEqual(
            cached['freshness']['staleReason'],
            'market_state_unavailable_cache',
        )
        self.assertEqual(cached['freshness']['marketState'], 'UNKNOWN')
        self.assertFalse(cached['freshness']['refreshInFlight'])
        self.assertIsNone(service._refresh_task)
        self.assertEqual(
            len(self.inquiry_service.summary_calls),
            summary_call_count,
        )
        self.assertEqual(
            len(self.inquiry_service.positions_calls),
            positions_call_count,
        )
        self.assertEqual(len(self.order_service.list_calls), order_call_count)

    async def test_refresh_failure_with_existing_cache_returns_stale_cached_summary(self) -> None:
        account_reference = 'KIS:12345678-01'
        self._seed_synced_account(account_reference=account_reference)
        service = self._build_service()

        initial = await service.get_portfolio_summary()
        self.assertEqual(initial['accounts'][0]['summary']['totalAssets']['amount'], 3072000)
        self.inquiry_service.summary_exceptions[account_reference] = RuntimeError('upstream timeout')

        result = await service.get_portfolio_summary(refresh=True)

        self.assertTrue(result['freshness']['servedFromCache'])
        self.assertTrue(result['freshness']['isStale'])
        self.assertEqual(result['freshness']['staleReason'], 'refresh_failed')
        self.assertEqual(result['freshness']['lastRefreshStatus'], 'error')
        self.assertIn('upstream timeout', result['freshness']['lastRefreshError'])
        self.assertEqual(result['sync']['status'], 'stale')
        self.assertEqual(result['accounts'][0]['summary']['totalAssets']['amount'], 3072000)
        self.assertEqual(len(self.inquiry_service.summary_calls), 2)

    async def test_missing_portfolio_account_configuration_returns_not_configured_state(self) -> None:
        service = self._build_service(portfolio_account_references='')

        result = await service.get_portfolio_summary()

        self.assertEqual(result['sync']['status'], 'not_configured')
        self.assertEqual(result['accounts'], [])
        self.assertFalse(result['freshness']['hasCachedSnapshot'])
        self.assertIn('PORTFOLIO_ACCOUNT_REFERENCES', result['notices'][0])

    async def test_missing_kis_credentials_return_not_configured_before_upstream_calls(self) -> None:
        settings.kis_app_key = ''
        settings.kis_app_secret = ''
        service = self._build_service()

        result = await service.get_portfolio_summary()

        self.assertEqual(result['sync']['status'], 'not_configured')
        self.assertEqual(self.inquiry_service.summary_calls, [])
        self.assertEqual(self.inquiry_service.positions_calls, [])
        self.assertIn('KIS_APP_KEY', result['sync']['message'])
        self.assertIn('KIS_APP_SECRET', result['sync']['message'])
        self.assertEqual(result['freshness']['lastRefreshStatus'], 'error')

    def test_runtime_status_reports_production_mock_environment_as_not_ready(self) -> None:
        settings.app_env = 'production'
        settings.kis_use_mock = True
        service = self._build_service()

        result = service.runtime_status()

        self.assertFalse(result['ready'])
        self.assertEqual(result['kis_environment'], 'demo')
        self.assertEqual(result['configured_account_count'], 1)
        self.assertFalse(result['cache']['has_snapshot'])
        self.assertIn('KIS_USE_MOCK must be false in production', result['blocking_reasons'][0])

    async def test_partial_account_failures_mark_summary_stale_without_collapsing_to_not_configured(self) -> None:
        main_account = 'KIS:12345678-01'
        isa_account = 'KIS:87654321-22'
        self._seed_synced_account(account_reference=main_account)
        configuration_error = TradingAccountInquiryUpstreamError(
            'KIS credentials must be configured',
            payload={'detail': 'KIS credentials must be configured', 'configured': False, 'retryable': False},
        )
        self.inquiry_service.summary_exceptions[isa_account] = configuration_error
        self.inquiry_service.positions_exceptions[isa_account] = configuration_error

        service = self._build_service(
            portfolio_account_references='Main=KIS:12345678-01,ISA=KIS:87654321-22'
        )

        result = await service.get_portfolio_summary()

        self.assertEqual(result['sync']['status'], 'stale')
        self.assertEqual(result['freshness']['lastRefreshStatus'], 'degraded')
        self.assertFalse(result['freshness']['isStale'])
        self.assertEqual(len(result['accounts']), 2)
        self.assertEqual(result['accounts'][0]['status'], 'synced')
        self.assertEqual(result['accounts'][1]['status'], 'unavailable')
        self.assertTrue(any('ISA: account summary unavailable' in notice for notice in result['notices']))

    async def test_all_account_configuration_failures_return_not_configured_sync_state(self) -> None:
        account_reference = 'KIS:12345678-01'
        configuration_error = TradingAccountInquiryUpstreamError(
            'KIS credentials must be configured',
            payload={'detail': 'KIS credentials must be configured', 'configured': False, 'retryable': False},
        )
        self.inquiry_service.summary_exceptions[account_reference] = configuration_error
        self.inquiry_service.positions_exceptions[account_reference] = configuration_error

        service = self._build_service()

        result = await service.get_portfolio_summary()

        self.assertEqual(result['sync']['status'], 'not_configured')
        self.assertEqual(result['accounts'][0]['status'], 'unavailable')
        self.assertEqual(result['freshness']['lastRefreshStatus'], 'degraded')
        self.assertFalse(result['freshness']['isStale'])
        self.assertIn('not configured', result['sync']['message'].lower())


if __name__ == '__main__':
    unittest.main()
