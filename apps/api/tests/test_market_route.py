import asyncio
from copy import deepcopy
import unittest
from unittest.mock import AsyncMock
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import routes_market
from app.market.snapshot import (
    MarketSnapshotConfigurationError,
    MarketSnapshotUnavailableError,
    MarketSnapshotUpstreamError,
)


class FakeMarketSnapshotService:
    async def get_market_snapshot(self) -> dict:
        return {
            'as_of': '2026-04-29T10:05:12+09:00',
            'status': 'ready',
            'missing_fields': [],
            'stale_reason': None,
            'markets': {
                'kospi': {
                    'label': 'KOSPI',
                    'index_code': '0001',
                    'value': 2642.07,
                    'change': 2.78,
                    'change_percent': 0.11,
                    'open': 2651.63,
                    'high': 2653.87,
                    'low': 2634.29,
                    'volume': 305715,
                    'trading_value': 4736153,
                    'trading_value_unit': 'million_krw',
                    'advancers': 512,
                    'unchanged': 94,
                    'decliners': 330,
                    'foreign_net_quantity': -5290,
                    'foreign_net_value': -1455933000000,
                    'institution_net_quantity': 720,
                    'institution_net_value': 283792000000,
                    'investor_flow_value_unit': 'krw',
                    'flow_leg': {
                        'status': 'ready',
                        'source': 'kis_investor_time_by_market',
                        'provider_observed_at': '2026-04-29T10:05:00+09:00',
                        'provider_business_date': '2026-04-29',
                        'provider_session_time': '10:05:00',
                        'observation_age_seconds': 12.0,
                        'current_session': True,
                        'max_age_seconds': 360,
                    },
                },
                'kosdaq': {
                    'label': 'KOSDAQ',
                    'index_code': '1001',
                    'value': 857.6,
                    'change': -1.61,
                    'change_percent': -0.19,
                    'open': 863.69,
                    'high': 864.24,
                    'low': 854.72,
                    'volume': 1312496,
                    'trading_value': 11507962,
                    'trading_value_unit': 'million_krw',
                    'advancers': 828,
                    'unchanged': 94,
                    'decliners': 716,
                    'foreign_net_quantity': -18565,
                    'foreign_net_value': -211205000000,
                    'institution_net_quantity': -4738,
                    'institution_net_value': -304502000000,
                    'investor_flow_value_unit': 'krw',
                },
            },
            'usd_krw': {
                'pair': 'USD/KRW',
                'rate': 1444.5,
                'effective_date': '2026-04-28',
                'fallback_applied': False,
                'status': 'ready',
                'source': 'live',
                'stale_reason': None,
                'detail': None,
                'captured_at': '2026-04-29T10:05:12+09:00',
            },
            'freshness': {
                'served_from_cache': True,
                'refresh_interval_seconds': 3600,
                'last_refresh_attempted_at': '2026-04-29T10:05:12+09:00',
                'last_refresh_succeeded_at': '2026-04-29T10:05:12+09:00',
                'next_refresh_due_at': '2026-04-29T11:05:12+09:00',
                'last_refresh_status': 'success',
                'last_refresh_error': None,
            },
        }


class PartialMarketSnapshotService:
    async def get_market_snapshot(self) -> dict:
        return {
            'as_of': '2026-04-30T13:15:00+09:00',
            'status': 'partial',
            'missing_fields': ['usd_krw.rate'],
            'stale_reason': 'koreaexim_quota_exhausted',
            'markets': {
                'kospi': {'label': 'KOSPI', 'index_code': '0001', 'value': 2642.07},
                'kosdaq': {'label': 'KOSDAQ', 'index_code': '1001', 'value': 857.6},
            },
            'usd_krw': {
                'pair': 'USD/KRW',
                'rate': None,
                'effective_date': None,
                'fallback_applied': False,
                'status': 'missing',
                'source': 'unavailable',
                'stale_reason': 'koreaexim_quota_exhausted',
                'detail': 'Korea Exim returned result=4',
                'captured_at': None,
            },
            'freshness': {
                'served_from_cache': True,
                'refresh_interval_seconds': 3600,
                'last_refresh_attempted_at': '2026-04-30T13:15:00+09:00',
                'last_refresh_succeeded_at': '2026-04-30T13:15:00+09:00',
                'next_refresh_due_at': '2026-04-30T14:15:00+09:00',
                'last_refresh_status': 'degraded',
                'last_refresh_error': 'Korea Exim returned result=4',
            },
        }


class UnavailableMarketSnapshotService:
    async def get_market_snapshot(self) -> dict:
        raise MarketSnapshotConfigurationError('Enable MARKET_SNAPSHOT_KIS_USE_REAL or run with KIS_USE_MOCK=false.')


class BrokenMarketSnapshotService:
    async def get_market_snapshot(self) -> dict:
        raise MarketSnapshotUpstreamError('KIS investor-flow payload did not include a usable output row')


class MissingProviderTimestampMarketSnapshotService:
    async def get_market_snapshot(self) -> dict:
        raise MarketSnapshotUnavailableError(
            'Market snapshot cache has no provider observation timestamp.'
        )


class MarketRouteTests(unittest.TestCase):
    def setUp(self) -> None:
        self.app = FastAPI()
        self.app.include_router(routes_market.router)
        self.original_snapshot_service = routes_market.market_snapshot_service

    def tearDown(self) -> None:
        routes_market.market_snapshot_service = self.original_snapshot_service

    def test_market_snapshot_route_returns_compact_payload(self) -> None:
        routes_market.market_snapshot_service = FakeMarketSnapshotService()

        client = TestClient(self.app)
        response = client.get('/market/snapshot')

        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertEqual(payload['markets']['kospi']['label'], 'KOSPI')
        self.assertEqual(payload['markets']['kosdaq']['foreign_net_quantity'], -18565)
        self.assertEqual(payload['markets']['kospi']['trading_value_unit'], 'million_krw')
        self.assertEqual(payload['markets']['kospi']['investor_flow_value_unit'], 'krw')
        self.assertTrue(payload['markets']['kospi']['flow_leg']['current_session'])
        self.assertEqual(
            payload['markets']['kospi']['flow_leg']['provider_business_date'],
            '2026-04-29',
        )
        self.assertEqual(payload['markets']['kosdaq']['institution_net_value'], -304502000000)
        self.assertEqual(payload['status'], 'ready')
        self.assertEqual(payload['usd_krw']['pair'], 'USD/KRW')
        self.assertTrue(payload['freshness']['served_from_cache'])
        self.assertIsNone(payload['legs'])
        self.assertIsNone(payload['markets']['kospi']['breadth_completeness'])
        self.assertIsNone(payload['markets']['kospi']['breadth_raw_buckets'])
        self.assertIsNone(payload['markets']['kospi']['index_leg'])

    def _snapshot_with_consumer_proof(self) -> dict:
        cached = asyncio.run(FakeMarketSnapshotService().get_market_snapshot())
        observed_at = '2026-04-29T10:05:00+09:00'
        cached['as_of'] = observed_at
        cached['legs'] = {name: {'status': 'ready'} for name in ('index', 'flow', 'fx')}
        cached['internal_cache_metadata'] = {'credential': 'must-not-be-served'}
        for key, row in cached['markets'].items():
            counts = (650, 25, 230, 935) if key == 'kospi' else (1000, 46, 700, 1838)
            up, flat, down, expected = counts
            row.update(advancers=up, unchanged=flat, decliners=down,
                       upper_limit_count=0, lower_limit_count=0,
                       provider_observed_at=observed_at, provider_business_date='2026-04-29',
                       provider_session_time='10:05:00')
            row['breadth_raw_buckets'] = {name: row[name] for name in (
                'upper_limit_count', 'advancers', 'unchanged', 'decliners', 'lower_limit_count',
            )}
            row['breadth_completeness'] = {
                'status': 'bounded', 'reason': None, 'expected_symbol_count': expected,
                'observed_symbol_count': up + flat + down,
                'unobserved_symbol_count': expected - up - flat - down,
                'coverage_ratio': round((up + flat + down) / expected, 6),
                'risk_count_basis': 'unobserved_as_decliners',
                'limit_bucket_semantics': 'included_in_direction_counts',
                'verification_basis': 'kis_directional_buckets_with_same_date_completed_master_upper_bound',
                'master_count_relation': 'upper_bound',
                'expected_universe': {
                    'provider': 'kis_master', 'market_date': '2026-04-29',
                    'completed_at': '2026-04-29T08:00:00+09:00', 'symbol_count': expected,
                    'relation_to_observed_count': 'upper_bound', 'membership_sha256': 'a' * 64,
                },
            }
            row['index_leg'] = {
                'status': 'ready', 'observation_source': 'kis_index_intraday_bar',
                'collected_at': '2026-04-29T10:05:12+09:00',
                'current_before_collected_at': '2026-04-29T10:05:11+09:00',
                'current_after_collected_at': '2026-04-29T10:05:12+09:00',
                'provider_observed_at': observed_at, 'observation_age_seconds': 12.0,
                'observation_payload_match': True, 'error': None,
            }
            row['internal_provider_payload'] = {'credential': 'must-not-be-served'}
        return cached

    def test_market_snapshot_http_preserves_consumer_breadth_proof_and_hides_internal_fields(self) -> None:
        cached = self._snapshot_with_consumer_proof()
        expected_payload = deepcopy(cached)
        for row in cached['markets'].values():
            row['index_leg']['internal_provider_payload'] = 'must-not-be-served'
            row['breadth_completeness']['expected_universe']['internal_membership'] = ['000001']
        untouched = deepcopy(cached)
        service = SimpleNamespace(get_market_snapshot=AsyncMock(return_value=cached))
        routes_market.market_snapshot_service = service

        response = TestClient(self.app).get('/market/snapshot')

        self.assertEqual(response.status_code, 200)
        wire = response.json()
        self.assertEqual(wire['legs'], expected_payload['legs'])
        for key, row in expected_payload['markets'].items():
            for field in ('upper_limit_count', 'lower_limit_count', 'breadth_raw_buckets',
                          'breadth_completeness', 'provider_observed_at', 'provider_business_date',
                          'provider_session_time', 'index_leg'):
                self.assertEqual(wire['markets'][key][field], row[field], (key, field))
            self.assertNotIn('internal_provider_payload', wire['markets'][key])
        self.assertNotIn('internal_cache_metadata', wire)
        self.assertEqual(cached, untouched)
        service.get_market_snapshot.assert_awaited_once_with()

    def test_market_snapshot_http_does_not_coerce_malformed_directional_counts(self) -> None:
        for field in ('advancers', 'unchanged', 'decliners'):
            for malformed in (False, '230', 230.0):
                with self.subTest(field=field, malformed=malformed):
                    cached = self._snapshot_with_consumer_proof()
                    row = cached['markets']['kospi']
                    row[field] = malformed
                    row['breadth_raw_buckets'][field] = int(malformed)
                    observed = sum(row['breadth_raw_buckets'][name] for name in (
                        'advancers', 'unchanged', 'decliners',
                    ))
                    proof = row['breadth_completeness']
                    proof['observed_symbol_count'] = observed
                    proof['unobserved_symbol_count'] = proof['expected_symbol_count'] - observed
                    proof['coverage_ratio'] = round(observed / proof['expected_symbol_count'], 6)
                    routes_market.market_snapshot_service = SimpleNamespace(
                        get_market_snapshot=AsyncMock(return_value=cached),
                    )

                    response = TestClient(self.app, raise_server_exceptions=False).get('/market/snapshot')

                    self.assertEqual(response.status_code, 500)

    def test_market_snapshot_route_returns_partial_payload_when_fx_is_missing(self) -> None:
        routes_market.market_snapshot_service = PartialMarketSnapshotService()

        client = TestClient(self.app)
        response = client.get('/market/snapshot')

        self.assertEqual(response.status_code, 200)
        payload = response.json()
        self.assertEqual(payload['status'], 'partial')
        self.assertEqual(payload['stale_reason'], 'koreaexim_quota_exhausted')
        self.assertIn('usd_krw.rate', payload['missing_fields'])
        self.assertEqual(payload['markets']['kospi']['value'], 2642.07)
        self.assertEqual(payload['usd_krw']['status'], 'missing')
        self.assertEqual(payload['usd_krw']['source'], 'unavailable')
        self.assertEqual(payload['freshness']['last_refresh_status'], 'degraded')

    def test_market_snapshot_route_maps_configuration_errors_to_503(self) -> None:
        routes_market.market_snapshot_service = UnavailableMarketSnapshotService()

        client = TestClient(self.app)
        response = client.get('/market/snapshot')

        self.assertEqual(response.status_code, 503)
        self.assertIn('MARKET_SNAPSHOT_KIS_USE_REAL', response.json()['detail'])

    def test_market_snapshot_route_maps_missing_provider_timestamp_to_503(self) -> None:
        routes_market.market_snapshot_service = MissingProviderTimestampMarketSnapshotService()

        client = TestClient(self.app)
        response = client.get('/market/snapshot')

        self.assertEqual(response.status_code, 503)
        self.assertIn('provider observation timestamp', response.json()['detail'])

    def test_market_snapshot_route_maps_upstream_errors_to_502(self) -> None:
        routes_market.market_snapshot_service = BrokenMarketSnapshotService()

        client = TestClient(self.app)
        response = client.get('/market/snapshot')

        self.assertEqual(response.status_code, 502)
        self.assertIn('Market snapshot upstream failed', response.json()['detail'])


if __name__ == '__main__':
    unittest.main()
