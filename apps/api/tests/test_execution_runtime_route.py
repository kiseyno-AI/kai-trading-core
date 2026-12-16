from datetime import date, datetime, timezone
import unittest
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api import routes_execution_runtime
from app.orders import exec_integration


class FakeExecRuntimeService:
    def __init__(self) -> None:
        self.status_calls: list[dict] = []
        self.monitored_calls: list[dict] = []
        self.board_calls: list[dict] = []
        self.detail_calls: list[dict] = []

    async def dashboard_runtime_status(self, **kwargs):
        self.status_calls.append(kwargs)
        return {
            'status': 'ready',
            'mode': 'mock',
            'exec_connected': True,
            'automation_enabled': True,
            'paused': False,
            'kill_switch_enabled': False,
            'monitoring_alive': True,
            'last_heartbeat_at': '2026-04-30T00:05:00+00:00',
            'open_order_count': 1,
            'active_execution_job_count': 1,
            'issues': [],
        }

    async def list_runtime_monitored_symbols(self, **kwargs):
        self.monitored_calls.append(kwargs)
        return {
            'market_date': '2026-04-30',
            'runtime': {'status': 'ready'},
            'summary': {'items_total': 1},
            'items': [{'symbol': '005930', 'monitoring_state': 'watching_target_stop'}],
        }

    async def get_runtime_daily_board(self, **kwargs):
        self.board_calls.append(kwargs)
        return {
            'market_date': '2026-04-30',
            'runtime': {'status': 'ready'},
            'summary': {'items_total': 1, 'filled': 1},
            'items': [{'symbol': '005930', 'status': 'filled'}],
        }

    async def get_runtime_symbol_detail(self, **kwargs):
        self.detail_calls.append(kwargs)
        return {
            'market_date': '2026-04-30',
            'symbol': kwargs['symbol'],
            'runtime': {'status': 'ready'},
            'summary': {'items_total': 1},
            'items': [{'symbol': kwargs['symbol'], 'status': 'filled'}],
        }


class ExecutionRuntimeRouteTests(unittest.TestCase):
    def setUp(self) -> None:
        self.app = FastAPI()
        self.app.include_router(routes_execution_runtime.router)
        self.service = FakeExecRuntimeService()
        self.original_service = routes_execution_runtime.signal_decider_exec_integration_service
        routes_execution_runtime.signal_decider_exec_integration_service = self.service

    def tearDown(self) -> None:
        routes_execution_runtime.signal_decider_exec_integration_service = self.original_service

    def test_priority_read_projects_only_today_without_refresh_or_publish(self) -> None:
        service = exec_integration.SignalDeciderExecIntegrationService()
        now = datetime(2026, 12, 15, 16, tzinfo=timezone.utc)
        today = date(2026, 12, 16)
        generated = '2026-12-15T15:59:00+00:00'
        item = {
            'symbol': '0017J0', 'monitoring_statuses': ['signal_wait_observation_only'],
            'exec_monitoring_active': False, 'exec_agent_approved': False,
            'planned_intents': [], 'tactical_actions': [], 'handoff_intents': [],
            'trigger_price': None, 'chase_limit_price': None,
            'exec_runtime_exclusion_reason': 'observation_only_no_order_authority',
        }
        payload = {
            'market_date': today.isoformat(),
            'realtime_subscription': {
                'desired_symbols': ['005930', '0017J0'], 'max_subscriptions': 40,
                'observation_only_symbols': ['0017J0'],
            },
            'freshness': {'market_date': today.isoformat(), 'generated_at': generated},
            'source_coverage': {'membership_complete': False},
            'items': [{'symbol': '005930'}, dict(item, private='omit'), dict(item, trigger_price=1)],
        }
        client = TestClient(self.app)
        path = '/execution/runtime/monitoring-priority'
        with (
            patch.object(routes_execution_runtime, 'signal_decider_exec_integration_service', service),
            patch.object(exec_integration, '_utcnow', return_value=now),
            patch.object(service, 'list_runtime_monitored_symbols', side_effect=AssertionError),
            patch.object(service, '_ensure_dashboard_background_refresh', side_effect=AssertionError),
            patch.object(exec_integration.kis_realtime_price_service,
                         'observe_runtime_monitored_payload', side_effect=AssertionError),
        ):
            service._store_dashboard_cached_payload(
                endpoint='monitored_symbols', market_date=now.date(), symbol=None,
                payload=dict(payload, market_date=now.date().isoformat()),
            )
            cold = client.get(path)
            self.assertEqual((cold.status_code, cold.content), (204, b''))
            service._store_dashboard_cached_payload(
                endpoint='monitored_symbols', market_date=today, symbol=None,
                payload=dict(payload, runtime={'private': 'omit'}),
            )
            hot = client.get(path)
            self.assertEqual(hot.status_code, 200)
            self.assertEqual(hot.json(), dict(payload, items=[item, dict(item, trigger_price=1)]))

    def test_execution_runtime_routes_use_exec_integration_service(self) -> None:
        client = TestClient(self.app)

        status_response = client.get('/execution/runtime/status')
        monitored_response = client.get(
            '/execution/runtime/monitored-symbols',
            params={'market_date': '2026-04-30', 'refresh': 'false'},
        )
        board_response = client.get(
            '/execution/runtime/daily-board',
            params={'market_date': '2026-04-30'},
        )
        detail_response = client.get(
            '/execution/runtime/symbols/005930',
            params={'market_date': '2026-04-30', 'refresh': 'true'},
        )

        self.assertEqual(status_response.status_code, 200)
        self.assertEqual(status_response.json()['status'], 'ready')
        self.assertEqual(monitored_response.status_code, 200)
        self.assertEqual(monitored_response.json()['items'][0]['symbol'], '005930')
        self.assertEqual(board_response.status_code, 200)
        self.assertEqual(board_response.json()['summary']['filled'], 1)
        self.assertEqual(detail_response.status_code, 200)
        self.assertEqual(detail_response.json()['symbol'], '005930')

        self.assertFalse(self.service.status_calls[0]['refresh'])
        self.assertEqual(self.service.monitored_calls[0]['market_date'].isoformat(), '2026-04-30')
        self.assertFalse(self.service.monitored_calls[0]['refresh'])
        self.assertEqual(self.service.board_calls[0]['market_date'].isoformat(), '2026-04-30')
        self.assertEqual(self.service.detail_calls[0]['symbol'], '005930')
        self.assertTrue(self.service.detail_calls[0]['refresh'])


if __name__ == '__main__':
    unittest.main()
