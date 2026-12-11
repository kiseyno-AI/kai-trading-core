from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import unittest

from app.eod.runner import EODBackgroundRunner


class MarketAuthorityFastRunnerTests(unittest.IsolatedAsyncioTestCase):
    async def test_fresh_market_authority_is_delivered_while_daily_runner_is_busy(self) -> None:
        runner = EODBackgroundRunner(interval_seconds=60)
        slow_job_started = asyncio.Event()
        release_slow_job = asyncio.Event()
        delivered = asyncio.Event()
        market = SimpleNamespace(
            market='KRX', state='OPEN', is_trading_day=True,
            server_time='2026-12-11T10:00:00+09:00',
        )

        async def slow_job() -> None:
            slow_job_started.set()
            await release_slow_job.wait()

        async def publish() -> dict:
            delivered.set()
            return {'applies': True, 'route_action': 'allow', 'accounts': {}, 'errors': []}

        with (
            patch.object(runner, '_run_loop', side_effect=slow_job),
            patch('app.eod.runner.settings.background_runner_enabled', True),
            patch('app.eod.runner.async_get_market_state', AsyncMock(return_value=market)),
            patch('app.eod.runner.market_snapshot_service.refresh_market_indices_if_due',
                  AsyncMock(return_value={}), create=True),
            patch('app.eod.runner.signal_decider_exec_integration_service.synchronize_current_buy_authority',
                  AsyncMock(side_effect=publish), create=True),
            patch('app.eod.runner.auto_pykrx_eod_scheduler.stop', AsyncMock()),
        ):
            try:
                await runner.start()
                await asyncio.wait_for(slow_job_started.wait(), timeout=1)
                await asyncio.wait_for(delivered.wait(), timeout=1)
                assert not release_slow_job.is_set()
            finally:
                release_slow_job.set()
                await runner.stop()

    async def test_stop_during_collection_does_not_publish_after_shutdown(self) -> None:
        runner = EODBackgroundRunner()
        collecting = asyncio.Event()
        release = asyncio.Event()

        async def collect(**_kwargs) -> None:
            collecting.set()
            await release.wait()

        market = SimpleNamespace(
            market='KRX', state='OPEN', is_trading_day=True,
            server_time='2026-12-11T10:00:00+09:00',
        )
        publish = AsyncMock()
        with (
            patch.object(runner, '_run_loop', AsyncMock(side_effect=release.wait)),
            patch('app.eod.runner.settings.background_runner_enabled', True),
            patch('app.eod.runner.async_get_market_state', AsyncMock(return_value=market)),
            patch('app.eod.runner.market_snapshot_service.refresh_market_indices_if_due',
                  AsyncMock(side_effect=collect), create=True),
            patch('app.eod.runner.signal_decider_exec_integration_service.synchronize_current_buy_authority',
                  publish, create=True),
            patch('app.eod.runner.auto_pykrx_eod_scheduler.stop', AsyncMock()),
        ):
            await runner.start()
            await asyncio.wait_for(collecting.wait(), timeout=1)
            await runner.stop()
            release.set()
            await asyncio.sleep(0)
            publish.assert_not_awaited()
            assert not runner.snapshot()['market_authority']['task_alive']

    async def test_transient_failure_retries_next_cycle_without_daily_cooldown(self) -> None:
        runner = EODBackgroundRunner()
        release = asyncio.Event()
        delivered = asyncio.Event()
        attempts = 0

        async def publish() -> dict:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise TimeoutError('temporary Exec outage')
            delivered.set()
            return {'accounts': {}, 'errors': [], 'route_action': 'allow'}

        market = SimpleNamespace(
            market='KRX', state='OPEN', is_trading_day=True,
            server_time='2026-12-11T10:00:00+09:00',
        )
        with (
            patch.object(runner, '_run_loop', AsyncMock(side_effect=release.wait)),
            patch('app.eod.runner.settings.background_runner_enabled', True),
            patch('app.eod.runner.settings.market_snapshot_open_drive_refresh_interval_seconds', 1),
            patch('app.eod.runner.async_get_market_state', AsyncMock(return_value=market)),
            patch('app.eod.runner.market_snapshot_service.refresh_market_indices_if_due',
                  AsyncMock(return_value={}), create=True),
            patch('app.eod.runner.signal_decider_exec_integration_service.synchronize_current_buy_authority',
                  AsyncMock(side_effect=publish), create=True),
            patch('app.eod.runner.auto_pykrx_eod_scheduler.stop', AsyncMock()),
        ):
            try:
                await runner.start()
                await asyncio.wait_for(delivered.wait(), timeout=2.5)
                assert attempts == 2
                assert runner.snapshot()['market_authority']['last_tick']['status'] == 'completed'
                assert not runner._step_timeout_cooldowns
            finally:
                await runner.stop()

    async def test_no_fast_provider_or_authority_calls_outside_session(self) -> None:
        runner = EODBackgroundRunner()
        release = asyncio.Event()
        checked = asyncio.Event()

        async def clock():
            checked.set()
            return SimpleNamespace(market='KRX', state='CLOSED', is_trading_day=True)

        collect = AsyncMock()
        publish = AsyncMock()
        with (
            patch.object(runner, '_run_loop', AsyncMock(side_effect=release.wait)),
            patch('app.eod.runner.settings.background_runner_enabled', True),
            patch('app.eod.runner.async_get_market_state', AsyncMock(side_effect=clock)),
            patch('app.eod.runner.market_snapshot_service.refresh_market_indices_if_due', collect, create=True),
            patch('app.eod.runner.signal_decider_exec_integration_service.synchronize_current_buy_authority', publish, create=True),
            patch('app.eod.runner.auto_pykrx_eod_scheduler.stop', AsyncMock()),
        ):
            try:
                await runner.start()
                await asyncio.wait_for(checked.wait(), timeout=1)
                collect.assert_not_awaited()
                publish.assert_not_awaited()
            finally:
                await runner.stop()

    async def test_inflight_collection_does_not_republish_cached_allow(self) -> None:
        runner = EODBackgroundRunner()
        release = asyncio.Event()
        collected = asyncio.Event()

        async def pending(**_kwargs):
            collected.set()
            return None

        market = SimpleNamespace(
            market='KRX', state='OPEN', is_trading_day=True,
            server_time='2026-12-11T10:00:00+09:00',
        )
        publish = AsyncMock(return_value={'accounts': {}, 'errors': []})
        with (
            patch.object(runner, '_run_loop', AsyncMock(side_effect=release.wait)),
            patch('app.eod.runner.settings.background_runner_enabled', True),
            patch('app.eod.runner.async_get_market_state', AsyncMock(return_value=market)),
            patch('app.eod.runner.market_snapshot_service.refresh_market_indices_if_due',
                  AsyncMock(side_effect=pending)),
            patch('app.eod.runner.signal_decider_exec_integration_service.synchronize_current_buy_authority', publish),
            patch('app.eod.runner.auto_pykrx_eod_scheduler.stop', AsyncMock()),
        ):
            try:
                await runner.start()
                await asyncio.wait_for(collected.wait(), timeout=1)
                await asyncio.sleep(0.01)
                publish.assert_not_awaited()
            finally:
                await runner.stop()

    async def test_completed_index_is_published_even_when_collection_exceeds_cadence(self) -> None:
        runner = EODBackgroundRunner()
        release_main = asyncio.Event()
        delivered = asyncio.Event()

        async def collect(**_kwargs):
            await asyncio.sleep(1.1)
            return {'status': 'ready'}

        async def publish():
            delivered.set()
            return {'route_action': 'allow', 'accounts': {}, 'errors': []}

        market = SimpleNamespace(
            market='KRX', state='OPEN', is_trading_day=True,
            server_time='2026-12-11T10:00:00+09:00',
        )
        with (
            patch.object(runner, '_run_loop', AsyncMock(side_effect=release_main.wait)),
            patch('app.eod.runner.settings.background_runner_enabled', True),
            patch('app.eod.runner.settings.market_snapshot_open_drive_refresh_interval_seconds', 1),
            patch('app.eod.runner.async_get_market_state', AsyncMock(return_value=market)),
            patch('app.eod.runner.market_snapshot_service.refresh_market_indices_if_due', AsyncMock(side_effect=collect)),
            patch('app.eod.runner.signal_decider_exec_integration_service.synchronize_current_buy_authority', AsyncMock(side_effect=publish)),
            patch('app.eod.runner.auto_pykrx_eod_scheduler.stop', AsyncMock()),
        ):
            try:
                await runner.start()
                await asyncio.wait_for(delivered.wait(), timeout=2)
                assert not release_main.is_set()
            finally:
                await runner.stop()
