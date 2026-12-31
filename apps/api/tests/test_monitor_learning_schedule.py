"""Independent weekly monitor learning runs without holding the Core tick."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import os
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

from app.core.settings import Settings
from app.eod import runner as runner_module
from app.eod.runner import EODBackgroundRunner

NOW = datetime(2026, 11, 28, 0, 0, tzinfo=timezone.utc)


class MonitorLearningSettingsTests(unittest.TestCase):
    def test_enabled_by_default_and_can_be_disabled_by_environment(self) -> None:
        with patch.dict(os.environ, {}, clear=True):
            self.assertTrue(Settings().monitor_learning_enabled)
        with patch.dict(os.environ, {'MONITOR_LEARNING_ENABLED': 'false'}, clear=True):
            self.assertFalse(Settings().monitor_learning_enabled)


class MonitorLearningRunnerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.enterContext(patch.multiple(
            runner_module.settings,
            monitor_learning_enabled=True,
            background_runner_enabled=False,
            openclaw_session_cleanup_enabled=False,
            market_news_enabled=False,
        ))
        self.enterContext(patch.object(
            runner_module.auto_pykrx_eod_scheduler.state, 'active_task', True,
        ))

    def test_learning_is_checked_hourly_and_can_be_disabled(self) -> None:
        runner = EODBackgroundRunner(interval_seconds=0)
        with patch.object(runner, '_start_background_thread_step') as start:
            runner._start_monitor_learning_if_due(now=NOW)
            runner._start_monitor_learning_if_due(now=NOW + timedelta(minutes=59))
            self.assertEqual(start.call_count, 1)
            runner._start_monitor_learning_if_due(now=NOW + timedelta(hours=1))
            self.assertEqual(start.call_count, 2)
            with patch.object(runner_module.settings, 'monitor_learning_enabled', False):
                runner._start_monitor_learning_if_due(now=NOW + timedelta(hours=2))
            self.assertEqual(start.call_count, 2)

    async def test_learning_starts_before_market_work_while_daily_pipeline_is_active(self) -> None:
        runner = EODBackgroundRunner(interval_seconds=0)
        events = []

        async def market_state() -> SimpleNamespace:
            events.append('market')
            return SimpleNamespace(state='WEEKEND')

        async def stop_after_tick(_seconds: int) -> None:
            runner._running = False

        with (
            patch.object(
                runner, '_start_background_thread_step',
                side_effect=lambda *_: events.append('learning'),
            ) as start,
            patch.object(
                runner_module, 'async_get_market_state', new=AsyncMock(side_effect=market_state),
            ),
            patch.object(runner_module.asyncio, 'sleep', side_effect=stop_after_tick),
        ):
            runner._running = True
            await runner._run_loop()

        self.assertEqual(events, ['learning', 'market'])
        self.assertEqual(start.call_args.args[0], 'monitor_learning')

    async def test_a_slow_report_does_not_hold_the_tick_or_start_twice(self) -> None:
        runner = EODBackgroundRunner(interval_seconds=0)
        started = threading.Event()
        release = threading.Event()
        worker_threads = []

        def slow_report() -> dict:
            worker_threads.append(threading.get_ident())
            started.set()
            release.wait(timeout=5)
            return {'status': 'completed'}

        async def stop_after_tick(_seconds: int) -> None:
            self.assertTrue(await asyncio.to_thread(started.wait, 1))
            runner._running = False

        with (
            patch('app.analytics.monitor_learning.run_due', side_effect=slow_report),
            patch.object(
                runner_module, 'async_get_market_state',
                new=AsyncMock(return_value=SimpleNamespace(state='WEEKEND')),
            ),
            patch.object(runner_module.asyncio, 'sleep', side_effect=stop_after_tick),
        ):
            runner._running = True
            try:
                await asyncio.wait_for(runner._run_loop(), timeout=2)
                task = runner._blocking_step_tasks['monitor_learning']
                self.assertFalse(task.done())
                runner._start_monitor_learning_if_due(now=datetime.now(timezone.utc) + timedelta(hours=1))
                self.assertIs(runner._blocking_step_tasks['monitor_learning'], task)
                self.assertEqual(len(worker_threads), 1)
                self.assertNotEqual(worker_threads[0], threading.get_ident())
            finally:
                release.set()
                await asyncio.gather(*runner._blocking_step_tasks.values())

    async def test_report_failure_does_not_abort_the_tick(self) -> None:
        runner = EODBackgroundRunner(interval_seconds=0)
        started = threading.Event()

        def failing_report() -> dict:
            started.set()
            raise RuntimeError('report unavailable')

        async def stop_after_tick(_seconds: int) -> None:
            self.assertTrue(await asyncio.to_thread(started.wait, 1))
            runner._running = False

        with (
            patch('app.analytics.monitor_learning.run_due', side_effect=failing_report),
            patch.object(
                runner_module, 'async_get_market_state',
                new=AsyncMock(return_value=SimpleNamespace(state='WEEKEND')),
            ) as market,
            patch.object(runner_module.asyncio, 'sleep', side_effect=stop_after_tick),
            self.assertLogs('app.eod.runner', level='WARNING') as logs,
        ):
            runner._running = True
            await asyncio.wait_for(runner._run_loop(), timeout=2)
            # A finished task can still have its logging callback queued. Wait behind it.
            if task := runner._blocking_step_tasks.get('monitor_learning'):
                finalized = asyncio.Event()
                task.add_done_callback(lambda _: finalized.set())
                await asyncio.wait_for(finalized.wait(), timeout=2)

        market.assert_awaited_once()
        self.assertIsNone(runner._last_tick_error)
        self.assertTrue(any('monitor_learning' in message for message in logs.output))
