import asyncio
from contextlib import ExitStack
from dataclasses import replace
import unittest
from unittest.mock import AsyncMock, patch

from app.eod import runner as runner_module
from app.eod.auto_pykrx import RecoveryOnlyScheduleDisposition
from app.eod.runner import (
    BACKGROUND_RUNNER_STEP_TIMEOUT_SECONDS,
    RECOVERY_INSPECTION_SINGLE_FLIGHT_KEY,
    EODBackgroundRunner,
)
from app.market.clock import MarketState


class RecoveryHandoffIsolationTests(unittest.IsolatedAsyncioTestCase):
    async def test_stop_cancels_daily_admission_before_stopping_scheduler(self):
        runner = EODBackgroundRunner(interval_seconds=0)
        started = asyncio.Event()
        release = asyncio.Event()
        events = []
        market = MarketState(
            market='KRX', state='CLOSED', is_trading_day=True, is_open=False,
            server_time='2026-12-07T20:00:00+09:00',
            session_open_at='2026-12-07T09:00:00+09:00',
            session_close_at='2026-12-07T15:30:00+09:00',
        )

        async def admit(**_kwargs):
            started.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                events.append('admission_cancelled')
                raise

        async def stop_scheduler():
            events.append('scheduler_stopped')

        with ExitStack() as stack:
            stack.enter_context(patch.object(runner_module.settings, 'background_runner_enabled', False))
            stack.enter_context(patch.object(runner_module.settings, 'eod_auto_pykrx_enabled', True))
            stack.enter_context(patch.object(runner_module, 'async_get_market_state', AsyncMock(return_value=market)))
            stack.enter_context(patch.object(runner_module.auto_pykrx_eod_scheduler.state, 'active_task', False))
            stack.enter_context(patch.object(runner_module.auto_pykrx_eod_scheduler, 'schedule_daily_pipeline_if_due', AsyncMock(side_effect=admit)))
            stack.enter_context(patch.object(runner_module.auto_pykrx_eod_scheduler, 'stop', AsyncMock(side_effect=stop_scheduler)))
            stack.enter_context(patch.object(runner, '_run_pending_session_cleanup', AsyncMock()))
            for name in ('_start_monitor_learning_if_due', '_start_market_news_collect_if_due', '_start_overtime_ranking_capture_if_due'):
                stack.enter_context(patch.object(runner, name))
            try:
                await runner.start()
                await asyncio.wait_for(started.wait(), timeout=1)
                admission = runner._async_step_tasks['auto_pykrx_schedule_daily_pipeline_if_due']
                await runner.stop()
                self.assertTrue(admission.cancelled())
                self.assertEqual(events, ['admission_cancelled', 'scheduler_stopped'])
            finally:
                release.set()
                await runner.stop()
                await asyncio.gather(*runner._async_step_tasks.values(), return_exceptions=True)

    async def _exercise(self, state, disposition=None, *, active=False, ticks=1, stalled=False, end_state=None):
        runner = EODBackgroundRunner(interval_seconds=0)
        original_sleep = asyncio.sleep
        tick_finished = asyncio.Event()
        inspection_release = asyncio.Event()
        poll_release = asyncio.Event()
        events = []
        inspected_tasks = []
        inspection_key = RECOVERY_INSPECTION_SINGLE_FLIGHT_KEY
        market = MarketState(
            market='KRX', state=state, is_trading_day=True, is_open=state == 'OPEN',
            server_time=f'2026-12-07T{"08:00:00" if state == "PREOPEN" else "09:05:00"}+09:00',
            session_open_at='2026-12-07T09:00:00+09:00',
            session_close_at='2026-12-07T15:30:00+09:00',
        )
        clock = AsyncMock(return_value=market)
        if end_state is not None:
            clock.side_effect = [market, market, replace(
                market, state=end_state, is_open=False, is_trading_day=end_state == 'CLOSED',
                server_time='2026-12-07T16:00:00+09:00',
            )]

        async def inspect(**_kwargs):
            if stalled:
                try:
                    await inspection_release.wait()
                except asyncio.CancelledError:
                    events.append('inspection_cancelled')
                    raise
            if isinstance(disposition, Exception):
                raise disposition
            return disposition

        async def poll(_seconds):
            inspected_tasks.append(runner._async_step_tasks.get(inspection_key))
            if len(inspected_tasks) == ticks:
                tick_finished.set()
                await poll_release.wait()
            else:
                await original_sleep(0)

        async def stop_scheduler():
            events.append('scheduler_stopped')

        with ExitStack() as stack:
            stack.enter_context(patch.object(runner_module.settings, 'background_runner_enabled', True))
            # This harness owns a finite main-loop clock/poll sequence. The
            # independent market task has its own lifecycle/isolation tests.
            stack.enter_context(patch.object(runner, '_run_market_authority_loop', AsyncMock()))
            stack.enter_context(patch.object(runner_module, 'async_get_market_state', clock))
            stack.enter_context(patch.object(runner_module.auto_pykrx_eod_scheduler.state, 'active_task', active))
            inspection = stack.enter_context(patch.object(
                runner_module.auto_pykrx_eod_scheduler, 'schedule_recovery_if_due', AsyncMock(side_effect=inspect),
            ))
            daily_schedule = stack.enter_context(patch.object(
                runner_module.auto_pykrx_eod_scheduler, 'schedule_daily_pipeline_if_due', AsyncMock(),
            ))
            stack.enter_context(patch.object(runner_module.auto_pykrx_eod_scheduler, 'stop', AsyncMock(side_effect=stop_scheduler)))
            stack.enter_context(patch.object(runner, '_run_pending_session_cleanup', AsyncMock()))
            for name in (
                '_start_monitor_learning_if_due', '_start_market_news_collect_if_due',
                '_start_overtime_ranking_capture_if_due', '_start_portfolio_equity_capture_if_due',
                '_daily_coverage_audit_due', '_daily_bar_reconciliation_due', '_agent_improvement_loop_due',
            ):
                stack.enter_context(patch.object(runner, name, return_value=False))
            stack.enter_context(patch.object(runner_module, 'refresh_master_if_due'))
            stack.enter_context(patch.object(runner_module.market_snapshot_service, 'refresh_market_snapshot_if_due', AsyncMock()))
            stack.enter_context(patch.object(runner_module.portfolio_summary_service, 'refresh_portfolio_summary_if_due', AsyncMock()))
            stack.enter_context(patch.object(runner_module.trading_order_reconciliation_service, 'run_periodic_if_due', AsyncMock()))
            stack.enter_context(patch.object(runner_module.signal_decider_next_open_execution_service, 'refresh_plan_if_due'))
            integration = runner_module.signal_decider_exec_integration_service
            stack.enter_context(patch.object(integration, 'should_delegate_execution', return_value=True))
            stack.enter_context(patch.object(integration, 'should_manage_delegated_authority', return_value=False))
            dispatch = stack.enter_context(patch.object(integration, 'dispatch_next_open_plan', AsyncMock(return_value={'summary': {'delegated_to_exec': True}})))
            quantities = stack.enter_context(patch.object(integration, 'refresh_core_quantities_if_due', AsyncMock(return_value={'status': 'completed'})))
            readback = stack.enter_context(patch.object(integration, 'schedule_signal_decider_exec_readback_refresh', return_value={'refresh': {'status': 'scheduled'}}))
            local_buy = stack.enter_context(patch.object(runner_module.signal_decider_next_open_execution_service, 'run_market_open_execution_if_due', AsyncMock()))
            local_sell = stack.enter_context(patch.object(runner_module.signal_decider_intraday_auto_sell_service, 'run_intraday_auto_sell_if_due', AsyncMock()))
            stack.enter_context(patch.object(runner_module.asyncio, 'sleep', side_effect=poll))
            try:
                await runner.start()
                await asyncio.wait_for(tick_finished.wait(), timeout=1)
                await original_sleep(0)
                handoff_ticks = ticks - (end_state is not None)
                self.assertEqual(dispatch.await_count, handoff_ticks)
                self.assertEqual(quantities.await_count, handoff_ticks)
                expected_dispatch = {
                    'target_trade_date': '2026-12-07', 'refresh_plan': False,
                    'trigger': 'preopen_exec_dispatch' if state == 'PREOPEN' else 'market_open_exec_dispatch',
                }
                self.assertTrue(all(call.kwargs == expected_dispatch for call in dispatch.await_args_list))
                self.assertTrue(all(call.kwargs == {'target_trade_date': '2026-12-07'} for call in quantities.await_args_list))
                self.assertEqual(readback.call_count, handoff_ticks if state == 'OPEN' else 0)
                if state == 'OPEN':
                    readback.assert_called_with(
                        target_trade_date='2026-12-07', trigger='market_open_scheduler',
                        timeout_seconds=BACKGROUND_RUNNER_STEP_TIMEOUT_SECONDS,
                    )
                local_buy.assert_not_awaited()
                local_sell.assert_not_awaited()
                if end_state is None:
                    daily_schedule.assert_not_awaited()
                else:
                    daily_schedule.assert_awaited_once_with(expected_market_state=end_state)
                inspect_preopen = state == 'PREOPEN' and not active
                if inspect_preopen:
                    inspection.assert_awaited_once_with(expected_market_state=state)
                else:
                    inspection.assert_not_called()
                    self.assertEqual(inspected_tasks, [None] * ticks)
                if stalled and inspect_preopen:
                    self.assertIsNotNone(inspected_tasks[0])
                    self.assertIs(inspected_tasks[0], inspected_tasks[-1])
                    self.assertFalse(inspected_tasks[0].done())
                await runner.stop()
                if stalled and inspect_preopen:
                    self.assertTrue(inspected_tasks[0].cancelled())
                    self.assertEqual(events, ['inspection_cancelled', 'scheduler_stopped'])
            finally:
                runner._running = False
                pending = [runner._task, *runner._async_step_tasks.values(), *runner._blocking_step_tasks.values()]
                for task in pending:
                    if task is not None and not task.done():
                        task.cancel()
                await asyncio.gather(*(task for task in pending if task is not None), return_exceptions=True)

    async def test_every_recovery_disposition_keeps_delegated_handoff_independent(self):
        for state in ('PREOPEN', 'OPEN'):
            for disposition in RecoveryOnlyScheduleDisposition:
                with self.subTest(state=state, disposition=disposition):
                    await self._exercise(state, disposition)

    async def test_active_recovery_and_inspection_failure_do_not_gate_handoff(self):
        for state in ('PREOPEN', 'OPEN'):
            with self.subTest(state=state, active=True):
                await self._exercise(state, active=True)
            with self.subTest(state=state, inspection_failure=True):
                await self._exercise(state, RuntimeError('recovery inspection unavailable'))

    async def test_stalled_inspection_spans_ticks_once_and_cannot_outlive_stop(self):
        for state in ('PREOPEN', 'OPEN'):
            with self.subTest(state=state):
                await self._exercise(state, ticks=2, stalled=True)

    async def test_stalled_live_inspection_cannot_starve_later_daily_scheduling(self):
        for state in ('PREOPEN', 'OPEN'):
            for end_state in ('CLOSED', 'WEEKEND', 'HOLIDAY'):
                with self.subTest(state=state, end_state=end_state):
                    await self._exercise(state, ticks=2, stalled=True, end_state=end_state)
