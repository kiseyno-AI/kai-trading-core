import asyncio
from datetime import date, datetime, timedelta
from unittest.mock import AsyncMock, patch

import pytest

from app.eod import auto_pykrx as auto
from app.market.clock import KST, MarketState
from app.repositories.eod_run_repository import AutoEODRecoveryTarget


def closed():
    now = datetime.now(KST)
    return MarketState(
        market='KRX', state='CLOSED', is_open=False, is_trading_day=True,
        server_time=now.isoformat(), session_open_at=None,
        session_close_at=(now - timedelta(minutes=300)).isoformat(),
        latest_valid_trading_date=now.date().isoformat(),
    )


def test_failed_historical_discovery_cannot_prevent_fresh_close():
    async def check():
        market = closed()
        today = market.server_time[:10]
        scheduler = auto.AutoPykrxEODScheduler()

        def discover(*, on_or_after, on_or_before, numeric_only):
            if on_or_after != today or on_or_before != today:
                raise RuntimeError('unreadable historical evidence')
            assert numeric_only
            return None

        with (
            patch.object(auto, 'async_get_market_state', return_value=market),
            patch.object(auto, '_oldest_recovery_window_date', side_effect=RuntimeError('history unavailable')),
            patch.object(auto, 'load_oldest_outstanding_auto_eod_recovery_target', side_effect=discover),
            patch.object(scheduler, '_run_scheduled_daily_pipeline', new=AsyncMock()) as run,
        ):
            await scheduler.schedule_daily_pipeline_if_due(expected_market_state='CLOSED')
            if scheduler._task:
                await scheduler._task
        run.assert_awaited_once_with(today, markets=('KOSPI', 'KOSDAQ'))

    asyncio.run(check())


@pytest.mark.parametrize('failure', [False, True])
def test_stalled_or_failed_history_does_not_own_latest_status_or_preopen(failure):
    async def check():
        started = asyncio.Event()
        stopped = asyncio.Event()

        async def maintenance(latest):
            assert latest == '2026-12-18'
            started.set()
            try:
                if failure:
                    raise RuntimeError('historical worker unavailable')
                await asyncio.Event().wait()
            finally:
                stopped.set()

        scheduler = auto.AutoPykrxEODScheduler(historical_recovery=maintenance)
        weekend = MarketState(
            market='KRX', state='WEEKEND', is_open=False, is_trading_day=False,
            server_time='2026-12-19T10:00:00+09:00', session_open_at=None,
            session_close_at=None, latest_valid_trading_date='2026-12-18',
        )
        previous = date(2026, 12, 18)
        preopen = MarketState(
            market='KRX', state='PREOPEN', is_open=False, is_trading_day=True,
            server_time='2026-12-21T08:10:00+09:00', session_open_at=None, session_close_at=None,
        )

        def discover(*, skip_deferred_audits=False, **kwargs):
            assert kwargs['on_or_before'] == kwargs['on_or_after'] == previous.isoformat()
            return None if skip_deferred_audits else AutoEODRecoveryTarget(previous.isoformat(), 625)

        with (
            patch.object(auto, 'async_get_market_state', return_value=weekend) as market,
            patch.object(auto, 'async_previous_krx_trading_date', return_value=previous),
            patch.object(auto, '_oldest_recovery_window_date', side_effect=AssertionError('history scan')),
            patch.object(auto, 'load_oldest_outstanding_auto_eod_recovery_target', side_effect=discover),
            patch.object(auto, 'load_latest_eod_collection_run', return_value={
                'id': 625, 'status': 'completed', 'symbols_failed': 0, 'symbols_total': 2772,
                'symbols_succeeded': 2772, 'trigger': 'auto_close_scheduler',
                'run_metadata': {'mode': 'daily_auto'},
            }),
            patch.object(auto.PYKRX_BACKFILL_SERVICE, 'run_daily_pipeline_if_due',
                         return_value={'status': 'completed'}) as run,
        ):
            await scheduler.schedule_daily_pipeline_if_due(expected_market_state='WEEKEND')
            await asyncio.wait_for(started.wait(), timeout=1)
            assert not scheduler.state.active_task and scheduler.state.last_reason == 'already_completed'
            await scheduler.schedule_daily_pipeline_if_due(expected_market_state='WEEKEND')
            market.return_value = preopen
            result = await scheduler.schedule_recovery_if_due(expected_market_state='PREOPEN')
            assert result == auto.RecoveryOnlyScheduleDisposition.DUE_STARTED
            await scheduler._task
            assert run.call_count == 1
            assert run.call_args.kwargs['recovery_eod_run_id'] == 625
            assert scheduler.state.last_status == 'completed'
            await scheduler.stop()
            assert stopped.is_set()

    asyncio.run(check())


@pytest.mark.parametrize('reason', ['already_completed', 'followup_recovery_dart_audit_ambiguous'])
def test_history_never_delays_next_close_or_replaces_its_backoff(reason):
    async def check():
        started = asyncio.Event()
        release = asyncio.Event()
        calls = []

        async def maintenance(latest):
            calls.append(latest)
            started.set()
            await release.wait()
            raise TimeoutError('old session is stalled')

        scheduler = auto.AutoPykrxEODScheduler(historical_recovery=maintenance)
        market = closed()
        today = market.server_time[:10]
        with (
            patch.object(auto, 'async_get_market_state', return_value=market),
            patch.object(auto, 'load_oldest_outstanding_auto_eod_recovery_target', return_value=None),
            patch.object(auto.PYKRX_BACKFILL_SERVICE, 'run_daily_pipeline_if_due', side_effect=[
                {'triggered': False, 'reason': reason, 'existing_run': {'status': 'completed'}},
                RuntimeError('PyKRX universe snapshot is incomplete for requested markets: KOSPI.'),
            ]) as run,
        ):
            await scheduler.schedule_daily_pipeline_if_due(expected_market_state='CLOSED')
            await scheduler._task
            assert scheduler.state.last_reason == reason
            await asyncio.wait_for(started.wait(), timeout=1)
            assert not scheduler.state.active_task
            await scheduler.schedule_daily_pipeline_if_due(expected_market_state='CLOSED')
            await asyncio.wait_for(scheduler._task, timeout=1)
            assert run.call_count == 2
            assert scheduler.state.preflight_failure_market_date == today
            before = scheduler.snapshot()
            release.set()
            await scheduler._history_task
            assert before == scheduler.snapshot()
            assert calls == [today]
            await scheduler.stop()

    asyncio.run(check())
