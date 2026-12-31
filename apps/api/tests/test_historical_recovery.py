import asyncio
from datetime import datetime
from unittest.mock import patch

import pytest

from app.eod import historical_recovery as history
from app.market.clock import KST, MarketState
from app.repositories.eod_run_repository import AutoEODRecoveryTarget

LATEST = '2026-12-18'
NOW = datetime(2026, 12, 19, 3, 0, tzinfo=KST)


@pytest.fixture
def maintenance():
    market = MarketState(
        market='KRX', state='WEEKEND', is_trading_day=False, is_open=False,
        server_time=NOW.isoformat(), session_open_at=None, session_close_at=None,
        latest_valid_trading_date=LATEST,
    )
    latest = {
        'status': 'completed', 'trade_date': LATEST, 'symbols_total': 2,
        'symbols_succeeded': 2, 'symbols_failed': 0,
    }
    with (
        patch('app.market.clock.get_market_state', return_value=market) as clock,
        patch('app.eod.auto_pykrx._oldest_recovery_window_date', return_value='2026-12-14'),
        patch('app.repositories.eod_run_repository.load_latest_eod_collection_run', return_value=latest),
        patch('app.repositories.eod_run_repository.load_oldest_outstanding_auto_eod_recovery_target',
              side_effect=[AutoEODRecoveryTarget('2026-12-14', 617), None]) as inspect,
        patch('app.eod.pykrx_backfill.PYKRX_BACKFILL_SERVICE.run_daily_pipeline_if_due',
              return_value={'status': 'completed'}) as dispatch,
        patch('app.core.settings.settings.eod_auto_pykrx_enabled', True),
        patch('app.core.settings.settings.eod_auto_pykrx_markets', 'KOSPI,KOSDAQ'),
    ):
        yield market, latest, clock, inspect, dispatch


def test_repair_one_older_numeric_target_with_exact_lineage(maintenance):
    _, _, _, inspect, dispatch = maintenance
    history.repair_one(LATEST)
    assert [call.kwargs for call in inspect.call_args_list] == [
        {'on_or_after': '2026-12-14', 'on_or_before': '2026-12-17', 'numeric_only': True, 'skip_deferred_audits': True},
        {'on_or_after': LATEST, 'on_or_before': LATEST, 'numeric_only': True, 'skip_deferred_audits': True},
    ]
    dispatch.assert_called_once_with(
        market_date='2026-12-14', recovery_eod_run_id=617, point_in_time_recovery=True,
        markets=('KOSPI', 'KOSDAQ'), trigger='auto_close_scheduler', refresh_universe=False,
    )


@pytest.mark.parametrize('cancel', [False, True])
def test_interrupted_history_does_not_leave_a_worker(cancel):
    async def exercise():
        import sys

        child = await asyncio.create_subprocess_exec(sys.executable, '-c', 'import time; time.sleep(60)')
        try:
            with (
                patch('asyncio.create_subprocess_exec', return_value=child) as spawn,
                patch.object(history, '_BUDGET_SECONDS', 30 if cancel else 0.01),
            ):
                task = asyncio.create_task(history.run_historical_recovery(LATEST))
                await asyncio.sleep(0)
                if cancel:
                    task.cancel()
                with pytest.raises(asyncio.CancelledError if cancel else asyncio.TimeoutError):
                    await task
                assert child.returncode is not None
                assert spawn.call_args.args == (sys.executable, '-m', 'app.eod.historical_recovery', LATEST)
                assert spawn.call_args.kwargs['env']['DB_MAX_OVERFLOW'] == '0'
        finally:
            if child.returncode is None:
                child.kill()
                await child.wait()

    asyncio.run(exercise())


@pytest.mark.parametrize('target', [
    None,
    AutoEODRecoveryTarget(LATEST, 625),
    AutoEODRecoveryTarget('2026-12-13', 616),
    AutoEODRecoveryTarget('2026-12-14', 0),
])
def test_worker_rejects_target_outside_exact_older_scope(maintenance, target):
    _, _, _, inspect, dispatch = maintenance
    inspect.side_effect = [target]
    history.repair_one(LATEST)
    dispatch.assert_not_called()


@pytest.mark.parametrize('updates', [
    {'status': 'running'}, {'symbols_failed': 1}, {'symbols_total': 3},
    {'trade_date': '2026-12-17'}, {'symbols_total': 0, 'symbols_succeeded': 0},
])
def test_incomplete_or_superseded_current_session_has_priority(maintenance, updates):
    _, latest, _, _, dispatch = maintenance
    latest.update(updates)
    history.repair_one(LATEST)
    dispatch.assert_not_called()


def test_current_numeric_gap_takes_precedence_after_discovery(maintenance):
    _, _, _, inspect, dispatch = maintenance
    inspect.side_effect = [AutoEODRecoveryTarget('2026-12-14', 617), AutoEODRecoveryTarget(LATEST, 625)]
    history.repair_one(LATEST)
    dispatch.assert_not_called()


@pytest.mark.parametrize('state', ['PREOPEN', 'OPEN'])
def test_session_transition_during_discovery_stops_writes(maintenance, state):
    from dataclasses import replace

    market, _, clock, _, dispatch = maintenance
    clock.side_effect = [market, replace(market, state=state, is_open=state == 'OPEN')]
    history.repair_one(LATEST)
    dispatch.assert_not_called()


@pytest.mark.parametrize(('time', 'expected'), [('20:09', False), ('20:10', True), ('23:44', False)])
def test_closed_session_observes_finality_and_midnight_guard(maintenance, time, expected):
    market, _, _, _, dispatch = maintenance
    market.is_trading_day = True
    market.state = 'CLOSED'
    market.server_time = f'{LATEST}T{time}:00+09:00'
    market.session_close_at = f'{LATEST}T15:30:00+09:00'
    with patch('app.core.settings.settings.eod_auto_pykrx_after_close_minutes', 280):
        history.repair_one(LATEST)
    assert dispatch.called is expected


def test_market_clock_must_confirm_requested_session(maintenance):
    market, _, _, inspect, dispatch = maintenance
    market.latest_valid_trading_date = '2026-12-17'
    history.repair_one(LATEST)
    inspect.assert_not_called()
    dispatch.assert_not_called()


def test_disabled_maintenance_skips_calendar_and_db(maintenance):
    _, _, clock, inspect, dispatch = maintenance
    with patch('app.core.settings.settings.eod_auto_pykrx_enabled', False):
        history.repair_one(LATEST)
    clock.assert_not_called()
    inspect.assert_not_called()
    dispatch.assert_not_called()


@pytest.mark.parametrize(('time', 'remaining'), [('15:59', 0), ('17:55', 300), ('18:00', 0)])
def test_gap_fill_parent_enforces_real_wall_clock_deadline(time, remaining):
    now = datetime.fromisoformat(f'{LATEST}T{time}:00+09:00')

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now.astimezone(tz)

    with patch.object(history, 'datetime', Clock), patch.object(history, '_run_bounded_worker') as run:
        asyncio.run(history.run_gap_fill_worker(now.date()))
        if remaining:
            run.assert_awaited_once_with('--gap-fill', LATEST, timeout=remaining)
        else:
            run.assert_not_called()
