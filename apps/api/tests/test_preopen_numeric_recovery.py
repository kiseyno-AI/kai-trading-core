from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from app.eod import pykrx_backfill as core
from app.eod.daily_pipeline_stages import daily_pipeline_stage_service
from tests.test_auto_pykrx import _stored_daily_universe_snapshot
from tests.test_pipeline_gap_recovery import SYMBOLS, _parent_admission_outcome

FRIDAY = '2026-12-18'
MONDAY = date(2026, 12, 21)
DUE = ('market_risk_filter', 'fundamentals_daily_refresh', 'signal_features')


@pytest.fixture
def preopen():
    market = SimpleNamespace(
        state='PREOPEN', is_open=False, is_trading_day=True, current_calendar_date=MONDAY.isoformat(),
        server_time='2026-12-21T08:10:00+09:00',
    )
    snapshot = _stored_daily_universe_snapshot(
        [core.PykrxSymbol(code, 'KOSPI', code) for code in SYMBOLS], market_date=FRIDAY,
    )
    eod = {
        'id': 625, 'trade_date': FRIDAY, 'status': 'completed',
        'symbols_total': 3, 'symbols_succeeded': 3, 'symbols_failed': 0,
        'run_metadata': {
            'markets': ['KOSPI'], 'requested_symbols': SYMBOLS,
            'followup_admission_scope_outcome': _parent_admission_outcome(),
            'universe_snapshot': {**snapshot, 'point_in_time': True, 'current_universe_mutated': False},
        },
    }
    stages = {stage: {'status': 'completed'} for stage in core.AUTO_DAILY_TRACKED_STAGE_ORDER
              if stage in core.AUTO_NUMERIC_RECOVERY_STAGES and stage != 'pykrx_enrichment'}
    for stage in (*DUE, 'intraday_snapshots', 'macro_context_refresh'):
        stages[stage].update(market_date=FRIDAY, pipeline_run_id=746, failed=0)
        stages[stage]['details'] = {'result_summary': {
            'triggered': False, 'status': 'skipped', 'skipped': True, 'safe_skip': True,
            'stage': stage, 'market_date': FRIDAY, 'reason': 'point_in_time_recovery_current_only_stage',
        }}
    completed = datetime.fromisoformat('2026-12-21T08:05:00+09:00')
    pipeline = {
        'id': 746, 'market_date': FRIDAY, 'trigger': core.AUTO_FOLLOWUP_RECOVERY_TRIGGER,
        'status': 'completed', 'completed_at': completed.isoformat(),
        'run_metadata': {
            'reused_eod_collection_run_id': 625, 'point_in_time_recovery': True,
            'resolved_stages': list(stages), 'symbols': SYMBOLS,
        },
        'stages': stages,
    }
    service = core.PykrxBackfillService()

    def resume(seconds=300):
        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return (completed + timedelta(seconds=seconds)).astimezone(tz)

        with patch.object(core, 'datetime', Clock):
            return service._resume_auto_daily_followups_if_due(
                market_date=FRIDAY, latest_available_trade_date=FRIDAY, latest_eod_run=eod,
                markets=('KOSPI',), point_in_time_recovery=True, numeric_only=True,
                provider_admission_fence_owned=True,
            )

    with (
        patch.object(core, '_current_krx_calendar_date', return_value=MONDAY),
        patch('app.eod.pykrx_pipeline_runner.get_market_state', return_value=market),
        patch('app.eod.pykrx_pipeline_runner.previous_krx_trading_date',
              return_value=date.fromisoformat(FRIDAY)) as previous,
        patch.object(core.daily_pipeline_run_state_service, 'get_latest_run_for_context', return_value=pipeline),
        patch.object(core.daily_pipeline_run_state_service, 'count_runs', return_value=1) as attempts,
        patch.object(daily_pipeline_stage_service, 'run', return_value={'status': 'partial'}) as run,
        patch.object(service, '_run_market_data_pipeline', side_effect=AssertionError),
    ):
        yield resume, stages, market, previous, attempts, run, eod


@pytest.mark.parametrize('already_done', [None, *DUE])
def test_exact_preopen_retries_only_due_numeric_skips_after_backoff(preopen, already_done):
    resume, stages, _, _, _, run, _ = preopen
    if already_done:
        stages[already_done] = {'status': 'completed'}
    assert resume(299)['reason'] == 'followup_recovery_backoff'
    run.assert_not_called()
    resume()
    run.assert_called_once()
    request = run.call_args.kwargs
    expected = [stage for stage in DUE if stage != already_done]
    assert request['stages'] == expected
    assert request['resume_from_stage'] == expected[0]
    validated = daily_pipeline_stage_service.validate_run_request(
        market_date=FRIDAY, stages=request['stages'], resume_from_stage=request['resume_from_stage'],
        include_provider_dependency_closure=False,
    )
    assert validated['resolved_stages'] == expected
    assert request['symbols'] == request['exact_membership_symbols'] == SYMBOLS
    assert request['point_in_time_recovery'] and not request['force']
    assert request['reused_eod_collection_run_id'] == 625


@pytest.mark.parametrize('reason', ['open', 'switched_open', 'earlier_session'])
def test_late_or_stale_safety_skips_stay_skipped(preopen, reason):
    resume, _, market, previous, attempts, run, _ = preopen

    def open_market(**kwargs):
        market.state = 'OPEN'
        market.is_open = True
        return 1

    if reason == 'open':
        open_market()
    elif reason == 'switched_open':
        attempts.side_effect = open_market
    else:
        previous.return_value = date(2026, 12, 17)
    resume()
    run.assert_not_called()


@pytest.mark.parametrize('key', ['market_date', 'pipeline_run_id'])
def test_preopen_requires_persisted_stage_identity(preopen, key):
    resume, stages, _, _, _, run, _ = preopen
    for stage in DUE:
        del stages[stage][key]
    resume()
    run.assert_not_called()


@pytest.mark.parametrize('key', ['requested_symbols', 'symbols_total'])
def test_preopen_requires_exact_eod_membership(preopen, key):
    resume, _, _, _, _, run, eod = preopen
    if key == 'symbols_total':
        eod[key] += 1
    else:
        eod['run_metadata'][key] = SYMBOLS[:-1]
    resume()
    run.assert_not_called()


def test_preopen_does_not_replay_a_skip_for_another_session(preopen):
    resume, stages, _, _, _, run, _ = preopen
    stages['market_risk_filter']['details']['result_summary']['market_date'] = '2026-12-17'
    resume()
    assert run.call_args.kwargs['stages'] == list(DUE[1:])
