from datetime import date, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from app.eod import pykrx_backfill as core
from app.eod.daily_pipeline_stages import daily_pipeline_stage_service
from tests.test_auto_pykrx import _stored_daily_universe_snapshot
from tests.test_pipeline_gap_recovery import (
    SYMBOLS,
    _exact_result,
    _parent_admission_outcome,
)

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


@pytest.fixture
def closed_session(preopen):
    from app.eod import pykrx_pipeline_runner as runner

    resume, stages, market, previous, attempts, run, _ = preopen
    market.market = 'KRX'
    market.state = 'WEEKEND'
    market.is_trading_day = False
    market.server_time = '2026-12-19T05:00:00+09:00'
    market.current_calendar_date = '2026-12-19'
    market.latest_valid_trading_date = FRIDAY
    market.calendar_source = 'kis_chk_holiday'
    market.calendar_source_status = 'ok'
    market.calendar_source_error = None
    clock = datetime.fromisoformat(market.server_time)
    with patch('app.eod.finality.current_krx_datetime', return_value=clock):
        yield resume, market, previous, attempts, run, runner


@pytest.mark.parametrize('state', ['WEEKEND', 'HOLIDAY'])
def test_confirmed_closed_session_resumes_only_frozen_numeric_work(closed_session, state):
    resume, market, previous, _, run, _ = closed_session
    market.state = state
    resume()
    run.assert_called_once()
    request = run.call_args.kwargs
    assert request['stages'] == list(DUE)
    assert request['symbols'] == request['exact_membership_symbols'] == SYMBOLS
    assert request['point_in_time_recovery'] and not request['force']
    assert request['reused_eod_collection_run_id'] == 625
    assert request['provider_admission_fence_owned']
    previous.assert_called_with(date(2026, 12, 19), allow_fallback=False)


@pytest.mark.parametrize('change', [
    {'state': 'OPEN'}, {'is_open': True}, {'is_trading_day': True}, {'market': 'US'},
    {'calendar_source': 'exchange_calendars'}, {'calendar_source_status': 'fallback'},
    {'calendar_source_error': 'stale'}, {'latest_valid_trading_date': '2026-12-17'},
    {'current_calendar_date': '2026-12-20'}, {'server_time': '2026-12-20T08:00:00+09:00'},
    {'server_time': 'invalid'},
])
def test_closed_session_rejects_unconfirmed_or_stale_clock(closed_session, change):
    resume, market, _, _, run, _ = closed_session
    vars(market).update(change)
    resume()
    run.assert_not_called()


def test_closed_session_rechecks_before_launch_and_rejects_gaps(closed_session):
    resume, market, previous, attempts, run, _ = closed_session
    previous.side_effect = RuntimeError('holiday not verified')
    resume()
    run.assert_not_called()
    previous.side_effect = None
    previous.return_value = date(2026, 12, 17)
    resume()
    run.assert_not_called()
    previous.return_value = date.fromisoformat(FRIDAY)

    def close_window(**kwargs):
        market.state = 'OPEN'
        return 1

    attempts.side_effect = close_window
    resume()
    attempts.assert_called()
    run.assert_not_called()


def test_break_requires_linked_locked_stage_and_uses_stored_signals(closed_session):
    from app.eod import daily_pipeline_stages as stages

    _, market, _, _, _, runner = closed_session
    for stage_id in (*DUE, 'market_risk_snapshots', 'intraday_snapshots', 'macro_context_refresh'):
        assert runner.should_skip_point_in_time_current_only_stage(
            stage_id=stage_id, market_date=FRIDAY, market=market,
        )
    kwargs = dict(
        market_date=FRIDAY, symbols=SYMBOLS, markets=['KOSPI'], force=False,
        bypass_prerequisite_gate=False, fs_div='CFS', symbol_limit=None, symbol_offset=0,
        capture_limit=500, retry_cycles=None, feedback_max_cycles=3, feedback_outer_batch_size=20,
        reuse_existing_feedback=True, point_in_time_recovery=True,
        run_id=625, provider_admission_fence_owned=True, exact_scope_symbols=SYMBOLS,
    )
    ds = daily_pipeline_stage_service
    with (
        patch.object(stages, 'get_market_state', return_value=market),
        patch.object(ds, '_required_provider_blocked_stage_result', return_value=None),
        patch.object(stages.daily_signal_feature_service, 'refresh_for_market_date', side_effect=AssertionError),
        patch.object(stages.daily_signal_feature_service, 'rebuild_stored_owned_fallback_for_market_date',
                     return_value={'status': 'completed'}) as stored,
    ):
        for change in ({'run_id': None}, {'run_id': -1}, {'run_id': True},
                       {'provider_admission_fence_owned': False}, {'force': True},
                       {'exact_scope_symbols': None}, {'exact_scope_symbols': []}):
            assert ds._execute_stage('signal_features', **{**kwargs, **change})['safe_skip']
        for stage_id in ('market_risk_snapshots', 'intraday_snapshots', 'macro_context_refresh'):
            assert ds._execute_stage(stage_id, **kwargs)['safe_skip']
        assert ds._execute_stage('signal_features', **kwargs)['status'] == 'completed'
        stored.assert_called_once_with(market_date=FRIDAY, exact_symbols=SYMBOLS)


def _published_ranking(stage, symbols=SYMBOLS):
    return {
        'market_date': FRIDAY, 'pipeline_run_id': 746, 'status': 'completed', 'failed': 0,
        'result': _exact_result(
            selected=symbols, successful=symbols, retry_debt=[], stage_id=stage,
            version=('signal_features_scope_outcomes_v1' if stage == 'signal_features'
                     else 'factor_scope_outcomes_v1'), market_date=FRIDAY,
        ),
    }


@pytest.mark.parametrize('clock', ['preopen', 'closed_session'])
@pytest.mark.parametrize('risk_skipped', [True, False])
def test_late_quote_proof_invalidates_only_dependent_rankings(request, clock, risk_skipped):
    resume, stages, _, _, _, run, _ = request.getfixturevalue('preopen')
    request.getfixturevalue(clock)
    for stage in ('low_risk_factors', 'composite_factors', 'momentum_factors'):
        stages[stage] = _published_ranking(stage)
    if not risk_skipped:
        stages['market_risk_filter'].pop('details')
    resume()
    run.assert_called_once()
    args = run.call_args.kwargs
    expected = ['fundamentals_daily_refresh', 'signal_features']
    if risk_skipped:
        expected = ['market_risk_filter', 'fundamentals_daily_refresh',
                    'low_risk_factors', 'composite_factors', 'signal_features']
    assert args['stages'] == expected
    assert args['symbols'] == args['exact_membership_symbols'] == SYMBOLS
    resolved = daily_pipeline_stage_service.validate_run_request(
        market_date=FRIDAY, stages=args['stages'], resume_from_stage=args['resume_from_stage'],
        include_provider_dependency_closure=False,
    )
    assert resolved['resolved_stages'] == expected


@pytest.mark.parametrize('change', [{'market_date': '2026-12-17'}, {'pipeline_run_id': 745}])
def test_late_quote_recovery_does_not_borrow_rankings_from_another_run(preopen, change):
    resume, stages, _, _, _, run, _ = preopen
    for stage in ('low_risk_factors', 'composite_factors'):
        stages[stage] = _published_ranking(stage)
        stages[stage].update(change)
    resume()
    assert run.call_args.kwargs['stages'] == list(DUE)


@pytest.mark.parametrize('subset', ['low_risk_factors', 'composite_factors'])
def test_late_quote_recovery_cannot_expand_a_partial_ranking(preopen, subset):
    resume, stages, _, _, _, run, _ = preopen
    for stage in ('low_risk_factors', 'composite_factors'):
        stages[stage] = _published_ranking(stage, SYMBOLS[:1] if stage == subset else SYMBOLS)
    resume()
    selected = run.call_args.kwargs['stages']
    assert 'composite_factors' not in selected
    assert ('low_risk_factors' in selected) == (subset == 'composite_factors')


def test_verified_feature_snapshot_is_rebuilt_once_after_its_ranking_inputs(preopen):
    resume, stages, _, _, _, run, _ = preopen
    for stage in ('low_risk_factors', 'composite_factors', 'signal_features'):
        stages[stage] = _published_ranking(stage)
    resume()
    assert run.call_args.kwargs['stages'] == [
        'market_risk_filter', 'fundamentals_daily_refresh',
        'low_risk_factors', 'composite_factors', 'signal_features',
    ]
