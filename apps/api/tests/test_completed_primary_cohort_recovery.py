from contextlib import ExitStack, nullcontext
from copy import deepcopy
from datetime import date, datetime, timezone
from unittest.mock import patch

import pytest

from app.eod.daily_pipeline_stages import DailyPipelineStageService
from app.eod.pykrx_backfill import (
    AUTO_EOD_PIPELINE_ENTRYPOINT,
    AUTO_FOLLOWUP_RECOVERY_TRIGGER,
    PykrxBackfillService,
    PykrxSymbol,
    _completed_primary_followup_cohort,
    _resolve_followup_stage_debt_state,
    _validated_followup_stage_debt_state,
    _advance_followup_stage_debt_state,
)
from app.eod.pykrx_pipeline_runner import (
    AUTO_DAILY_TRACKED_STAGE_ORDER,
    FACTOR_FOLLOWUP_STAGE_ORDER,
)
from app.eod.scope_outcomes import build_exact_symbol_scope_outcome
from tests.test_auto_pykrx import _stored_daily_universe_snapshot
from tests.test_daily_pipeline_stages import (
    _completed_feedback_result,
    _next_open_completion_result,
    _terminal_decider_completion_proof,
)
from tests.test_pipeline_gap_recovery import _exact_result


DAY = '2026-12-09'
CUTOFF = datetime(2026, 12, 9, 13, 30, tzinfo=timezone.utc)


def completed_primary(*, size=7):
    membership = [f'{number:06d}' for number in range(1, size + 1)]
    cohort, debt = membership[:-3], membership[-3:]
    stages = {stage: {'status': 'completed'} for stage in AUTO_DAILY_TRACKED_STAGE_ORDER}
    for stage in ('fundamentals_daily_refresh', 'piotroski_filter',
                  *FACTOR_FOLLOWUP_STAGE_ORDER, 'signal_features'):
        version = {
            'fundamentals_daily_refresh': 'dart_fundamentals_scope_outcomes_v1',
            'piotroski_filter': 'piotroski_scope_outcomes_v1',
            'signal_features': 'signal_features_scope_outcomes_v1',
        }.get(stage, 'factor_scope_outcomes_v1')
        result = _exact_result(
            selected=membership if stage == 'fundamentals_daily_refresh' else cohort,
            successful=cohort,
            retry_debt=debt if stage == 'fundamentals_daily_refresh' else [],
            version=version, stage_id=stage, market_date=DAY,
            publication_symbols=cohort if stage == 'signal_features' else membership,
        )
        stages[stage] = {'status': result['status'], 'details': {'result_summary': result}}
    role_scope = cohort[:min(120, len(cohort))]
    summary = _completed_feedback_result(symbols=role_scope, cutoff_at=CUTOFF)
    summary_proof = DailyPipelineStageService._build_feedback_completion_scope_proof(
        summary, invocation_symbols=None,
    )
    decider_proof = _terminal_decider_completion_proof(symbols=role_scope, cutoff_at=CUTOFF)
    plan = _next_open_completion_result(
        parent_run_id=decider_proof['source_run_id'], completed_symbols=role_scope,
    )
    plan_proof = DailyPipelineStageService._build_next_open_completion_scope_proof(
        plan, parent_scope_proof=decider_proof,
    )
    for stage, result, proof, source in (
        ('agent_feedback_summaries', summary, summary_proof,
         {'agent_feedback_run_id': 'summary-run'}),
        ('signal_decider', {'status': 'completed', 'run_id': decider_proof['source_run_id']},
         decider_proof, {'agent_feedback_run_id': decider_proof['source_run_id']}),
        ('next_open_execution_plan', plan, plan_proof,
         {'parent_signal_decider_run_id': decider_proof['source_run_id'],
          'source_summary_run_id': 'summary-run'}),
    ):
        assert proof is not None
        stages[stage] = {
            'status': 'completed', 'completed_at': '2026-12-09T19:23:11+00:00',
            'source_run_ids': {'eod_run_id': 614, **source},
            'details': {'result_summary': result, 'completion_scope_proof': proof},
        }
    primary = {
        'id': 707, 'market_date': DAY, 'trigger': 'auto_close_scheduler',
        'status': 'partial', 'completed_at': '2026-12-09T19:23:11+00:00',
        'run_metadata': {
            'entrypoint': AUTO_EOD_PIPELINE_ENTRYPOINT, 'mode': 'daily_auto',
            'resolved_stages': list(AUTO_DAILY_TRACKED_STAGE_ORDER),
            'eod_collection_run_id': 614, 'symbols': [],
        },
        'stages': stages,
    }
    eod = {
        'id': 614, 'trade_date': DAY, 'trigger': 'auto_close_scheduler',
        'status': 'completed', 'symbols_total': size, 'symbols_succeeded': size,
        'symbols_failed': 0,
        'run_metadata': {
            'daily_pipeline_run_id': 707, 'markets': ['KOSPI'],
            'requested_symbols': membership, 'failed_symbols': [],
            'unattempted_symbols': [], 'stage_progress': deepcopy(stages),
            'universe_snapshot': _stored_daily_universe_snapshot(
                [PykrxSymbol(symbol, 'KOSPI', symbol) for symbol in membership],
                market_date=DAY,
            ),
            'followup_admission_scope_outcome': build_exact_symbol_scope_outcome(
                manifest_version='auto_eod_followup_admission_scope_outcomes_v1',
                selected_symbols=membership, successful_symbols=membership,
                retry_debt_symbols=[],
            ),
        },
    }
    feedback = {
        'run_id': 'summary-run', 'market_date': DAY, 'status': 'completed',
        'completed_count': len(role_scope) * 3, 'failed_count': 0,
        'request_payload': {
            'requested_symbols': cohort, 'roles': list(summary['roles']),
            'knowledge_cutoff_at': CUTOFF.isoformat(), 'fs_div': 'CFS',
            # Requests retain ranking order; persisted completion proofs sort identities.
            'role_symbol_scopes': {
                role: list(reversed(scope)) for role, scope in
                summary['progress']['summary']['role_symbol_scopes'].items()
            },
        },
    }
    return primary, eod, feedback, debt


@pytest.mark.parametrize('restarted', [False, True])
@pytest.mark.parametrize('scheduled', [False, True])
@pytest.mark.parametrize('invalid', [
    None, 'digest', 'cutoff', 'missing', 'fs_div', 'missing_stage', 'unknown_stage', 'unfinished',
])
def test_completed_primary_cohort_retries_only_three_dart_failures(restarted, scheduled, invalid):
    primary, eod, feedback, debt = completed_primary(size=2770)
    latest = primary
    if restarted:
        latest = {
            'id': 709, 'market_date': DAY, 'trigger': AUTO_FOLLOWUP_RECOVERY_TRIGGER,
            'status': 'interrupted',
            'run_metadata': {
                'reused_eod_collection_run_id': 614,
                'resolved_stages': ['agent_feedback_summaries', 'signal_decider',
                                    'next_open_execution_plan'],
                'symbols': eod['run_metadata']['requested_symbols'][:-3],
            },
            'stages': {'agent_feedback_summaries': {'status': 'interrupted'}},
        }
    role_scope = primary['stages']['agent_feedback_summaries']['details']['completion_scope_proof']['scope_symbols']
    if invalid == 'digest':
        primary['stages']['agent_feedback_summaries']['details']['completion_scope_proof']['proof_digest'] = 'corrupt'
    elif invalid == 'cutoff':
        feedback['request_payload']['knowledge_cutoff_at'] = '2026-12-09T19:42:25+00:00'
    elif invalid == 'fs_div':
        feedback['request_payload']['fs_div'] = []
    elif invalid == 'missing':
        feedback = None
    elif invalid == 'missing_stage':
        primary['status'] = 'completed'
        del primary['stages']['signal_decider']
    elif invalid == 'unknown_stage':
        primary['stages']['signal_decider']['status'] = 'unknown'
    elif invalid == 'unfinished':
        for stage in ('agent_feedback_summaries', 'signal_decider', 'next_open_execution_plan'):
            primary['stages'][stage] = {'status': 'blocked'}
    with ExitStack() as stack:
        def mock(target, *args, **kwargs):
            return stack.enter_context(patch(target, *args, **kwargs))
        mock('app.eod.pykrx_backfill._current_krx_calendar_date',
             return_value=date(2026, 12, 10))
        mock('app.eod.pykrx_backfill.daily_pipeline_run_state_service.get_latest_run_for_context',
             side_effect=lambda **kw: latest if kw.get('triggers') else primary)
        mock('app.eod.pykrx_backfill.daily_pipeline_run_state_service.get_run', return_value=primary)
        mock('app.eod.pykrx_backfill.agent_context_feedback_run_state_service.get_run',
             return_value=feedback)
        mock('app.eod.pykrx_backfill.resolve_latest_completed_summary_knowledge_cutoff',
             return_value={'ready': True, 'source_run_id': 'summary-run',
                           'knowledge_cutoff_at': CUTOFF,
                           'requested_symbols': list(role_scope)})
        mock('app.eod.pykrx_backfill.daily_pipeline_run_state_service.count_runs', return_value=0)
        mock('app.eod.pykrx_backfill.update_eod_collection_run_progress')
        execute = mock('app.eod.daily_pipeline_stages.daily_pipeline_stage_service.run',
                       return_value={'status': 'partial', 'pipeline_run_id': 710})
        service = PykrxBackfillService()
        if scheduled:
            mock('app.eod.pykrx_backfill.advisory_eod_collection_lock',
                 side_effect=lambda **_: nullcontext(True))
            mock('app.eod.pykrx_backfill.load_exact_automatic_daily_eod_collection_run',
                 return_value=eod)
            stack.enter_context(patch.object(service, 'resolve_latest_trade_date', return_value=DAY))
            stack.enter_context(patch.object(service, 'reconcile_latest_daily_run_status', return_value=eod))
            result = service.run_daily_pipeline_if_due(
                market_date=DAY, markets=('KOSPI',), trigger='auto_close_scheduler',
                recovery_eod_run_id=614,
            )
        else:
            result = service._resume_auto_daily_followups_if_due(
                market_date=DAY, latest_available_trade_date=DAY, latest_eod_run=eod,
                markets=('KOSPI',), point_in_time_recovery=True,
            )
    # Scheduled repair owns only the three proven DART gaps. Missing or
    # corrupted agent evidence can neither block those nor start an agent.
    if not scheduled and invalid == 'unfinished':
        assert result['followup_recovery']['stages'] == [
            'agent_feedback_summaries', 'signal_decider', 'next_open_execution_plan',
        ]
        assert execute.call_args.kwargs['symbols'] == eod['run_metadata']['requested_symbols'][:-3]
        return
    if not scheduled and invalid:
        assert not execute.called
        assert result['reason'] == 'followup_completed_primary_authority_unavailable'
        assert result['followup_recovery']['stage_debt_preserved'] is True
        return
    assert execute.called, (result.get('reason'), result.get('followup_recovery'))
    assert result['followup_recovery']['stages'] == ['fundamentals_daily_refresh']
    execute.assert_called_once()
    request = execute.call_args.kwargs
    assert request['stages'] == ['fundamentals_daily_refresh']
    assert 'inherited_feedback_retry_config' not in request
    assert request['symbols'] == debt
    assert request['reuse_existing_feedback'] is True
    assert request['recovery_stage_scope_outcome']['retry_debt_stock_codes'] == debt
    resolved = DailyPipelineStageService().validate_run_request(
        market_date=DAY, stages=request['stages'],
        resume_from_stage=request['resume_from_stage'],
    )
    assert resolved['resolved_stages'] == ['fundamentals_daily_refresh']


@pytest.mark.parametrize('invalid', [
    'date', 'eod_lineage', 'summary_digest', 'decider_digest', 'plan_digest',
    'source_run', 'source_cutoff', 'source_scope', 'plan_parent', 'publication',
])
def test_completed_primary_requires_exact_source_and_completion_authority(invalid):
    primary, eod, feedback, _ = completed_primary()
    state = _resolve_followup_stage_debt_state(
        market_date=DAY, eod_collection_run_id=614,
        latest_eod_metadata=eod['run_metadata'], stage_rows=primary['stages'],
        incomplete_stages=['fundamentals_daily_refresh'], latest_pipeline_run=primary,
    )['state']
    if invalid == 'date':
        primary['market_date'] = '2026-12-08'
    elif invalid == 'eod_lineage':
        primary['run_metadata']['eod_collection_run_id'] = 613
    elif invalid.endswith('_digest'):
        stage = {'summary_digest': 'agent_feedback_summaries',
                 'decider_digest': 'signal_decider',
                 'plan_digest': 'next_open_execution_plan'}[invalid]
        primary['stages'][stage]['details']['completion_scope_proof']['proof_digest'] = 'corrupt'
    elif invalid == 'source_run':
        feedback['run_id'] = 'unrelated-summary'
    elif invalid == 'source_cutoff':
        feedback['request_payload']['knowledge_cutoff_at'] = '2026-12-09T19:42:25+00:00'
    elif invalid == 'source_scope':
        feedback['request_payload']['requested_symbols'] = ['999999']
    elif invalid == 'plan_parent':
        primary['stages']['next_open_execution_plan']['source_run_ids']['source_summary_run_id'] = 'unrelated-summary'
    elif invalid == 'publication':
        primary['stages']['signal_features']['details']['result_summary']['scope_finalization']['exact_membership_sha256'] = 'corrupt'
    with patch('app.eod.pykrx_backfill.agent_context_feedback_run_state_service.get_run',
               return_value=feedback):
        assert _completed_primary_followup_cohort(
            pipeline_run=primary, latest_eod_run=eod, state=state,
        ) is None


def recovered_debt_state(primary, eod):
    state = _resolve_followup_stage_debt_state(
        market_date=DAY, eod_collection_run_id=614,
        latest_eod_metadata=eod['run_metadata'], stage_rows=primary['stages'],
        incomplete_stages=['fundamentals_daily_refresh'], latest_pipeline_run=primary,
    )['state']
    debt = eod['run_metadata']['requested_symbols'][-3:]
    changed = debt[:2]
    for index, stage in enumerate(('fundamentals_daily_refresh', 'piotroski_filter',
                                   *FACTOR_FOLLOWUP_STAGE_ORDER, 'signal_features')):
        version = {
            'fundamentals_daily_refresh': 'dart_fundamentals_scope_outcomes_v1',
            'piotroski_filter': 'piotroski_scope_outcomes_v1',
            'signal_features': 'signal_features_scope_outcomes_v1',
        }.get(stage, 'factor_scope_outcomes_v1')
        invocation = debt if stage == 'fundamentals_daily_refresh' else changed
        updated = _exact_result(
            selected=invocation, successful=changed,
            retry_debt=debt[-1:] if stage == 'fundamentals_daily_refresh' else [],
            version=version, stage_id=stage, market_date=DAY,
            publication_symbols=invocation,
        )
        state = _advance_followup_stage_debt_state(
            state, stage_id=stage, invocation_symbols=invocation,
            stage_result={'status': updated['status'], 'result': updated},
            recovery_pipeline_run_id=710 + index,
        )
        assert state is not None, stage
    state = _validated_followup_stage_debt_state(
        state, market_date=DAY, eod_collection_run_id=614,
        parent_symbols=eod['run_metadata']['requested_symbols'],
        publication_symbols=eod['run_metadata']['requested_symbols'],
    )
    assert state is not None
    return state, changed, debt[-1:]


def test_newly_recovered_publications_preserve_consumed_primary_symbols():
    primary, eod, feedback, _ = completed_primary()
    state, _, _ = recovered_debt_state(primary, eod)
    with patch('app.eod.pykrx_backfill.agent_context_feedback_run_state_service.get_run',
               return_value=feedback):
        assert _completed_primary_followup_cohort(
            pipeline_run=primary, latest_eod_run=eod, state=state,
        ) == feedback['request_payload']['requested_symbols']


def test_reconciled_new_suffix_keeps_primary_cohort_consumed_after_restart():
    primary, eod, feedback, _ = completed_primary()
    state, changed, debt = recovered_debt_state(primary, eod)
    eod['run_metadata']['followup_stage_debt'] = state
    latest = {
        'id': 750, 'market_date': DAY, 'trigger': AUTO_FOLLOWUP_RECOVERY_TRIGGER,
        'status': 'completed',
        'run_metadata': {
            'reused_eod_collection_run_id': 614, 'symbols': changed,
            'resolved_stages': ['agent_feedback_summaries', 'signal_decider',
                                'next_open_execution_plan'],
        },
        'stages': {stage: {'status': 'completed'} for stage in
                   ('agent_feedback_summaries', 'signal_decider', 'next_open_execution_plan')},
    }
    with (
        patch('app.eod.pykrx_backfill._current_krx_calendar_date', return_value=date(2026, 12, 10)),
        patch('app.eod.pykrx_backfill.daily_pipeline_run_state_service.get_latest_run_for_context', return_value=latest),
        patch('app.eod.pykrx_backfill.daily_pipeline_run_state_service.get_run', return_value=primary),
        patch('app.eod.pykrx_backfill.agent_context_feedback_run_state_service.get_run', return_value=feedback),
        patch('app.eod.pykrx_backfill.daily_pipeline_run_state_service.count_runs', return_value=0),
        patch('app.eod.pykrx_backfill.update_eod_collection_run_progress'),
        patch('app.eod.daily_pipeline_stages.daily_pipeline_stage_service.run',
              return_value={'status': 'partial', 'pipeline_run_id': 751}) as execute,
    ):
        result = PykrxBackfillService()._resume_auto_daily_followups_if_due(
            market_date=DAY, latest_available_trade_date=DAY, latest_eod_run=eod,
            markets=('KOSPI',), point_in_time_recovery=True,
        )
    assert result['followup_recovery']['stages'] == ['fundamentals_daily_refresh']
    assert execute.call_args.kwargs['symbols'] == debt
    assert eod['run_metadata']['followup_stage_debt_terminal_progression']['processed_stock_codes'] == changed
