from typing import Any
from unittest.mock import Mock

import pytest

from app.eod import pykrx_backfill as backfill
from app.eod.daily_pipeline_stages import daily_pipeline_stage_service
from app.eod.market_membership import (
    build_market_membership_snapshot,
    market_membership_sha256,
)
from app.eod.pykrx_enrichment_gate import (
    REQUIRED_EXEC_DECIDER_PYKRX_ENRICHMENT_CATEGORIES,
)
from app.eod.pykrx_pipeline_runner import (
    AUTO_DAILY_FOLLOWUP_STAGE_ORDER,
    AUTO_DAILY_TRACKED_STAGE_ORDER,
    AUTO_NUMERIC_RECOVERY_STAGES,
    _build_pykrx_invocation_scope_proof,
)
from app.eod.scope_outcomes import build_exact_symbol_scope_outcome

DAY = '2026-12-28'
CODES = ['000001', '000002', '000003']
NUMERIC = [s for s in AUTO_DAILY_TRACKED_STAGE_ORDER if s in AUTO_NUMERIC_RECOVERY_STAGES]
SUFFIX = [s for s in NUMERIC if s in AUTO_DAILY_FOLLOWUP_STAGE_ORDER]


def collection(child):
    requested = CODES[1:] if child else CODES
    stages = ['price_collection', *NUMERIC] if child else list(AUTO_DAILY_TRACKED_STAGE_ORDER)
    progress: dict[str, dict[str, Any]] = {s: {'status': 'completed'} for s in stages}
    for stage in AUTO_DAILY_FOLLOWUP_STAGE_ORDER:
        if stage in stages:
            progress[stage] = {
                'status': 'blocked', 'processed': 0, 'succeeded': 0, 'failed': 0, 'total': 0,
                'result_summary': {
                    'reason': ('inherited_' if child else '') + 'downstream_recovery_pending',
                    'triggered': False, 'market_date': DAY, 'stage': stage, 'status': 'blocked',
                },
            }
    if not child:
        progress['pykrx_enrichment'] = {
            'status': 'partial', 'failed_categories': ['investor_flow_symbol'],
            'downstream_preflight_status': 'waiting',
        }
    meta = {
        'mode': 'daily_auto', 'limited_run': False, 'markets': ['KOSPI'], 'daily_pipeline_run_id': 92 if child else 91,
        'universe_snapshot': {
            'source': 'pykrx', 'markets': ['KOSPI'], 'complete': True, 'latest_trade_date': DAY,
            'membership_basis': 'end_date_snapshot',
            'market_membership': build_market_membership_snapshot(
                symbols=[backfill.PykrxSymbol(code, 'KOSPI', code) for code in CODES], markets=['KOSPI'],
            ),
        },
        'stage_progress': progress, 'expected_daily_pipeline_stages': stages,
        'requested_symbols': requested, **_build_pykrx_invocation_scope_proof(requested),
        'failed_symbols': [] if child else CODES[1:], 'failed_symbols_count': 0 if child else 2,
        'downstream_retry_resume_from_stage': 'pykrx_enrichment',
        'downstream_retry_symbols': list(CODES), 'downstream_retry_symbols_count': 3,
        'followup_admission_scope_outcome': build_exact_symbol_scope_outcome(
            manifest_version='auto_eod_followup_admission_scope_outcomes_v1',
            selected_symbols=CODES, successful_symbols=[], retry_debt_symbols=CODES,
        ),
    }
    if child:
        meta.update(inherited_downstream_retry_symbols=CODES[:1], inherited_downstream_retry_symbols_count=1,
                    retry={'retry_of_run_id': 7, 'baseline_run_id': 7, 'attempt': 2,
                           'inherited_downstream_retry_symbols': CODES[:1],
                           'inherited_downstream_retry_resume_from_stage': 'pykrx_enrichment'})
    return {
        'id': 8 if child else 7, 'market': 'KRX', 'trade_date': DAY, 'source': 'pykrx',
        'status': 'completed_with_errors', 'trigger': 'auto_close_scheduler', 'run_metadata': meta,
        'symbols_total': len(requested), 'symbols_succeeded': 2 if child else 1, 'symbols_failed': 0 if child else 2,
    }


@pytest.fixture
def split(monkeypatch):
    monkeypatch.setattr(backfill, 'should_skip_point_in_time_current_only_stage', lambda **kw: False)
    parent, child = collection(False), collection(True)
    rows = {
        stage: {
            'market_date': DAY, 'pipeline_run_id': 92, 'stage_id': stage,
            'source_run_ids': {'eod_run_id': 8}, 'status': entry['status'], 'processed': entry.get('processed', 2),
            'total': entry.get('total', 2), 'succeeded': entry.get('succeeded', 2), 'failed': 0,
            'details': {'result_summary': entry.get('result_summary', {})},
        }
        for stage, entry in child['run_metadata']['stage_progress'].items()
    }
    pipeline = {
        'id': 92, 'market_date': DAY, 'trigger': 'auto_close_scheduler', 'status': 'partial',
        'current_stage': 'intraday_snapshots', 'updated_at': '2026-12-28T11:57:07+00:00',
        'run_metadata': {'resolved_stages': list(rows), 'eod_collection_run_id': 8,
                         'entrypoint': backfill.AUTO_EOD_PIPELINE_ENTRYPOINT},
        'stages': rows,
    }
    coverage = {}
    for name in REQUIRED_EXEC_DECIDER_PYKRX_ENRICHMENT_CATEGORIES:
        expected = CODES[1:] if name == 'investor_flow_symbol' else list(CODES)
        coverage[name] = {
            'expected_scope_keys': expected, 'decision_usable_scope_keys': list(expected),
            'expected_rows': len(expected), 'present_rows': len(expected), 'coverage_status': 'complete',
        }
    monkeypatch.setattr(backfill, 'load_automatic_daily_eod_collection_run_by_id', lambda **kwargs: parent)
    state = backfill.daily_pipeline_run_state_service
    monkeypatch.setattr(state, 'get_latest_run_for_context', lambda **kwargs: pipeline)
    monkeypatch.setattr(state, 'count_runs', lambda **kwargs: 0)
    monkeypatch.setattr(backfill.pykrx_enrichment_service, 'inspect',
                        lambda **kwargs: {'coverage': {'categories': coverage}})
    proof = Mock(return_value=True)
    monkeypatch.setattr(backfill, 'split_price_publications_match', proof, raising=False)
    run = Mock(side_effect=StopIteration)
    monkeypatch.setattr(daily_pipeline_stage_service, 'run', run)
    return parent, child, rows, coverage, proof, run


def resume(child, *, point_in_time=True):
    return backfill.PykrxBackfillService()._resume_auto_daily_followups_if_due(
        market_date=DAY, latest_available_trade_date=DAY, latest_eod_run=child, markets=('KOSPI',),
        point_in_time_recovery=point_in_time, numeric_only=True, provider_admission_fence_owned=True,
    )


def test_recheck_stored_union_before_first_numeric_dart_dispatch(split):
    _, child, _, _, proof, run = split
    with pytest.raises(StopIteration):
        resume(child)
    proof.assert_called_once_with(market_date=DAY, positive_volume=set(CODES[1:]), owners={'000001': 7, '000002': 8, '000003': 8})
    kwargs = run.call_args.kwargs
    assert kwargs['verified_split_price_baseline_id'] == 7
    assert kwargs['stages'] == SUFFIX
    assert kwargs['symbols'] == kwargs['exact_membership_symbols'] == CODES
    assert kwargs['recovery_parent_scope_outcome']['successful_stock_codes'] == CODES
    assert kwargs['reused_eod_collection_run_id'] == 8


def test_same_evening_uses_only_exact_numeric_suffix_and_preserves_debt(split):
    parent, child, _, _, _, run = split
    for receipt in (parent, child):
        for stage in backfill.FACTOR_FOLLOWUP_STAGE_ORDER:
            receipt['run_metadata']['stage_progress'][stage]['result_summary']['stage'] = 'momentum_factors'
    with pytest.raises(StopIteration):
        resume(child, point_in_time=False)
    kwargs = run.call_args.kwargs
    assert kwargs['verified_split_price_baseline_id'] == 7
    assert kwargs['stages'] == SUFFIX
    assert kwargs['symbols'] == CODES
    assert 'exact_membership_symbols' not in kwargs
    assert 'recovery_parent_scope_outcome' not in kwargs
    assert child['run_metadata']['followup_admission_scope_outcome']['retry_debt_stock_codes'] == CODES


@pytest.mark.parametrize('fault', [
    'other_day', 'wrong_parent', 'stale_pipeline', 'wrong_owner', 'digest', 'other_debt',
    'repeated', 'first_provider_error', 'prior_dart', 'prior_factor', 'contradiction',
    'unverified_prefix', 'coverage_gap', 'different_membership', 'missing_publication', 'db_error',
])
def test_no_expansion_when_split_proof_is_ambiguous(split, fault):
    parent, child, rows, coverage, proof, run = split
    meta = child['run_metadata']
    initial = parent['run_metadata']
    if fault == 'other_day':
        parent['trade_date'] = '2026-12-24'
    elif fault == 'wrong_parent':
        meta['retry']['baseline_run_id'] = 1
    elif fault == 'stale_pipeline':
        meta['daily_pipeline_run_id'] = 91
    elif fault == 'wrong_owner':
        rows['signal_features']['source_run_ids']['eod_run_id'] = 7
    elif fault == 'digest':
        meta['invocation_scope_sha256'] = 'a' * 64
    elif fault == 'other_debt':
        initial['failed_symbols'] = [CODES[0], CODES[-1]]
    elif fault == 'repeated':
        meta['retry']['attempt'] = 3
    elif fault == 'first_provider_error':
        initial['stage_progress']['pykrx_enrichment']['provider_error_categories'] = ['investor_flow_symbol']
    elif fault == 'prior_dart':
        initial['stage_progress']['fundamentals_daily_refresh']['processed'] = 1
    elif fault == 'prior_factor':
        rows['beta_factors']['details']['result_summary']['triggered'] = True
    elif fault == 'contradiction':
        rows['signal_features']['details']['result_summary']['stage'] = 'momentum_factors'
    elif fault == 'unverified_prefix':
        rows['trending_ranks']['total'] = 3
    elif fault == 'coverage_gap':
        coverage['investor_flow_symbol']['decision_usable_scope_keys'].pop()
    elif fault == 'different_membership':
        coverage['valuation_snapshot']['expected_scope_keys'][0] = '000004'
        coverage['valuation_snapshot']['decision_usable_scope_keys'][0] = '000004'
    elif fault == 'missing_publication':
        proof.return_value = False
    elif fault == 'db_error':
        proof.side_effect = TimeoutError()
    result = resume(child)
    assert result['followup_recovery']['status'] == 'blocked'
    run.assert_not_called()


def numeric_result():
    from app.eod.scope_outcomes import STAGE_EXACT_SCOPE_OUTCOME_MANIFEST_VERSIONS

    stages = {}
    for stage in SUFFIX:
        result: dict[str, Any] = {'status': 'completed', 'market_date': DAY}
        if stage in ('macro_context_refresh', 'intraday_snapshots'):
            result.update(stage=stage, status='skipped', triggered=False, skipped=True, safe_skip=True,
                          reason='point_in_time_recovery_current_only_stage')
        else:
            result.update(build_exact_symbol_scope_outcome(
                manifest_version=min(STAGE_EXACT_SCOPE_OUTCOME_MANIFEST_VERSIONS[stage]),
                selected_symbols=CODES, successful_symbols=CODES, retry_debt_symbols=[],
            ))
            result['scope_finalization'] = {
                'stage': stage, 'market_date': DAY,
                'exact_symbol_count': 3, 'successful_symbol_count': 3,
                'exact_membership_sha256': market_membership_sha256(CODES),
                'successful_membership_sha256': market_membership_sha256(CODES),
                'deleted_stale_row_count': 0, 'ready': True,
            }
        stages[stage] = {'status': 'completed', 'result': result}
    return {
        'pipeline_run_id': 93, 'status': 'completed', 'market_date': DAY, 'resolved_stages': SUFFIX,
        'pipeline_run': {
            'id': 93, 'market_date': DAY, 'trigger': backfill.AUTO_FOLLOWUP_RECOVERY_TRIGGER,
            'run_metadata': {
                'reused_eod_collection_run_id': 8, 'symbols': CODES, 'resolved_stages': SUFFIX,
                'verified_split_price_baseline_id': 7, 'split_price_membership_sha256': market_membership_sha256(CODES),
            },
        },
        'stages': stages,
    }


@pytest.mark.parametrize('bad_stage', [None, 'macro_context_refresh', 'fundamentals_daily_refresh', 'value_factors'])
def test_finalize_only_a_proven_numeric_recovery(split, monkeypatch, bad_stage):
    _, child, _, _, _, run = split
    run.side_effect = None
    run.return_value = result = numeric_result()
    if bad_stage == 'macro_context_refresh':
        del result['stages'][bad_stage]
    elif bad_stage == 'fundamentals_daily_refresh':
        result['stages'][bad_stage]['result']['market_date'] = '2026-12-24'
    elif bad_stage:
        result['stages'][bad_stage]['result']['scope_finalization']['ready'] = False
    complete = Mock()
    monkeypatch.setattr(backfill, 'complete_eod_collection_run', complete)
    monkeypatch.setattr(backfill, 'count_eod_run_persisted_symbols', lambda *a, **kw: 2)
    monkeypatch.setattr(backfill, 'load_eod_run_persisted_symbols', lambda *a, **kw: CODES[1:])
    monkeypatch.setattr(backfill.daily_pipeline_run_state_service, 'converge_terminal_stages_run',
                        lambda **kw: {'updated': True})
    outcome = resume(child)
    if bad_stage:
        complete.assert_not_called()
        return
    assert outcome['followup_recovery']['state_convergence']['updated']
    complete.assert_called_once()
    metadata = complete.call_args.kwargs['run_metadata']
    assert metadata['downstream_retry_symbols'] == metadata['inherited_downstream_retry_symbols'] == []
    assert metadata['followup_admission_scope_outcome']['retry_debt_stock_codes'] == CODES
    assert metadata['downstream_recovery_pipeline_run_id'] == 93


def test_preopen_window_closes_during_verification(split, monkeypatch):
    _, child, _, _, _, run = split
    monkeypatch.setattr(backfill, 'should_skip_point_in_time_current_only_stage', lambda **kw: True)
    assert resume(child)['reason'] == 'preopen_recovery_window_closed'
    run.assert_not_called()


def test_numeric_restart_requires_linked_eod_and_does_not_waive_market_stage_evidence(split):
    _, child, _, _, _, _ = split
    published = numeric_result()
    pipeline = published['pipeline_run']
    assert backfill._linked_split_suffix(pipeline, child, market_date=DAY, symbols=CODES)
    for key in ('verified_split_price_baseline_id', 'split_price_membership_sha256'):
        value = pipeline['run_metadata'].pop(key)
        assert not backfill._linked_split_suffix(pipeline, child, market_date=DAY, symbols=CODES)
        pipeline['run_metadata'][key] = value
    pipeline['run_metadata']['reused_eod_collection_run_id'] = 7
    assert not backfill._linked_split_suffix(pipeline, child, market_date=DAY, symbols=CODES)
    args = {'stages': published['stages'], 'stage_ids': SUFFIX, 'market_date': DAY, 'symbols': CODES}
    assert backfill._proven_followup_recovery_symbols(**args, split_suffix=True) == CODES
    assert not backfill._proven_followup_recovery_symbols(**args)
    published['stages']['intraday_snapshots']['result']['market_date'] = '2026-12-24'
    assert not backfill._proven_followup_recovery_symbols(**args, split_suffix=True)


def test_cannot_admit_an_arbitrary_subset_even_with_full_publication_hash():
    published = numeric_result()
    value = published['stages']['value_factors']['result']
    value.update(build_exact_symbol_scope_outcome(
        manifest_version='factor_scope_outcomes_v1', selected_symbols=CODES[1:],
        successful_symbols=CODES[1:], retry_debt_symbols=[],
    ))
    value['scope_finalization'].update(successful_membership_sha256=market_membership_sha256(CODES[1:]),
                                       successful_symbol_count=2)
    assert not backfill._proven_followup_recovery_symbols(
        stages=published['stages'], stage_ids=SUFFIX, market_date=DAY, symbols=CODES, split_suffix=True,
    )


def test_split_retry_requires_the_numeric_provider_fence(split):
    _, child, _, _, proof, run = split
    backfill.PykrxBackfillService()._resume_auto_daily_followups_if_due(
        market_date=DAY, latest_available_trade_date=DAY, latest_eod_run=child, markets=('KOSPI',),
        numeric_only=True, provider_admission_fence_owned=False,
    )
    proof.assert_not_called()
    run.assert_not_called()


@pytest.mark.parametrize('point_in_time', [True, False])
def test_stage_service_records_source_only_for_the_fenced_exact_suffix(split, point_in_time, monkeypatch):
    from app.eod import daily_pipeline_stages

    _, child, _, _, _, run = split
    with pytest.raises(StopIteration):
        resume(child, point_in_time=point_in_time)
    args = run.call_args.kwargs
    state = Mock()
    state.start_run.side_effect = StopIteration
    isolated = daily_pipeline_stages.DailyPipelineStageService(run_state_service=state)
    monkeypatch.setattr(daily_pipeline_stages, 'resolve_point_in_time_recovery', lambda **kw: point_in_time)
    with pytest.raises(StopIteration):
        isolated.run(**args)
    saved = state.start_run.call_args.kwargs['run_metadata']
    assert saved['verified_split_price_baseline_id'] == 7
    assert saved['split_price_membership_sha256'] == market_membership_sha256(CODES)
    with pytest.raises(ValueError, match='fenced numeric suffix'):
        isolated.run(**{**args, 'provider_admission_fence_owned': False})
    state.start_run.assert_called_once()


def test_preferred_exemption_requires_both_receipts_and_only_covers_dart_factors():
    published = numeric_result()
    stages = published['stages']
    supported = CODES[:2]
    for stage in SUFFIX:
        if stage in backfill.NON_DART_FACTOR_FOLLOWUP_STAGE_IDS or stage not in (
            'fundamentals_daily_refresh', 'piotroski_filter', *backfill.FACTOR_FOLLOWUP_STAGE_ORDER,
        ):
            continue
        result = stages[stage]['result']
        is_factor = stage in backfill.FACTOR_FOLLOWUP_STAGE_ORDER
        result.update(build_exact_symbol_scope_outcome(
            manifest_version=result['scope_outcome_manifest_version'],
            selected_symbols=supported if is_factor else CODES, successful_symbols=supported,
            terminal_not_applicable_symbols=[] if is_factor else CODES[2:], retry_debt_symbols=[],
        ))
        result['scope_finalization'].update(successful_membership_sha256=market_membership_sha256(supported),
                                            successful_symbol_count=2)
    dart = stages['fundamentals_daily_refresh']['result']
    dart['preferred_not_applicable_stock_codes'] = CODES[2:]
    args = {'stages': stages, 'stage_ids': SUFFIX, 'market_date': DAY, 'symbols': CODES, 'split_suffix': True}
    assert backfill._proven_followup_recovery_symbols(**args) == CODES
    dart['preferred_not_applicable_stock_codes'] = []
    assert not backfill._proven_followup_recovery_symbols(**args)
    dart['preferred_not_applicable_stock_codes'] = CODES[2:]
    stages['piotroski_filter'] = numeric_result()['stages']['piotroski_filter']
    assert not backfill._proven_followup_recovery_symbols(**args)


def test_macro_uses_its_context_date_when_same_evening_refresh_has_no_market_date():
    stages = numeric_result()['stages']
    stages['macro_context_refresh']['result'] = {
        'status': 'completed', 'context': {'as_of_date': DAY}, 'fetched_at': DAY + 'T12:00:00Z',
    }
    args = {'stages': stages, 'stage_ids': SUFFIX, 'market_date': DAY, 'symbols': CODES, 'split_suffix': True}
    assert backfill._proven_followup_recovery_symbols(**args) == CODES
    stages['macro_context_refresh']['result']['context']['as_of_date'] = '2026-12-24'
    assert not backfill._proven_followup_recovery_symbols(**args)


@pytest.mark.parametrize('stage', ['value_factors', 'signal_features', 'piotroski_filter'])
def test_split_completion_rejects_unsupported_terminal_exemption(stage):
    stages = numeric_result()['stages']
    result = stages[stage]['result']
    result.update(build_exact_symbol_scope_outcome(
        manifest_version=result['scope_outcome_manifest_version'], selected_symbols=CODES,
        successful_symbols=CODES[:2], retry_debt_symbols=[], terminal_not_applicable_symbols=CODES[2:],
    ))
    result['scope_finalization'].update(successful_membership_sha256=market_membership_sha256(CODES[:2]),
                                        successful_symbol_count=2)
    assert not backfill._proven_followup_recovery_symbols(
        stages=stages, stage_ids=SUFFIX, market_date=DAY, symbols=CODES, split_suffix=True,
    )


def persisted_recovery():
    result = numeric_result()
    pipeline = result['pipeline_run']
    pipeline.update(status='completed', current_stage=SUFFIX[-1], updated_at=DAY + 'T22:00:00+09:00', stages={
        stage: {
            'stage_id': stage, 'market_date': DAY, 'pipeline_run_id': pipeline['id'], 'status': 'completed',
            'processed': 3, 'total': 3, 'succeeded': 3, 'failed': 0,
            'details': {'result_summary': row['result']},
        }
        for stage, row in result['stages'].items()
    })
    return pipeline


def test_restart_after_numeric_completion_only_reconciles_the_original_receipt(split, monkeypatch):
    _, child, _, _, _, run = split
    pipeline = persisted_recovery()
    state = backfill.daily_pipeline_run_state_service
    monkeypatch.setattr(state, 'get_latest_run_for_context', lambda **kw: pipeline)
    monkeypatch.setattr(state, 'converge_terminal_stages_run', lambda **kw: {'updated': True})
    complete = Mock()
    monkeypatch.setattr(backfill, 'complete_eod_collection_run', complete)
    monkeypatch.setattr(backfill, 'count_eod_run_persisted_symbols', lambda *a, **kw: 2)
    monkeypatch.setattr(backfill, 'load_eod_run_persisted_symbols', lambda *a, **kw: CODES[1:])
    outcome = resume(child)
    run.assert_not_called()
    assert complete.call_count == 1, outcome.get('followup_recovery', {}).get('blocker')
    metadata = complete.call_args.kwargs['run_metadata']
    assert metadata['downstream_retry_symbols'] == metadata['inherited_downstream_retry_symbols'] == []
    assert metadata['followup_admission_scope_outcome']['retry_debt_stock_codes'] == CODES
    assert metadata['downstream_recovery_pipeline_run_id'] == pipeline['id']


def test_partial_split_restart_keeps_only_the_failed_numeric_symbols(split, monkeypatch):
    _, child, _, _, _, run = split
    pipeline = persisted_recovery()
    pipeline['status'] = 'partial'
    stage = pipeline['stages']['fundamentals_daily_refresh']
    stage.update(status='partial', succeeded=2, failed=1)
    receipt = stage['details']['result_summary']
    receipt.update(build_exact_symbol_scope_outcome(
        manifest_version=receipt['scope_outcome_manifest_version'], selected_symbols=CODES,
        successful_symbols=CODES[:2], retry_debt_symbols=CODES[2:],
    ))
    receipt.update(status='partial')
    receipt['scope_finalization'].update(successful_membership_sha256=market_membership_sha256(CODES[:2]),
                                        successful_symbol_count=2)
    for name in SUFFIX[1:]:
        pipeline['stages'][name].update(
            status='blocked', processed=0, succeeded=0, total=0,
            details={'result_summary': {'status': 'blocked', 'reason': 'declared_dependencies_incomplete'}},
        )
    state = backfill.daily_pipeline_run_state_service
    monkeypatch.setattr(state, 'get_latest_run_for_context', lambda **kw: pipeline)
    monkeypatch.setattr(state, 'get_run', lambda **kw: pipeline)
    save = Mock()
    monkeypatch.setattr(backfill, 'update_eod_collection_run_progress', save)
    try:
        outcome = resume(child)
    except StopIteration:
        pass
    else:
        pytest.fail(str(outcome['followup_recovery'])[:480])
    assert run.call_args.kwargs['stages'] == ['fundamentals_daily_refresh']
    assert run.call_args.kwargs['symbols'] == CODES[2:]
    stored = save.call_args.kwargs['run_metadata']
    assert stored['followup_admission_scope_outcome']['retry_debt_stock_codes'] == CODES
    assert stored['split_price_recovery_pipeline_run_id'] == 93

    # A later attempt with no stage publication must recheck the original source.
    current = {
        **pipeline, 'id': 94, 'stages': {}, 'run_metadata': {
            'reused_eod_collection_run_id': 8, 'symbols': CODES[2:], 'resolved_stages': SUFFIX[:1],
        },
    }
    monkeypatch.setattr(state, 'get_latest_run_for_context', lambda **kw: current)
    run.reset_mock()
    with pytest.raises(StopIteration):
        resume(child)
    assert run.call_args.kwargs['symbols'] == CODES[2:]
    assert run.call_args.kwargs['stages'] == SUFFIX[:1]
    pipeline['run_metadata']['verified_split_price_baseline_id'] = 6
    run.reset_mock()
    assert resume(child)['followup_recovery']['status'] == 'blocked'
    run.assert_not_called()
