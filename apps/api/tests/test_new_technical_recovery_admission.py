from unittest.mock import patch

import pytest

from app.eod import pykrx_backfill as core
from app.eod.daily_pipeline_stages import DailyPipelineStageService
from tests.test_auto_pykrx import _stored_daily_universe_snapshot
from tests.test_pipeline_gap_recovery import (
    SYMBOLS,
    _linked_full_admission_recovery_run,
)

DAY = '2026-10-30'


@pytest.fixture
def lineage():
    recovery = _linked_full_admission_recovery_run()
    enrichment = recovery['stages'].pop('pykrx_enrichment')['result']
    for stage, row in recovery['stages'].items():
        row['details'] = DailyPipelineStageService._build_stage_run_details(
            stage_id=stage, result=row.pop('result'), invocation_symbols=SYMBOLS,
            market_date=DAY, publication_symbols=SYMBOLS,
        )
    recovery['stages']['trending_ranks'] = {'status': 'completed'}
    recovery['run_metadata'].update(
        resume_from_stage='technical_snapshots', resolved_stages=list(recovery['stages']),
    )
    eod = {
        'id': 77, 'trade_date': DAY, 'status': 'completed',
        'symbols_total': 3, 'symbols_succeeded': 3, 'symbols_failed': 0,
        'run_metadata': {
            'daily_pipeline_run_id': 91, 'requested_symbols': SYMBOLS, 'markets': ['KOSPI'],
            'followup_recovery_required': True,
            'universe_snapshot': _stored_daily_universe_snapshot(
                [core.PykrxSymbol(code, 'KOSPI', code) for code in SYMBOLS], market_date=DAY,
            ),
        },
    }
    primary = {
        'id': 91, 'market_date': DAY, 'trigger': 'auto_close_scheduler', 'status': 'failed',
        'current_stage': 'technical_snapshots',
        'run_metadata': {'eod_collection_run_id': 77, 'resolved_stages': list(core.AUTO_DAILY_TRACKED_STAGE_ORDER)},
        'stages': {
            'price_collection': {'status': 'partial', 'succeeded': 3, 'failed': 0},
            'pykrx_enrichment': {'status': 'completed', 'details': {**enrichment, 'downstream_allowed': True}},
            'technical_snapshots': {
                'status': 'interrupted', 'processed': 0, 'failed': 0, 'succeeded': 0, 'total': 3,
                'details': {'terminal_parent_reconciliation': {
                    'reason': 'parent_terminal_while_stage_running', 'parent_run_id': 91,
                    'parent_status': 'failed', 'previous_stage_status': 'running',
                }},
            },
        },
    }
    with (
        patch.object(core.daily_pipeline_run_state_service, 'get_run', return_value=primary),
        patch.object(core, 'load_eod_run_persisted_symbols', return_value=SYMBOLS),
        patch.object(core, 'count_eod_run_persisted_symbols', return_value=3),
        patch.object(core, 'has_early_derived_rows', side_effect=AssertionError),
    ):
        yield eod, primary, recovery


@pytest.mark.parametrize('restart', [False, True])
def test_recovered_technical_admission_survives_restart(lineage, restart):
    eod, _, recovery = lineage
    recovery['status'] = 'completed'
    service = core.PykrxBackfillService()
    with (
        patch.object(core, 'complete_eod_collection_run') as save,
        patch.object(core.daily_pipeline_run_state_service, 'get_latest_run_for_context', return_value=recovery),
        patch.object(core.daily_pipeline_run_state_service, 'converge_terminal_stages_run',
                     return_value={'reason': 'already_non_resumable'}),
        patch('app.eod.daily_pipeline_stages.daily_pipeline_stage_service.run', side_effect=AssertionError),
    ):
        if restart:
            service._resume_auto_daily_followups_if_due(
                market_date=DAY, latest_available_trade_date=DAY, latest_eod_run=eod,
                markets=('KOSPI',), point_in_time_recovery=True, numeric_only=True,
            )
        else:
            service._persist_successful_followup_recovery(
                latest_eod_run=eod, recovery_result={'status': 'completed', 'pipeline_run': recovery},
            )
    save.assert_called_once()
    metadata = save.call_args.kwargs['run_metadata']
    assert core._validated_followup_admitted_symbols(metadata) == SYMBOLS
    assert metadata['followup_recovery_required'] is False


@pytest.mark.parametrize('bad', ['origin', 'enrichment', 'execution', 'technical', 'action', 'admission'])
def test_incomplete_or_mismatched_technical_proof_cannot_clear_recovery(lineage, bad):
    eod, primary, recovery = lineage
    if bad == 'origin':
        primary['run_metadata']['eod_collection_run_id'] = 78
    elif bad == 'enrichment':
        primary['stages']['pykrx_enrichment']['details']['successful_stock_codes'] = SYMBOLS[:2]
    elif bad == 'execution':
        recovery['run_metadata']['symbols'] = SYMBOLS[:2]
    elif bad == 'technical':
        recovery['stages']['technical_snapshots']['status'] = 'partial'
    elif bad == 'action':
        recovery['stages']['action_summaries']['details']['result_summary']['scope_finalization']['stage'] = 'technical_snapshots'
    else:
        eod['run_metadata']['followup_admission_scope_outcome'] = {}
    assert core._recovered_followup_admission_scope_outcome(
        latest_eod_run=eod, market_date=DAY, pipeline_run=recovery,
    ) is None
    with patch.object(core, 'complete_eod_collection_run') as save:
        result = core.PykrxBackfillService()._persist_successful_followup_recovery(
            latest_eod_run=eod, recovery_result={'status': 'completed', 'pipeline_run': recovery},
        )
    assert not result['updated']
    save.assert_not_called()
