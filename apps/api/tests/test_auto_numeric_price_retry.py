from contextlib import ExitStack
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from app.eod.pykrx_backfill import PykrxBackfillService, PykrxSymbol
from app.eod.scope_outcomes import build_exact_symbol_scope_outcome
from tests.test_auto_pykrx import (
    _AnySymbolTurnoverFrame,
    _atomic_exact_scope_proof,
    _FakeDailyPipelineRunStateService,
    _point_in_time_universe_snapshot,
    _ready_pykrx_enrichment_result,
    _stored_daily_universe_snapshot,
)


@pytest.mark.parametrize('case', ['price_retry', 'empty_retry', 'missing_fundamentals'])
def test_daily_price_retry_keeps_numeric_publications_out_of_the_agent_chain(case):
    service = PykrxBackfillService()
    tracker = _FakeDailyPipelineRunStateService()
    symbol = PykrxSymbol('005930', 'KOSPI', 'Samsung')
    scope = [symbol.symbol]
    retry = {} if case == 'empty_retry' else {
        'retry_of_run_id': 42,
        'inherited_universe_snapshot': _stored_daily_universe_snapshot([symbol]),
    }

    def atomic(version):
        return {
            'status': 'completed', 'market_date': '2026-04-03', 'gate_status': 'ready',
            'results_persisted': 1, 'results_failed': 0,
            **_atomic_exact_scope_proof(manifest_version=version, selected_symbols=scope),
        }

    def complete(version):
        return {
            'status': 'completed', 'gate_status': 'ready', 'market_date': '2026-04-03',
            **build_exact_symbol_scope_outcome(
                manifest_version=version, selected_symbols=scope,
                successful_symbols=scope, retry_debt_symbols=[],
            ),
        }

    with ExitStack() as stack:
        def backfill(target, result=None):
            return stack.enter_context(patch(f'app.eod.pykrx_backfill.{target}', return_value=result))

        def followup(stage, result=None):
            return stack.enter_context(patch(f'app.eod.pykrx_pipeline_runner.{stage}', return_value=result))

        stack.enter_context(patch.object(service, 'resolve_latest_trade_date', return_value='2026-04-03'))
        stack.enter_context(patch.object(
            service, 'fetch_recent_universe_snapshot', return_value=_point_in_time_universe_snapshot([symbol]),
        ))
        stack.enter_context(patch.object(service, '_persist_universe', return_value=1))
        stack.enter_context(patch.object(service, '_load_symbol_fundamentals', return_value=None))
        stack.enter_context(patch.object(service, '_map_symbol_bars', return_value=[{
            'trade_date': '2026-04-03', 'open_price': 10, 'high_price': 12,
            'low_price': 9, 'close_price': 11, 'volume': 100, 'turnover': 1100,
        }]))
        stack.enter_context(patch('app.eod.pykrx_backfill.daily_pipeline_run_state_service', tracker))
        stack.enter_context(patch.multiple(
            'app.eod.pykrx_backfill.settings', dart_api_key='test-key', kis_app_key='test-key',
            kis_app_secret='test-secret', openclaw_feedback_trigger_after_fundamentals_refresh=True,
        ))
        backfill('_get_market_ohlcv_by_date', SimpleNamespace(empty=False))
        backfill('_get_market_ohlcv_by_ticker', _AnySymbolTurnoverFrame())
        created = backfill('create_eod_collection_run', 43)
        backfill('update_eod_collection_run_progress')
        backfill('complete_eod_collection_run')
        backfill('persist_daily_price_bars', 1)
        backfill('daily_price_context_service.rebuild_for_market_date',
                 {'contexts_persisted': 1, **atomic('price_contexts_scope_outcomes_v1')})
        backfill('pykrx_enrichment_service.collect_for_market_date', _ready_pykrx_enrichment_result())
        backfill('daily_market_risk_filter_service.rebuild_for_market_date',
                 atomic('market_risk_filter_scope_outcomes_v1'))
        dart = backfill(
            'dart_fundamentals_capture_service.run_daily_incremental_refresh',
            {'status': 'failed'} if case == 'missing_fundamentals' else complete('dart_fundamentals_scope_outcomes_v1'),
        )
        followup('_run_daily_piotroski_filter_followup', atomic('piotroski_scope_outcomes_v1'))
        followup('_run_daily_factor_followup', complete('factor_followup_scope_outcomes_v1'))
        signals = backfill('daily_signal_feature_service.refresh_for_market_date',
                           atomic('signal_features_scope_outcomes_v1'))
        followup('_run_daily_macro_context_followup', {'status': 'completed'})
        followup('_run_terminalized_daily_intraday_snapshot_followup', {'status': 'completed'})
        omitted = [followup(f'_run_daily_{name}_followup', {}) for name in (
            'external_news', 'external_news_enrichment', 'feedback', 'signal_decider', 'next_open_execution_plan',
        )]
        result = service._run_market_data_pipeline(
            start_date='20260403', end_date='20260403', markets=('KOSPI',),
            trigger='auto_close_scheduler', refresh_universe=True, mode='daily_auto',
            selected_stages=('price_collection', 'pykrx_enrichment', 'market_risk_filter'),
            track_daily_pipeline=True, retry_context=retry, symbols_override=[symbol] if retry else None,
        )

    if case == 'missing_fundamentals':
        assert result['fundamentals_followup']['status'] == 'failed'
        signals.assert_not_called()
    else:
        signals.assert_awaited_once()
    assert dart.call_args.kwargs['run_feedback_followup'] is False
    for callback in omitted:
        callback.assert_not_called()
    excluded = {
        'agent_feedback_summaries', 'signal_decider', 'next_open_execution_plan',
        'external_news_collect', 'external_news_enrich',
    }
    for key in ('feedback', 'signal_decider', 'next_open_execution_plan', 'external_news', 'external_news_enrichment'):
        outcome = result[f'{key}_followup']
        assert outcome['status'] == 'skipped' and outcome['triggered'] is False
        assert outcome['reason'] == 'numeric_recovery_only'
    assert excluded.isdisjoint(created.call_args.kwargs['run_metadata']['expected_daily_pipeline_stages'])
    assert excluded.isdisjoint(tracker.start_runs[0]['resolved_stages'])
    assert excluded.isdisjoint(event['stage_id'] for event in tracker.stage_updates)
