import copy
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from threading import Event, get_ident
from time import monotonic
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, MagicMock, patch
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, select, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

from app.core.settings import Settings, settings
from app.core.test_database_safety import (
    assert_safe_test_database_settings,
    assert_single_active_policy_fixture_state,
)

assert_safe_test_database_settings(settings)

from app.db import engine, session_scope
from app.db_models import (
    AgentContextFeedback,
    AgentContextFeedbackFailure,
    AgentContextFeedbackRun,
    BrokerOrder,
    CoreExecBuyAuthorityState,
    CurrentMarketSnapshotCache,
    OrderRequest,
    SignalDeciderDecisionSnapshot,
    SignalDeciderExecutionPlanItem,
    SignalDeciderPolicyVersion,
    SignalDeciderWaitRecheckEvent,
)
from app.market.clock import MarketState
from app.agent_context.signal_decider_loop_service import (
    SignalDeciderLoopRepository,
)
from app.agent_context.roles import DECISION_SUPPORT_AGENT_NAMES, SUMMARIZER_AGENT_NAMES
from app.agent_context.decision_input_quality import (
    build_decision_input_quality_envelope,
)
from app.agent_context.eligibility import _load_active_watch_reasons
from app.market.session import (
    KisKrxTradingCalendarProvider,
    reset_krx_calendar_provider,
    set_krx_calendar_provider,
)
from app.orders.exec_integration import (
    DELEGATED_GATE_LIVE_COST_CODE,
    EXECUTION_ACTIVATION_CAPABILITY,
    EXECUTION_ACTIVATION_SCHEMA_VERSION,
    EXEC_INTENT_INTRADAY_WATCH_BUY,
    SignalDeciderExecIntegrationService,
    _delta_dispatch_batch_key,
    _fingerprint_exec_plan,
    _partition_exec_dispatch_rows,
    _row_dispatch_revision_fingerprint,
)
from app.orders.execution_handoff_contract import (
    EXECUTION_HANDOFF_ACK_SCHEMA_VERSION,
    EXECUTION_HANDOFF_CAPABILITY,
    EXECUTION_HANDOFF_CONTRACT_VERSION,
    EXECUTION_REVOCATION_CAPABILITY,
    EXECUTION_REVOCATION_SCHEMA_VERSION,
    serialize_execution_revocation_payload,
)
from app.orders.exec_payload_slimming import (
    json_size_bytes,
    slim_signal_decider_exec_submission_payload,
)
from app.orders.next_open_execution import (
    EXECUTION_STATUS_AWAITING_TRIGGER,
    EXECUTION_STATUS_DISPATCH_PENDING_REMOTE_ACK,
    EXECUTION_STATUS_DRY_RUN,
    EXECUTION_STATUS_DELEGATED_FOR_EXEC_AGENT_SIZING,
    EXECUTION_STATUS_PLANNED,
    EXECUTION_STATUS_REVOCATION_PENDING,
    EXECUTION_STATUS_REVOCATION_MANUAL_REVIEW,
    EXECUTION_STATUS_REVOKED,
    EXECUTION_STATUS_SUBMITTED,
    EXECUTION_STATUS_WATCH_EXPIRED,
    ELIGIBILITY_BLOCKED,
    ELIGIBILITY_ELIGIBLE,
    ELIGIBILITY_MONITOR_CANDIDATE,
    SHORT_TERM_ACTIONABLE_ACTIONS,
    SignalDeciderNextOpenExecutionService,
    NextOpenAccountTarget,
    _PlanRefreshRevisionConflict,
    _acquire_plan_refresh_advisory_lock,
    _actionable_signal_policy_versions,
    _candidate_agent_context,
    _delegate_short_term_watch_entry_quality_blocks_to_warnings,
    _execution_plan_row_authority_fingerprint,
    _generation_requires_policy_rebind,
    _is_canonical_closed_market_cost_absence,
    _lock_dispatch_authority_source_tables,
    _next_open_performance_cost_evidence,
    _next_open_policy_fingerprint,
    _normalize_objective_percentile,
    _normalize_strict_decider_completion_authority,
    _snapshot_generation_authority_changes,
    _snapshot_generation_authority_fingerprint,
    _set_plan_refresh_transaction_timeouts,
    _short_term_objective_gate_features,
    _structured_close_price_mismatch,
    _preopen_plan_covers_latest_snapshots,
    _previous_trading_day,
    _to_decimal,
    _to_int,
    _to_json_safe,
)
from app.orders.store import upsert_broker_order, upsert_order_request


def _usable_candidate_pykrx_rows(
    symbol: str,
    *,
    categories: tuple[str, ...] = (
        'sector_classification',
        'investor_flow_symbol',
        'short_selling',
    ),
    market: str = 'KOSPI',
) -> list[dict]:
    investor_metrics = {
        'sell_volume': 1,
        'buy_volume': 2,
        'net_volume': 1,
        'sell_value': 10,
        'buy_value': 20,
        'net_value': 10,
    }
    payloads = {
        'sector_classification': {'sector_name': '반도체'},
        'investor_flow_symbol': {
            'investor_groups': {
                group: dict(investor_metrics)
                for group in ('개인', '외국인', '기관합계')
            }
        },
        'short_selling': {
            'short_volume': {
                'short_volume': 1,
                'total_volume': 10,
                'short_volume_ratio_pct': 10.0,
            }
        },
    }
    return [
        {
            'symbol': symbol,
            'market': market,
            'category': category,
            'source': 'pykrx',
            'payload': payloads[category],
        }
        for category in categories
    ]


def test_normalize_objective_percentile_requires_finite_bounded_units() -> None:
    assert _normalize_objective_percentile(Decimal('0.82')) == Decimal('0.82')
    assert _normalize_objective_percentile(Decimal('82'), unit='percent') == Decimal('0.82')
    for value, unit in (
        (Decimal('82'), None),
        (Decimal('-0.01'), None),
        (Decimal('101'), 'percent'),
        ('NaN', None),
        ('Infinity', None),
        ('-Infinity', 'percent'),
    ):
        assert _normalize_objective_percentile(value, unit=unit) is None


def test_short_term_objective_features_preserve_raw_turnover_from_real_payload_shape() -> None:
    snapshot = SimpleNamespace(
        symbol='005930',
        market_date=date(2026, 10, 6),
        request_payload={
            'symbol_day_context': {
                'technical_snapshot': {'breakout_20d': True},
                'action_summary': {'summary_payload': {'setup_state': 'continuation'}},
                'market_relative_context': {
                    'relative_strength': {
                        'return_percentile': 0.82,
                        'volume_percentile': 0.71,
                    }
                },
            },
            'liquidity_context': {
                'turnover': {
                    'status': 'available',
                    'trading_value_source': 'estimated',
                    'estimated_trading_value_krw': 7_500_000_000,
                }
            },
            'pre_decider_enrichment_context': {
                'trading_value': {
                    'status': 'available',
                    'source': 'pykrx',
                    'trading_value_source': 'raw',
                    'raw_trading_value_krw': 8_400_000_000,
                    'trading_value_krw': 8_400_000_000,
                }
            },
            'decision_input_quality_context': {
                'final_judgment': {'buy_quality_score': 72, 'decision_band': 'watch'},
            },
        },
        response_payload={},
    )

    features = _short_term_objective_gate_features(snapshot)

    assert features['raw_trading_value_krw'] == Decimal('8400000000')
    assert features['trading_value_source'] == 'raw'
    assert features['trading_value_evidence_path'] == (
        'pre_decider_enrichment_context.trading_value.raw_trading_value_krw'
    )
    assert features['trading_value_provider'] == 'pykrx'


def test_structured_close_mismatch_exposes_source_and_adjustment_basis() -> None:
    snapshot = SimpleNamespace(
        symbol='005930',
        market_date=date(2026, 10, 6),
        request_payload={
            'symbol_day_context': {
                'market_date': '2026-10-06',
                'price_context': {
                    'trade_date': '2026-10-06',
                    'close_price': 50_000,
                    'price_source': 'daily_price_bars',
                    'adjusted': False,
                },
            },
            'sector_peer_context': {
                'market_date': '2026-10-06',
                    'close_price': 51_000,
                'price_source': 'pykrx',
                'adjusted': True,
            },
        },
        response_payload={},
    )

    mismatch = _structured_close_price_mismatch(snapshot)

    assert mismatch is not None
    assert mismatch['comparison_status'] == 'price_basis_mismatch_fail_closed'
    assert mismatch['material_difference_tolerance_bps'] == '100'
    assert mismatch['canonical_price_evidence'] == {
        'source': 'daily_price_bars',
        'adjustment_basis': 'unadjusted',
        'basis_explicit': True,
    }
    assert mismatch['conflicts'][0]['price_evidence'] == {
        'source': 'pykrx',
        'adjustment_basis': 'adjusted',
        'basis_explicit': True,
    }


def test_structured_close_mismatch_ignores_same_basis_sub_tolerance_difference() -> None:
    snapshot = SimpleNamespace(
        symbol='005930',
        market_date=date(2026, 10, 6),
        request_payload={
            'symbol_day_context': {
                'market_date': '2026-10-06',
                'price_context': {
                    'trade_date': '2026-10-06',
                    'close_price': 50_000,
                    'price_source': 'daily_price_bars',
                    'adjusted': False,
                },
            },
            'sector_peer_context': {
                'market_date': '2026-10-06',
                'close_price': 50_025,
                'price_source': 'pykrx',
                'adjusted': False,
            },
        },
        response_payload={},
    )

    assert _structured_close_price_mismatch(snapshot) is None


def test_structured_close_mismatch_does_not_infer_auxiliary_market_date() -> None:
    snapshot = SimpleNamespace(
        symbol='005930',
        market_date=date(2026, 10, 6),
        request_payload={
            'symbol_day_context': {
                'market_date': '2026-10-06',
                'price_context': {
                    'trade_date': '2026-10-06',
                    'close_price': 50_000,
                    'price_source': 'daily_price_bars',
                    'adjusted': False,
                },
            },
            'sector_peer_context': {
                'close_price': 51_000,
                'price_source': 'pykrx',
                'adjusted': False,
            },
        },
        response_payload={},
    )

    assert _structured_close_price_mismatch(snapshot) is None


def test_dispatch_authority_source_locks_use_one_deadlock_safe_order() -> None:
    session = MagicMock()
    bind = MagicMock()
    bind.dialect.name = 'postgresql'
    bind.dialect.identifier_preparer.format_table.side_effect = (
        lambda table: table.name
    )
    session.get_bind.return_value = bind

    _lock_dispatch_authority_source_tables(session)

    statements = [str(call.args[0]) for call in session.execute.call_args_list]
    expected_source_tables = [
        'agent_context_feedback',
        'agent_context_feedback_failures',
        'agent_context_feedback_runs',
        'broker_orders',
        'daily_action_summaries',
        'daily_advanced_value_factor_results',
        'daily_beta_factor_results',
        'daily_composite_factor_results',
        'daily_low_risk_factor_results',
        'daily_market_risk_filter_results',
        'daily_momentum_factor_results',
        'daily_piotroski_filter_results',
        'daily_price_bars',
        'daily_price_contexts',
        'daily_pykrx_enrichment_rows',
        'daily_quality_factor_results',
        'daily_signal_features',
        'daily_technical_snapshots',
        'daily_unified_value_factor_results',
        'daily_value_factor_results',
        'dart_disclosure_events',
        'dart_fundamentals_highlights',
        'dart_fundamentals_rows',
        'dart_fundamentals_snapshots',
        'eod_collection_runs',
        'external_news_item_classifications',
        'external_news_item_symbols',
        'external_news_items',
        'macro_context_observations',
        'order_requests',
        'signal_decider_decision_snapshots',
        'signal_decider_evaluations',
        'signal_decider_policy_versions',
        'signal_decider_realized_outcomes',
        'symbols',
    ]
    assert statements == [
        (
            'LOCK TABLE signal_decider_execution_plan_items, '
            'current_market_snapshot_cache IN EXCLUSIVE MODE NOWAIT'
        ),
        (
            f"LOCK TABLE {', '.join(expected_source_tables)} "
            'IN SHARE MODE NOWAIT'
        ),
    ]


def test_plan_refresh_sets_bounded_transaction_timeouts_before_locks() -> None:
    session = MagicMock()
    bind = MagicMock()
    bind.dialect.name = 'postgresql'
    session.get_bind.return_value = bind

    with (
        patch.object(settings, 'signal_decider_db_statement_timeout_ms', 300_000),
        patch.object(settings, 'signal_decider_db_lock_timeout_ms', 30_000),
    ):
        _set_plan_refresh_transaction_timeouts(session)

    statements = [str(call.args[0]) for call in session.execute.call_args_list]
    assert statements == [
        'SET LOCAL statement_timeout = 300000',
        'SET LOCAL lock_timeout = 30000',
        'SET LOCAL idle_in_transaction_session_timeout = 930000'
    ]


def test_plan_refresh_idle_timeout_is_bounded_for_postgres_only() -> None:
    postgres_session = MagicMock()
    postgres_bind = MagicMock()
    postgres_bind.dialect.name = 'postgresql'
    postgres_session.get_bind.return_value = postgres_bind

    with (
        patch.object(settings, 'signal_decider_db_statement_timeout_ms', 2_000_000),
        patch.object(settings, 'signal_decider_db_lock_timeout_ms', 1_000_000),
    ):
        _set_plan_refresh_transaction_timeouts(postgres_session)

    assert str(postgres_session.execute.call_args_list[-1].args[0]) == (
        'SET LOCAL idle_in_transaction_session_timeout = 1200000'
    )

    sqlite_session = MagicMock()
    sqlite_bind = MagicMock()
    sqlite_bind.dialect.name = 'sqlite'
    sqlite_session.get_bind.return_value = sqlite_bind

    _set_plan_refresh_transaction_timeouts(sqlite_session)

    sqlite_session.execute.assert_not_called()


def test_generation_authority_ignores_diagnostics_but_not_validity() -> None:
    baseline = {
        'schema_version': 'persisted_decider_generation_validation_v1',
        'market_date': '2026-09-23',
        'valid_snapshot_ids': [],
        'invalid_snapshot_ids': [28741],
        'validations': [
            {
                'snapshot_id': 28741,
                'symbol': '019010',
                'agent_name': 'short-term-decider',
                'status': 'invalid',
                'reason': 'durable_decider_inputs_changed',
                'details': {'error_type': 'OperationalError'},
            }
        ],
    }
    concrete_mismatch = copy.deepcopy(baseline)
    concrete_mismatch['validations'][0]['details'] = {
        'reasons': [{'code': 'source_context_changed'}]
    }
    now_valid = copy.deepcopy(baseline)
    now_valid['valid_snapshot_ids'] = [28741]
    now_valid['invalid_snapshot_ids'] = []
    now_valid['validations'][0].update(
        status='valid',
        reason='durable_decider_inputs_unchanged',
    )

    assert _snapshot_generation_authority_fingerprint(
        baseline
    ) == _snapshot_generation_authority_fingerprint(concrete_mismatch)
    assert _snapshot_generation_authority_fingerprint(
        baseline
    ) != _snapshot_generation_authority_fingerprint(now_valid)
    assert _snapshot_generation_authority_changes(
        baseline,
        concrete_mismatch,
    ) == {}
    assert _snapshot_generation_authority_changes(
        baseline,
        now_valid,
    ) == {
        '28741': {
            'initial': {
                'snapshot_id': 28741,
                'symbol': '019010',
                'agent_name': 'short-term-decider',
                'status': 'invalid',
                'reason': 'durable_decider_inputs_changed',
            },
            'locked': {
                'snapshot_id': 28741,
                'symbol': '019010',
                'agent_name': 'short-term-decider',
                'status': 'valid',
                'reason': 'durable_decider_inputs_unchanged',
            },
        }
    }


def test_generation_policy_rebind_detects_structured_reason_code() -> None:
    assert _generation_requires_policy_rebind(
        {
            'validations': [
                {
                    'status': 'invalid',
                    'details': {
                        'reason': 'decider_inputs_changed_during_dispatch',
                        'reasons': [
                            {'code': 'policy_context_changed'},
                        ],
                    },
                }
            ]
        }
    )
    assert not _generation_requires_policy_rebind(
        {
            'validations': [
                {
                    'status': 'invalid',
                    'details': {
                        'reason': 'decider_inputs_changed_during_dispatch',
                        'reasons': [
                            {'code': 'source_context_changed'},
                        ],
                    },
                }
            ]
        }
    )


def test_dispatch_authority_source_lock_contention_is_a_retryable_revision_conflict(
) -> None:
    class LockNotAvailableError(Exception):
        sqlstate = '55P03'

    session = MagicMock()
    bind = MagicMock()
    bind.dialect.name = 'postgresql'
    bind.dialect.identifier_preparer.format_table.side_effect = (
        lambda table: table.name
    )
    session.get_bind.return_value = bind
    lock_error = OperationalError(
        'LOCK TABLE source IN SHARE MODE NOWAIT',
        {},
        LockNotAvailableError('source writer is active'),
    )
    session.execute.side_effect = [MagicMock(), lock_error]

    try:
        _lock_dispatch_authority_source_tables(session)
    except _PlanRefreshRevisionConflict as exc:
        assert exc.__cause__ is lock_error
    else:  # pragma: no cover - assertion branch
        raise AssertionError('lock contention must use bounded revision retry')


def test_plan_refresh_retries_transient_revision_conflicts_with_backoff() -> None:
    service = SignalDeciderNextOpenExecutionService()
    expected = {'status': 'completed'}
    refresh_once = MagicMock(
        side_effect=[
            _PlanRefreshRevisionConflict('writer one'),
            _PlanRefreshRevisionConflict('writer two'),
            expected,
        ]
    )
    service._refresh_plan_items_once = refresh_once

    with patch('app.orders.next_open_execution.time.sleep') as sleep:
        result = service.refresh_plan_items(
            target_trade_date='2026-04-30',
            trigger='test',
        )

    assert result == expected
    assert refresh_once.call_count == 3
    assert all(
        call.kwargs['_compact_response'] is False
        for call in refresh_once.call_args_list
    )
    assert [entry.args[0] for entry in sleep.call_args_list] == [0.025, 0.05]


def test_scheduler_refresh_requests_compact_response() -> None:
    service = SignalDeciderNextOpenExecutionService()
    expected = {'summary': {'items_total': 0}, 'items': []}

    with patch.object(
        service,
        '_refresh_plan_items_once',
        return_value=expected,
    ) as refresh_plan_items_once:
        result = service.refresh_plan_if_due(
            target_trade_date='2026-04-30'
        )

    assert result == expected
    refresh_plan_items_once.assert_called_once_with(
        target_trade_date='2026-04-30',
        trigger='preopen_scheduler',
        force=False,
        completion_parent_proof=None,
        _compact_response=True,
        _live_market_snapshot_loop=None,
    )


def test_plan_refresh_fails_closed_after_bounded_revision_conflicts() -> None:
    service = SignalDeciderNextOpenExecutionService()
    refresh_once = MagicMock(
        side_effect=_PlanRefreshRevisionConflict('writer remains active')
    )
    service._refresh_plan_items_once = refresh_once

    with (
        patch('app.orders.next_open_execution.time.sleep') as sleep,
        pytest.raises(
            RuntimeError,
            match='could not bind stable decision inputs',
        ),
    ):
        service.refresh_plan_items(
            target_trade_date='2026-04-30',
            trigger='test',
        )

    assert refresh_once.call_count == 6
    assert [entry.args[0] for entry in sleep.call_args_list] == [
        0.025,
        0.05,
        0.1,
        0.2,
        0.4,
    ]


@pytest.mark.parametrize('model', [SignalDeciderExecutionPlanItem, CurrentMarketSnapshotCache])
@pytest.mark.parametrize('writer_first', [True, False])
def test_dispatch_proof_serializes_row_locking_writers_before_lock_upgrade(
    model, writer_first: bool,
) -> None:
    if engine.dialect.name != 'postgresql':
        pytest.skip('requires PostgreSQL relation locks')

    # Even an empty result takes ROW SHARE before locking individual tuples.
    read = select(model.id).where(False)
    with Session(bind=engine) as writer, Session(bind=engine) as proof:
        proof.execute(text("SET LOCAL lock_timeout = '500ms'"))
        writer.execute(text("SET LOCAL lock_timeout = '500ms'"))
        if writer_first:
            writer.execute(read.with_for_update())
            with pytest.raises(_PlanRefreshRevisionConflict):
                _lock_dispatch_authority_source_tables(proof)
            proof.rollback()
            writer.rollback()
            _lock_dispatch_authority_source_tables(proof)
        else:
            _lock_dispatch_authority_source_tables(proof)
            writer.execute(read)
            with pytest.raises(OperationalError) as error:
                writer.execute(read.with_for_update())
            assert error.value.orig.sqlstate == '55P03'
            writer.rollback()
            proof.rollback()
            writer.execute(read.with_for_update())


def test_dispatch_authority_source_locks_fence_real_postgres_writers_and_proofs(
) -> None:
    if engine.dialect.name != 'postgresql':
        return

    writer = Session(bind=engine)
    first_proof = Session(bind=engine)
    competing_proof = Session(bind=engine)
    try:
        writer.execute(
            text('LOCK TABLE eod_collection_runs IN ROW EXCLUSIVE MODE')
        )
        try:
            _lock_dispatch_authority_source_tables(first_proof)
        except _PlanRefreshRevisionConflict:
            first_proof.rollback()
        else:  # pragma: no cover - assertion branch
            raise AssertionError('an active durable source writer must fence proof')

        writer.rollback()
        _lock_dispatch_authority_source_tables(first_proof)

        try:
            _lock_dispatch_authority_source_tables(competing_proof)
        except _PlanRefreshRevisionConflict:
            competing_proof.rollback()
        else:  # pragma: no cover - assertion branch
            raise AssertionError('activation proofs must serialize before ACK writes')

        first_proof.rollback()
        _lock_dispatch_authority_source_tables(competing_proof)
    finally:
        writer.rollback()
        first_proof.rollback()
        competing_proof.rollback()
        writer.close()
        first_proof.close()
        competing_proof.close()


def test_plan_refresh_lock_fails_fast_instead_of_holding_a_pool_waiter() -> None:
    session = MagicMock()
    bind = MagicMock()
    bind.dialect.name = 'postgresql'
    session.get_bind.return_value = bind
    session.execute.return_value.scalar_one.return_value = False

    try:
        _acquire_plan_refresh_advisory_lock(
            session,
            target_trade_date=date(2026, 9, 14),
        )
    except _PlanRefreshRevisionConflict:
        pass
    else:
        raise AssertionError('a busy plan refresh lock must fail fast')

    statement = str(session.execute.call_args.args[0])
    assert 'pg_try_advisory_xact_lock' in statement


def test_next_open_summary_reports_distinct_symbols_beside_account_rows() -> None:
    def row(
        *,
        account_reference: str,
        symbol: str,
        eligibility_status: str,
        execution_status: str,
        decision_agent_name: str = 'signal-decider',
    ) -> SimpleNamespace:
        return SimpleNamespace(
            account_reference=account_reference,
            symbol=symbol,
            eligibility_status=eligibility_status,
            execution_status=execution_status,
            decision_agent_name=decision_agent_name,
            validation_payload={},
        )

    rows = [
        row(
            account_reference=account_reference,
            symbol=symbol,
            eligibility_status=eligibility_status,
            execution_status=execution_status,
            decision_agent_name=decision_agent_name,
        )
        for account_reference in ('KIS:12345678-01', 'KIS:87654321-01')
        for symbol, eligibility_status, execution_status, decision_agent_name in (
            ('005930', ELIGIBILITY_ELIGIBLE, EXECUTION_STATUS_PLANNED, 'signal-decider'),
            (
                '000660',
                ELIGIBILITY_MONITOR_CANDIDATE,
                EXECUTION_STATUS_AWAITING_TRIGGER,
                'short-term-decider',
            ),
            ('035420', ELIGIBILITY_BLOCKED, EXECUTION_STATUS_PLANNED, 'signal-decider'),
        )
    ]

    summary = SignalDeciderNextOpenExecutionService.__new__(
        SignalDeciderNextOpenExecutionService
    )._build_summary(
        rows=rows,
        target_trade_date=date(2026, 4, 30),
        runtime={
            'execution_enabled': True,
            'dry_run': False,
            'account_targets_configured': True,
            'account_targets_valid': True,
            'account_target_errors': [],
        },
    )

    assert {
        key: summary[key]
        for key in (
            'items_total',
            'symbol_count',
            'eligible_count',
            'eligible_symbol_count',
            'monitor_candidate_count',
            'monitor_candidate_symbol_count',
            'blocked_count',
            'blocked_symbol_count',
        )
    } == {
        'items_total': 6,
        'symbol_count': 3,
        'eligible_count': 2,
        'eligible_symbol_count': 1,
        'monitor_candidate_count': 2,
        'monitor_candidate_symbol_count': 1,
        'blocked_count': 2,
        'blocked_symbol_count': 1,
    }


def _preopen_snapshot(
    snapshot_id: int,
    symbol: str,
    action: str = 'buy',
    updated_at: datetime | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        id=snapshot_id,
        symbol=symbol,
        agent_name='signal-decider',
        next_day_open_action=action,
        decision_action=action,
        request_payload={'symbol_day_context': {'company': {'market': 'KOSPI'}}},
        updated_at=updated_at,
    )


def _preopen_plan_row(
    snapshot_id: int,
    symbol: str,
    updated_at: datetime | None = None,
    execution_status: str = 'planned',
) -> SimpleNamespace:
    target = NextOpenAccountTarget(
        label='Main',
        account_reference='KIS:12345678-01',
        budget_krw=Decimal('1000000'),
    )
    return SimpleNamespace(
        account_reference='KIS:12345678-01',
        symbol=symbol,
        decision_agent_name='signal-decider',
        decision_snapshot_id=snapshot_id,
        execution_status=execution_status,
        validation_payload={
            'execution_cost_evidence_policy_version': 'next_open_cost_evidence_v1',
            'preopen_policy_fingerprint': _next_open_policy_fingerprint([target]),
        },
        updated_at=updated_at,
    )


def test_preopen_plan_refresh_detects_late_actionable_feedback() -> None:
    target = NextOpenAccountTarget(
        label='Main',
        account_reference='KIS:12345678-01',
        budget_krw=Decimal('1000000'),
    )

    covered = _preopen_plan_covers_latest_snapshots(
        existing_rows=[_preopen_plan_row(1, '005930')],
        snapshots=[_preopen_snapshot(1, '005930'), _preopen_snapshot(2, '000660')],
        account_targets=[target],
    )

    assert covered is False


def test_next_open_numeric_normalizers_reject_nonfinite_values() -> None:
    for value in (Decimal('NaN'), Decimal('Infinity'), float('nan'), float('inf')):
        assert _to_decimal(value) is None
        assert _to_int(value) is None

    assert _to_json_safe(
        {
            'decimal_nan': Decimal('NaN'),
            'decimal_infinity': Decimal('Infinity'),
            'float_nan': float('nan'),
            'float_infinity': float('inf'),
        }
    ) == {
        'decimal_nan': None,
        'decimal_infinity': None,
        'float_nan': None,
        'float_infinity': None,
    }


def test_pending_live_cost_accepts_only_canonical_closed_market_non_executable_spread() -> None:
    execution_feasibility = {
        'expected_slippage_bps': None,
        'expected_slippage_basis': 'unavailable',
        'expected_slippage_status': 'missing',
        'expected_slippage_reason': 'quote_spread_missing',
    }
    pre_decider_context = {
        'market_data_phase_contract': {
            'schema_version': 'market_data_phase_contract_v1',
            'recommendation_basis': 'latest_completed_eod',
            'realtime_quote_orderbook_required': False,
            'eod_reference_price_accepted': True,
            'not_applicable_realtime_is_expected': True,
        },
        'quote_orderbook_snapshot': {
            'status': 'stale_eod',
            'snapshot_type': 'eod_stale',
            'quote_freshness_status': 'stale',
            'spread_bps': None,
        },
    }

    assert _is_canonical_closed_market_cost_absence(
        pre_decider_enrichment_context=pre_decider_context,
        execution_feasibility_context=execution_feasibility,
    )
    pre_decider_context['quote_orderbook_snapshot']['spread_bps'] = 17.5
    execution_feasibility['expected_slippage_status'] = 'unavailable'
    execution_feasibility['expected_slippage_reason'] = 'quote_spread_not_executable_eod'
    assert _is_canonical_closed_market_cost_absence(
        pre_decider_enrichment_context=pre_decider_context,
        execution_feasibility_context=execution_feasibility,
    )
    pre_decider_context['quote_orderbook_snapshot']['spread_bps'] = ''
    execution_feasibility['expected_slippage_status'] = 'invalid'
    execution_feasibility['expected_slippage_reason'] = 'quote_spread_nonfinite_or_negative'
    assert not _is_canonical_closed_market_cost_absence(
        pre_decider_enrichment_context=pre_decider_context,
        execution_feasibility_context=execution_feasibility,
    )


def test_preopen_plan_reuses_only_exact_latest_feedback_set() -> None:
    target = NextOpenAccountTarget(
        label='Main',
        account_reference='KIS:12345678-01',
        budget_krw=Decimal('1000000'),
    )
    snapshots = [_preopen_snapshot(1, '005930'), _preopen_snapshot(2, '000660')]

    assert _preopen_plan_covers_latest_snapshots(
        existing_rows=[
            _preopen_plan_row(1, '005930', execution_status=EXECUTION_STATUS_SUBMITTED),
            _preopen_plan_row(2, '000660', execution_status=EXECUTION_STATUS_SUBMITTED),
        ],
        snapshots=snapshots,
        account_targets=[target],
    ) is True
    assert _preopen_plan_covers_latest_snapshots(
        existing_rows=[
            _preopen_plan_row(1, '005930', execution_status=EXECUTION_STATUS_SUBMITTED),
            _preopen_plan_row(2, '000660', execution_status=EXECUTION_STATUS_SUBMITTED),
        ],
        snapshots=[_preopen_snapshot(3, '005930'), _preopen_snapshot(2, '000660')],
        account_targets=[target],
    ) is False


def test_terminal_handoff_is_not_reused_when_latest_signal_decision_is_wait() -> None:
    target = NextOpenAccountTarget(
        label='Main',
        account_reference='KIS:12345678-01',
        budget_krw=Decimal('1000000'),
    )

    assert _preopen_plan_covers_latest_snapshots(
        existing_rows=[
            _preopen_plan_row(
                1,
                '005930',
                execution_status=EXECUTION_STATUS_DELEGATED_FOR_EXEC_AGENT_SIZING,
            )
        ],
        snapshots=[_preopen_snapshot(2, '005930', action='wait')],
        account_targets=[target],
    ) is False


def test_terminal_short_term_handoff_is_not_reused_when_latest_tactical_decision_is_wait() -> None:
    target = NextOpenAccountTarget(
        label='Main',
        account_reference='KIS:12345678-01',
        budget_krw=Decimal('1000000'),
    )
    prior = SimpleNamespace(
        account_reference=target.account_reference,
        symbol='005930',
        decision_agent_name='short-term-decider',
        decision_snapshot_id=1,
        execution_status=EXECUTION_STATUS_DELEGATED_FOR_EXEC_AGENT_SIZING,
        validation_payload={},
        updated_at=None,
    )
    latest = SimpleNamespace(
        id=2,
        symbol='005930',
        agent_name='short-term-decider',
        decision_action='wait',
        next_day_open_action='wait',
        response_payload={'tactical_action': 'wait'},
        request_payload={'symbol_day_context': {'company': {'market': 'KOSPI'}}},
    )

    assert _preopen_plan_covers_latest_snapshots(
        existing_rows=[prior],
        snapshots=[latest],
        account_targets=[target],
    ) is False


def test_preopen_plan_refreshes_legacy_signal_row_without_current_cost_contract() -> None:
    target = NextOpenAccountTarget(
        label='Main',
        account_reference='KIS:12345678-01',
        budget_krw=Decimal('1000000'),
    )
    row = _preopen_plan_row(1, '005930')
    row.validation_payload = {}

    assert _preopen_plan_covers_latest_snapshots(
        existing_rows=[row],
        snapshots=[_preopen_snapshot(1, '005930')],
        account_targets=[target],
    ) is False


def test_preopen_policy_fingerprint_binds_mode_cost_thresholds_and_account_budget() -> None:
    target = NextOpenAccountTarget(
        label='Main',
        account_reference='KIS:12345678-01',
        budget_krw=Decimal('1000000'),
    )
    baseline_fingerprint = _next_open_policy_fingerprint([target])

    changed_settings = {
        'signal_decider_exec_integration_mode': (
            'dispatch' if settings.signal_decider_exec_integration_mode != 'dispatch' else 'disabled'
        ),
        'signal_decider_next_open_non_spread_round_trip_cost_bps': (
            settings.signal_decider_next_open_non_spread_round_trip_cost_bps + 1
        ),
        'signal_decider_next_open_min_confidence_score_10': (
            settings.signal_decider_next_open_min_confidence_score_10 + 0.1
        ),
        'signal_decider_next_open_min_expected_return_pct': (
            settings.signal_decider_next_open_min_expected_return_pct + 0.1
        ),
        'signal_decider_next_open_min_reward_risk_ratio': (
            settings.signal_decider_next_open_min_reward_risk_ratio + 0.1
        ),
        'signal_decider_next_open_require_active_policy': (
            not settings.signal_decider_next_open_require_active_policy
        ),
        'signal_decider_next_open_block_on_data_warnings': (
            not settings.signal_decider_next_open_block_on_data_warnings
        ),
        'signal_decider_next_open_require_target_and_stop': (
            not settings.signal_decider_next_open_require_target_and_stop
        ),
    }
    for setting_name, changed_value in changed_settings.items():
        with patch.object(settings, setting_name, changed_value):
            assert _next_open_policy_fingerprint([target]) != baseline_fingerprint, setting_name

    changed_budget_target = NextOpenAccountTarget(
        label=target.label,
        account_reference=target.account_reference,
        budget_krw=target.budget_krw + Decimal('1'),
    )
    assert _next_open_policy_fingerprint([changed_budget_target]) != baseline_fingerprint


def test_preopen_plan_never_reuses_nonterminal_row_even_with_matching_fingerprint() -> None:
    target = NextOpenAccountTarget(
        label='Main',
        account_reference='KIS:12345678-01',
        budget_krw=Decimal('1000000'),
    )

    assert _preopen_plan_covers_latest_snapshots(
        existing_rows=[_preopen_plan_row(1, '005930')],
        snapshots=[_preopen_snapshot(1, '005930')],
        account_targets=[target],
    ) is False


def test_exec_dispatch_rejects_legacy_signal_row_without_raw_cost_provenance() -> None:
    row = SimpleNamespace(
        decision_agent_name='signal-decider',
        planned_side='buy',
        eligibility_status=ELIGIBILITY_ELIGIBLE,
        source_market_date=date(2026, 4, 29),
        validation_payload={
            'decision_input_quality_context': {
                'execution_feasibility': {
                    'expected_slippage_bps': 0,
                    'expected_slippage_basis': 'quote_spread_bps',
                },
            },
            'performance_gate': {
                'expected_return_economics': {
                    'status': 'ready',
                    'expected_slippage_bps': '0',
                    'expected_slippage_basis': 'quote_spread_bps',
                },
            },
        },
    )

    assert SignalDeciderExecIntegrationService._row_is_dispatchable(row) is False


def test_exec_dispatch_requires_consistent_pending_cost_contract() -> None:
    pre_decider_context = {
        'schema_version': 'pre_decider_enrichment_v1',
        'market_data_phase_contract': {
            'schema_version': 'market_data_phase_contract_v1',
            'recommendation_basis': 'latest_completed_eod',
            'realtime_quote_orderbook_required': False,
            'eod_reference_price_accepted': True,
            'not_applicable_realtime_is_expected': True,
        },
        'quote_orderbook_snapshot': {
            'status': 'stale_eod',
            'snapshot_type': 'eod_stale',
            'quote_freshness_status': 'stale',
            'spread_bps': None,
        },
    }

    def validation(*, warnings: list[dict] | None = None, slippage_bps=None) -> dict:
        return {
            'execution_cost_evidence_policy_version': 'next_open_cost_evidence_v1',
            'blocking_reasons': [],
            'warnings': warnings if warnings is not None else [
                {'code': 'transaction_cost_evidence_pending_live_delegated_to_exec_watch'}
            ],
            'pre_decider_enrichment_context': pre_decider_context,
            'performance_gate': {
                'expected_return_economics': {
                    'status': 'pending_live_cost_confirmation',
                    'expected_slippage_bps': slippage_bps,
                    'expected_slippage_basis': 'unavailable',
                    'server_non_spread_round_trip_cost_basis': 'deferred_to_exec_final_full_cost_check',
                    'estimated_total_transaction_cost_bps': None,
                },
            },
        }

    row = SimpleNamespace(
        decision_agent_name='signal-decider',
        planned_side='buy',
        eligibility_status=ELIGIBILITY_ELIGIBLE,
        source_market_date=date(2026, 4, 29),
        validation_payload=validation(),
    )
    assert SignalDeciderExecIntegrationService._row_is_dispatchable(row) is True
    invalid_schema = validation()
    invalid_schema['pre_decider_enrichment_context'] = {
        **pre_decider_context,
        'schema_version': 'legacy',
    }
    for candidate in (validation(warnings=[]), validation(slippage_bps='0'), invalid_schema):
        row.validation_payload = candidate
        assert SignalDeciderExecIntegrationService._row_is_dispatchable(row) is False


def test_next_open_cost_gate_never_trusts_precomputed_cost_without_raw_quote() -> None:
    execution_feasibility = {
        'expected_slippage_bps': 0,
        'expected_slippage_basis': 'quote_spread_bps',
    }

    assert _next_open_performance_cost_evidence(
        dispatches_to_exec=True,
        execution_feasibility_context=execution_feasibility,
        pre_decider_enrichment_context={},
    ) == (None, 'unavailable')
    assert _next_open_performance_cost_evidence(
        dispatches_to_exec=False,
        execution_feasibility_context=execution_feasibility,
        pre_decider_enrichment_context={'quote_orderbook_snapshot': {'status': 'available'}},
    ) == (None, 'unavailable')


def test_preopen_plan_revalidates_unrouted_short_term_watch_feedback() -> None:
    snapshot = SimpleNamespace(
        id=7,
        symbol='035420',
        agent_name='short-term-decider',
        response_payload={'tactical_action': 'watch_for_trigger'},
        request_payload={'symbol_day_context': {'company': {'market': 'KOSPI'}}},
    )
    synthetic_target = NextOpenAccountTarget(
        label='UNSPECIFIED_ROUTE',
        account_reference='KIS:00000000-00',
        budget_krw=Decimal('0'),
    )
    row = SimpleNamespace(
        account_reference='KIS:00000000-00',
        symbol='035420',
        decision_agent_name='short-term-decider',
        decision_snapshot_id=7,
        execution_status='planned',
        validation_payload={
            'preopen_policy_fingerprint': _next_open_policy_fingerprint([synthetic_target]),
        },
    )

    assert _preopen_plan_covers_latest_snapshots(
        existing_rows=[],
        snapshots=[snapshot],
        account_targets=[],
    ) is False
    assert _preopen_plan_covers_latest_snapshots(
        existing_rows=[row],
        snapshots=[snapshot],
        account_targets=[],
    ) is False
    changed_mode = (
        'dispatch'
        if settings.signal_decider_exec_integration_mode != 'dispatch'
        else 'disabled'
    )
    with patch.object(settings, 'signal_decider_exec_integration_mode', changed_mode):
        assert _preopen_plan_covers_latest_snapshots(
            existing_rows=[row],
            snapshots=[snapshot],
            account_targets=[],
        ) is False


def test_preopen_plan_refreshes_when_same_snapshot_row_was_updated() -> None:
    target = NextOpenAccountTarget(
        label='Main',
        account_reference='KIS:12345678-01',
        budget_krw=Decimal('1000000'),
    )
    row_updated_at = datetime(2026, 4, 29, 20, 0, tzinfo=timezone.utc)
    snapshot_updated_at = datetime(2026, 4, 29, 20, 5, tzinfo=timezone.utc)

    assert _preopen_plan_covers_latest_snapshots(
        existing_rows=[_preopen_plan_row(1, '005930', updated_at=row_updated_at)],
        snapshots=[_preopen_snapshot(1, '005930', updated_at=snapshot_updated_at)],
        account_targets=[target],
    ) is False


def test_preopen_plan_revalidates_current_policy_fingerprint_for_terminal_rows() -> None:
    snapshot = SimpleNamespace(
        id=8,
        symbol='035420',
        agent_name='short-term-decider',
        response_payload={'tactical_action': 'watch_for_trigger'},
        request_payload={'symbol_day_context': {'company': {'market': 'KOSPI'}}},
        updated_at=None,
    )
    target = NextOpenAccountTarget(
        label='Main',
        account_reference='KIS:12345678-01',
        budget_krw=Decimal('1000000'),
    )

    stored_fingerprint = _next_open_policy_fingerprint([target])

    def row(execution_status: str) -> SimpleNamespace:
        return SimpleNamespace(
            account_reference=target.account_reference,
            symbol=snapshot.symbol,
            decision_agent_name='short-term-decider',
            decision_snapshot_id=snapshot.id,
            execution_status=execution_status,
            validation_payload={
                'preopen_policy_fingerprint': stored_fingerprint,
            },
            updated_at=None,
        )

    changed_mode = (
        'dispatch'
        if settings.signal_decider_exec_integration_mode != 'dispatch'
        else 'disabled'
    )
    with patch.object(
        settings,
        'signal_decider_exec_integration_mode',
        changed_mode,
    ):
        for terminal_status in (
            EXECUTION_STATUS_SUBMITTED,
            EXECUTION_STATUS_DELEGATED_FOR_EXEC_AGENT_SIZING,
        ):
            assert _preopen_plan_covers_latest_snapshots(
                existing_rows=[row(terminal_status)],
                snapshots=[snapshot],
                account_targets=[target],
            ) is False, terminal_status

        for active_status in ('planned', EXECUTION_STATUS_DRY_RUN, 'submit_failed'):
            assert _preopen_plan_covers_latest_snapshots(
                existing_rows=[row(active_status)],
                snapshots=[snapshot],
                account_targets=[target],
            ) is False, active_status


class FakeOrderService:
    def __init__(self) -> None:
        self.calls: list[dict] = []

    async def submit_buy_order(self, **kwargs):
        self.calls.append(kwargs)
        request_row = upsert_order_request(
            {
                'broker_name': 'kis',
                'client_order_id': kwargs['client_order_id'],
                'source': kwargs['source'],
                'account_reference': kwargs['account_reference'],
                'symbol': kwargs['symbol'],
                'side': 'buy',
                'order_type': kwargs['order_type'],
                'requested_quantity': kwargs['quantity'],
                'requested_price': None,
                'time_in_force': kwargs['time_in_force'],
                'strategy_context_payload': kwargs['strategy_context_payload'],
                'request_payload': {'from': 'fake-next-open-order-service'},
                'validation_status': 'valid',
                'submission_status': 'submitted',
                'submitted_at': '2026-04-30T00:00:05+00:00',
            }
        )
        order_row = upsert_broker_order(
            {
                'order_request_id': request_row['id'],
                'broker_name': 'kis',
                'broker_order_id': f"BROKER-{kwargs['symbol']}",
                'client_order_id': kwargs['client_order_id'],
                'account_reference': kwargs['account_reference'],
                'symbol': kwargs['symbol'],
                'side': 'buy',
                'order_type': kwargs['order_type'],
                'requested_quantity': kwargs['quantity'],
                'requested_price': None,
                'accepted_quantity': kwargs['quantity'],
                'accepted_price': None,
                'filled_quantity': '0',
                'remaining_quantity': kwargs['quantity'],
                'time_in_force': kwargs['time_in_force'],
                'current_status': 'submitted',
                'first_submitted_at': '2026-04-30T00:00:05+00:00',
                'last_broker_update_at': '2026-04-30T00:00:05+00:00',
                'raw_latest_payload': {'from': 'fake-next-open-order-service'},
                'snapshot_payload': {'status': 'submitted'},
            }
        )
        return {
            'created': True,
            'idempotent_replay': False,
            'request': request_row,
            'order': order_row,
            'events': [],
        }


class FakeCalendarClient:
    def __init__(self, rows: list[dict]) -> None:
        self.rows = rows
        self.calls: list[dict] = []

    async def fetch_krx_holiday_calendar(self, **kwargs):
        self.calls.append(kwargs)
        return {'output': list(self.rows)}


class NextOpenRefreshUnitTests(unittest.TestCase):
    def test_scope_state_reads_use_signal_decider_db_budget(self) -> None:
        service = SignalDeciderNextOpenExecutionService()
        session = MagicMock()
        session.execute.return_value.scalars.return_value.all.return_value = []
        session.execute.return_value.all.return_value = []
        session_context = MagicMock()
        session_context.__enter__.return_value = session
        session_context.__exit__.return_value = False

        with (
            patch.object(settings, 'signal_decider_db_statement_timeout_ms', 300_000),
            patch.object(settings, 'signal_decider_db_lock_timeout_ms', 30_000),
            patch(
                'app.orders.next_open_execution.session_scope',
                return_value=session_context,
            ) as scoped_session,
        ):
            result = service._load_latest_decider_scope_state(
                source_market_date=date(2026, 9, 23),
                target_trade_date=date(2026, 9, 28),
            )

        scoped_session.assert_called_once_with(
            statement_timeout_ms=300_000,
            lock_timeout_ms=30_000,
        )
        self.assertEqual(result['selected_by_key'], {})

    def test_policy_context_versions_include_only_actionable_signals(self) -> None:
        def snapshot(action: str, policy_version: str) -> SimpleNamespace:
            return SimpleNamespace(
                agent_name='signal-decider',
                policy_version=policy_version,
                next_day_open_action=action,
                decision_action=action,
                request_payload={
                    'symbol_day_context': {'market': 'KOSPI'},
                },
            )

        self.assertEqual(
            _actionable_signal_policy_versions(
                [
                    snapshot('wait', 'wait-policy'),
                    snapshot('reject', 'reject-policy'),
                    snapshot('buy', 'buy-policy'),
                ]
            ),
            ['buy-policy'],
        )

    def test_compact_refresh_response_skips_detailed_serialization(self) -> None:
        target_trade_date = date(2026, 4, 30)
        rows = [SimpleNamespace(id=1)]
        service = SignalDeciderNextOpenExecutionService()

        with (
            patch.object(
                service,
                '_load_plan_rows',
                return_value=rows,
            ) as load_plan_rows,
            patch.object(
                service,
                '_serialize_row',
                return_value={'plan_item_id': 1},
            ) as serialize_row,
        ):
            compact_rows, compact_items = (
                service._load_plan_refresh_response(
                    target_trade_date=target_trade_date,
                    compact_response=True,
                )
            )
            load_plan_rows.assert_called_once_with(
                target_trade_date=target_trade_date,
                account_reference=None,
                include_payloads=False,
                include_validation_payload=True,
            )
            serialize_row.assert_not_called()

            load_plan_rows.reset_mock()
            detailed_rows, detailed_items = (
                service._load_plan_refresh_response(
                    target_trade_date=target_trade_date,
                    compact_response=False,
                )
            )

        self.assertIs(compact_rows, rows)
        self.assertEqual(compact_items, [])
        self.assertIs(detailed_rows, rows)
        self.assertEqual(detailed_items, [{'plan_item_id': 1}])
        load_plan_rows.assert_called_once_with(
            target_trade_date=target_trade_date,
            account_reference=None,
        )
        serialize_row.assert_called_once_with(rows[0])

    def test_completion_manifest_partitions_the_exact_parent_cohort(self) -> None:
        def snapshot(
            *,
            snapshot_id: int,
            symbol: str,
            agent_name: str,
            action: str,
        ) -> SimpleNamespace:
            response_payload = (
                {'tactical_action': action}
                if agent_name == 'short-term-decider'
                else {}
            )
            if (
                agent_name == 'short-term-decider'
                and action in SHORT_TERM_ACTIONABLE_ACTIONS
            ):
                response_payload.update(
                    {
                        'trigger_price': '100',
                        'chase_limit_price': '105',
                        'target_price': '120',
                        'stop_loss_price': '90',
                        'trigger_conditions': ['price touches trigger'],
                    }
                )
            return SimpleNamespace(
                id=snapshot_id,
                symbol=symbol,
                agent_name=agent_name,
                decision_run_id=f'decision-{snapshot_id}',
                next_day_open_action=action,
                decision_action=action,
                entry_price_basis=(
                    'trigger_limit'
                    if agent_name == 'short-term-decider'
                    and action in SHORT_TERM_ACTIONABLE_ACTIONS
                    else None
                ),
                target_price=(
                    Decimal('120')
                    if agent_name == 'short-term-decider'
                    and action in SHORT_TERM_ACTIONABLE_ACTIONS
                    else None
                ),
                stop_loss_price=(
                    Decimal('90')
                    if agent_name == 'short-term-decider'
                    and action in SHORT_TERM_ACTIONABLE_ACTIONS
                    else None
                ),
                response_payload=response_payload,
                request_payload={
                    'symbol_day_context': {'market': 'KOSPI'},
                },
            )

        def row(
            *,
            row_id: int,
            snapshot_id: int,
            symbol: str,
            agent_name: str,
            account_reference: str,
        ) -> SimpleNamespace:
            return SimpleNamespace(
                id=row_id,
                decision_snapshot_id=snapshot_id,
                decision_agent_name=agent_name,
                account_reference=account_reference,
                symbol=symbol,
                eligibility_status=ELIGIBILITY_ELIGIBLE,
                traceability_payload={
                    'handoff_intent': 'tactical_buy',
                    'handoff_active': agent_name == 'short-term-decider',
                    'exec_monitoring_active': agent_name
                    == 'short-term-decider',
                },
                validation_payload={},
            )

        short_actionable = snapshot(
            snapshot_id=1,
            symbol='000660',
            agent_name='short-term-decider',
            action='scalp_buy_candidate',
        )
        short_wait = snapshot(
            snapshot_id=2,
            symbol='005930',
            agent_name='short-term-decider',
            action='wait',
        )
        signal_actionable = snapshot(
            snapshot_id=3,
            symbol='005930',
            agent_name='signal-decider',
            action='buy',
        )
        invalid_wait = snapshot(
            snapshot_id=4,
            symbol='051910',
            agent_name='signal-decider',
            action='wait',
        )
        rowless_actionable = snapshot(
            snapshot_id=5,
            symbol='068270',
            agent_name='signal-decider',
            action='buy',
        )
        scope_state = {
            'source_run': {'run_id': 'parent-run'},
            'source_role_symbol_scopes': {
                'short-term-decider': ['005930', '000660', '005930'],
                'signal-decider': ['068270', '035420', '051910', '005930'],
            },
            'selected_by_key': {
                ('000660', 'short-term-decider'): short_actionable,
                ('005930', 'short-term-decider'): short_wait,
                ('005930', 'signal-decider'): signal_actionable,
                ('035420', 'signal-decider'): None,
                ('051910', 'signal-decider'): invalid_wait,
                ('068270', 'signal-decider'): rowless_actionable,
            },
            'authoritative_run_id_by_key': {
                ('035420', 'signal-decider'): 'missing-decision-run',
            },
        }
        fingerprints_by_symbol = {
            symbol: {
                'authority_fingerprint': f'authority:{symbol}',
                'decision_input_generation_validation': {
                    'generation_fingerprint': f'generation:{symbol}',
                },
            }
            for symbol in ('000660', '005930', '035420', '051910', '068270')
        }
        agent_context = {
            'authority_fingerprint': 'authority:all',
            'decision_input_generation_validation': {
                'generation_fingerprint': 'generation:all',
            },
            '_candidate_contexts_by_symbol': fingerprints_by_symbol,
        }
        rows = [
            row(
                row_id=12,
                snapshot_id=3,
                symbol='005930',
                agent_name='signal-decider',
                account_reference='KIS:22222222-01',
            ),
            row(
                row_id=11,
                snapshot_id=3,
                symbol='005930',
                agent_name='signal-decider',
                account_reference='KIS:11111111-01',
            ),
            row(
                row_id=10,
                snapshot_id=1,
                symbol='000660',
                agent_name='short-term-decider',
                account_reference='KIS:33333333-01',
            ),
        ]
        service = SignalDeciderNextOpenExecutionService()

        with patch(
            'app.orders.next_open_execution._execution_plan_row_authority_fingerprint',
            side_effect=lambda item: f'row-authority:{item.id}',
        ):
            manifest = service._build_completion_manifest(
                scope_state=scope_state,
                generation_validation={
                    'valid_snapshot_ids': [1, 2, 3, 5],
                    'invalid_snapshot_ids': [4],
                },
                agent_context_completeness=agent_context,
                rows=rows,
            )

        self.assertEqual(
            manifest['role_symbol_scopes'],
            {
                'short-term-decider': ['000660', '005930'],
                'signal-decider': ['005930', '035420', '051910', '068270'],
            },
        )
        self.assertEqual(manifest['parent_run_id'], 'parent-run')
        self.assertEqual(manifest['decision_count'], 6)
        self.assertEqual(manifest['included_decision_count'], 2)
        self.assertEqual(manifest['excluded_decision_count'], 1)
        self.assertEqual(manifest['incomplete_decision_count'], 3)
        self.assertEqual(manifest['included_item_count'], 3)
        partition = {
            (item['symbol'], item['decision_agent_name']): item
            for item in manifest['decision_partition']
        }
        self.assertEqual(
            partition[('005930', 'short-term-decider')]['exclusion'],
            {
                'kind': 'non_actionable',
                'reason_code': 'latest_snapshot_not_actionable',
            },
        )
        self.assertEqual(
            partition[('051910', 'signal-decider')]['disposition'],
            'incomplete',
        )
        self.assertEqual(
            partition[('068270', 'signal-decider')]['disposition'],
            'incomplete',
        )
        self.assertEqual(
            partition[('035420', 'signal-decider')]['decision_run_id'],
            'missing-decision-run',
        )
        self.assertEqual(
            partition[('005930', 'signal-decider')]['included_items'],
            [
                {
                    'plan_item_id': 11,
                    'account_reference': 'KIS:11111111-01',
                    'eligibility_status': ELIGIBILITY_ELIGIBLE,
                    'handoff_active': False,
                    'exec_monitoring_active': False,
                    'row_authority_fingerprint': 'row-authority:11',
                },
                {
                    'plan_item_id': 12,
                    'account_reference': 'KIS:22222222-01',
                    'eligibility_status': ELIGIBILITY_ELIGIBLE,
                    'handoff_active': False,
                    'exec_monitoring_active': False,
                    'row_authority_fingerprint': 'row-authority:12',
                },
            ],
        )
        digest_payload = {
            key: value
            for key, value in manifest.items()
            if key != 'manifest_digest'
        }
        expected_digest = hashlib.sha256(
            json.dumps(
                digest_payload,
                ensure_ascii=True,
                sort_keys=True,
                separators=(',', ':'),
            ).encode('utf-8')
        ).hexdigest()
        self.assertEqual(manifest['manifest_digest'], expected_digest)


class AgentContextCompletenessUnitTests(unittest.TestCase):
    def test_candidate_scope_uses_only_roles_selected_for_each_symbol(self) -> None:
        source_market_date = date(2026, 9, 30)
        source_run = {
            'run_id': 'feedback-cycle-2026-09-30-role-scoped',
            'status': 'completed',
            'request_payload': {
                'mode': 'daily_retry_cycle_role_sequenced',
                'role_symbol_scopes': {
                    'short-term-decider': ['005930'],
                    'signal-decider': ['000660'],
                },
            },
        }
        short_snapshot = object()
        signal_snapshot = object()
        scope_state = {
            'source_run': source_run,
            'source_role_symbol_scopes': {
                'short-term-decider': ['005930'],
                'signal-decider': ['000660'],
            },
            'selected_by_key': {
                ('005930', 'short-term-decider'): short_snapshot,
                ('000660', 'signal-decider'): signal_snapshot,
            },
            'authoritative_run_id_by_key': {
                ('005930', 'short-term-decider'): source_run['run_id'],
                ('000660', 'signal-decider'): source_run['run_id'],
            },
            'failures_by_key': {},
            'run_snapshots': [source_run],
            'evidenced_scope_keys': {
                ('005930', 'short-term-decider'),
                ('000660', 'signal-decider'),
            },
        }
        service = SignalDeciderNextOpenExecutionService()

        result = service._build_agent_context_completeness_context(
            source_market_date=source_market_date,
            candidate_symbols=['005930', '000660'],
            scope_state=scope_state,
        )

        self.assertEqual(result['status'], 'complete')
        self.assertEqual(result['evaluation_scope_count'], 2)
        self.assertEqual(result['completed_scope_count'], 2)
        self.assertEqual(result['out_of_cohort_scopes'], [])
        self.assertEqual(
            result['_candidate_contexts_by_symbol']['005930']['evaluation_scope_count'],
            1,
        )
        self.assertEqual(
            result['_candidate_contexts_by_symbol']['000660']['evaluation_scope_count'],
            1,
        )

    def test_empty_candidate_scope_uses_source_decision_cohort(self) -> None:
        source_market_date = date(2026, 9, 11)
        latest_run = {
            'run_id': 'feedback-cycle-2026-09-11-decision',
            'status': 'partial',
            'symbols_total': 160,
            'completed_count': 60,
            'failed_count': 100,
            'started_at': datetime(2026, 9, 12, 13, 36, tzinfo=timezone.utc),
            'completed_at': datetime(2026, 9, 12, 14, 57, tzinfo=timezone.utc),
            'request_payload': {
                'mode': 'daily_retry_cycle_role_sequenced',
                'roles': ['short-term-decider', 'signal-decider'],
                'symbols': ['005930', '000660'],
                'requested_symbols': ['005930', '000660'],
                'role_symbol_scopes': {
                    'short-term-decider': ['005930', '000660'],
                    'signal-decider': ['005930', '000660'],
                },
            },
        }
        failure = {
            'symbol': '000660',
            'agent_name': 'short-term-decider',
            'run_id': 'repair-short-term',
            'failure_kind': 'response_contract_invalid',
            'retryable': True,
            'summary_payload': {},
            'context_payload': {},
        }
        scope_state = {
            'selected_by_key': {
                ('005930', 'short-term-decider'): object(),
                ('005930', 'signal-decider'): object(),
                ('000660', 'short-term-decider'): None,
                ('000660', 'signal-decider'): object(),
            },
            'authoritative_run_id_by_key': {
                ('005930', 'short-term-decider'): 'initial-short-term',
                ('005930', 'signal-decider'): 'initial-signal',
                ('000660', 'short-term-decider'): 'repair-short-term',
                ('000660', 'signal-decider'): 'initial-signal',
            },
            'failures_by_key': {
                ('000660', 'short-term-decider'): failure,
            },
            'run_snapshots': [],
        }
        service = SignalDeciderNextOpenExecutionService()

        with (
            patch(
                'app.orders.next_open_execution.agent_context_feedback_run_state_service.find_latest_run',
                return_value=latest_run,
            ) as find_latest_run,
            patch.object(
                service,
                '_load_latest_decider_scope_state',
                return_value=scope_state,
            ),
        ):
            result = service._build_agent_context_completeness_context(
                source_market_date=source_market_date,
                candidate_symbols=[],
            )

        find_latest_run.assert_called_once_with(
            market_date=source_market_date,
            requested_symbols=None,
            requested_roles=['short-term-decider', 'signal-decider'],
            request_modes=['daily_retry_cycle_role_sequenced'],
        )
        self.assertEqual(result['candidate_set_basis'], 'source_decision_run')
        self.assertEqual(result['status'], 'incomplete')
        self.assertEqual(result['cohort_status'], 'incomplete')
        self.assertTrue(result['has_incomplete_agent_context'])
        self.assertEqual(result['evaluation_scope_count'], 4)
        self.assertEqual(result['completed_scope_count'], 3)
        self.assertEqual(result['failure_count'], 1)
        self.assertEqual(result['pending_scope_count'], 0)
        self.assertEqual(result['latest_run']['completed_count'], 60)
        self.assertEqual(result['latest_run']['failed_count'], 100)

    def test_complete_candidate_scope_reports_incomplete_source_cohort(self) -> None:
        source_market_date = date(2026, 9, 11)
        source_run = {
            'run_id': 'feedback-cycle-source',
            'status': 'partial',
            'symbols_total': 4,
            'completed_count': 3,
            'failed_count': 1,
            'request_payload': {
                'mode': 'daily_retry_cycle_role_sequenced',
                'roles': ['short-term-decider', 'signal-decider'],
                'role_symbol_scopes': {
                    'short-term-decider': ['005930', '000660'],
                    'signal-decider': ['005930', '000660'],
                },
            },
        }
        failed_scope = ('000660', 'short-term-decider')
        service = SignalDeciderNextOpenExecutionService()
        scope_state = {
            'selected_by_key': {
                ('005930', 'short-term-decider'): object(),
                ('005930', 'signal-decider'): object(),
                failed_scope: None,
                ('000660', 'signal-decider'): object(),
            },
            'authoritative_run_id_by_key': {failed_scope: 'failed-child'},
            'failures_by_key': {
                failed_scope: {
                    'symbol': '000660',
                    'agent_name': 'short-term-decider',
                    'run_id': 'failed-child',
                    'failure_kind': 'response_contract_invalid',
                    'retryable': True,
                    'summary_payload': {},
                    'context_payload': {},
                }
            },
            'run_snapshots': [],
        }

        with (
            patch(
                'app.orders.next_open_execution.agent_context_feedback_run_state_service.find_latest_run',
                return_value=source_run,
            ),
            patch.object(
                service,
                '_load_latest_decider_scope_state',
                return_value=scope_state,
            ),
        ):
            result = service._build_agent_context_completeness_context(
                source_market_date=source_market_date,
                candidate_symbols=['005930'],
            )

        self.assertEqual(result['status'], 'complete')
        self.assertEqual(result['cohort_status'], 'incomplete')
        self.assertFalse(result['candidate_set_definitive'])
        self.assertFalse(result['has_incomplete_agent_context'])
        self.assertEqual(result['failure_count'], 0)
        self.assertEqual(result['cohort_failure_count'], 1)

    def test_candidate_without_source_cohort_is_unknown(self) -> None:
        service = SignalDeciderNextOpenExecutionService()
        with (
            patch(
                'app.orders.next_open_execution.agent_context_feedback_run_state_service.find_latest_run',
                return_value=None,
            ),
            patch.object(
                service,
                '_load_latest_decider_scope_state',
                return_value={
                    'selected_by_key': {},
                    'authoritative_run_id_by_key': {},
                    'failures_by_key': {},
                    'run_snapshots': [],
                },
            ),
        ):
            result = service._build_agent_context_completeness_context(
                source_market_date=date(2026, 9, 11),
                candidate_symbols=['005930'],
            )

        self.assertEqual(result['status'], 'unknown')
        self.assertIsNone(result['has_incomplete_agent_context'])
        self.assertEqual(result['reason'], 'source_decision_cohort_missing')


class NextOpenExecutionServiceTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        AgentContextFeedback.__table__.create(bind=engine, checkfirst=True)
        AgentContextFeedbackFailure.__table__.create(bind=engine, checkfirst=True)
        AgentContextFeedbackRun.__table__.create(bind=engine, checkfirst=True)
        OrderRequest.__table__.create(bind=engine, checkfirst=True)
        BrokerOrder.__table__.create(bind=engine, checkfirst=True)
        CurrentMarketSnapshotCache.__table__.create(bind=engine, checkfirst=True)
        SignalDeciderDecisionSnapshot.__table__.create(bind=engine, checkfirst=True)
        SignalDeciderWaitRecheckEvent.__table__.create(
            bind=engine,
            checkfirst=True,
        )
        SignalDeciderPolicyVersion.__table__.create(bind=engine, checkfirst=True)
        SignalDeciderExecutionPlanItem.__table__.create(bind=engine, checkfirst=True)

    def setUp(self) -> None:
        suffix = uuid4().hex[:8].upper()
        self.policy_version = f'signal_decider_policy_test_{suffix.lower()}'
        self.account_reference = f'KIS:12{suffix[:6]}-01'
        self.market_date = date(2026, 4, 29)
        self.target_trade_date = date(2026, 4, 30)
        self.feedback_run_ids: list[str] = []
        self.feedback_failure_symbols: list[str] = []
        self.wait_recheck_event_ids: list[int] = []
        with session_scope() as session:
            self._preexisting_policy_versions = set(
                session.execute(
                    select(SignalDeciderPolicyVersion.policy_version)
                ).scalars()
            )
        self.original_settings = {
            'signal_decider_next_open_account_targets': settings.signal_decider_next_open_account_targets,
            'signal_decider_next_open_enabled': settings.signal_decider_next_open_enabled,
            'signal_decider_next_open_dry_run': settings.signal_decider_next_open_dry_run,
            'signal_decider_next_open_min_confidence_score_10': settings.signal_decider_next_open_min_confidence_score_10,
            'signal_decider_next_open_min_expected_return_pct': settings.signal_decider_next_open_min_expected_return_pct,
            'signal_decider_next_open_non_spread_round_trip_cost_bps': settings.signal_decider_next_open_non_spread_round_trip_cost_bps,
            'signal_decider_next_open_require_active_policy': settings.signal_decider_next_open_require_active_policy,
            'signal_decider_next_open_block_on_data_warnings': settings.signal_decider_next_open_block_on_data_warnings,
            'signal_decider_next_open_require_target_and_stop': settings.signal_decider_next_open_require_target_and_stop,
            'signal_decider_exec_integration_mode': settings.signal_decider_exec_integration_mode,
            'signal_decider_exec_runtime_mode': settings.signal_decider_exec_runtime_mode,
        }
        self._previous_active_policy_states: list[tuple[str, datetime | None]] = []
        self.addCleanup(self._restore_fixture_state)
        settings.signal_decider_next_open_account_targets = f'Main={self.account_reference}@1500000'
        settings.signal_decider_next_open_enabled = True
        settings.signal_decider_next_open_dry_run = False
        settings.signal_decider_next_open_min_confidence_score_10 = 6.0
        settings.signal_decider_next_open_min_expected_return_pct = 0.0
        self.decision_quality_clock_patcher = patch(
            'app.agent_context.decision_input_quality._utcnow',
            return_value=datetime(2026, 4, 29, 0, 57, 20, tzinfo=timezone.utc),
        )
        self.decision_quality_clock_patcher.start()
        self.addCleanup(self.decision_quality_clock_patcher.stop)
        settings.signal_decider_next_open_non_spread_round_trip_cost_bps = 0.0
        settings.signal_decider_next_open_require_active_policy = True
        settings.signal_decider_next_open_block_on_data_warnings = True
        settings.signal_decider_next_open_require_target_and_stop = True
        settings.signal_decider_exec_integration_mode = 'disabled'
        settings.signal_decider_exec_runtime_mode = 'mock'
        self.enrichment_preflight_patcher = patch(
            'app.orders.next_open_execution.inspect_pykrx_enrichment_preflight',
            side_effect=lambda **kwargs: {
                'market_date': str(kwargs.get('market_date') or self.market_date),
                'status': 'ready',
                'allowed': True,
                'required_categories': ['sector_classification', 'investor_flow_symbol', 'short_selling'],
                'failed_categories': [],
                'zero_coverage_categories': [],
                'category_row_counts': {
                    'sector_classification': 1,
                    'investor_flow_symbol': 1,
                    'short_selling': 1,
                },
            },
        )
        self.enrichment_preflight_mock = self.enrichment_preflight_patcher.start()
        self.addCleanup(self.enrichment_preflight_patcher.stop)

        def usable_candidate_enrichment_rows(*, symbols=None, categories=None, **_kwargs):
            return [
                row
                for symbol in (symbols or [])
                for row in _usable_candidate_pykrx_rows(
                    symbol,
                    categories=tuple(
                        categories
                        or (
                            'sector_classification',
                            'investor_flow_symbol',
                            'short_selling',
                        )
                    ),
                )
            ]

        self.candidate_enrichment_rows_patcher = patch(
            'app.orders.next_open_execution.load_daily_pykrx_enrichment_rows',
            side_effect=usable_candidate_enrichment_rows,
        )
        self.candidate_enrichment_rows_patcher.start()
        self.addCleanup(self.candidate_enrichment_rows_patcher.stop)

        def complete_agent_context(
            *,
            source_market_date,
            candidate_symbols=None,
            **_kwargs,
        ):
            return {
                'schema_version': 'agent_context_completeness_v1',
                'source_market_date': source_market_date.isoformat(),
                'candidate_symbols': sorted(set(candidate_symbols or [])),
                'candidate_set_basis': (
                    'latest_signal_decider_snapshots'
                    if candidate_symbols
                    else 'source_decision_run'
                ),
                'status': 'complete',
                'cohort_status': 'complete',
                'has_incomplete_agent_context': False,
                'candidate_set_definitive': True,
                'authority_fingerprint': 'test-agent-context-authority',
                'latest_run': None,
                'failure_count': 0,
                'failure_groups': [],
            }

        self.agent_context_completeness_patcher = patch.object(
            SignalDeciderNextOpenExecutionService,
            '_build_agent_context_completeness_context',
            side_effect=complete_agent_context,
        )
        self.agent_context_completeness_mock = (
            self.agent_context_completeness_patcher.start()
        )
        self.addCleanup(self.agent_context_completeness_patcher.stop)
        self.agent_context_from_state_patcher = patch.object(
            SignalDeciderNextOpenExecutionService,
            '_build_agent_context_completeness_from_state',
            side_effect=complete_agent_context,
        )
        self.agent_context_from_state_mock = (
            self.agent_context_from_state_patcher.start()
        )
        self.addCleanup(self.agent_context_from_state_patcher.stop)
        def valid_snapshot_generations(
            *,
            market_date,
            snapshots,
            full_source_revalidation_actionable_only=False,
            policy_context_as_of_date=None,
        ):
            snapshot_ids = sorted(int(snapshot.id) for snapshot in snapshots)
            identity_by_id = {
                int(snapshot.id): {
                    'symbol': str(snapshot.symbol).strip().upper(),
                    'agent_name': str(snapshot.agent_name).strip(),
                }
                for snapshot in snapshots
            }
            return {
                'schema_version': 'persisted_decider_generation_validation_v1',
                'market_date': str(market_date),
                'valid_snapshot_ids': snapshot_ids,
                'invalid_snapshot_ids': [],
                'validations': [
                    {
                        'snapshot_id': snapshot_id,
                        **identity_by_id[snapshot_id],
                        'status': 'valid',
                        'reason': 'test_generation_unchanged',
                    }
                    for snapshot_id in snapshot_ids
                ],
                'generation_fingerprint': (
                    'test-snapshot-generation:'
                    + ','.join(str(snapshot_id) for snapshot_id in snapshot_ids)
                ),
            }

        self.snapshot_generation_patcher = patch(
            'app.orders.next_open_execution.agent_feedback_orchestrator.revalidate_persisted_decider_snapshots',
            side_effect=valid_snapshot_generations,
        )
        self.snapshot_generation_mock = self.snapshot_generation_patcher.start()
        self.addCleanup(self.snapshot_generation_patcher.stop)
        self.calendar_client = FakeCalendarClient(
            [
                {'bass_dt': '20260429', 'opnd_yn': 'Y'},
                {'bass_dt': '20260430', 'opnd_yn': 'Y'},
            ]
        )
        set_krx_calendar_provider(KisKrxTradingCalendarProvider(client=self.calendar_client))
        self.addCleanup(reset_krx_calendar_provider)
        self._seed_policy_version()

    def _restore_fixture_state(self) -> None:
        reset_krx_calendar_provider()
        for key, value in self.original_settings.items():
            setattr(settings, key, value)
        with session_scope() as session:
            session.execute(
                delete(AgentContextFeedbackRun).where(
                    AgentContextFeedbackRun.run_id.in_(self.feedback_run_ids)
                )
            )
            if self.feedback_failure_symbols:
                session.execute(
                    delete(AgentContextFeedbackFailure).where(
                        AgentContextFeedbackFailure.market_date == self.market_date,
                        AgentContextFeedbackFailure.symbol.in_(
                            self.feedback_failure_symbols
                        ),
                    )
                )
            if self.wait_recheck_event_ids:
                session.execute(
                    delete(SignalDeciderWaitRecheckEvent).where(
                        SignalDeciderWaitRecheckEvent.id.in_(
                            self.wait_recheck_event_ids
                        )
                    )
                )
            session.execute(
                delete(SignalDeciderExecutionPlanItem).where(
                    SignalDeciderExecutionPlanItem.account_reference == self.account_reference
                )
            )
            session.execute(
                delete(BrokerOrder).where(
                    BrokerOrder.account_reference == self.account_reference
                )
            )
            session.execute(
                delete(OrderRequest).where(
                    OrderRequest.account_reference == self.account_reference
                )
            )
            session.execute(
                delete(SignalDeciderDecisionSnapshot).where(
                    SignalDeciderDecisionSnapshot.policy_version == self.policy_version
                )
            )
            session.execute(
                delete(SignalDeciderDecisionSnapshot).where(
                    SignalDeciderDecisionSnapshot.agent_name == 'short-term-decider',
                    SignalDeciderDecisionSnapshot.market_date == self.market_date,
                )
            )
            session.execute(
                delete(SignalDeciderPolicyVersion).where(
                    SignalDeciderPolicyVersion.policy_version == self.policy_version
                )
            )
            session.execute(
                delete(SignalDeciderPolicyVersion).where(
                    SignalDeciderPolicyVersion.policy_version.not_in(
                        self._preexisting_policy_versions
                    )
                )
            )

            session.flush()
            for policy_version, retired_at in self._previous_active_policy_states:
                previous_policy = (
                    session.query(SignalDeciderPolicyVersion)
                    .filter(SignalDeciderPolicyVersion.policy_version == policy_version)
                    .one_or_none()
                )
                if previous_policy is not None:
                    previous_policy.status = 'active'
                    previous_policy.retired_at = retired_at

    def test_dispatch_generation_samples_market_clock_after_authority_locks(
        self,
    ) -> None:
        authority_locked = False
        market_state_call_count = 0

        def mark_authority_locked(_session) -> None:
            nonlocal authority_locked
            authority_locked = True

        def get_market_state() -> MarketState:
            nonlocal market_state_call_count
            market_state_call_count += 1
            if market_state_call_count > 1:
                self.assertTrue(authority_locked)
            return MarketState(
                market='KRX',
                state='PREOPEN',
                is_trading_day=True,
                is_open=False,
                server_time='2026-04-30T08:59:59+09:00',
                session_open_at='2026-04-30T09:00:00+09:00',
                session_close_at='2026-04-30T15:30:00+09:00',
            )

        service = SignalDeciderNextOpenExecutionService(
            market_state_getter=get_market_state
        )
        with patch(
            'app.orders.next_open_execution._set_plan_refresh_transaction_timeouts',
        ) as set_transaction_timeouts, patch(
            'app.orders.next_open_execution._lock_dispatch_authority_source_tables',
            side_effect=mark_authority_locked,
        ):
            generation = service.inspect_dispatch_authority_generation(
                target_trade_date=self.target_trade_date,
                expected_row_bindings={},
            )

        self.assertEqual(generation['status'], 'valid')
        self.assertEqual(market_state_call_count, 2)
        set_transaction_timeouts.assert_called_once()

    def test_refresh_revalidates_pykrx_authority_after_source_tables_are_locked(
        self,
    ) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        authority_locked = False
        preflight_lock_states: list[bool] = []
        candidate_lock_states: list[bool] = []

        def mark_authority_locked(_session) -> None:
            nonlocal authority_locked
            authority_locked = True

        def inspect_preflight(**_kwargs) -> dict:
            preflight_lock_states.append(authority_locked)
            return {
                'market_date': self.market_date.isoformat(),
                'status': 'blocked' if authority_locked else 'ready',
                'allowed': not authority_locked,
                'required_categories': [
                    'sector_classification',
                    'investor_flow_symbol',
                    'short_selling',
                ],
                'failed_categories': (
                    ['short_selling'] if authority_locked else []
                ),
                'zero_coverage_categories': (
                    ['short_selling'] if authority_locked else []
                ),
                'category_row_counts': {
                    'sector_classification': 1,
                    'investor_flow_symbol': 1,
                    'short_selling': 0 if authority_locked else 1,
                },
            }

        def load_candidate_rows(*, symbols=None, categories=None, **_kwargs):
            candidate_lock_states.append(authority_locked)
            if authority_locked:
                return []
            return [
                row
                for symbol in (symbols or [])
                for row in _usable_candidate_pykrx_rows(
                    symbol,
                    categories=tuple(categories or ()),
                )
            ]

        with (
            patch(
                'app.orders.next_open_execution._lock_dispatch_authority_source_tables',
                side_effect=mark_authority_locked,
            ),
            patch(
                'app.orders.next_open_execution.inspect_pykrx_enrichment_preflight',
                side_effect=inspect_preflight,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_pykrx_enrichment_rows',
                side_effect=load_candidate_rows,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[
                    {'trade_date': '2026-04-29', 'close_price': 50000}
                ],
            ),
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        self.assertEqual(preflight_lock_states, [False, True])
        self.assertEqual(candidate_lock_states, [False, True])
        self.assertFalse(result['summary']['enrichment_preflight_allowed'])
        self.assertEqual(
            result['summary']['enrichment_preflight_status'],
            'blocked',
        )
        self.assertEqual(result['summary']['eligible_count'], 0)
        self.assertEqual(result['summary']['blocked_count'], 1)
        item = next(
            entry
            for entry in result['items']
            if entry['account_reference'] == self.account_reference
            and entry['symbol'] == '005930'
            and entry['decision_agent_name'] == 'signal-decider'
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(
            item['validation']['candidate_pykrx_enrichment'][
                'missing_categories'
            ],
            [
                'sector_classification',
                'investor_flow_symbol',
                'short_selling',
            ],
        )
        blocking_codes = {
            reason['code']
            for reason in item['validation']['blocking_reasons']
        }
        self.assertIn('pykrx_enrichment_preflight_blocked', blocking_codes)
        self.assertIn('candidate_pykrx_enrichment_missing', blocking_codes)

    def test_refresh_compares_agent_context_over_same_raw_snapshot_cohort(
        self,
    ) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        self._seed_snapshot(symbol='000660')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        def reject_one_generation(*, market_date, snapshots, **_kwargs):
            valid_ids = sorted(
                int(snapshot.id)
                for snapshot in snapshots
                if snapshot.symbol == '005930'
            )
            invalid_ids = sorted(
                int(snapshot.id)
                for snapshot in snapshots
                if snapshot.symbol == '000660'
            )
            return {
                'schema_version': (
                    'persisted_decider_generation_validation_v1'
                ),
                'market_date': str(market_date),
                'valid_snapshot_ids': valid_ids,
                'invalid_snapshot_ids': invalid_ids,
                'validations': [
                    {
                        'snapshot_id': int(snapshot.id),
                        'symbol': snapshot.symbol,
                        'agent_name': snapshot.agent_name,
                        'status': (
                            'valid'
                            if snapshot.symbol == '005930'
                            else 'invalid'
                        ),
                        'reason': (
                            'test_generation_unchanged'
                            if snapshot.symbol == '005930'
                            else 'test_generation_rejected'
                        ),
                    }
                    for snapshot in snapshots
                ],
                'generation_fingerprint': 'test-mixed-generation',
            }

        self.snapshot_generation_mock.side_effect = reject_one_generation
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        initial_symbols = sorted(
            self.agent_context_completeness_mock.call_args.kwargs[
                'candidate_symbols'
            ]
        )
        locked_symbol_sets = [
            sorted(call.kwargs['candidate_symbols'])
            for call in self.agent_context_from_state_mock.call_args_list
        ]
        self.assertEqual(initial_symbols, ['000660', '005930'])
        self.assertEqual(locked_symbol_sets, [['000660', '005930']])
        self.assertEqual(
            {
                item['symbol']
                for item in result['items']
                if item['account_reference'] == self.account_reference
            },
            {'005930'},
        )

    def test_refresh_retries_when_source_parent_scope_changes_without_snapshot_change(
        self,
    ) -> None:
        self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        scope_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date
        )

        def parent_run(*, run_id: str, symbols: list[str], updated_minute: int):
            return {
                'run_id': run_id,
                'status': 'completed',
                'updated_at': datetime(
                    2026, 4, 29, 5, updated_minute, tzinfo=timezone.utc
                ),
                'request_payload': {
                    'mode': 'daily_retry_cycle_role_sequenced',
                    'roles': ['short-term-decider', 'signal-decider'],
                    'role_symbol_scopes': {
                        'short-term-decider': symbols,
                        'signal-decider': symbols,
                    },
                },
            }

        initial_parent = parent_run(
            run_id='source-parent-before',
            symbols=['005930'],
            updated_minute=0,
        )
        changed_parent = parent_run(
            run_id='source-parent-after',
            symbols=['005930', '000660'],
            updated_minute=1,
        )
        initial_fingerprint = service._agent_context_authority_fingerprint(
            source_run=initial_parent,
            scope_state=scope_state,
            candidate_symbols=['005930'],
        )
        initial_context = {
            'schema_version': 'agent_context_completeness_v1',
            'source_market_date': self.market_date.isoformat(),
            'candidate_symbols': ['005930'],
            'candidate_set_basis': 'latest_signal_decider_snapshots',
            'status': 'complete',
            'cohort_status': 'complete',
            'has_incomplete_agent_context': False,
            'candidate_set_definitive': True,
            'authority_fingerprint': initial_fingerprint,
            'latest_run': {'run_id': initial_parent['run_id'], 'status': 'completed'},
            'failure_count': 0,
            'failure_groups': [],
        }
        changed_context = {
            **initial_context,
            'authority_fingerprint': service._agent_context_authority_fingerprint(
                source_run=changed_parent,
                scope_state=scope_state,
                candidate_symbols=['005930'],
            ),
            'latest_run': {
                'run_id': changed_parent['run_id'],
                'status': 'completed',
            },
        }

        with (
            patch.object(
                service,
                '_build_agent_context_completeness_context',
                return_value=initial_context,
            ),
            patch.object(
                service,
                '_build_agent_context_completeness_from_state',
                return_value=changed_context,
            ) as build_current_context,
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
            patch('app.orders.next_open_execution.time.sleep'),
        ):
            with self.assertRaisesRegex(
                RuntimeError,
                'could not bind stable decision inputs',
            ):
                service.refresh_plan_items(
                    target_trade_date=self.target_trade_date,
                    trigger='test',
                )

        self.assertEqual(build_current_context.call_count, 6)

    def _seed_policy_version(self) -> None:
        with session_scope() as session:
            active_policies = (
                session.query(SignalDeciderPolicyVersion)
                .filter(SignalDeciderPolicyVersion.status == 'active')
                .all()
            )
            assert_single_active_policy_fixture_state(
                [active_policy.policy_version for active_policy in active_policies]
            )
            for active_policy in active_policies:
                self._previous_active_policy_states.append(
                    (active_policy.policy_version, active_policy.retired_at)
                )
                active_policy.status = 'retired'
                active_policy.retired_at = datetime.now(timezone.utc)
            session.flush()
            session.add(
                SignalDeciderPolicyVersion(
                    policy_version=self.policy_version,
                    status='active',
                    change_summary='Test active policy.',
                    rule_bundle_payload={'schema_version': 'signal_decider_policy_bundle_v1'},
                    metadata_payload={
                        'schema_version': 'signal_decider_policy_metadata_v1',
                        'activation_mode': 'manual_only',
                        'candidate_activation_required': True,
                    },
                    created_by='test',
                    activated_by='test',
                    activated_at=datetime(2026, 4, 29, 0, 0, tzinfo=timezone.utc),
                )
            )

    def _quality_context(self, *, trading_value_source: str = 'raw', trading_value_krw: int | None = 8_000_000_000) -> dict:
        return {
            'status': 'available',
            'blocks': {
                'liquidity_turnover': {
                    'status': 'available' if trading_value_krw is not None else 'unavailable',
                    'turnover': {
                        'status': 'available' if trading_value_krw is not None else 'missing',
                        'trading_value_source': trading_value_source,
                        'raw_trading_value_krw': trading_value_krw if trading_value_source == 'raw' else None,
                        'estimated_trading_value_krw': trading_value_krw if trading_value_source == 'estimated' else None,
                        'freshness': {'freshness_status': 'fresh', 'provenance_status': 'provider_sourced'},
                    },
                    'liquidity_ranking': {
                        'status': 'available',
                        'avg_trading_value_20d': trading_value_krw or 8_000_000_000,
                        'freshness': {'freshness_status': 'fresh', 'provenance_status': 'provider_sourced'},
                    },
                    'decision_guidance': {'category': 'liquidity_turnover_slippage', 'decision_tier': 'core_execution'},
                },
                'intraday_realtime': {
                    'status': 'available',
                    'quote': {'status': 'available', 'freshness': {'freshness_status': 'fresh', 'provenance_status': 'provider_sourced'}},
                    'decision_guidance': {'category': 'after_hours_intraday_realtime', 'decision_tier': 'core_execution'},
                },
                'technical_evidence': {
                    'status': 'available',
                    'decision_guidance': {'category': 'technical_evidence_support_resistance', 'decision_tier': 'supporting_context'},
                },
                'disclosures_news': {
                    'status': 'empty',
                    'decision_guidance': {'category': 'disclosures_news_events', 'decision_tier': 'auxiliary_context'},
                },
            },
        }

    def _attach_modern_quality_envelope(
        self,
        *,
        snapshot_id: int,
        decider_data_quality_context: dict | None = None,
        pre_decider_enrichment_context: dict | None = None,
    ) -> None:
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            request_payload = copy.deepcopy(snapshot.request_payload or {})
            quality_context = (
                decider_data_quality_context
                if decider_data_quality_context is not None
                else request_payload.get('decider_data_quality_context') or self._quality_context()
            )
            pre_decider_context = (
                pre_decider_enrichment_context
                if pre_decider_enrichment_context is not None
                else request_payload.get('pre_decider_enrichment_context') or self._pre_decider_context()
            )
            request_payload['decider_data_quality_context'] = quality_context
            request_payload['pre_decider_enrichment_context'] = pre_decider_context
            request_payload['decision_input_quality_context'] = build_decision_input_quality_envelope(
                symbol=snapshot.symbol,
                market_date=snapshot.market_date.isoformat(),
                decider_data_quality_context=quality_context,
                pre_decider_enrichment_context=pre_decider_context,
            )
            snapshot.request_payload = request_payload

    def _pre_decider_context(self, *, trading_value_source: str = 'raw', trading_value_krw: int = 8_000_000_000) -> dict:
        return {
            'schema_version': 'pre_decider_enrichment_v1',
            'quote_orderbook_snapshot': {
                'status': 'available',
                'snapshot_type': 'current_quote_cache',
                'market_date': '2026-04-29',
                'quote_freshness_status': 'fresh',
                'quote_freshness_timestamp': '2026-04-29T09:57:00+09:00',
                'as_of_market_date': '2026-04-29',
                'current_price': 50_000,
                'bid_price': 49_975,
                'ask_price': 50_000,
                'spread_points': 25,
                'spread_bps': 5,
                'spread_source_context': 'quote_context',
                'spread_component_source_context': {
                    'current_price': 'quote_context',
                    'bid_price': 'quote_context',
                    'ask_price': 'quote_context',
                    'spread_points': 'quote_context',
                    'spread_bps': 'quote_context',
                },
                'freshness': {
                    'quote_context': {
                        'freshness_status': 'fresh',
                        'provenance_status': 'provider_sourced',
                        'as_of_market_date': '2026-04-29',
                        'as_of_timestamp': '2026-04-29T09:57:00+09:00',
                        'source_tables': ['current_quote_cache', 'quote_snapshots'],
                        'source_provider': 'kis',
                    },
                },
                'source': {'quote_context': 'kis'},
            },
            'trading_value': {
                'status': 'available',
                'source': trading_value_source,
                'raw_trading_value_krw': trading_value_krw if trading_value_source == 'raw' else None,
                'estimated_trading_value_krw': trading_value_krw if trading_value_source == 'estimated' else None,
                'trading_value_krw': trading_value_krw,
            },
            'flow_short_sector_context': {'status': 'available'},
        }

    def _closed_market_pre_decider_context(self, *, spread_bps: float | None = None) -> dict:
        return {
            'schema_version': 'pre_decider_enrichment_v1',
            'market_data_phase_contract': {
                'schema_version': 'market_data_phase_contract_v1',
                'recommendation_basis': 'latest_completed_eod',
                'realtime_quote_orderbook_required': False,
                'eod_reference_price_accepted': True,
                'not_applicable_realtime_is_expected': True,
            },
            'quote_orderbook_snapshot': {
                'status': 'stale_eod',
                'reason': 'closed_market_eod_snapshot',
                'snapshot_type': 'eod_stale',
                'market_date': '2026-04-29',
                'quote_freshness_status': 'stale',
                'as_of_market_date': '2026-04-29',
                'as_of_timestamp': '2026-04-29T15:30:00+09:00',
                'spread_bps': spread_bps,
            },
            'trading_value': {
                'status': 'available',
                'source': 'raw',
                'raw_trading_value_krw': 8_000_000_000,
                'trading_value_krw': 8_000_000_000,
            },
            'flow_short_sector_context': {'status': 'available'},
        }

    def _market_regime_context(self, *, posture: str = 'caution') -> dict:
        return {
            'schema_version': 'market_regime_context_v1',
            'market_date': self.market_date.isoformat(),
            'market': 'KOSPI',
            'posture': posture,
            'reason_code': 'weak_market_breadth' if posture == 'caution' else 'market_regime_normal',
            'reason_summary': 'Market breadth is weak.',
            'source_status': {
                'overall': 'available',
                'market_breadth': 'available',
                'sector_context': 'available',
                'relative_strength_context': 'available',
            },
            'freshness': {'overall_status': 'fresh'},
            'market_breadth': {'up_ratio': 0.42, 'down_ratio': 0.52},
            'sector_context': {'sector_name': 'Semiconductors', 'weak_sector': False},
            'relative_strength_context': {'return_percentile': 0.72, 'volume_percentile': 0.68},
            'recommended_exec_action': 'downsize' if posture == 'caution' else 'allow',
            'recommended_sizing_multiplier': 0.5 if posture == 'caution' else 1.0,
            'missing_fields': [],
        }

    def _live_market_snapshot_context(
        self,
        *,
        observed_at: datetime,
        advancers: int = 250,
        unchanged: int = 20,
        decliners: int = 680,
        partial: bool = False,
    ) -> dict[str, object]:
        symbol_count = advancers + unchanged + decliners
        observed_at_text = observed_at.isoformat()
        snapshot_status = 'partial' if partial else 'ready'
        return {
            'source': 'kis_market_snapshot_v1',
            'source_table': 'current_market_snapshot_cache',
            'snapshot_status': snapshot_status,
            'last_refresh_status': 'degraded' if partial else 'success',
            'as_of': observed_at_text,
            'payload': {
                'status': snapshot_status,
                'as_of': observed_at_text,
                'missing_fields': ['markets.investor_flow'] if partial else [],
                'legs': {
                    'index': {'status': 'ready'},
                    'flow': {'status': 'partial' if partial else 'ready'},
                    'fx': {'status': 'ready'},
                },
                'markets': {
                    'kospi': {
                        'label': 'KOSPI',
                        'index_code': '0001',
                        'value': 2673.0,
                        'change': -27.0,
                        'change_percent': -1.0,
                        'open': 2690.0,
                        'trading_value': 3_000_000,
                        'trading_value_unit': 'million_krw',
                        'prior_trading_value': None,
                        'prior_trading_value_unit': None,
                        'upper_limit_count': 0,
                        'advancers': advancers,
                        'unchanged': unchanged,
                        'decliners': decliners,
                        'lower_limit_count': 0,
                        'breadth_raw_buckets': {
                            'upper_limit_count': 0,
                            'advancers': advancers,
                            'unchanged': unchanged,
                            'decliners': decliners,
                            'lower_limit_count': 0,
                        },
                        'breadth_completeness': {
                            'status': 'verified',
                            'expected_symbol_count': symbol_count,
                            'observed_symbol_count': symbol_count,
                            'limit_bucket_semantics': 'included_in_direction_counts',
                            'verification_basis': (
                                'kis_directional_buckets_with_same_date_completed_master_upper_bound'
                            ),
                            'master_count_relation': 'upper_bound',
                            'coverage_ratio': 1.0,
                            'expected_universe': {
                                'provider': 'kis_master',
                                'market_date': observed_at.date().isoformat(),
                                'completed_at': (
                                    observed_at.replace(hour=8, minute=0, second=0)
                                ).isoformat(),
                                'symbol_count': symbol_count,
                                'relation_to_observed_count': 'upper_bound',
                                'membership_sha256': 'a' * 64,
                            },
                        },
                        'provider_business_date': observed_at.date().isoformat(),
                        'provider_session_time': observed_at.strftime('%H:%M:%S'),
                        'provider_observed_at': observed_at_text,
                        'index_leg': {
                            'status': 'ready',
                            'observation_source': 'kis_index_intraday_bar',
                            'provider_observed_at': observed_at_text,
                        },
                    },
                },
            },
        }

    def _seed_snapshot(
        self,
        *,
        symbol: str,
        market: str | None = 'KOSPI',
        next_day_open_action: str = 'buy',
        data_warnings: list[str] | None = None,
        specialist_disagreement: list[str] | None = None,
        target_price: int = 54000,
        expected_return_pct: float | None = 4.5,
        stop_loss_price: int = 47000,
        pre_decider_enrichment_context: dict[str, object] | None = None,
        decision_run_id: str | None = None,
        feedback_received_at: datetime | None = None,
        entry_price_basis: str = 'next_open',
        trigger_price: int | None = None,
        chase_limit_price: int | None = None,
        trigger_conditions: list[str] | None = None,
        upgrade_target_action: str | None = None,
    ) -> int:
        symbol_day_context = {
            'decider_data_quality_context': self._quality_context(),
            'pre_decider_enrichment_context': (
                self._pre_decider_context()
                if pre_decider_enrichment_context is None
                else pre_decider_enrichment_context
            ),
            'market_regime_context': self._market_regime_context(),
        }
        if market is not None:
            symbol_day_context['company'] = {'market': market}
        with session_scope() as session:
            row = SignalDeciderDecisionSnapshot(
                feedback_id=None,
                market_date=self.market_date,
                symbol=symbol,
                agent_name='signal-decider',
                agent_version='test-agent',
                decision_run_id=decision_run_id or f'run-{symbol}',
                feedback_received_at=feedback_received_at
                or datetime(2026, 4, 29, 6, 0, tzinfo=timezone.utc),
                policy_version=self.policy_version,
                decision_action=next_day_open_action,
                preferred_action=next_day_open_action,
                next_day_open_action=next_day_open_action,
                entry_price_basis=entry_price_basis,
                target_price=target_price,
                expected_return_pct=expected_return_pct,
                stop_loss_price=stop_loss_price,
                suggested_holding_period='3-10 trading days',
                confidence_score_10=7.5,
                conviction_score_10=6.2,
                thesis_summary=f'{symbol} summary',
                supporting_evidence_payload=['Breadth improved.'],
                decision_risks_payload=['Leadership remained narrow.'],
                invalidation_conditions_payload=['Close below support.'],
                data_quality_warnings_payload=data_warnings or [],
                specialist_disagreement_payload=specialist_disagreement or [],
                traceability_payload={
                    'schema_version': 'signal_decider_trace_v2',
                    'gate_checks': {
                        'missing_upstream_roles': [],
                        'decision_support_only': True,
                        'allow_execution_logic': False,
                    },
                },
                input_feature_snapshot_payload={
                    'technical': {'trend_state': 'uptrend'},
                    'meta': {'supporting_evidence_count': 1},
                },
                request_payload={
                    'signal_decider_policy': {
                        'current_version': self.policy_version,
                        'rule_bundle': {
                            'schema_version': (
                                'signal_decider_policy_bundle_v1'
                            ),
                        },
                    },
                    'symbol_day_context': symbol_day_context,
                },
                response_payload={
                    'next_day_open_action': next_day_open_action,
                    'preferred_action': next_day_open_action,
                    'trigger_price': trigger_price,
                    'chase_limit_price': chase_limit_price,
                    'target_price': target_price,
                    'stop_loss_price': stop_loss_price,
                    'trigger_conditions': trigger_conditions or [],
                    'decision_delta': {
                        'upgrade_trigger': {
                            'target_action': upgrade_target_action,
                            'trigger_price': trigger_price,
                            'chase_limit_price': chase_limit_price,
                            'conditions': trigger_conditions or [],
                        }
                    }
                    if upgrade_target_action is not None
                    else None,
                },
                response_summary_payload={'policy_version': self.policy_version},
            )
            session.add(row)
            session.flush()
            return row.id

    @staticmethod
    def _reuse_evidence(
        *,
        symbol: str,
        feedback_run_id: str,
        feedback_received_at: datetime,
        decision_snapshot_id: int,
        feedback_id: int | None = None,
        decision_snapshot_fingerprint: str | None = None,
        decision_snapshot_observed_at: datetime | None = None,
        role: str = 'signal-decider',
    ) -> dict[str, dict[str, dict[str, object]]]:
        return {
            role: {
                symbol: {
                    'schema_version': 'agent_feedback_reuse_evidence_v1',
                    'feedback_id': feedback_id,
                    'feedback_run_id': feedback_run_id,
                    'feedback_received_at': feedback_received_at.isoformat(),
                    'decision_snapshot_id': decision_snapshot_id,
                    'decision_snapshot_fingerprint': (
                        decision_snapshot_fingerprint
                    ),
                    'decision_snapshot_observed_at': (
                        decision_snapshot_observed_at or feedback_received_at
                    ).isoformat(),
                }
            }
        }

    def _seed_feedback_run(
        self,
        *,
        run_id: str,
        symbols: list[str],
        roles: list[str],
        role_symbol_scopes: dict[str, list[str]] | None = None,
        started_at: datetime,
        status: str = 'completed',
        symbols_total: int | None = None,
        completed_count: int | None = None,
        failed_count: int = 0,
        mode: str = 'role_sequential_runtime_buffered',
        reuse_existing: bool = True,
        force_recompute: bool = False,
        parent_run_id: str | None = None,
        child_run_lineage: bool = False,
        reused_symbols_by_role: dict[str, list[str]] | None = None,
        reused_feedback_evidence_by_role: (
            dict[str, dict[str, dict[str, object]]] | None
        ) = None,
        scope: str | None = None,
        scope_authority: dict[str, object] | None = None,
        source_context_overlay_event_ids: dict[str, int] | None = None,
        progress_summary: dict[str, int] | None = None,
    ) -> None:
        self.feedback_run_ids.append(run_id)
        request_payload = {
            'symbols': symbols,
            'requested_symbols': symbols,
            'roles': roles,
            'mode': mode,
            'reuse_existing': reuse_existing,
            'force_recompute': force_recompute,
            'role_symbol_scopes': role_symbol_scopes
            or {role: symbols for role in roles},
        }
        if scope is not None:
            request_payload['scope'] = scope
        if scope_authority is not None:
            request_payload['scope_authority'] = scope_authority
            request_payload['feedback_scope_mode'] = scope_authority[
                'decision_feedback_scope_mode'
            ]
            request_payload['knowledge_cutoff_at'] = scope_authority[
                'knowledge_cutoff_at'
            ]
            request_payload['admission_knowledge_cutoff_at'] = (
                scope_authority['knowledge_cutoff_at']
            )
            request_payload['fs_div'] = scope_authority['fs_div']
            policy_binding = scope_authority.get('policy_binding')
            if isinstance(policy_binding, dict):
                request_payload['idempotency_key'] = policy_binding.get(
                    'idempotency_key'
                )
        if parent_run_id is not None:
            request_payload['parent_run_id'] = parent_run_id
        if source_context_overlay_event_ids is not None:
            request_payload['source_context_overlay_event_ids'] = (
                source_context_overlay_event_ids
            )
        if child_run_lineage:
            request_payload['child_run_lineage'] = {
                'schema_version': 'agent_feedback_child_run_lineage_v1',
                'parent_run_id': run_id,
                'child_link_field': 'parent_run_id',
            }
        with session_scope() as session:
            session.add(
                AgentContextFeedbackRun(
                    run_id=run_id,
                    market_date=self.market_date,
                    status=status,
                    symbols_total=(
                        len(symbols)
                        if symbols_total is None
                        else symbols_total
                    ),
                    completed_count=(
                        len(symbols)
                        if completed_count is None
                        else completed_count
                    ),
                    failed_count=failed_count,
                    request_payload=request_payload,
                    summary_payload={
                        'reused_symbols_by_role': reused_symbols_by_role or {},
                        'reused_feedback_evidence_by_role': (
                            reused_feedback_evidence_by_role or {}
                        ),
                        'progress_summary': progress_summary or {},
                    },
                    started_at=started_at,
                    completed_at=started_at,
                )
            )

    def _seed_completed_weekly_policy_cohort(
        self,
        *,
        symbols: list[str],
        snapshot_received_at_by_key: (
            dict[tuple[str, str], datetime] | None
        ) = None,
        started_at: datetime | None = None,
        short_term_action: str = 'watch_for_trigger',
        signal_action: str = 'buy',
        signal_actions_by_symbol: dict[str, str] | None = None,
    ) -> tuple[str, str, str]:
        normalized_symbols = sorted(symbols)
        roles = ['short-term-decider', 'signal-decider']
        role_symbol_scopes = {
            role: list(normalized_symbols) for role in roles
        }
        weekly_parent = f'weekly-rebind-parent-{uuid4().hex[:8]}'
        short_child = f'weekly-rebind-short-{uuid4().hex[:8]}'
        signal_child = f'weekly-rebind-signal-{uuid4().hex[:8]}'
        scope_authority = {
            'schema_version': 'agent_feedback_scope_authority_v1',
            'kind': 'completed_summary_intersection_authoritative_cohort',
            'source_summary_run_id': 'summary-source-run',
            'source_feedback_scope_mode': 'broad_feedback_universe',
            'decision_feedback_scope_mode': 'decider_scope_fast_path',
            'knowledge_cutoff_at': '2026-04-29T08:30:00+00:00',
            'fs_div': 'CFS',
            'completed_symbols': list(normalized_symbols),
            'admitted_symbol_count': len(normalized_symbols),
            'admitted_symbols_sha256': hashlib.sha256(
                '\n'.join(normalized_symbols).encode('utf-8')
            ).hexdigest(),
            'decider_role_symbol_scopes': role_symbol_scopes,
            'policy_binding': {
                'schema_version': 'weekly_policy_rebind_v1',
                'artifact_version': f'weekly-policy-{uuid4().hex[:8]}',
                'content_sha256': 'a' * 64,
                'source_market_date': self.market_date.isoformat(),
                'target_trade_date': self.target_trade_date.isoformat(),
                'policy_context_as_of_date': (
                    self.target_trade_date.isoformat()
                ),
                'idempotency_key': f'weekly-policy-rebind:{uuid4().hex}',
            },
        }
        exact_scope_total = len(normalized_symbols) * len(roles)
        parent_started_at = started_at or datetime(
            2026,
            4,
            29,
            5,
            0,
            tzinfo=timezone.utc,
        )
        self._seed_feedback_run(
            run_id=weekly_parent,
            symbols=normalized_symbols,
            roles=roles,
            role_symbol_scopes=role_symbol_scopes,
            started_at=parent_started_at,
            symbols_total=exact_scope_total,
            completed_count=exact_scope_total,
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='requested_symbols_scored_by_strategy_aware_prefilter',
            scope_authority=scope_authority,
            force_recompute=True,
        )
        self._seed_feedback_run(
            run_id=short_child,
            symbols=normalized_symbols,
            roles=['short-term-decider'],
            started_at=parent_started_at + timedelta(minutes=10),
            parent_run_id=weekly_parent,
        )
        self._seed_feedback_run(
            run_id=signal_child,
            symbols=normalized_symbols,
            roles=['signal-decider'],
            started_at=parent_started_at + timedelta(minutes=11),
            parent_run_id=weekly_parent,
        )
        received_at_by_key = snapshot_received_at_by_key or {}
        for symbol in normalized_symbols:
            self._seed_short_term_snapshot(
                symbol=symbol,
                tactical_action=short_term_action,
                decision_run_id=short_child,
                feedback_received_at=received_at_by_key.get(
                    (symbol, 'short-term-decider')
                ),
            )
            self._seed_snapshot(
                symbol=symbol,
                next_day_open_action=(signal_actions_by_symbol or {}).get(symbol, signal_action),
                decision_run_id=signal_child,
                feedback_received_at=received_at_by_key.get(
                    (symbol, 'signal-decider')
                ),
            )
        return weekly_parent, short_child, signal_child

    def _strict_completion_parent_proof(
        self,
        *,
        service: SignalDeciderNextOpenExecutionService,
        parent_run_id: str,
        symbols: list[str],
    ) -> dict[str, object]:
        normalized_symbols = sorted(symbols)
        identity_resolution = (
            service.resolve_completion_decision_identities(
                source_market_date=self.market_date,
                parent_run_id=parent_run_id,
                symbols=normalized_symbols,
            )
        )
        self.assertEqual(
            identity_resolution['status'],
            'completed',
            identity_resolution,
        )
        decision_identities = identity_resolution[
            'decision_identities'
        ]
        self.assertEqual(
            len(decision_identities),
            len(normalized_symbols) * len(DECISION_SUPPORT_AGENT_NAMES),
        )
        proof: dict[str, object] = {
            'schema_version': 'stage_completion_scope_v1',
            'kind': 'signal_decider_terminal_progression',
            'roles': list(DECISION_SUPPORT_AGENT_NAMES),
            'source_run_id': parent_run_id,
            'source_summary_run_id': 'summary-source-run',
            'knowledge_cutoff_at': '2026-04-29T08:30:00+00:00',
            'admitted_symbols': normalized_symbols,
            'completed_symbols': normalized_symbols,
            'failed_symbols_by_role': {
                role: [] for role in DECISION_SUPPORT_AGENT_NAMES
            },
            'decision_identities': decision_identities,
            'total_items': (
                len(normalized_symbols)
                * len(DECISION_SUPPORT_AGENT_NAMES)
            ),
            'completed_items': (
                len(normalized_symbols)
                * len(DECISION_SUPPORT_AGENT_NAMES)
            ),
            'failed_items': 0,
        }
        proof['proof_digest'] = hashlib.sha256(
            json.dumps(
                proof,
                ensure_ascii=True,
                sort_keys=True,
                separators=(',', ':'),
            ).encode('utf-8')
        ).hexdigest()
        return proof

    def _seed_short_term_snapshot(
        self,
        *,
        symbol: str,
        market: str | None = 'KOSPI',
        tactical_action: str = 'watch_for_trigger',
        trigger_price: int | None = 50500,
        chase_limit_price: int | None = 51500,
        target_price: int | None = 54000,
        stop_loss_price: int | None = 49000,
        data_warnings: list[str] | None = None,
        pre_decider_enrichment_context: dict[str, object] | None = None,
        decider_data_quality_context: dict[str, object] | None = None,
        include_decider_data_quality_context: bool = True,
        confidence_score_10: float = 7.1,
        input_feature_snapshot_payload: dict[str, object] | None = None,
        objective_technical_snapshot: dict[str, object] | None = None,
        decision_run_id: str | None = None,
        feedback_received_at: datetime | None = None,
        trigger_conditions: list[str] | None = None,
        upgrade_target_action: str | None = None,
    ) -> int:
        generic_action = 'buy' if tactical_action in {'scalp_buy_candidate', 'watch_for_trigger'} else tactical_action
        if generic_action not in {'buy', 'wait', 'reject'}:
            generic_action = 'wait'
        request_payload = {
            'orchestration': {'required_upstream_roles': ['technical-summarizer']},
            'pre_decider_enrichment_context': (
                self._pre_decider_context()
                if pre_decider_enrichment_context is None
                else pre_decider_enrichment_context
            ),
            'market_regime_context': self._market_regime_context(),
        }
        if market is not None or objective_technical_snapshot is not None:
            request_payload['symbol_day_context'] = {}
            if market is not None:
                request_payload['symbol_day_context']['company'] = {'market': market}
            if objective_technical_snapshot is not None:
                request_payload['symbol_day_context']['technical_snapshot'] = objective_technical_snapshot
        if include_decider_data_quality_context:
            request_payload['decider_data_quality_context'] = (
                self._quality_context()
                if decider_data_quality_context is None
                else decider_data_quality_context
            )
        with session_scope() as session:
            row = SignalDeciderDecisionSnapshot(
                feedback_id=None,
                market_date=self.market_date,
                symbol=symbol,
                agent_name='short-term-decider',
                agent_version='test-agent',
                decision_run_id=decision_run_id or f'short-run-{symbol}',
                feedback_received_at=feedback_received_at
                or datetime(2026, 4, 29, 6, 0, tzinfo=timezone.utc),
                policy_version='short_term_decider_contract_v1',
                decision_action=generic_action,
                preferred_action=generic_action,
                next_day_open_action=generic_action,
                entry_price_basis='trigger_limit',
                target_price=target_price,
                expected_return_pct=None,
                stop_loss_price=stop_loss_price,
                suggested_holding_period='1-2 trading days',
                confidence_score_10=confidence_score_10,
                conviction_score_10=6.4,
                thesis_summary=f'{symbol} short-term summary',
                supporting_evidence_payload=['Support held with relative strength.'],
                decision_risks_payload=['Opening range may stay volatile.'],
                invalidation_conditions_payload=['Stop below floor.'],
                data_quality_warnings_payload=data_warnings or [],
                specialist_disagreement_payload=[],
                traceability_payload={
                    'schema_version': 'short_term_decider_trace_v1',
                    'gate_checks': {
                        'missing_upstream_roles': [],
                        'decision_support_only': True,
                        'allow_execution_logic': False,
                    },
                    'tactical_context': {
                        'tactical_action': tactical_action,
                        'trigger_price': trigger_price,
                        'chase_limit_price': chase_limit_price,
                    },
                },
                input_feature_snapshot_payload=(
                    input_feature_snapshot_payload
                    if input_feature_snapshot_payload is not None
                    else {'meta': {'source_agent_name': 'short-term-decider'}}
                ),
                request_payload=request_payload,
                response_payload={
                    'role': 'short-term-decider',
                    'agent_name': 'short-term-decider',
                    'tactical_action': tactical_action,
                    'preferred_action': tactical_action,
                    'trigger_price': trigger_price,
                    'chase_limit_price': chase_limit_price,
                    'target_price': target_price,
                    'stop_loss_price': stop_loss_price,
                    'trigger_conditions': trigger_conditions
                    or ['Price touches the bounded entry trigger.'],
                    'decision_delta': {
                        'upgrade_trigger': {
                            'target_action': upgrade_target_action,
                            'trigger_price': trigger_price,
                            'chase_limit_price': chase_limit_price,
                            'conditions': trigger_conditions
                            or ['Price touches the bounded entry trigger.'],
                        }
                    }
                    if upgrade_target_action is not None
                    else None,
                    'expected_holding_period': '1-2 trading days',
                    'confidence_score_10': confidence_score_10,
                    'conviction_score_10': 6.4,
                    'supporting_evidence': ['Support held with relative strength.'],
                    'tactical_risks': ['Opening range may stay volatile.'],
                    'invalidation_conditions': ['Stop below floor.'],
                    'data_quality_warnings': data_warnings or [],
                },
                response_summary_payload={'model': 'openclaw/short-term-decider'},
            )
            session.add(row)
            session.flush()
            return row.id

    def _service(
        self,
        *,
        order_service=None,
        state='OPEN',
        server_time='2026-04-30T09:01:00+09:00',
        live_market_snapshot_refresher=None,
        weekly_policy_rebind_coordinator=None,
    ):
        return SignalDeciderNextOpenExecutionService(
            order_service=order_service,
            market_state_getter=lambda: MarketState(
                market='KRX',
                state=state,
                is_trading_day=True,
                is_open=state == 'OPEN',
                server_time=server_time,
                session_open_at='2026-04-30T09:00:00+09:00',
                session_close_at='2026-04-30T15:30:00+09:00',
            ),
            live_market_snapshot_refresher=live_market_snapshot_refresher,
            weekly_policy_rebind_coordinator=(
                weekly_policy_rebind_coordinator
            ),
        )

    def _mark_row_as_handed_off(
        self,
        *,
        symbol: str = '005930',
        decision_agent_name: str | None = None,
    ) -> int:
        submitted_at = datetime(2026, 4, 30, 0, 1, tzinfo=timezone.utc)
        with session_scope() as session:
            query = (
                session.query(SignalDeciderExecutionPlanItem)
                .filter(
                    SignalDeciderExecutionPlanItem.account_reference == self.account_reference,
                    SignalDeciderExecutionPlanItem.symbol == symbol,
                )
            )
            if decision_agent_name is not None:
                query = query.filter(
                    SignalDeciderExecutionPlanItem.decision_agent_name
                    == decision_agent_name
                )
            row = query.one()
            row.execution_status = EXECUTION_STATUS_SUBMITTED
            row.submitted_at = submitted_at
            row.submission_payload = {
                'mode': 'exec_dispatch',
                'exec_dispatch': {
                    'plan_id': f'old-plan-{row.id}',
                    'plan_fingerprint': 'old-fingerprint',
                    'dispatch_status': 'accepted',
                    'last_success_at': submitted_at.isoformat(),
                    'item_links': [
                        {
                            'core_item_key': f'core-plan-{row.id}:{intent}',
                            'intent': intent,
                            'side': 'buy' if intent == 'next_open_buy' else 'sell',
                            'exec_plan_id': f'exec-old-plan-{row.id}',
                            'exec_plan_item_id': f'exec-{row.id}-{intent}',
                            'remote_status': 'accepted',
                        }
                        for intent in ('next_open_buy', 'target_sell', 'stop_sell')
                    ],
                },
            }
            return row.id

    def _ack_pending_revocation(
        self,
        *,
        service: SignalDeciderNextOpenExecutionService,
        item: dict,
    ) -> None:
        revocation = item['submission']['revocation']
        request_payload = {
            'plan_id': revocation['plan_id'],
            'replacement_decision_snapshot_id': revocation['replacement_decision_snapshot_id'],
            'items': [
                {
                    'core_item_key': link['core_item_key'],
                    'execution_plan_item_id': link['exec_plan_item_id'],
                }
                for link in revocation['item_links']
            ],
        }
        response_payload = {
            'contract_ack': {'status': 'revoked'},
            'item_acks': [
                {**request_item, 'status': 'revoked'}
                for request_item in request_payload['items']
            ],
        }
        service.apply_exec_revocation_ack(
            row_id=item['plan_item_id'],
            request_payload=request_payload,
            response_payload=response_payload,
            ack_status='revoked',
        )

    def _stage_contract_quarantine_fixture(
        self,
        *,
        short_term: bool,
    ) -> tuple[SignalDeciderNextOpenExecutionService, int, str, list[dict]]:
        if short_term:
            self._seed_short_term_snapshot(
                symbol='005930',
                tactical_action='watch_for_trigger',
            )
        else:
            self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )
        row_id = self._mark_row_as_handed_off()
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            old_plan_id = row.submission_payload['exec_dispatch']['plan_id']
            accepted_links = copy.deepcopy(
                row.submission_payload['exec_dispatch']['item_links']
            )
            entry_intent = 'intraday_watch_buy' if short_term else 'next_open_buy'
            if short_term:
                accepted_links[0]['intent'] = entry_intent
                accepted_links[0]['core_item_key'] = (
                    f'core-plan-{row.id}:{entry_intent}'
                )
                row.submission_payload = {
                    **row.submission_payload,
                    'exec_dispatch': {
                        **row.submission_payload['exec_dispatch'],
                        'item_links': accepted_links,
                    },
                }
            service.stage_exec_contract_quarantine_retirement(
                row=row,
                item_links=[
                    link
                    for link in accepted_links
                    if link['intent'] == entry_intent
                ],
                quarantine_observed_at='2026-04-30T09:10:00+09:00',
                trigger='exec_readback',
                now=datetime(2026, 4, 30, 0, 10, 1, tzinfo=timezone.utc),
            )
        return service, row_id, old_plan_id, accepted_links

    def _refresh_with_live_snapshot(
        self,
        *,
        service: SignalDeciderNextOpenExecutionService,
        snapshot_context: dict[str, object],
        trigger: str,
    ) -> dict:
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=snapshot_context,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            return service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger=trigger,
            )['items'][0]

    def _accepted_watch_fixture(self, *, short_term):
        settings.signal_decider_exec_integration_mode = 'dispatch'
        if short_term:
            self._seed_short_term_snapshot(symbol='005930', tactical_action='watch_for_trigger')
        else:
            self._seed_snapshot(
                symbol='005930', next_day_open_action='wait', entry_price_basis='trigger_limit',
                trigger_price=50_500, chase_limit_price=51_500, target_price=54_000,
                stop_loss_price=49_000, trigger_conditions=['Touch the original trigger.'],
            )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')
        with patch('app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                   return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}]):
            initial = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='seed')['items'][0]
        self.assertEqual(initial['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        row_id = initial['plan_item_id']
        client = SimpleNamespace(
            base_url=settings.signal_decider_exec_base_url,
            bearer_token=settings.signal_decider_exec_bearer_token,
            get_runtime_status=AsyncMock(return_value={'mode': 'mock', 'ready': True}),
            list_execution_plans=AsyncMock(), list_orders=AsyncMock(return_value={'items': []}),
            list_executions=AsyncMock(return_value={'items': []}),
            list_positions=AsyncMock(return_value={'items': []}),
        )
        integration = SignalDeciderExecIntegrationService(client=client)
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            snapshot = session.get(SignalDeciderDecisionSnapshot, row.decision_snapshot_id)
            with patch('app.orders.exec_integration._utcnow',
                       return_value=datetime(2026, 4, 29, 23, 40, tzinfo=timezone.utc)):
                payload, row_links = integration._build_exec_plan_payload(
                    rows=[row], snapshots={snapshot.id: snapshot}, trigger='accepted_fixture',
                )
            response = {
                'plan_id': payload['plan_id'], 'execution_plan_id': 'exec-accepted-plan',
                'accepted_item_count': len(payload['items']), 'rejected_item_count': 0,
                'contract_ack': {
                    'schema_version': EXECUTION_HANDOFF_ACK_SCHEMA_VERSION,
                    'contract_version': EXECUTION_HANDOFF_CONTRACT_VERSION,
                    'capability': EXECUTION_HANDOFF_CAPABILITY, 'plan_id': payload['plan_id'],
                    'status': 'accepted',
                    'dispatch_material_fingerprint': payload['metadata']['dispatch_material_fingerprint'],
                },
                'item_acks': [
                    {'core_item_key': item['core_item_key'], 'execution_plan_id': 'exec-accepted-plan',
                     'execution_plan_item_id': f'exec-accepted-{index}', 'status': 'accepted'}
                    for index, item in enumerate(payload['items'])
                ],
            }
            with patch('app.orders.exec_integration._utcnow',
                       return_value=datetime(2026, 4, 29, 23, 40, tzinfo=timezone.utc)):
                persisted = integration._persist_dispatch_success(
                    rows=[row], submitted_revision_fingerprints={row_id: _row_dispatch_revision_fingerprint(row)},
                    row_links=row_links, plan_id=payload['plan_id'], fingerprint=_fingerprint_exec_plan(payload),
                    payload=payload, response_payload=response, trigger='accepted_fixture',
                )
        self.assertEqual(persisted['dispatch_status'], 'accepted')
        return service, row_id, payload, integration, response, client

    async def _compacted_quarantine_terminal_readback_fixture(self, *, short_term=False):
        service, row_id, payload, integration, response, client = self._accepted_watch_fixture(short_term=short_term)
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            submission = copy.deepcopy(row.submission_payload)
            submission['exec_dispatch']['last_request_summary'] = {
                'metadata': submission['exec_dispatch']['last_request_summary']['metadata'],
            }
            links = submission['exec_dispatch']['item_links']
            links[0].update(remote_status='contract_quarantined', remote_status_source='exec_item_state', current_state={
                'status': 'contract_quarantined',
                'decision': {'reason_code': 'persisted_v4_contract_not_proven'},
            })
            row.submission_payload = submission
            service.stage_exec_contract_quarantine_retirement(
                row=row, item_links=links[:1], quarantine_observed_at='2026-04-30T09:10:00+09:00',
                trigger='real_quarantine', now=datetime(2026, 4, 30, 0, 10, tzinfo=timezone.utc),
            )
            revocation = copy.deepcopy(row.submission_payload['revocation'])
        request = serialize_execution_revocation_payload({
            'schema_version': EXECUTION_REVOCATION_SCHEMA_VERSION,
            'contract_version': EXECUTION_HANDOFF_CONTRACT_VERSION,
            'required_capability': EXECUTION_REVOCATION_CAPABILITY,
            'plan_id': revocation['plan_id'], 'requested_at': revocation['requested_at'],
            'reason_code': revocation['reason_code'], 'replacement_action': 'reject',
            'replacement_decision_snapshot_id': revocation['replacement_decision_snapshot_id'],
            'items': [{'core_item_key': link['core_item_key'], 'execution_plan_item_id': link['exec_plan_item_id'],
                       'decision_snapshot_id': revocation['prior_decision_snapshot_id']} for link in links],
        })
        revoke_response = {
            'plan_id': payload['plan_id'], 'execution_plan_id': 'exec-accepted-plan',
            'contract_ack': {
                'schema_version': EXECUTION_REVOCATION_SCHEMA_VERSION,
                'contract_version': EXECUTION_HANDOFF_CONTRACT_VERSION,
                'capability': EXECUTION_REVOCATION_CAPABILITY,
                'plan_id': payload['plan_id'], 'status': 'manual_review_required',
            },
            'item_acks': [{**item, 'status': 'manual_review_required'} for item in response['item_acks']],
            'reason_code': 'persisted_v4_contract_not_proven', 'revoked_item_count': 0,
            'manual_review_item_count': len(links), 'preserved_item_count': 0,
        }
        with patch('app.orders.next_open_execution._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 1, tzinfo=timezone.utc)):
            service.apply_exec_revocation_ack(row_id=row_id, request_payload=request,
                                              response_payload=revoke_response, ack_status='manual_review_required')
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            original = copy.deepcopy(row.submission_payload)
            without_history = copy.deepcopy(original)
            without_history.pop('revision_history')
            without_history.pop('revocation_history')
            budget = json_size_bytes(slim_signal_decider_exec_submission_payload(without_history).payload)
            compacted = slim_signal_decider_exec_submission_payload(original, max_bytes=budget).payload
            self.assertFalse(compacted.get('revision_history'))
            self.assertFalse(compacted.get('revocation_history'))
            row.submission_payload = compacted
        revoke_response['contract_ack']['status'] = 'revoked'
        revoke_response['reason_code'] = 'exec_contract_quarantined'
        revoke_response.update(revoked_item_count=len(links), manual_review_item_count=0)
        for item in revoke_response['item_acks']:
            item['status'] = 'revoked'
        with patch('app.orders.next_open_execution._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 2, tzinfo=timezone.utc)):
            service.apply_exec_revocation_ack(row_id=row_id, request_payload=request,
                                              response_payload=revoke_response, ack_status='revoked')
        client.list_execution_plans.return_value = {'items': [{
            **response, 'status': 'revoked',
            'item_states': [{**item, 'status': 'revoked', 'terminal': True,
                             'updated_at': '2026-04-30T09:10:05+09:00'} for item in response['item_acks']],
        }]}
        with patch('app.orders.exec_integration._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 5, tzinfo=timezone.utc)):
            await integration.list_signal_decider_exec_overview(
                target_trade_date=self.target_trade_date, account_reference=self.account_reference,
                refresh=True, trigger='actual_terminal_readback',
            )
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            self.assertIn('exec_terminal_state_sync', row.validation_payload,
                          row.submission_payload['exec_dispatch'].get('readback'))
            sync = row.validation_payload['exec_terminal_state_sync']
            self.assertTrue(sync['acknowledged_revocation_stable'])
            self.assertEqual(row.traceability_payload['exec_terminal_state_sync'], sync)
            original_preimage = copy.deepcopy(sync['authority_preimage'])
            self.assertFalse(row.submission_payload.get('revision_history'))
            self.assertNotEqual(_execution_plan_row_authority_fingerprint(row),
                                row.submission_payload['revocation']['revoked_row_authority_fingerprint'])
        with patch('app.orders.exec_integration._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 6, tzinfo=timezone.utc)):
            await integration.list_signal_decider_exec_overview(
                target_trade_date=self.target_trade_date, account_reference=self.account_reference,
                refresh=True, trigger='repeated_terminal_readback',
            )
        with session_scope() as session:
            self.assertEqual(session.get(SignalDeciderExecutionPlanItem, row_id).validation_payload[
                'exec_terminal_state_sync']['authority_preimage'], original_preimage)
        return service, row_id, payload, integration

    async def _market_revocation_readback(self, *, short_term=False, legacy=True, readback=True):
        service, row_id, original, integration, response, client = self._accepted_watch_fixture(short_term=short_term)
        with patch('app.orders.next_open_execution._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, tzinfo=timezone.utc)):
            service.stage_market_evidence_unavailable_revocations(
                target_trade_date=self.target_trade_date, failure_source='background_runner:open_refresh_failed',
            )
        pending = service.list_plan_items(target_trade_date=self.target_trade_date)['items'][0]
        revocation = pending['submission']['revocation']
        links = revocation['item_links']
        request = serialize_execution_revocation_payload({
            'schema_version': EXECUTION_REVOCATION_SCHEMA_VERSION,
            'contract_version': EXECUTION_HANDOFF_CONTRACT_VERSION,
            'required_capability': EXECUTION_REVOCATION_CAPABILITY,
            'plan_id': revocation['plan_id'], 'requested_at': revocation['requested_at'],
            'reason_code': revocation['reason_code'], 'replacement_action': 'reject',
            'replacement_decision_snapshot_id': revocation['replacement_decision_snapshot_id'],
            'items': [{'core_item_key': link['core_item_key'], 'execution_plan_item_id': link['exec_plan_item_id'],
                       'decision_snapshot_id': revocation['prior_decision_snapshot_id']} for link in links],
        })
        revoke_response = {
            'plan_id': original['plan_id'], 'execution_plan_id': 'exec-accepted-plan',
            'contract_ack': {
                'schema_version': EXECUTION_REVOCATION_SCHEMA_VERSION,
                'contract_version': EXECUTION_HANDOFF_CONTRACT_VERSION,
                'capability': EXECUTION_REVOCATION_CAPABILITY,
                'plan_id': original['plan_id'], 'status': 'revoked',
            },
            'item_acks': [{**item, 'status': 'revoked'} for item in response['item_acks']],
            'reason_code': revocation['reason_code'], 'revoked_item_count': len(links),
            'manual_review_item_count': 0, 'preserved_item_count': 0,
        }
        with patch('app.orders.next_open_execution._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 2, tzinfo=timezone.utc)):
            service.apply_exec_revocation_ack(row_id=row_id, request_payload=request,
                                              response_payload=revoke_response, ack_status='revoked')
        if not readback:
            return row_id, original, integration
        client.list_execution_plans.return_value = {'items': [{
            **response, 'status': 'revoked',
            'item_states': [{**item, 'status': 'revoked', 'terminal': True,
                             'updated_at': '2026-04-30T09:10:03+09:00'} for item in response['item_acks']],
        }]}
        with patch('app.orders.exec_integration._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 5, tzinfo=timezone.utc)):
            await integration.list_signal_decider_exec_overview(
                target_trade_date=self.target_trade_date, account_reference=self.account_reference,
                refresh=True, trigger='market_terminal_readback',
            )
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            self.assertTrue(row.validation_payload['exec_terminal_state_sync']['acknowledged_revocation_stable'])
            if legacy:
                # A budget-limited deployment retained both ACKs but lost the optional archive.
                row.submission_payload = {k: v for k, v in row.submission_payload.items() if k != 'revision_history'}
                for name in ('validation_payload', 'traceability_payload'):
                    data = copy.deepcopy(getattr(row, name))
                    data['exec_terminal_state_sync'].pop('authority_preimage', None)
                    setattr(row, name, data)
        return row_id, original, integration

    def _refresh_market_revocation(self, *, observed_second=10, risk_off=False):
        live = self._live_market_snapshot_context(
            observed_at=datetime(2026, 4, 30, 9, 10, observed_second, tzinfo=timezone(timedelta(hours=9))),
            advancers=250 if risk_off else 650, unchanged=50, decliners=650 if risk_off else 250,
        )
        with patch('app.orders.next_open_execution._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 30, tzinfo=timezone.utc)):
            return self._refresh_with_live_snapshot(
                service=self._service(state='OPEN', server_time='2026-04-30T09:10:30+09:00'),
                snapshot_context=live, trigger='healthy_after_revocation',
            )

    async def test_market_revocation_restores_only_verified_legacy_watch_once(self):
        row_id, original, integration = await self._market_revocation_readback()
        for options in ({'risk_off': True}, {'observed_second': 1}):
            self.assertEqual(self._refresh_market_revocation(**options)['execution_status'], 'revoked')
        recovered = self._refresh_market_revocation()
        self.assertEqual(recovered['execution_status'], EXECUTION_STATUS_AWAITING_TRIGGER)
        self.assertNotIn('exec_dispatch', recovered['submission'])
        self.assertNotIn('core_quantity_sizing', recovered['submission'])
        history = recovered['submission']['revision_history'][-1]
        self.assertEqual(history['dispatch_evidence']['plan_id'], original['plan_id'])
        self.assertEqual(history['dispatch_evidence']['retirement_reason'], 'transient_buy_authority_recovered')
        self.assertEqual(history['evidence_basis'], 'verified_terminal_readback_and_frozen_revocation')
        self.assertNotIn('archived_at', history)
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            snapshot = session.get(SignalDeciderDecisionSnapshot, row.decision_snapshot_id)
            new, _ = integration._build_exec_plan_payload(
                rows=[row], snapshots={snapshot.id: snapshot}, trigger='market_recovery',
            )
        self.assertNotEqual(new['plan_id'], original['plan_id'])
        self.assertEqual(new['items'][0]['intent'], 'intraday_watch_buy')
        for key in ('trigger_price', 'limit_price', 'decision_snapshot_id'):
            self.assertEqual([x.get(key) for x in original['items']], [x.get(key) for x in new['items']])
        self.assertEqual(self._refresh_market_revocation()['submission']['revocation']['recovery'],
                         recovered['submission']['revocation']['recovery'])

    async def test_legacy_market_recovery_refuses_incomplete_or_conflicting_evidence(self):
        row_id, _, _ = await self._market_revocation_readback()
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            original = copy.deepcopy((row.submission_payload, row.validation_payload, row.traceability_payload))
        for fault in (
            'approval', 'block', 'price', 'ack', 'preimage', 'prior', 'revision', 'archive',
            'reconciliation', 'disconnected', 'exposure', 'newer', 'unconfirmed_order', 'malformed',
        ):
            with self.subTest(fault=fault):
                sub, validation, trace = copy.deepcopy(original)
                revocation = sub['revocation']
                latest = sub['exec_dispatch']['readback']
                if fault == 'malformed':
                    validation['exec_terminal_state_sync'] = trace['exec_terminal_state_sync'] = 'unexpected'
                elif fault == 'reconciliation':
                    sub['dispatch_reconciliation'] = {'status': 'manual_review_required'}
                elif fault == 'disconnected':
                    latest['derived_state']['endpoint_statuses']['orders'] = 'unavailable'
                elif fault == 'exposure':
                    latest['derived_state']['open_quantity'] = '1'
                elif fault == 'newer':
                    latest['last_synced_at'] = '2026-04-30T09:10:08+09:00'
                elif fault == 'unconfirmed_order':
                    latest['derived_state']['matched_order_count'] = 1
                elif fault == 'approval':
                    trace['exec_agent_approved'] = True
                elif fault == 'block':
                    validation['blocking_reasons'].append({'code': 'unrelated'})
                elif fault == 'price':
                    sub['exec_dispatch']['item_links'][0]['trigger_price'] += 1
                elif fault == 'ack':
                    sub['revocation_history'][-1]['response']['item_acks'][0]['status'] = 'preserved'
                elif fault == 'preimage':
                    for payload in (validation, trace):
                        payload['exec_terminal_state_sync']['authority_preimage'] = {}
                elif fault == 'prior':
                    revocation['prior_row_authority_fingerprint'] = 'f' * 64
                elif fault == 'revision':
                    sub['exec_dispatch']['dispatch_revision_fingerprint'] = 'e' * 64
                elif fault == 'archive':
                    sub['revision_history'] = [{
                        'decision_snapshot_id': revocation['prior_decision_snapshot_id'],
                        'row_authority_fingerprint': 'd' * 64,
                        'dispatch_evidence': {'plan_id': revocation['plan_id']},
                    }]
                with session_scope() as session:
                    row = session.get(SignalDeciderExecutionPlanItem, row_id)
                    row.submission_payload, row.validation_payload, row.traceability_payload = sub, validation, trace
                self.assertEqual(self._refresh_market_revocation()['execution_status'], 'revoked')
                with session_scope() as session:
                    self.assertEqual(session.get(SignalDeciderExecutionPlanItem, row_id).submission_payload, sub)

    def test_scoped_validation_copies_only_matched_evidence(self):
        class Unrelated(dict):
            def __deepcopy__(self, memo):
                raise AssertionError('copied unrelated generation')
        item = {'symbol': '005930', 'snapshot_id': 3, 'status': 'valid', 'detail': [123]}
        scoped = SignalDeciderNextOpenExecutionService._scope_snapshot_generation_validation(
            generation_validation={'validations': [item, Unrelated(symbol='000660')]},
            candidate_symbols=['005930'],
        )
        self.assertEqual(scoped['validations'], [item])
        scoped['validations'][0]['detail'].append(456)
        self.assertEqual(item['detail'], [123])

    async def test_market_watch_ack_alone_does_not_reauthorize_before_readback(self):
        await self._market_revocation_readback(legacy=False, readback=False)
        self.assertEqual(self._refresh_market_revocation()['execution_status'], 'revoked')

    async def test_legacy_watch_checks_the_exact_final_live_warning_against_both_fingerprints(self):
        row_id, _, _ = await self._market_revocation_readback()
        warning = {
            'code': 'current_live_market_buy_authority_delegated_to_exec_watch',
            'message': 'Live market BUY authority is unavailable or risk-off; keep monitoring the '
                       'trigger-gated candidate while Exec continues to block order submission.',
        }
        with session_scope() as session:
            original = copy.deepcopy(session.get(SignalDeciderExecutionPlanItem, row_id).validation_payload)
        for warnings in ([{**warning, 'message': 'other'}], [warning, warning], [warning, {'code': 'other'}]):
            with session_scope() as session:
                row = session.get(SignalDeciderExecutionPlanItem, row_id)
                row.validation_payload = {**original, 'warnings': [*original['warnings'], *warnings]}
            self.assertEqual(self._refresh_market_revocation()['execution_status'], 'revoked')
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            row.validation_payload = {**original, 'warnings': [*original['warnings'], warning]}
        self.assertEqual(self._refresh_market_revocation(risk_off=True)['execution_status'], 'revoked')
        recovered = self._refresh_market_revocation()
        self.assertEqual(recovered['execution_status'], EXECUTION_STATUS_AWAITING_TRIGGER)
        self.assertNotIn('exec_dispatch', recovered['submission'])

    async def test_current_market_witness_does_not_override_conflicting_dispatch(self):
        row_id, _, _ = await self._market_revocation_readback(legacy=False)
        with session_scope() as session:
            original = copy.deepcopy(session.get(SignalDeciderExecutionPlanItem, row_id).submission_payload)
        for fault in ('revision', 'links', 'status', 'proof'):
            with self.subTest(fault=fault):
                submission = copy.deepcopy(original)
                archive = submission['revision_history'][-1]['dispatch_evidence']
                if fault == 'revision':
                    submission['exec_dispatch']['dispatch_revision_fingerprint'] = 'a' * 64
                elif fault == 'links':
                    archive['item_links'][0]['exec_plan_item_id'] = 'unrelated'
                elif fault == 'status':
                    archive['dispatch_status'] = 'pending_remote_ack'
                else:
                    archive['contract_proof'] = {'plan_id': 'unrelated'}
                with session_scope() as session:
                    session.get(SignalDeciderExecutionPlanItem, row_id).submission_payload = submission
                self.assertEqual(self._refresh_market_revocation()['execution_status'], 'revoked')

    async def test_market_revocation_preserves_watch_through_current_readback(self):
        await self._market_revocation_readback(short_term=True, legacy=False)
        self.assertEqual(self._refresh_market_revocation()['execution_status'], EXECUTION_STATUS_AWAITING_TRIGGER)

    async def _assert_compacted_quarantine_public_planner_recovery(self, *, short_term, risk_off=False):
        _service, row_id, original_payload, integration = await self._compacted_quarantine_terminal_readback_fixture(
            short_term=short_term,
        )
        live = self._live_market_snapshot_context(
            observed_at=datetime(2026, 4, 30, 9, 10, 10, tzinfo=timezone(timedelta(hours=9))),
            advancers=250 if risk_off else 650, unchanged=50, decliners=650 if risk_off else 250,
        )
        open_service = self._service(state='OPEN', server_time='2026-04-30T09:10:30+09:00')
        with patch('app.orders.next_open_execution._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 30, tzinfo=timezone.utc)):
            recovered = self._refresh_with_live_snapshot(service=open_service, snapshot_context=live,
                                                          trigger='real_compacted_recovery')
        self.assertEqual(recovered['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(recovered['execution_status'], EXECUTION_STATUS_AWAITING_TRIGGER)
        self.assertNotIn('exec_dispatch', recovered['submission'])
        if risk_off:
            self.assertEqual(recovered['validation']['current_live_market_authority']['action'], 'reject')
            self.assertIn(
                'current_live_market_buy_authority_delegated_to_exec_watch',
                {reason['code'] for reason in recovered['validation']['warnings']},
            )
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            snapshot = session.get(SignalDeciderDecisionSnapshot, row.decision_snapshot_id)
            replacement, _ = integration._build_exec_plan_payload(
                rows=[row], snapshots={snapshot.id: snapshot}, trigger='new_generation',
            )
        self.assertEqual(recovered['decision_snapshot_id'], int(original_payload['items'][0]['decision_snapshot_id']))
        self.assertEqual(replacement['items'][0]['intent'], 'intraday_watch_buy')
        self.assertNotEqual(replacement['plan_id'], original_payload['plan_id'])
        self.assertNotEqual((replacement['plan_id'], replacement['items'][0]['core_item_key']),
                            (original_payload['plan_id'], original_payload['items'][0]['core_item_key']))
        self.assertEqual([(x.get('trigger_price'), x.get('limit_price')) for x in replacement['items']],
                         [(x.get('trigger_price'), x.get('limit_price')) for x in original_payload['items']])
        audit = recovered['submission']['revision_history'][-1]
        self.assertEqual(audit['evidence_basis'], 'verified_terminal_readback_and_frozen_revocation')
        self.assertEqual(audit['dispatch_evidence']['plan_id'], original_payload['plan_id'])
        self.assertEqual(audit['dispatch_evidence']['retirement_reason'], 'exec_contract_quarantine_recovered')
        self.assertIn('reconstructed_at', audit)
        self.assertNotIn('archived_at', audit)
        with patch('app.orders.next_open_execution._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 30, tzinfo=timezone.utc)):
            repeated = self._refresh_with_live_snapshot(service=open_service, snapshot_context=live,
                                                         trigger='idempotent_compacted_recovery')
        self.assertEqual(repeated['submission']['revocation']['recovery'], recovered['submission']['revocation']['recovery'])
        self.assertEqual(repeated['decision_snapshot_id'], recovered['decision_snapshot_id'])

    async def test_compacted_quarantine_readback_rearms_public_planner_with_new_watch_identity(self):
        await self._assert_compacted_quarantine_public_planner_recovery(short_term=False)

    async def test_compacted_short_term_quarantine_readback_rearms_public_planner(self):
        await self._assert_compacted_quarantine_public_planner_recovery(short_term=True)

    async def test_signal_quarantine_recovers_only_trigger_watch_during_risk_off(self):
        await self._assert_compacted_quarantine_public_planner_recovery(short_term=False, risk_off=True)

    async def test_short_term_quarantine_recovers_only_trigger_watch_during_risk_off(self):
        await self._assert_compacted_quarantine_public_planner_recovery(short_term=True, risk_off=True)

    async def test_risk_off_does_not_recover_watch_with_invalid_price_bounds(self):
        _, row_id, _, _ = await self._compacted_quarantine_terminal_readback_fixture()
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            snapshot = session.get(SignalDeciderDecisionSnapshot, row.decision_snapshot_id)
            snapshot.target_price = 50_000  # below the original trigger
        with patch('app.orders.next_open_execution._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 30, tzinfo=timezone.utc)):
            result = self._refresh_with_live_snapshot(
                service=self._service(state='OPEN', server_time='2026-04-30T09:10:30+09:00'),
                snapshot_context=self._live_market_snapshot_context(
                    observed_at=datetime(2026, 4, 30, 9, 10, 10, tzinfo=timezone(timedelta(hours=9))),
                ),
                trigger='invalid_watch_during_risk_off',
            )
        self.assertEqual(result['execution_status'], EXECUTION_STATUS_REVOKED)
        self.assertNotIn('recovery', result['submission']['revocation'])

    def test_risk_off_does_not_recover_quarantined_immediate_buy(self):
        settings.signal_decider_exec_integration_mode = 'dispatch'
        service, _, old_plan_id, _ = self._stage_contract_quarantine_fixture(short_term=False)
        pending = service.list_plan_items(target_trade_date=self.target_trade_date)['items'][0]
        self._ack_pending_revocation(service=service, item=pending)
        with patch('app.orders.next_open_execution._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 30, tzinfo=timezone.utc)):
            result = self._refresh_with_live_snapshot(
                service=self._service(state='OPEN', server_time='2026-04-30T09:10:30+09:00'),
                snapshot_context=self._live_market_snapshot_context(
                    observed_at=datetime(2026, 4, 30, 9, 10, 10, tzinfo=timezone(timedelta(hours=9))),
                ),
                trigger='quarantined_immediate_buy_during_risk_off',
            )
        self.assertEqual(result['execution_status'], EXECUTION_STATUS_REVOKED)
        self.assertEqual(result['submission']['exec_dispatch']['plan_id'], old_plan_id)
        self.assertNotIn('recovery', result['submission']['revocation'])

    async def test_terminal_preimage_survives_clock_rollback_until_public_planner_recovery(self):
        _service, row_id, original_payload, integration = await self._compacted_quarantine_terminal_readback_fixture()
        with session_scope() as session:
            before = copy.deepcopy(session.get(SignalDeciderExecutionPlanItem, row_id).validation_payload[
                'exec_terminal_state_sync']['authority_preimage'])
        for second in (4, 8):
            with patch('app.orders.exec_integration._utcnow',
                       return_value=datetime(2026, 4, 30, 0, 10, second, tzinfo=timezone.utc)):
                await integration.list_signal_decider_exec_overview(
                    target_trade_date=self.target_trade_date, account_reference=self.account_reference,
                    refresh=True, trigger='clock_rollback' if second == 4 else 'clock_recovered',
                )
            with session_scope() as session:
                row = session.get(SignalDeciderExecutionPlanItem, row_id)
                for value in (row.validation_payload, row.traceability_payload):
                    self.assertEqual(value['exec_terminal_state_sync'].get('authority_preimage'), before)
                oversized = copy.deepcopy(row.submission_payload)
                oversized['exec_dispatch']['last_request_payload'] = {'optional_diagnostics': 'x' * 100_000}
                slimmed = slim_signal_decider_exec_submission_payload(oversized)
                self.assertTrue(slimmed.changed)
                self.assertEqual(slimmed.payload['exec_dispatch']['terminal_state_sync']['authority_preimage'], before)
        live = self._live_market_snapshot_context(
            observed_at=datetime(2026, 4, 30, 9, 10, 10, tzinfo=timezone(timedelta(hours=9))),
            advancers=650, unchanged=50, decliners=250,
        )
        with patch('app.orders.next_open_execution._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 30, tzinfo=timezone.utc)):
            result = self._refresh_with_live_snapshot(
                service=self._service(state='OPEN', server_time='2026-04-30T09:10:30+09:00'),
                snapshot_context=live, trigger='clock_recovered_planner',
            )
        self.assertEqual(result['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(result['execution_status'], EXECUTION_STATUS_AWAITING_TRIGGER)
        self.assertEqual(result['decision_snapshot_id'], int(original_payload['items'][0]['decision_snapshot_id']))

    async def test_repeated_terminal_readback_does_not_invent_a_missing_preimage(self):
        _service, row_id, _payload, integration = await self._compacted_quarantine_terminal_readback_fixture()
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            for payload_name in ('validation_payload', 'traceability_payload'):
                payload = copy.deepcopy(getattr(row, payload_name))
                payload['exec_terminal_state_sync'].pop('authority_preimage')
                setattr(row, payload_name, payload)
        with patch('app.orders.exec_integration._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 7, tzinfo=timezone.utc)):
            await integration.list_signal_decider_exec_overview(
                target_trade_date=self.target_trade_date, account_reference=self.account_reference,
                refresh=True, trigger='legacy_terminal_readback',
            )
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            for payload in (row.validation_payload, row.traceability_payload):
                self.assertNotIn('authority_preimage', payload['exec_terminal_state_sync'])
        live = self._live_market_snapshot_context(
            observed_at=datetime(2026, 4, 30, 9, 10, 10, tzinfo=timezone(timedelta(hours=9))),
            advancers=650, unchanged=50, decliners=250,
        )
        with patch('app.orders.next_open_execution._utcnow',
                   return_value=datetime(2026, 4, 30, 0, 10, 30, tzinfo=timezone.utc)):
            result = self._refresh_with_live_snapshot(
                service=self._service(state='OPEN', server_time='2026-04-30T09:10:30+09:00'),
                snapshot_context=live, trigger='legacy_witness_missing',
            )
        self.assertEqual(result['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(result['execution_status'], EXECUTION_STATUS_REVOKED)

    async def test_compacted_quarantine_public_planner_rejects_unproven_recovery(self):
        _service, row_id, _payload, _integration = await self._compacted_quarantine_terminal_readback_fixture()
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            original = {column.name: copy.deepcopy(getattr(row, column.name)) for column in row.__table__.columns}
        open_service = self._service(state='OPEN', server_time='2026-04-30T09:10:30+09:00')
        for invalid in (
            'price', 'quantity', 'source_date', 'policy', 'agent_authority', 'semantic_trace',
            'semantic_validation', 'foreign_link', 'extra_link_material', 'destination',
            'accepted_proof', 'malformed_material_fingerprint', 'partial_ack', 'preserved_exit', 'missing_ack', 'trailing_invalid_ack',
            'missing_witness', 'forged_preimage', 'foreign_preimage_path', 'mismatched_audit',
            'list_preimage_source', 'dict_preimage_source', 'future_preimage',
            'wrong_terminal_identity', 'contradictory_archive', 'operator_revocation',
            'stale_market', 'market_not_after_quarantine', 'historical_target',
        ):
            with self.subTest(invalid=invalid):
                with session_scope() as session:
                    row = session.get(SignalDeciderExecutionPlanItem, row_id)
                    for key, value in original.items():
                        if key != 'id':
                            setattr(row, key, copy.deepcopy(value))
                    submission, validation, trace = (row.submission_payload, row.validation_payload, row.traceability_payload)
                    if invalid == 'price':
                        submission['exec_dispatch']['item_links'][0]['trigger_price'] += 1
                    elif invalid == 'quantity':
                        row.planned_quantity = Decimal('1')
                    elif invalid == 'source_date':
                        row.source_market_date -= timedelta(days=1)
                    elif invalid == 'policy':
                        row.policy_version = 'foreign-policy'
                    elif invalid == 'agent_authority':
                        validation['agent_context_completeness']['authority_fingerprint'] = 'foreign-agent'
                    elif invalid == 'semantic_trace':
                        trace['unverified_execution_authority'] = True
                    elif invalid == 'semantic_validation':
                        validation['unverified_execution_authority'] = True
                    elif invalid == 'foreign_link':
                        submission['exec_dispatch']['item_links'][0]['exec_plan_item_id'] = 'foreign-item'
                    elif invalid == 'extra_link_material':
                        submission['exec_dispatch']['item_links'][0]['unverified_price_override'] = 999
                    elif invalid == 'destination':
                        submission['exec_dispatch']['destination_binding']['base_url'] = 'http://foreign.invalid'
                    elif invalid == 'accepted_proof':
                        submission['exec_dispatch']['contract_proof']['contract_ack']['dispatch_material_fingerprint'] = 'b' * 64
                    elif invalid == 'malformed_material_fingerprint':
                        submission['exec_dispatch']['dispatch_material_fingerprint'] = []
                    elif invalid == 'partial_ack':
                        submission['revocation_history'][-1]['response']['item_acks'].pop()
                    elif invalid == 'preserved_exit':
                        ack = submission['revocation_history'][-1]['response']
                        ack['item_acks'][1]['status'] = 'preserved_protective_exit'
                        ack.update(revoked_item_count=2, preserved_item_count=1)
                    elif invalid == 'missing_ack':
                        submission.pop('revocation_history')
                    elif invalid == 'trailing_invalid_ack':
                        submission['revocation_history'].append(None)
                    elif invalid == 'missing_witness':
                        validation['exec_terminal_state_sync'].pop('authority_preimage')
                        trace['exec_terminal_state_sync'].pop('authority_preimage')
                    elif invalid == 'forged_preimage':
                        validation['exec_terminal_state_sync']['authority_preimage']['traceability']['handoff_active']['value'] = False
                        trace['exec_terminal_state_sync'] = copy.deepcopy(validation['exec_terminal_state_sync'])
                    elif invalid == 'foreign_preimage_path':
                        validation['exec_terminal_state_sync']['authority_preimage']['traceability']['trigger_price'] = {'present': True, 'value': 1}
                        trace['exec_terminal_state_sync'] = copy.deepcopy(validation['exec_terminal_state_sync'])
                    elif invalid in {'list_preimage_source', 'dict_preimage_source'}:
                        validation['exec_terminal_state_sync']['authority_preimage']['source'] = (
                            [] if invalid == 'list_preimage_source' else {}
                        )
                        trace['exec_terminal_state_sync'] = copy.deepcopy(validation['exec_terminal_state_sync'])
                    elif invalid == 'future_preimage':
                        validation['exec_terminal_state_sync']['authority_preimage']['captured_at'] = '2026-04-30T09:10:31+09:00'
                        trace['exec_terminal_state_sync'] = copy.deepcopy(validation['exec_terminal_state_sync'])
                    elif invalid == 'mismatched_audit':
                        trace['exec_terminal_state_sync']['trigger'] = 'unverified'
                    elif invalid == 'wrong_terminal_identity':
                        submission['exec_dispatch']['item_links'][0]['current_state']['execution_plan_item_id'] = 'foreign-item'
                    elif invalid == 'contradictory_archive':
                        submission['revision_history'] = [{
                            'decision_snapshot_id': str(row.decision_snapshot_id),
                            'row_authority_fingerprint': 'b' * 64,
                            'dispatch_evidence': {'plan_id': submission['revocation']['plan_id']},
                        }]
                    elif invalid == 'operator_revocation':
                        submission['revocation']['reason_code'] = 'candidate_removed'
                    row.submission_payload, row.validation_payload, row.traceability_payload = map(
                        copy.deepcopy, (submission, validation, trace),
                    )
                observed = datetime(2026, 4, 30, 9, 10, 10, tzinfo=timezone(timedelta(hours=9)))
                if invalid == 'stale_market':
                    observed -= timedelta(minutes=10)
                elif invalid == 'market_not_after_quarantine':
                    observed = observed.replace(second=0)
                live = self._live_market_snapshot_context(observed_at=observed,
                                                           advancers=650, unchanged=50, decliners=250)
                now = datetime(2026, 4, 30, 0, 10, 30, tzinfo=timezone.utc)
                if invalid == 'historical_target':
                    now += timedelta(days=1)
                with patch('app.orders.next_open_execution._utcnow', return_value=now):
                    self._refresh_with_live_snapshot(service=open_service, snapshot_context=live,
                                                       trigger=f'refuse_{invalid}')
                with session_scope() as session:
                    row = session.get(SignalDeciderExecutionPlanItem, row_id)
                    self.assertEqual(row.execution_status, EXECUTION_STATUS_REVOKED)
                    self.assertEqual(row.eligibility_status, ELIGIBILITY_BLOCKED)
                    self.assertNotIn('recovery', row.submission_payload['revocation'])

    def test_previous_trading_day_uses_kis_calendar_helper(self) -> None:
        set_krx_calendar_provider(
            KisKrxTradingCalendarProvider(
                client=FakeCalendarClient(
                    [
                        {'bass_dt': '20260101', 'opnd_yn': 'N'},
                        {'bass_dt': '20251231', 'opnd_yn': 'N'},
                        {'bass_dt': '20251230', 'opnd_yn': 'Y'},
                    ]
                )
            )
        )

        self.assertEqual(_previous_trading_day(date(2026, 1, 2)), date(2025, 12, 30))

    def test_list_plan_items_rolls_requested_non_open_date_forward(self) -> None:
        set_krx_calendar_provider(
            KisKrxTradingCalendarProvider(
                client=FakeCalendarClient(
                    [
                        {'bass_dt': '20260602', 'opnd_yn': 'Y'},
                        {'bass_dt': '20260603', 'opnd_yn': 'N'},
                        {'bass_dt': '20260604', 'opnd_yn': 'Y'},
                    ]
                )
            )
        )
        service = self._service(state='PREOPEN', server_time='2026-06-03T08:40:00+09:00')

        result = service.list_plan_items(target_trade_date=date(2026, 6, 3))

        self.assertEqual(result['request']['target_trade_date'], '2026-06-04')
        self.assertEqual(result['summary']['target_trade_date'], '2026-06-04')
        self.assertEqual(result['summary']['source_market_date'], '2026-06-02')

    def test_refresh_plan_items_persists_eligible_and_blocked_buy_candidates(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        eligible_snapshot_id = self._seed_snapshot(symbol='005930')
        blocked_snapshot_id = self._seed_snapshot(
            symbol='000660',
            data_warnings=['Missing final rank page.'],
        )
        self._seed_snapshot(symbol='035420', next_day_open_action='wait')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        def fake_bars(symbol: str, **_kwargs):
            if symbol == '005930':
                return [{'trade_date': '2026-04-29', 'close_price': 50000}]
            if symbol == '000660':
                return [{'trade_date': '2026-04-29', 'close_price': 250000}]
            return []

        with patch('app.orders.next_open_execution.load_daily_bars_for_symbol_range', side_effect=fake_bars):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        self.assertEqual(result['summary']['items_total'], 2)
        self.assertEqual(result['summary']['eligible_count'], 1)
        self.assertEqual(result['summary']['blocked_count'], 1)
        items_by_symbol = {item['symbol']: item for item in result['items']}
        self.assertEqual(items_by_symbol['005930']['decision_snapshot_id'], eligible_snapshot_id)
        self.assertEqual(items_by_symbol['005930']['eligibility_status'], ELIGIBILITY_ELIGIBLE)
        self.assertIsNone(items_by_symbol['005930']['planned_quantity'])
        self.assertEqual(items_by_symbol['000660']['decision_snapshot_id'], blocked_snapshot_id)
        self.assertEqual(items_by_symbol['000660']['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(
            items_by_symbol['000660']['validation']['blocking_reasons'][0]['code'],
            'data_quality_warnings_present',
        )
        self.assertNotIn('035420', items_by_symbol)
        self.assertTrue(self.snapshot_generation_mock.call_args_list)
        self.assertTrue(
            all(
                call.kwargs.get(
                    'full_source_revalidation_actionable_only'
                )
                is True
                for call in self.snapshot_generation_mock.call_args_list
            )
        )

    def _seed_preopen_decider(self) -> str:
        run_id = f'preopen-{uuid4().hex[:8]}'
        self.feedback_run_ids.append(run_id)
        with session_scope() as session:
            session.add(AgentContextFeedbackRun(
                run_id=run_id, market_date=self.market_date, status='running', symbols_total=2,
                request_payload={
                    'mode': 'daily_retry_cycle_role_sequenced',
                    'roles': ['short-term-decider', 'signal-decider'],
                    'symbols': ['005930'],
                },
            ))
        return run_id

    def _seed_blocked_preopen_buy(self) -> int:
        snapshot_id = self._seed_snapshot(symbol='005930')
        with session_scope() as session:
            row = SignalDeciderExecutionPlanItem(
                decision_snapshot_id=snapshot_id, source_market_date=self.market_date,
                target_trade_date=self.target_trade_date, account_reference=self.account_reference,
                policy_version=self.policy_version, symbol='005930', allocation_budget_krw=1500000,
                client_order_id='planned-005930', execution_status='planned', eligibility_status='blocked',
                traceability_payload={
                    'handoff_active': False, 'exec_monitoring_active': False, 'approval_state': 'blocked',
                },
                validation_payload={
                    'handoff': {'exec_monitoring_active': False, 'approval_state': 'blocked'},
                    'blocking_reasons': [{'code': 'agent_context_incomplete_candidate_set'}],
                },
            )
            session.add(row)
            session.flush()
            return row.id

    def test_preopen_waits_for_live_decider_without_blocking_its_heartbeat(self) -> None:
        service = self._service(state='PREOPEN', server_time='2026-04-30T05:37:00+09:00')
        run_id = self._seed_preopen_decider()
        acquired = MagicMock()

        def track_acquisition(session):
            # NOWAIT can retry during a concurrent write. Only a successful
            # lock counts as entering the protected generation check.
            _lock_dispatch_authority_source_tables(session)
            acquired()

        with patch(
            'app.orders.next_open_execution._lock_dispatch_authority_source_tables',
            side_effect=track_acquisition,
        ) as fence:
            for existing in (False, True):
                if existing:
                    self._seed_blocked_preopen_buy()
                result = service.refresh_plan_if_due(target_trade_date=self.target_trade_date)
                fence.assert_not_called()
                self.assertEqual(result['reason'], 'source_decision_cohort_running')
                self.assertFalse(result['triggered'])
                self.assertIsNone(result['completion_manifest'])
            with session_scope() as session:
                parent = session.query(AgentContextFeedbackRun).filter_by(run_id=run_id).one()
                parent.status = 'completed'
                parent.completed_at = datetime.now(UTC)
            service.refresh_plan_if_due(target_trade_date=self.target_trade_date)
            acquired.assert_called_once()

    def test_preopen_preserves_revalidation_for_live_or_uncertain_plan_rows(self) -> None:
        service = self._service(state='PREOPEN', server_time='2026-04-30T05:37:00+09:00')
        self._seed_preopen_decider()
        row_id = self._seed_blocked_preopen_buy()
        with session_scope() as session:
            validation = session.query(SignalDeciderExecutionPlanItem).filter_by(id=row_id).one().validation_payload
        variants = (
            {'eligibility_status': 'eligible'},
            {'eligibility_status': 'monitor_candidate'},
            {'execution_status': 'dispatch_pending_remote_ack'},
            {'planned_side': 'sell'},
            {'first_ready_at': datetime.now(UTC)},
            {'submitted_at': datetime.now(UTC)},
            {'submission_payload': {'exec_dispatch': {'dispatch_status': 'accepted'}}},
            {'traceability_payload': {'handoff_active': True}},
            {'validation_payload': {'handoff': {'exec_monitoring_active': True}}},
            {'validation_payload': {**validation, 'blocking_reasons': [{'code': 'signal_decider_wait_conflict_gate'}]}},
            {'validation_payload': {**validation, 'blocking_reasons': []}},
        )
        with patch(
            'app.orders.next_open_execution._lock_dispatch_authority_source_tables',
            side_effect=RuntimeError('expected authority check'),
        ):
            for fields in variants:
                with self.subTest(fields=fields):
                    with session_scope() as session:
                        row = session.get(SignalDeciderExecutionPlanItem, row_id)
                        original = {field: getattr(row, field) for field in fields}
                        for field, value in fields.items():
                            setattr(row, field, value)
                    with self.assertRaisesRegex(RuntimeError, 'expected authority check'):
                        service.refresh_plan_if_due(target_trade_date=self.target_trade_date)
                    with session_scope() as session:
                        row = session.get(SignalDeciderExecutionPlanItem, row_id)
                        for field, value in original.items():
                            setattr(row, field, value)

    def test_preopen_deferral_excludes_open_manual_final_and_stale_runs(self) -> None:
        run_id = self._seed_preopen_decider()
        service = self._service(state='PREOPEN', server_time='2026-04-30T05:37:00+09:00')
        with patch(
            'app.orders.next_open_execution._lock_dispatch_authority_source_tables',
            side_effect=RuntimeError('expected authority check'),
        ):
            for trigger in ('manual', 'daily_pipeline_post_decider', 'eod_post_decider'):
                with self.subTest(trigger=trigger), self.assertRaisesRegex(RuntimeError, 'expected authority check'):
                    service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger=trigger)
            with self.assertRaisesRegex(RuntimeError, 'expected authority check'):
                self._service().refresh_plan_if_due(target_trade_date=self.target_trade_date)
            with patch(
                'app.orders.next_open_execution._acquire_plan_refresh_advisory_lock',
                side_effect=lambda *args, **kwargs: setattr(service, 'market_state_getter', self._service().market_state_getter),
            ), self.assertRaisesRegex(RuntimeError, 'expected authority check'):
                service.refresh_plan_if_due(target_trade_date=self.target_trade_date)
            service = self._service(state='PREOPEN', server_time='2026-04-30T05:37:00+09:00')
            with session_scope() as session:
                parent = session.query(AgentContextFeedbackRun).filter_by(run_id=run_id).one()
                parent.updated_at = datetime.now(UTC) - timedelta(days=3)
            with self.assertRaisesRegex(RuntimeError, 'expected authority check'):
                service.refresh_plan_if_due(target_trade_date=self.target_trade_date)

    def test_preopen_preserves_target_session_authority_and_unrelated_candidates(self) -> None:
        service = self._service(state='PREOPEN', server_time='2026-04-30T05:37:00+09:00')
        self._seed_preopen_decider()
        scope = uuid4().hex
        with session_scope() as session:
            session.add(CoreExecBuyAuthorityState(
                scope_key=scope, provider='kis', market='KRX', currency='KRW', runtime_mode='mock',
                account_reference=self.account_reference, latest_observation_id=scope,
                latest_delivery_sequence=1, latest_material_fingerprint=scope,
                latest_action='allow_new_buy', market_date=self.target_trade_date,
                evaluated_at=datetime.now(UTC), delivery_status='acknowledged',
            ))
        with patch(
            'app.orders.next_open_execution._lock_dispatch_authority_source_tables',
            side_effect=RuntimeError('expected authority check'),
        ):
            try:
                with self.assertRaisesRegex(RuntimeError, 'expected authority check'):
                    service.refresh_plan_if_due(target_trade_date=self.target_trade_date)
            finally:
                with session_scope() as session:
                    session.execute(delete(CoreExecBuyAuthorityState).where(CoreExecBuyAuthorityState.scope_key == scope))
            self._seed_snapshot(symbol='000660')
            with self.assertRaisesRegex(RuntimeError, 'expected authority check'):
                service.refresh_plan_if_due(target_trade_date=self.target_trade_date)

    def test_scheduler_refresh_reuses_initial_scope_state_before_locked_reread(
        self,
    ) -> None:
        self.agent_context_completeness_patcher.stop()
        self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        with (
            patch.object(
                service,
                '_load_latest_decider_scope_state',
                wraps=service._load_latest_decider_scope_state,
            ) as load_scope_state,
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[
                    {'trade_date': '2026-04-29', 'close_price': 50000}
                ],
            ),
        ):
            result = service.refresh_plan_if_due(
                target_trade_date=self.target_trade_date,
            )

        self.assertIn('summary', result)
        self.assertEqual(result['items'], [])
        self.assertEqual(
            result['completion_manifest']['schema_version'],
            'next_open_completion_manifest_v1',
        )
        self.assertEqual(len(result['completion_manifest']['manifest_digest']), 64)
        self.assertEqual(load_scope_state.call_count, 2)
        self.assertIsNone(
            load_scope_state.call_args_list[0].kwargs.get('_session')
        )
        self.assertIsNotNone(
            load_scope_state.call_args_list[1].kwargs.get('_session')
        )

    def test_refresh_revokes_decision_observed_at_target_session_open(
        self,
    ) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            feedback_received_at=datetime(
                2026,
                4,
                29,
                23,
                59,
                59,
                tzinfo=timezone.utc,
            ),
        )
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            initial = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='before_target_open_cutoff',
            )
            with session_scope() as session:
                snapshot = session.get(
                    SignalDeciderDecisionSnapshot,
                    snapshot_id,
                )
                snapshot.feedback_received_at = datetime(
                    2026,
                    4,
                    30,
                    0,
                    0,
                    tzinfo=timezone.utc,
                )
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='at_target_open_cutoff',
            )

        self.assertEqual(initial['summary']['eligible_count'], 1)
        item = next(
            row for row in refreshed['items'] if row['symbol'] == '005930'
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn(
            'decision_snapshot_after_target_open',
            {
                reason['code']
                for reason in item['validation']['blocking_reasons']
            },
        )

    def test_scope_tombstones_late_latest_snapshot_without_older_fallback(
        self,
    ) -> None:
        older_snapshot_id = self._seed_snapshot(
            symbol='005930',
            feedback_received_at=datetime(
                2026,
                4,
                29,
                23,
                59,
                59,
                tzinfo=timezone.utc,
            ),
        )
        late_snapshot_id = self._seed_snapshot(
            symbol='005930',
            feedback_received_at=datetime(
                2026,
                4,
                30,
                0,
                0,
                tzinfo=timezone.utc,
            ),
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
        )

        key = ('005930', 'signal-decider')
        self.assertIsNone(state['selected_by_key'][key])
        self.assertEqual(
            state['expired_snapshot_by_key'][key]['snapshot_id'],
            late_snapshot_id,
        )
        self.assertNotEqual(older_snapshot_id, late_snapshot_id)

    def test_refresh_keeps_late_reject_and_avoid_as_terminal_completion(self) -> None:
        self.agent_context_completeness_patcher.stop()
        self.agent_context_from_state_patcher.stop()
        parent_run_id = f'late-terminal-{uuid4().hex[:10]}'
        short_run_id = f'{parent_run_id}-short'
        signal_run_id = f'{parent_run_id}-signal'
        symbols = ['000660', '005930', '035420']
        self._seed_feedback_run(
            run_id=parent_run_id,
            symbols=symbols,
            roles=['short-term-decider', 'signal-decider'],
            role_symbol_scopes={
                'short-term-decider': ['000660', '035420'],
                'signal-decider': ['005930'],
            },
            started_at=datetime(2026, 4, 29, 23, 0, tzinfo=timezone.utc),
            symbols_total=3,
            completed_count=3,
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_snapshot(symbol='005930')
        self._seed_short_term_snapshot(symbol='000660')
        observed_at = datetime(2026, 4, 30, 0, 15, tzinfo=timezone.utc)
        for run_id, role, role_symbols in (
            (short_run_id, 'short-term-decider', ['000660', '035420']),
            (signal_run_id, 'signal-decider', ['005930']),
        ):
            self._seed_feedback_run(
                run_id=run_id,
                symbols=role_symbols,
                roles=[role],
                started_at=observed_at,
                parent_run_id=parent_run_id,
            )
        for symbol, action in [('000660', 'reject'), ('035420', 'avoid_chase')]:
            self._seed_short_term_snapshot(
                symbol=symbol,
                tactical_action=action,
                decision_run_id=short_run_id,
                feedback_received_at=observed_at,
            )
        self._seed_snapshot(
            symbol='005930',
            next_day_open_action='reject',
            decision_run_id=signal_run_id,
            feedback_received_at=observed_at,
        )

        result = self._service(server_time='2026-04-30T09:20:00+09:00').refresh_plan_items(
            target_trade_date=self.target_trade_date,
            trigger='late_terminal_completion',
        )

        self.assertEqual(
            result['summary']['agent_context_completeness']['cohort_status'],
            'complete',
            result['summary']['agent_context_completeness'],
        )
        self.assertEqual(result['completion_manifest']['decision_count'], 3)
        self.assertEqual(result['completion_manifest']['excluded_decision_count'], 3)
        self.assertEqual(result['completion_manifest']['incomplete_decision_count'], 0)
        self.assertEqual(result['items'], [])

    def test_late_weekly_rejection_cannot_restore_sibling_buy_authority(self) -> None:
        self._assert_late_weekly_rejection_keeps_atomic_entry_fence()

    def test_targeted_late_rejection_cannot_restore_weekly_sibling_buy(self) -> None:
        self._assert_late_weekly_rejection_keeps_atomic_entry_fence(targeted_overlay=True)

    def _assert_late_weekly_rejection_keeps_atomic_entry_fence(
        self, *, targeted_overlay: bool = False,
    ) -> None:
        self.agent_context_completeness_patcher.stop()
        self.agent_context_from_state_patcher.stop()
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_completed_weekly_policy_cohort(
            symbols=['000660', '005930'],
            signal_actions_by_symbol=None if targeted_overlay else {'005930': 'reject'},
            snapshot_received_at_by_key=None if targeted_overlay else {
                ('005930', 'signal-decider'): datetime(
                    2026, 4, 30, 0, 15, tzinfo=timezone.utc,
                ),
            },
        )
        if targeted_overlay:
            parent_run_id = f'weekly-overlay-{uuid4().hex[:10]}'
            child_run_id = f'{parent_run_id}-signal'
            observed_at = datetime(2026, 4, 30, 0, 15, tzinfo=timezone.utc)
            self._seed_feedback_run(
                run_id=parent_run_id, symbols=['005930'], roles=['signal-decider'],
                started_at=observed_at, mode='daily_retry_cycle_role_sequenced',
                scope='requested_symbols_scored_by_strategy_aware_prefilter',
                child_run_lineage=True,
            )
            self._seed_feedback_run(
                run_id=child_run_id, symbols=['005930'], roles=['signal-decider'],
                started_at=observed_at, parent_run_id=parent_run_id,
            )
            self._seed_snapshot(
                symbol='005930', next_day_open_action='reject',
                decision_run_id=child_run_id, feedback_received_at=observed_at,
            )
        with (
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
            patch(
                'app.orders.next_open_execution._current_live_market_buy_authority',
                return_value={'applies': True, 'action': 'allow'},
            ),
            patch(
                'app.orders.next_open_execution._next_open_performance_cost_evidence',
                return_value=(0, 'quote_spread_bps'),
            ),
        ):
            result = self._service(server_time='2026-04-30T09:20:00+09:00').refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='late_weekly_terminal_completion',
            )

        self.assertEqual(result['summary']['eligible_count'], 0)
        self.assertEqual(result['items'], [])
        self.assertEqual(result['completion_manifest']['incomplete_decision_count'], 4)

    def test_scope_expires_late_unknown_unbounded_and_unproven_decisions(self) -> None:
        from app.orders.next_open_execution import decision_snapshot_observed_at_utc

        observed_at = datetime(2026, 4, 30, 0, 15, tzinfo=timezone.utc)
        malformed_id = self._seed_short_term_snapshot(
            symbol='005930', tactical_action='wait',
            trigger_price=None, chase_limit_price=None,
            target_price=None, stop_loss_price=None,
            feedback_received_at=observed_at,
        )
        with session_scope() as session:
            row = session.get(SignalDeciderDecisionSnapshot, malformed_id)
            row.response_payload = {
                **row.response_payload,
                'tactical_action': {'action': 'reject'},
                'preferred_action': None,
            }
        expected_expired = {
            malformed_id,
            self._seed_short_term_snapshot(
                symbol='000660', tactical_action='unexpected',
                trigger_price=None, chase_limit_price=None,
                target_price=None, stop_loss_price=None,
                feedback_received_at=observed_at,
            ),
            self._seed_short_term_snapshot(
                symbol='035420', tactical_action=None,
                trigger_price=None, chase_limit_price=None,
                target_price=None, stop_loss_price=None,
                feedback_received_at=observed_at,
            ),
            self._seed_snapshot(
                symbol='051910', next_day_open_action='unexpected',
                feedback_received_at=observed_at,
            ),
            self._seed_snapshot(
                symbol='068270', next_day_open_action='wait',
                feedback_received_at=observed_at,
            ),
            self._seed_snapshot(
                symbol='012345', market='NASDAQ', next_day_open_action='reject',
                feedback_received_at=observed_at,
            ),
        }
        untimed_id = self._seed_snapshot(
            symbol='012346', next_day_open_action='reject',
            feedback_received_at=observed_at,
        )
        expected_expired.add(untimed_id)
        with patch(
            'app.orders.next_open_execution.decision_snapshot_observed_at_utc',
            side_effect=lambda snapshot: (
                None if snapshot.id == untimed_id
                else decision_snapshot_observed_at_utc(snapshot)
            ),
        ):
            state = self._service()._load_latest_decider_scope_state(
                source_market_date=self.market_date,
                target_trade_date=self.target_trade_date,
                allow_post_open_intraday_watch=True,
            )

        self.assertEqual(
            {row['snapshot_id'] for row in state['expired_snapshot_by_key'].values()},
            expected_expired,
        )
        self.assertTrue(all(snapshot is None for snapshot in state['selected_by_key'].values()))

    def test_scope_allows_late_watch_only_for_bounded_intraday_authority(
        self,
    ) -> None:
        signal_wait_id = self._seed_snapshot(
            symbol='005930',
            next_day_open_action='wait',
            entry_price_basis='trigger_limit',
            trigger_price=50_500,
            chase_limit_price=51_500,
            target_price=54_000,
            stop_loss_price=49_000,
            trigger_conditions=['Signal lane bounded trigger.'],
            upgrade_target_action='buy',
            feedback_received_at=datetime(
                2026,
                4,
                30,
                0,
                15,
                tzinfo=timezone.utc,
            ),
        )
        watch_id = self._seed_short_term_snapshot(
            symbol='005930',
            tactical_action='watch_for_trigger',
            feedback_received_at=datetime(
                2026,
                4,
                30,
                0,
                15,
                tzinfo=timezone.utc,
            ),
        )
        scalp_id = self._seed_short_term_snapshot(
            symbol='000660',
            tactical_action='scalp_buy_candidate',
            feedback_received_at=datetime(
                2026,
                4,
                30,
                0,
                15,
                tzinfo=timezone.utc,
            ),
        )
        signal_buy_id = self._seed_snapshot(
            symbol='035420',
            next_day_open_action='buy',
            feedback_received_at=datetime(
                2026,
                4,
                30,
                0,
                15,
                tzinfo=timezone.utc,
            ),
        )

        strict_state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
        )
        intraday_state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
            allow_post_open_intraday_watch=True,
        )

        self.assertIsNone(
            strict_state['selected_by_key'][('005930', 'short-term-decider')]
        )
        self.assertEqual(
            intraday_state['selected_by_key'][
                ('005930', 'short-term-decider')
            ].id,
            watch_id,
        )
        self.assertEqual(
            intraday_state['selected_by_key'][
                ('005930', 'signal-decider')
            ].id,
            signal_wait_id,
        )
        self.assertEqual(
            intraday_state['late_intraday_watch_by_key'][
                ('005930', 'short-term-decider')
            ]['authority_scope'],
            'same_day_intraday_watch',
        )
        self.assertEqual(
            intraday_state['late_intraday_watch_by_key'][
                ('005930', 'signal-decider')
            ]['authority_scope'],
            'same_day_intraday_watch',
        )
        self.assertEqual(intraday_state['late_intraday_context_by_key'], {})
        self.assertIsNone(
            intraday_state['selected_by_key'][
                ('000660', 'short-term-decider')
            ]
        )
        self.assertEqual(
            intraday_state['expired_snapshot_by_key'][
                ('000660', 'short-term-decider')
            ]['snapshot_id'],
            scalp_id,
        )
        self.assertIsNone(
            intraday_state['selected_by_key'][('035420', 'signal-decider')]
        )
        self.assertEqual(
            intraday_state['expired_snapshot_by_key'][
                ('035420', 'signal-decider')
            ]['snapshot_id'],
            signal_buy_id,
        )

    def test_legacy_wait_recheck_metadata_does_not_gate_direct_watch_authority(self) -> None:
        symbol = '005930'
        superseded_run_id = 'wait-recheck-2026-04-30-005930-1-1'
        authoritative_run_id = 'wait-recheck-2026-04-30-005930-1-2'
        observed_at = datetime(
            2026,
            4,
            30,
            0,
            15,
            tzinfo=timezone.utc,
        )
        superseded_snapshot_id = self._seed_short_term_snapshot(
            symbol=symbol,
            tactical_action='watch_for_trigger',
            decision_run_id=superseded_run_id,
            feedback_received_at=observed_at,
        )
        with session_scope() as session:
            event = SignalDeciderWaitRecheckEvent(
                source_snapshot_id=superseded_snapshot_id,
                result_snapshot_id=None,
                source_snapshot_fingerprint='a' * 64,
                source_market_date=self.market_date,
                target_trade_date=self.target_trade_date,
                symbol=symbol,
                agent_name='short-term-decider',
                trigger_price=50_500,
                chase_limit_price=51_500,
                target_price=54_000,
                stop_loss_price=49_000,
                observed_price=50_600,
                observed_current_price=50_550,
                observed_bid_price=50_500,
                price_basis='best_ask',
                quote_source='kis_realtime_ws',
                price_as_of=observed_at,
                observed_at=observed_at,
                status='running',
                attempt_count=2,
                request_run_id=superseded_run_id,
                result_action=None,
                context_payload={'schema_version': 'test'},
                context_sha256='b' * 64,
                last_attempt_at=observed_at,
                completed_at=None,
            )
            session.add(event)
            session.flush()
            event_id = int(event.id)
            self.wait_recheck_event_ids.append(event_id)

        exact_progress = {
            'completed_feedback_count': 1,
            'computed_feedback_count': 1,
            'reused_feedback_count': 0,
            'failed_items': 0,
        }
        self._seed_feedback_run(
            run_id=superseded_run_id,
            symbols=[symbol],
            roles=['short-term-decider'],
            started_at=observed_at,
            status='running',
            force_recompute=True,
            source_context_overlay_event_ids={symbol: event_id},
            progress_summary=exact_progress,
        )

        superseded_state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
            allow_post_open_intraday_watch=True,
        )
        key = (symbol, 'short-term-decider')
        self.assertEqual(
            superseded_state['selected_by_key'][key].id,
            superseded_snapshot_id,
        )

        with session_scope() as session:
            superseded_run = session.execute(
                select(AgentContextFeedbackRun).where(
                    AgentContextFeedbackRun.run_id == superseded_run_id
                )
            ).scalar_one()
            superseded_run.status = 'completed'
            superseded_run.completed_at = observed_at + timedelta(seconds=30)
            event = session.get(SignalDeciderWaitRecheckEvent, event_id)
            self.assertIsNotNone(event)
            event.status = 'running'
            event.request_run_id = authoritative_run_id
            event.result_snapshot_id = None
            event.result_action = None
            event.completed_at = None

        superseded_terminal_state = (
            self._service()._load_latest_decider_scope_state(
                source_market_date=self.market_date,
                target_trade_date=self.target_trade_date,
                allow_post_open_intraday_watch=True,
            )
        )
        self.assertEqual(
            superseded_terminal_state['selected_by_key'][key].id,
            superseded_snapshot_id,
        )

        ordinary_reuse_run_id = 'ordinary-reuse-of-superseded-wait-recheck'
        self._seed_feedback_run(
            run_id=ordinary_reuse_run_id,
            symbols=[symbol],
            roles=['short-term-decider'],
            started_at=observed_at + timedelta(seconds=45),
            reused_symbols_by_role={
                'short-term-decider': [symbol],
            },
            reused_feedback_evidence_by_role=self._reuse_evidence(
                symbol=symbol,
                role='short-term-decider',
                feedback_run_id=superseded_run_id,
                feedback_received_at=observed_at,
                decision_snapshot_id=superseded_snapshot_id,
            ),
        )
        superseded_reuse_state = (
            self._service()._load_latest_decider_scope_state(
                source_market_date=self.market_date,
                target_trade_date=self.target_trade_date,
                allow_post_open_intraday_watch=True,
            )
        )
        self.assertEqual(
            superseded_reuse_state['selected_by_key'][key].id,
            superseded_snapshot_id,
        )

        authoritative_observed_at = observed_at + timedelta(minutes=1)
        authoritative_snapshot_id = self._seed_short_term_snapshot(
            symbol=symbol,
            tactical_action='watch_for_trigger',
            decision_run_id=authoritative_run_id,
            feedback_received_at=authoritative_observed_at,
        )
        self._seed_feedback_run(
            run_id=authoritative_run_id,
            symbols=[symbol],
            roles=['short-term-decider'],
            started_at=authoritative_observed_at,
            force_recompute=True,
            source_context_overlay_event_ids={symbol: event_id},
            progress_summary=exact_progress,
        )
        with session_scope() as session:
            event = session.get(SignalDeciderWaitRecheckEvent, event_id)
            self.assertIsNotNone(event)
            event.status = 'completed'
            event.result_snapshot_id = authoritative_snapshot_id
            event.result_action = 'watch_for_trigger'
            event.completed_at = authoritative_observed_at

        authoritative_state = (
            self._service()._load_latest_decider_scope_state(
                source_market_date=self.market_date,
                target_trade_date=self.target_trade_date,
                allow_post_open_intraday_watch=True,
            )
        )
        self.assertEqual(
            authoritative_state['selected_by_key'][key].id,
            authoritative_snapshot_id,
        )
        self.assertNotEqual(
            authoritative_snapshot_id,
            superseded_snapshot_id,
        )

    def test_legacy_wait_recheck_event_agent_does_not_control_signal_authority(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        symbol = '005930'
        run_id = 'wait-recheck-2026-04-30-signal-decider-005930-2-1'
        observed_at = datetime(2026, 4, 30, 0, 15, tzinfo=timezone.utc)
        snapshot_id = self._seed_snapshot(
            symbol=symbol,
            next_day_open_action='buy',
            decision_run_id=run_id,
            feedback_received_at=observed_at,
            entry_price_basis='trigger_limit',
            trigger_price=50_500,
            chase_limit_price=51_500,
            stop_loss_price=50_000,
            trigger_conditions=['50,500원 회복을 확인합니다.'],
        )
        with session_scope() as session:
            snapshot = session.get(
                SignalDeciderDecisionSnapshot,
                snapshot_id,
            )
            self.assertIsNotNone(snapshot)
            snapshot.target_price = None
            snapshot.stop_loss_price = None
            event = SignalDeciderWaitRecheckEvent(
                source_snapshot_id=snapshot_id,
                result_snapshot_id=snapshot_id,
                source_snapshot_fingerprint='c' * 64,
                source_market_date=self.market_date,
                target_trade_date=self.target_trade_date,
                symbol=symbol,
                agent_name='short-term-decider',
                trigger_price=50_500,
                chase_limit_price=51_500,
                target_price=54_000,
                stop_loss_price=50_000,
                observed_price=50_600,
                observed_current_price=50_550,
                observed_bid_price=50_500,
                price_basis='best_ask',
                quote_source='kis_realtime_ws',
                price_as_of=observed_at,
                observed_at=observed_at,
                status='completed',
                attempt_count=1,
                request_run_id=run_id,
                result_action='buy',
                context_payload={'schema_version': 'test'},
                context_sha256='d' * 64,
                last_attempt_at=observed_at,
                completed_at=observed_at,
            )
            session.add(event)
            session.flush()
            event_id = int(event.id)
            self.wait_recheck_event_ids.append(event_id)

        self._seed_feedback_run(
            run_id=run_id,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=observed_at,
            force_recompute=True,
            source_context_overlay_event_ids={symbol: event_id},
            progress_summary={
                'completed_feedback_count': 1,
                'computed_feedback_count': 1,
                'reused_feedback_count': 0,
                'failed_items': 0,
            },
        )

        mismatched_state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
            allow_post_open_intraday_watch=True,
        )
        self.assertEqual(
            mismatched_state['selected_by_key'][
                (symbol, 'signal-decider')
            ].id,
            snapshot_id,
        )
        with session_scope() as session:
            event = session.get(SignalDeciderWaitRecheckEvent, event_id)
            self.assertIsNotNone(event)
            event.agent_name = 'signal-decider'

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
            allow_post_open_intraday_watch=True,
        )

        self.assertEqual(
            state['selected_by_key'][(symbol, 'signal-decider')].id,
            snapshot_id,
        )

        service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:20:00+09:00',
        )
        with (
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[
                    {'trade_date': '2026-04-29', 'close_price': 50_000}
                ],
            ),
            patch(
                'app.orders.next_open_execution._current_live_market_buy_authority',
                return_value={'applies': True, 'action': 'allow'},
            ),
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='late_signal_wait_recheck',
            )

        item = next(
            row
            for row in result['items']
            if row['decision_agent_name'] == 'signal-decider'
        )
        self.assertEqual(item['decision_snapshot_id'], snapshot_id)
        self.assertEqual(
            item['eligibility_status'],
            ELIGIBILITY_MONITOR_CANDIDATE,
        )
        self.assertEqual(
            item['execution_status'],
            EXECUTION_STATUS_AWAITING_TRIGGER,
        )
        self.assertEqual(item['planned_order_type'], 'limit')
        self.assertEqual(item['handoff_intent'], 'intraday_watch_buy')
        self.assertEqual(item['entry_execution_mode'], 'pending_trigger_limit')
        self.assertEqual(item['trigger_price'], 50_500)
        self.assertEqual(item['chase_limit_price'], 51_500)
        self.assertEqual(
            item['validation']['pricing']['estimated_reference_price'],
            51_500,
        )
        self.assertEqual(
            item['validation']['pricing'][
                'estimated_reference_price_basis'
            ],
            'max(previous_close,chase_limit_price)',
        )
        self.assertEqual(item['target_price'], 54_000)
        self.assertEqual(item['stop_loss_price'], 50_000)

    def test_late_signal_trigger_buy_requires_complete_geometry(
        self,
    ) -> None:
        observed_at = datetime(2026, 4, 30, 0, 15, tzinfo=timezone.utc)
        legacy_snapshot_id = self._seed_snapshot(
            symbol='005930',
            next_day_open_action='buy',
            feedback_received_at=observed_at,
            entry_price_basis='trigger_limit',
        )
        legacy_state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
            allow_post_open_intraday_watch=True,
        )

        legacy_key = ('005930', 'signal-decider')
        self.assertIsNone(legacy_state['selected_by_key'][legacy_key])
        self.assertEqual(
            legacy_state['expired_snapshot_by_key'][legacy_key][
                'snapshot_id'
            ],
            legacy_snapshot_id,
        )
        self.assertNotIn(
            legacy_key,
            legacy_state['late_intraday_watch_by_key'],
        )

        ordinary_run_id = 'ordinary-post-open-signal-recompute'
        ordinary_snapshot_id = self._seed_snapshot(
            symbol='000660',
            next_day_open_action='buy',
            decision_run_id=ordinary_run_id,
            feedback_received_at=observed_at,
            entry_price_basis='trigger_limit',
        )
        self._seed_feedback_run(
            run_id=ordinary_run_id,
            symbols=['000660'],
            roles=['signal-decider'],
            started_at=observed_at,
        )
        preopen_snapshot_id = self._seed_snapshot(
            symbol='035420',
            next_day_open_action='buy',
            feedback_received_at=datetime(
                2026,
                4,
                29,
                23,
                59,
                59,
                tzinfo=timezone.utc,
            ),
            entry_price_basis='trigger_limit',
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
            allow_post_open_intraday_watch=True,
        )

        ordinary_key = ('000660', 'signal-decider')
        self.assertIsNone(state['selected_by_key'][ordinary_key])
        self.assertEqual(
            state['expired_snapshot_by_key'][ordinary_key]['snapshot_id'],
            ordinary_snapshot_id,
        )
        self.assertNotIn(
            ordinary_key,
            state['late_intraday_watch_by_key'],
        )

        preopen_key = ('035420', 'signal-decider')
        self.assertEqual(
            state['selected_by_key'][preopen_key].id,
            preopen_snapshot_id,
        )
        self.assertNotIn(preopen_key, state['expired_snapshot_by_key'])

    def test_signal_trigger_buy_with_invalid_geometry_is_blocked_not_market(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(
            symbol='005930',
            next_day_open_action='buy',
            entry_price_basis='trigger_limit',
            trigger_price=50_500,
            chase_limit_price=51_500,
            target_price=51_000,
            stop_loss_price=50_000,
            trigger_conditions=['50,500원 회복을 확인합니다.'],
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50_000}
            ],
        ):
            result = self._service(
                state='PREOPEN',
                server_time='2026-04-30T08:40:00+09:00',
            ).refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test_invalid_signal_trigger_geometry',
            )

        item = next(
            row
            for row in result['items']
            if row['decision_agent_name'] == 'signal-decider'
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(item['planned_order_type'], 'limit')
        self.assertEqual(item['handoff_intent'], 'intraday_watch_buy')
        self.assertFalse(item['handoff_active'])
        self.assertIn(
            'invalid_signal_trigger_geometry',
            {
                reason['code']
                for reason in item['validation']['blocking_reasons']
            },
        )

    def test_legacy_empty_overlay_marker_is_ignored(self) -> None:
        symbol = '005930'
        run_id = 'ordinary-short-term-run-with-empty-overlay-map'
        snapshot_id = self._seed_short_term_snapshot(
            symbol=symbol,
            tactical_action='watch_for_trigger',
            decision_run_id=run_id,
        )
        self._seed_feedback_run(
            run_id=run_id,
            symbols=[symbol],
            roles=['short-term-decider'],
            started_at=datetime(
                2026,
                4,
                29,
                6,
                tzinfo=timezone.utc,
            ),
            source_context_overlay_event_ids={},
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
        )

        self.assertEqual(
            state['selected_by_key'][(symbol, 'short-term-decider')].id,
            snapshot_id,
        )

    def test_open_refresh_materializes_late_watch_as_trigger_gated_monitor(
        self,
    ) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(
            symbol='005930',
            next_day_open_action='wait',
            feedback_received_at=datetime(
                2026,
                4,
                30,
                0,
                15,
                tzinfo=timezone.utc,
            ),
        )
        watch_id = self._seed_short_term_snapshot(
            symbol='005930',
            tactical_action='watch_for_trigger',
            feedback_received_at=datetime(
                2026,
                4,
                30,
                0,
                15,
                tzinfo=timezone.utc,
            ),
        )
        service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:20:00+09:00',
        )

        with (
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[
                    {'trade_date': '2026-04-29', 'close_price': 50000}
                ],
            ),
            patch(
                'app.orders.next_open_execution._current_live_market_buy_authority',
                return_value={'applies': True, 'action': 'allow'},
            ),
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='late_intraday_watch',
            )

        item = next(
            row
            for row in result['items']
            if row['decision_agent_name'] == 'short-term-decider'
        )
        self.assertEqual(item['decision_snapshot_id'], watch_id)
        self.assertEqual(
            item['eligibility_status'],
            ELIGIBILITY_MONITOR_CANDIDATE,
            item['validation']['blocking_reasons'],
        )
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_AWAITING_TRIGGER)
        self.assertEqual(item['handoff_intent'], 'intraday_watch_buy')
        self.assertEqual(
            item['validation']['decision_authority']['scope'],
            'same_day_intraday_watch',
        )
        self.assertTrue(item['validation']['decision_authority']['trigger_gated'])
        self.assertEqual(result['summary']['eligible_count'], 0)

        with session_scope() as session:
            row = session.get(
                SignalDeciderExecutionPlanItem,
                item['plan_item_id'],
            )
            expected_row_bindings = {
                int(row.id): {
                    'decision_snapshot_id': int(row.decision_snapshot_id),
                    'row_revision_fingerprint': (
                        _execution_plan_row_authority_fingerprint(row)
                    ),
                }
            }
        with patch(
            'app.orders.next_open_execution._current_live_market_buy_authority',
            return_value={'applies': True, 'action': 'allow'},
        ):
            generation = service.inspect_dispatch_authority_generation(
                target_trade_date=self.target_trade_date,
                expected_row_bindings=expected_row_bindings,
            )
        self.assertEqual(generation['status'], 'valid')

    def test_open_refresh_keeps_live_risk_off_for_late_watch(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_short_term_snapshot(
            symbol='005930',
            tactical_action='watch_for_trigger',
            feedback_received_at=datetime(
                2026,
                4,
                30,
                0,
                15,
                tzinfo=timezone.utc,
            ),
        )
        service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:20:00+09:00',
        )

        with (
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[
                    {'trade_date': '2026-04-29', 'close_price': 50000}
                ],
            ),
            patch(
                'app.orders.next_open_execution._current_live_market_buy_authority',
                return_value={'applies': True, 'action': 'reject'},
            ),
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='late_intraday_watch_risk_off',
            )

        item = next(
            row
            for row in result['items']
            if row['account_reference'] == self.account_reference
            and row['decision_agent_name'] == 'short-term-decider'
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(
            item['validation']['decision_authority']['scope'],
            'same_day_intraday_watch',
        )
        self.assertNotIn(
            'current_live_market_risk_off',
            {reason['code'] for reason in item['validation']['blocking_reasons']},
        )
        self.assertIn(
            'current_live_market_buy_authority_delegated_to_exec_watch',
            {warning['code'] for warning in item['validation']['warnings']},
        )

        with session_scope() as session:
            row = session.get(
                SignalDeciderExecutionPlanItem,
                item['plan_item_id'],
            )
            expected_row_bindings = {
                int(row.id): {
                    'decision_snapshot_id': int(row.decision_snapshot_id),
                    'row_revision_fingerprint': (
                        _execution_plan_row_authority_fingerprint(row)
                    ),
                }
            }
        with (
            patch(
                'app.orders.next_open_execution._load_live_market_snapshot_context',
                side_effect=[
                    ({'generation': 'risk-off-tick-one'}, False),
                    ({'generation': 'risk-off-tick-two'}, False),
                ],
            ),
            patch(
                'app.orders.next_open_execution._current_live_market_buy_authority',
                side_effect=[
                    {
                        'applies': True,
                        'action': 'reject',
                        'observed_at': '2026-04-30T09:20:00+09:00',
                        'market_breadth': {'up_count': 250, 'down_count': 650},
                    },
                    {
                        'applies': True,
                        'action': 'reject',
                        'observed_at': '2026-04-30T09:21:00+09:00',
                        'market_breadth': {'up_count': 245, 'down_count': 655},
                    },
                ],
            ),
        ):
            first_generation = service.inspect_dispatch_authority_generation(
                target_trade_date=self.target_trade_date,
                expected_row_bindings=expected_row_bindings,
            )
            second_generation = service.inspect_dispatch_authority_generation(
                target_trade_date=self.target_trade_date,
                expected_row_bindings=expected_row_bindings,
            )

        self.assertEqual(first_generation['status'], 'valid')
        self.assertEqual(second_generation['status'], 'valid')
        self.assertEqual(
            first_generation['generation_fingerprint'],
            second_generation['generation_fingerprint'],
        )

    def test_closed_refresh_keeps_late_watch_tombstoned(self) -> None:
        self._seed_short_term_snapshot(
            symbol='005930',
            tactical_action='watch_for_trigger',
            feedback_received_at=datetime(
                2026,
                4,
                30,
                0,
                15,
                tzinfo=timezone.utc,
            ),
        )
        service = self._service(
            state='CLOSED',
            server_time='2026-04-30T16:00:00+09:00',
        )

        result = service.refresh_plan_items(
            target_trade_date=self.target_trade_date,
            trigger='late_watch_after_close',
        )

        self.assertEqual(
            [
                item
                for item in result['items']
                if item['account_reference'] == self.account_reference
                and item['symbol'] == '005930'
                and item['decision_agent_name'] == 'short-term-decider'
            ],
            [],
        )

    def test_refresh_stages_revocation_for_handed_off_late_snapshot(
        self,
    ) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            feedback_received_at=datetime(
                2026,
                4,
                29,
                23,
                59,
                59,
                tzinfo=timezone.utc,
            ),
        )
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='before_target_open_cutoff',
            )
            self._mark_row_as_handed_off()
            with session_scope() as session:
                snapshot = session.get(
                    SignalDeciderDecisionSnapshot,
                    snapshot_id,
                )
                snapshot.feedback_received_at = datetime(
                    2026,
                    4,
                    30,
                    0,
                    0,
                    tzinfo=timezone.utc,
                )
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='late_snapshot_after_handoff',
            )

        item = next(
            row for row in refreshed['items'] if row['symbol'] == '005930'
        )
        self.assertEqual(
            item['execution_status'],
            EXECUTION_STATUS_REVOCATION_PENDING,
        )
        self.assertEqual(
            item['submission']['revocation']['reason_code'],
            'decision_snapshot_after_target_open',
        )

    def test_refresh_plan_items_accepts_only_explicit_krx_market_snapshots(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        domestic_snapshot_id = self._seed_snapshot(symbol='005930', market='KOSPI')
        self._seed_snapshot(symbol='AAPL', market='US')
        self._seed_snapshot(symbol='000660', market=None)
        conflicting_snapshot_id = self._seed_snapshot(symbol='CONFLICT', market='US')
        domestic_conflict_id = self._seed_snapshot(
            symbol='DOMESTIC-CONFLICT',
            market='KOSDAQ',
        )
        with session_scope() as session:
            conflicting_snapshot = session.get(
                SignalDeciderDecisionSnapshot,
                conflicting_snapshot_id,
            )
            conflicting_snapshot.request_payload = {
                **(conflicting_snapshot.request_payload or {}),
                'symbol_day_context': {
                    **((conflicting_snapshot.request_payload or {}).get('symbol_day_context') or {}),
                    'market': 'KOSPI',
                    'company': {'market': 'US'},
                },
            }
            domestic_conflict = session.get(
                SignalDeciderDecisionSnapshot,
                domestic_conflict_id,
            )
            domestic_conflict.request_payload = {
                **(domestic_conflict.request_payload or {}),
                'symbol_day_context': {
                    **((domestic_conflict.request_payload or {}).get('symbol_day_context') or {}),
                    'market': 'KOSPI',
                    'company': {'market': 'KOSDAQ'},
                },
            }
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        self.assertEqual(result['summary']['items_total'], 1)
        self.assertEqual(result['items'][0]['symbol'], '005930')
        self.assertEqual(result['items'][0]['decision_snapshot_id'], domestic_snapshot_id)

    def test_next_open_threshold_settings_reject_nonfinite_or_unsafe_values(self) -> None:
        invalid_by_field = {
            'signal_decider_next_open_min_confidence_score_10': (
                float('nan'),
                float('inf'),
                float('-inf'),
                -0.1,
                10.1,
            ),
            'signal_decider_next_open_min_expected_return_pct': (
                float('nan'),
                float('inf'),
                float('-inf'),
                -0.1,
            ),
        }
        for field_name, invalid_values in invalid_by_field.items():
            for invalid in invalid_values:
                with self.subTest(field_name=field_name, invalid=invalid), self.assertRaises(ValueError):
                    Settings(_env_file=None, **{field_name: invalid})

    def test_refresh_plan_items_fails_closed_if_threshold_is_mutated_nonfinite(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        for field_name, invalid in (
            ('signal_decider_next_open_min_confidence_score_10', float('nan')),
            ('signal_decider_next_open_min_expected_return_pct', float('-inf')),
        ):
            with self.subTest(field_name=field_name), patch.object(settings, field_name, invalid), patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ):
                result = service.refresh_plan_items(
                    target_trade_date=self.target_trade_date,
                    trigger='test',
                    force=True,
                )

            block_codes = {
                reason['code']
                for reason in result['items'][0]['validation']['blocking_reasons']
            }
            self.assertIn('next_open_threshold_configuration_invalid', block_codes)

    def test_refresh_plan_items_marks_incomplete_agent_context_candidate_set(self) -> None:
        self.market_date = date(2026, 8, 3)
        self.target_trade_date = date(2026, 8, 4)
        self.calendar_client = FakeCalendarClient(
            [
                {'bass_dt': '20260803', 'opnd_yn': 'Y'},
                {'bass_dt': '20260804', 'opnd_yn': 'Y'},
            ]
        )
        set_krx_calendar_provider(KisKrxTradingCalendarProvider(client=self.calendar_client))
        self._seed_snapshot(symbol='005930')
        run_id = f'agent-context-test-{uuid4().hex[:10]}'
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')
        latest_run = {
            'run_id': run_id,
            'status': 'partial',
            'symbols_total': 1,
            'completed_count': 0,
            'failed_count': 1,
            'started_at': datetime(2026, 4, 29, 5, 45, tzinfo=timezone.utc),
            'completed_at': datetime(2026, 4, 29, 5, 46, tzinfo=timezone.utc),
        }
        incomplete_context = {
            'schema_version': 'agent_context_completeness_v1',
            'source_market_date': self.market_date.isoformat(),
            'candidate_symbols': ['005930'],
            'candidate_set_basis': 'latest_signal_decider_snapshots',
            'status': 'incomplete',
            'cohort_status': 'incomplete',
            'has_incomplete_agent_context': True,
            'candidate_set_definitive': False,
            'latest_run': {
                **latest_run,
                'started_at': latest_run['started_at'].isoformat(),
                'completed_at': latest_run['completed_at'].isoformat(),
            },
            'failure_count': 1,
            'failure_groups': [
                {
                    'market_date': '2026-08-03',
                    'run_id': run_id,
                    'agent_name': 'openclaw-gateway',
                    'failure_kind': 'openclaw_auth_rejected',
                    'failure_status': 'auth/rejected',
                    'category': 'dependency',
                    'failure_count': 1,
                }
            ],
        }

        with (
            patch.object(
                service,
                '_build_agent_context_completeness_context',
                return_value=incomplete_context,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-08-03', 'close_price': 50000}],
            ),
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        self.assertEqual(result['summary']['agent_context_completeness_status'], 'incomplete')
        self.assertTrue(result['summary']['agent_context_incomplete'])
        self.assertEqual(result['summary']['agent_context_failure_count'], 1)
        item = result['items'][0]
        completeness = item['agent_context_completeness']
        self.assertEqual(completeness['status'], 'incomplete')
        self.assertTrue(completeness['has_incomplete_agent_context'])
        self.assertEqual(completeness['latest_run']['run_id'], run_id)
        self.assertEqual(completeness['failure_groups'][0]['failure_kind'], 'openclaw_auth_rejected')
        blocking_codes = {
            reason['code'] for reason in item['validation']['blocking_reasons']
        }
        self.assertIn('agent_context_incomplete_candidate_set', blocking_codes)
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(item['traceability']['agent_context_completeness']['status'], 'incomplete')

    def test_candidate_context_is_selected_by_symbol_and_decider_lane(self) -> None:
        context = {
            '_candidate_contexts_by_symbol': {
                '005930': {'status': 'incomplete'},
            },
            '_candidate_contexts_by_key': {
                ('005930', 'signal-decider'): {
                    'status': 'complete',
                    'authority_fingerprint': 'signal-authority',
                },
                ('005930', 'short-term-decider'): {
                    'status': 'incomplete',
                    'authority_fingerprint': 'short-authority',
                },
            },
        }

        self.assertEqual(
            _candidate_agent_context(
                context,
                symbol='005930',
                decision_agent_name='signal-decider',
            )['status'],
            'complete',
        )
        self.assertEqual(
            _candidate_agent_context(
                context,
                symbol='005930',
                decision_agent_name='short-term-decider',
            )['status'],
            'incomplete',
        )

    def test_strict_completion_proof_accepts_alphanumeric_symbol_and_one_lane(self) -> None:
        proof = {
            'schema_version': 'stage_completion_scope_v1',
            'kind': 'signal_decider_terminal_progression',
            'source_run_id': 'parent-run',
            'completed_symbols': ['0001A0'],
            'decision_identities': [
                {
                    'symbol': '0001A0',
                    'decision_agent_name': 'signal-decider',
                    'decision_snapshot_id': 123,
                    'decision_run_id': 'signal-child-run',
                }
            ],
        }
        proof['proof_digest'] = hashlib.sha256(
            json.dumps(
                proof,
                ensure_ascii=True,
                sort_keys=True,
                separators=(',', ':'),
            ).encode('utf-8')
        ).hexdigest()

        authority = _normalize_strict_decider_completion_authority(proof)

        self.assertIsNotNone(authority)
        self.assertEqual(
            set(authority['identities_by_key']),
            {('0001A0', 'signal-decider')},
        )

    def test_refresh_plan_items_blocks_unverified_agent_context_candidate(self) -> None:
        self._seed_snapshot(symbol='005930')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        for status in ('unknown', 'unavailable', None):
            with (
                self.subTest(status=status),
                patch.object(
                    service,
                    '_build_agent_context_completeness_context',
                    return_value={
                        'schema_version': 'agent_context_completeness_v1',
                        'source_market_date': self.market_date.isoformat(),
                        'candidate_symbols': ['005930'],
                        'candidate_set_basis': 'latest_signal_decider_snapshots',
                        'status': status,
                        'has_incomplete_agent_context': None,
                        'reason': 'source_decision_cohort_missing',
                        'latest_run': None,
                        'failure_count': 0,
                    },
                ),
                patch(
                    'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                    return_value=[
                        {'trade_date': '2026-04-29', 'close_price': 50000}
                    ],
                ),
            ):
                result = service.refresh_plan_items(
                    target_trade_date=self.target_trade_date,
                    trigger='test',
                    force=True,
                )

            block_codes = {
                reason['code']
                for reason in result['items'][0]['validation']['blocking_reasons']
            }
            self.assertIn('agent_context_candidate_set_unverified', block_codes)

    def test_refresh_plan_items_blocks_existing_rows_when_pykrx_enrichment_missing(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            initial = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        self.assertEqual(initial['summary']['eligible_count'], 1)
        blocked_preflight = {
            'market_date': self.market_date.isoformat(),
            'status': 'blocked',
            'allowed': False,
            'required_categories': ['sector_classification', 'investor_flow_symbol', 'short_selling'],
            'failed_categories': ['investor_flow_symbol', 'short_selling'],
            'zero_coverage_categories': ['investor_flow_symbol', 'short_selling'],
            'category_row_counts': {
                'sector_classification': 1,
                'investor_flow_symbol': 0,
                'short_selling': 0,
            },
        }
        with patch('app.orders.next_open_execution.inspect_pykrx_enrichment_preflight', return_value=blocked_preflight):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test_retry')

        self.assertEqual(result['summary']['reason'], 'pykrx_enrichment_preflight_blocked')
        self.assertFalse(result['summary']['enrichment_preflight_allowed'])
        self.assertEqual(result['summary']['enrichment_preflight_status'], 'blocked')
        self.assertEqual(result['summary']['blocked_count'], 1)
        self.assertEqual(result['enrichment_preflight']['failed_categories'], ['investor_flow_symbol', 'short_selling'])
        item = result['items'][0]
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        blocking_codes = [entry['code'] for entry in item['validation']['blocking_reasons']]
        self.assertIn('pykrx_enrichment_preflight_blocked', blocking_codes)
        self.assertEqual(
            item['validation']['pykrx_enrichment_preflight']['zero_coverage_categories'],
            ['investor_flow_symbol', 'short_selling'],
        )

    def test_enrichment_blocker_preserves_revocation_and_remote_ack_states(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            initial = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='seed_guarded_row',
            )
        row_id = initial['items'][0]['plan_item_id']
        blocked_preflight = {
            'market_date': self.market_date.isoformat(),
            'status': 'blocked',
            'allowed': False,
            'failed_categories': ['investor_flow_symbol'],
        }

        for execution_status in (
            EXECUTION_STATUS_DISPATCH_PENDING_REMOTE_ACK,
            EXECUTION_STATUS_REVOCATION_PENDING,
            EXECUTION_STATUS_REVOCATION_MANUAL_REVIEW,
            EXECUTION_STATUS_REVOKED,
        ):
            with self.subTest(execution_status=execution_status):
                guarded_payload = {
                    'sentinel': execution_status,
                    'exec_dispatch': {'dispatch_status': 'accepted'},
                    'revocation': {'status': 'pending'},
                }
                with session_scope() as session:
                    row = session.get(SignalDeciderExecutionPlanItem, row_id)
                    row.execution_status = execution_status
                    row.eligibility_status = ELIGIBILITY_BLOCKED
                    row.submission_payload = guarded_payload
                    prior_last_evaluated_at = row.last_evaluated_at

                service.block_existing_plan_rows_for_enrichment_preflight(
                    target_trade_date=self.target_trade_date,
                    source_market_date=self.market_date,
                    preflight=blocked_preflight,
                )

                with session_scope() as session:
                    row = session.get(SignalDeciderExecutionPlanItem, row_id)
                    self.assertEqual(row.execution_status, execution_status)
                    self.assertEqual(row.eligibility_status, ELIGIBILITY_BLOCKED)
                    self.assertEqual(row.submission_payload, guarded_payload)
                    self.assertEqual(row.last_evaluated_at, prior_last_evaluated_at)

    @unittest.skipUnless(engine.dialect.name == 'postgresql', 'requires PostgreSQL row locks')
    def test_enrichment_blocker_preserves_concurrently_submitted_row(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            initial = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='seed')
        row_id = initial['items'][0]['plan_item_id']
        self.assertEqual(initial['items'][0]['eligibility_status'], ELIGIBILITY_ELIGIBLE)
        preflight = {'allowed': False, 'failed_categories': ['investor_flow_symbol']}
        query_started = Event()
        query_returned = Event()
        release_query = Event()
        worker_identity: dict[str, int] = {}

        def is_worker_select(statement: str) -> bool:
            return (
                get_ident() == worker_identity.get('thread')
                and statement.lstrip().upper().startswith('SELECT ')
                and 'FROM signal_decider_execution_plan_items' in statement
            )

        def before_select(connection, _cursor, statement, _parameters, _context, _many):
            if is_worker_select(statement):
                worker_identity['pid'] = connection.connection.driver_connection.info.backend_pid
                query_started.set()

        def after_select(_connection, _cursor, statement, _parameters, _context, _many):
            if is_worker_select(statement):
                query_returned.set()
                if not release_query.wait(10):
                    raise AssertionError('Timed out waiting for the concurrent dispatch commit')

        def block_preflight() -> None:
            worker_identity['thread'] = get_ident()
            service.block_existing_plan_rows_for_enrichment_preflight(
                target_trade_date=self.target_trade_date,
                source_market_date=self.market_date,
                preflight=preflight,
            )

        event.listen(engine, 'before_cursor_execute', before_select)
        event.listen(engine, 'after_cursor_execute', after_select)
        try:
            with ThreadPoolExecutor(max_workers=1) as executor:
                try:
                    with session_scope() as writer:
                        row = writer.execute(
                            select(SignalDeciderExecutionPlanItem)
                            .where(SignalDeciderExecutionPlanItem.id == row_id)
                            .with_for_update()
                        ).scalar_one()
                        row.execution_status = EXECUTION_STATUS_SUBMITTED
                        row.submission_payload = {'sentinel': 'concurrent_dispatch'}
                        prior_evaluated_at = row.last_evaluated_at
                        writer.flush()
                        writer_pid = writer.execute(text('SELECT pg_backend_pid()')).scalar_one()
                        future = executor.submit(block_preflight)
                        self.assertTrue(query_started.wait(5))
                        deadline = monotonic() + 5
                        with session_scope() as observer:
                            while not query_returned.is_set():
                                blockers = observer.execute(
                                    text('SELECT pg_blocking_pids(:pid)'),
                                    {'pid': worker_identity['pid']},
                                ).scalar_one()
                                if writer_pid in blockers:
                                    break
                                self.assertLess(monotonic(), deadline, 'Preflight SELECT did not progress')
                                query_returned.wait(0.01)
                    # Commit the submitted state before allowing a stale SELECT
                    # result to reach the helper's status check and flush.
                finally:
                    release_query.set()
                future.result(timeout=10)
        finally:
            event.remove(engine, 'before_cursor_execute', before_select)
            event.remove(engine, 'after_cursor_execute', after_select)

        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            self.assertEqual(row.execution_status, EXECUTION_STATUS_SUBMITTED)
            self.assertEqual(row.eligibility_status, ELIGIBILITY_ELIGIBLE)
            self.assertEqual(row.submission_payload, {'sentinel': 'concurrent_dispatch'})
            self.assertEqual(row.last_evaluated_at, prior_evaluated_at)

    def test_refresh_plan_items_keeps_short_term_watch_rows_when_pykrx_preflight_blocks_signal_buys(self) -> None:
        self._seed_snapshot(symbol='900001')
        for index in range(36):
            self._seed_short_term_snapshot(symbol=f'{index + 1:06d}', tactical_action='watch_for_trigger')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')
        blocked_preflight = {
            'market_date': self.market_date.isoformat(),
            'status': 'blocked',
            'allowed': False,
            'required_categories': ['sector_classification', 'investor_flow_symbol', 'short_selling'],
            'failed_categories': ['sector_classification', 'investor_flow_symbol', 'short_selling'],
            'zero_coverage_categories': [],
            'category_row_counts': {
                'sector_classification': 2699,
                'investor_flow_symbol': 2672,
                'short_selling': 2806,
            },
        }
        required_categories = ['sector_classification', 'investor_flow_symbol', 'short_selling']
        candidate_rows = [
            row
            for index in range(36)
            for row in _usable_candidate_pykrx_rows(f'{index + 1:06d}')
        ]

        with (
            patch('app.orders.next_open_execution.inspect_pykrx_enrichment_preflight', return_value=blocked_preflight),
            patch('app.orders.next_open_execution.load_daily_pykrx_enrichment_rows', return_value=candidate_rows),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test_retry')

        self.assertEqual(result['summary']['reason'], 'pykrx_enrichment_preflight_blocked')
        self.assertFalse(result['summary']['enrichment_preflight_allowed'])
        target_short_symbols = {f'{index + 1:06d}' for index in range(36)}
        short_items = [
            item
            for item in result['items']
            if item['decision_agent_name'] == 'short-term-decider'
            and item['symbol'] in target_short_symbols
            and item['account_reference'] == self.account_reference
        ]
        self.assertEqual(len(short_items), 36)
        signal_item = next(
            item
            for item in result['items']
            if item['decision_agent_name'] == 'signal-decider'
            and item['symbol'] == '900001'
            and item['account_reference'] == self.account_reference
        )
        self.assertEqual(signal_item['eligibility_status'], ELIGIBILITY_BLOCKED)
        signal_block_codes = {reason['code'] for reason in signal_item['validation']['blocking_reasons']}
        self.assertIn('pykrx_enrichment_preflight_blocked', signal_block_codes)

        short_item = short_items[0]
        self.assertEqual(short_item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(short_item['validation']['blocking_reasons'], [])
        self.assertEqual(short_item['validation']['candidate_pykrx_enrichment']['missing_categories'], [])
        short_warning_codes = {warning['code'] for warning in short_item['validation']['warnings']}
        self.assertIn('global_pykrx_enrichment_preflight_partial', short_warning_codes)
        self.assertIn('pykrx_enrichment_preflight_blocked', short_warning_codes)
        self.assertEqual(short_item['validation']['short_term']['tactical_action'], 'watch_for_trigger')
        self.assertEqual(short_item['validation']['short_term']['trigger_price'], 50500)
        self.assertEqual(short_item['validation']['short_term']['chase_limit_price'], 51500)
        self.assertEqual(short_item['validation']['pykrx_enrichment_preflight']['status'], 'blocked')

    def test_refresh_plan_items_blocks_only_short_term_candidate_missing_symbol_enrichment(self) -> None:
        self._seed_short_term_snapshot(symbol='005930')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')
        blocked_preflight = {
            'market_date': self.market_date.isoformat(),
            'status': 'blocked',
            'allowed': False,
            'required_categories': ['sector_classification', 'investor_flow_symbol', 'short_selling'],
            'failed_categories': ['sector_classification', 'investor_flow_symbol', 'short_selling'],
            'zero_coverage_categories': [],
            'category_row_counts': {
                'sector_classification': 2699,
                'investor_flow_symbol': 2672,
                'short_selling': 2806,
            },
        }
        candidate_rows = _usable_candidate_pykrx_rows(
            '005930',
            categories=('sector_classification', 'short_selling'),
        )

        with (
            patch('app.orders.next_open_execution.inspect_pykrx_enrichment_preflight', return_value=blocked_preflight),
            patch('app.orders.next_open_execution.load_daily_pykrx_enrichment_rows', return_value=candidate_rows),
            patch(
                'app.eod.pykrx_enrichment.pykrx_enrichment_service.collect_for_market_date',
                return_value={'status': 'unavailable'},
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        self.assertGreaterEqual(result['summary']['blocked_count'], 1)
        item = next(
            entry
            for entry in result['items']
            if entry['symbol'] == '005930'
            and entry['decision_agent_name'] == 'short-term-decider'
            and entry['account_reference'] == self.account_reference
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(item['validation']['candidate_pykrx_enrichment']['missing_categories'], ['investor_flow_symbol'])
        self.assertIn(
            'candidate_pykrx_enrichment_missing',
            {reason['code'] for reason in item['validation']['blocking_reasons']},
        )

    def test_refresh_plan_items_blocks_short_term_candidate_missing_symbol_enrichment_when_global_partial_allowed(
        self,
    ) -> None:
        self._seed_short_term_snapshot(symbol='005930')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')
        required_categories = ['sector_classification', 'investor_flow_symbol', 'short_selling']
        partial_preflight = {
            'market_date': self.market_date.isoformat(),
            'status': 'ready',
            'allowed': True,
            'required_categories': required_categories,
            'failed_categories': [],
            'zero_coverage_categories': [],
            'category_row_counts': {
                'sector_classification': 2699,
                'investor_flow_symbol': 2672,
                'short_selling': 2806,
            },
            'warning_categories': [
                {
                    'category': 'investor_flow_symbol',
                    'gate_status': 'ready',
                    'coverage_status': 'partial',
                    'expected_rows': 2700,
                    'present_rows': 2672,
                },
            ],
        }
        candidate_rows = _usable_candidate_pykrx_rows(
            '005930',
            categories=('sector_classification', 'short_selling'),
        )

        with (
            patch('app.orders.next_open_execution.inspect_pykrx_enrichment_preflight', return_value=partial_preflight),
            patch(
                'app.orders.next_open_execution.load_daily_pykrx_enrichment_rows',
                return_value=candidate_rows,
            ) as load_candidate_rows,
            patch(
                'app.eod.pykrx_enrichment.pykrx_enrichment_service.collect_for_market_date',
                return_value={'status': 'partial'},
            ) as repair_candidate_rows,
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        target_calls = [
            call
            for call in load_candidate_rows.call_args_list
            if call.kwargs.get('symbols') == ['005930']
        ]
        self.assertEqual(len(target_calls), 3)
        self.assertEqual(target_calls[-1].kwargs['categories'], required_categories)
        repair_candidate_rows.assert_called_once()
        self.assertTrue(result['summary']['enrichment_preflight_allowed'])
        self.assertEqual(result['summary']['enrichment_preflight_status'], 'ready')
        self.assertGreaterEqual(result['summary']['blocked_count'], 1)
        item = next(
            entry
            for entry in result['items']
            if entry['symbol'] == '005930'
            and entry['decision_agent_name'] == 'short-term-decider'
            and entry['account_reference'] == self.account_reference
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(item['validation']['candidate_pykrx_enrichment']['missing_categories'], ['investor_flow_symbol'])
        self.assertIn(
            'candidate_pykrx_enrichment_missing',
            {reason['code'] for reason in item['validation']['blocking_reasons']},
        )

    def test_refresh_plan_items_blocks_signal_candidate_missing_from_globally_ready_coverage(
        self,
    ) -> None:
        self._seed_snapshot(symbol='005930')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')
        required_categories = ['sector_classification', 'investor_flow_symbol', 'short_selling']
        ready_preflight = {
            'market_date': self.market_date.isoformat(),
            'status': 'ready',
            'allowed': True,
            'required_categories': required_categories,
            'failed_categories': [],
            'zero_coverage_categories': [],
            'warning_categories': [],
            'category_row_counts': {
                'sector_classification': 2762,
                'investor_flow_symbol': 2735,
                'short_selling': 2762,
            },
        }
        candidate_rows = _usable_candidate_pykrx_rows(
            '005930',
            categories=('sector_classification', 'short_selling'),
        )

        with (
            patch(
                'app.orders.next_open_execution.inspect_pykrx_enrichment_preflight',
                return_value=ready_preflight,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_pykrx_enrichment_rows',
                return_value=candidate_rows,
            ) as load_candidate_rows,
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        self.assertEqual(load_candidate_rows.call_count, 2)
        self.assertTrue(result['summary']['enrichment_preflight_allowed'])
        self.assertGreaterEqual(result['summary']['blocked_count'], 1)
        item = next(
            entry
            for entry in result['items']
            if entry['symbol'] == '005930'
            and entry['decision_agent_name'] == 'signal-decider'
            and entry['account_reference'] == self.account_reference
        )
        self.assertEqual(
            item['validation']['candidate_pykrx_enrichment']['missing_categories'],
            ['investor_flow_symbol'],
        )
        self.assertIn(
            'candidate_pykrx_enrichment_missing',
            {reason['code'] for reason in item['validation']['blocking_reasons']},
        )

    def test_refresh_plan_items_signal_dispatch_does_not_budget_size_quantity(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        self.assertEqual(item['decision_agent_name'], 'signal-decider')
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_ELIGIBLE)
        self.assertIsNone(item['planned_quantity'])
        self.assertIsNone(item['estimated_notional_krw'])
        self.assertEqual(item['estimated_reference_price'], 50000)
        self.assertIsNone(item['validation']['pricing']['planned_quantity'])
        self.assertIsNone(item['validation']['pricing']['estimated_notional_krw'])
        self.assertEqual(
            item['validation']['pricing_note'],
            'Sizing for signal-decider dispatch is delegated to exec-agent.',
        )
        self.assertEqual(item['traceability']['core_execution_classification'], EXECUTION_STATUS_DELEGATED_FOR_EXEC_AGENT_SIZING)

    def test_refresh_preserves_legacy_setup_order_only_for_unchanged_evidence(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_snapshot(symbol='005930')
        quality = self._quality_context()
        quality['blocks']['factor_score_coverage'] = {'status': 'available'}
        self._attach_modern_quality_envelope(snapshot_id=snapshot_id, decider_data_quality_context=quality)
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        def refresh():
            with patch('app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                       return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}]):
                return service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')['items'][0]

        item = refresh()
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, item['plan_item_id'])
            for column in ('validation_payload', 'traceability_payload'):
                payload = copy.deepcopy(getattr(row, column))
                context = payload['decision_input_quality_context']
                context['market_setup_edge']['positive_confirmations'].reverse()
                approvals = context['final_judgment']['positive_confirmations']
                approvals[:2] = reversed(approvals[:2])
                setattr(row, column, payload)
            original = _execution_plan_row_authority_fingerprint(row)
        refresh()
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, item['plan_item_id'])
            self.assertEqual(_execution_plan_row_authority_fingerprint(row), original)

        quality['blocks']['factor_score_coverage'] = {'status': 'unavailable'}
        self._attach_modern_quality_envelope(snapshot_id=snapshot_id, decider_data_quality_context=quality)
        updated = refresh()
        self.assertEqual(updated['validation']['decision_input_quality_context']['market_setup_edge']
                         ['positive_confirmations'], ['technical_evidence_confirmed'])

    def test_refresh_plan_items_blocks_decision_input_quality_hard_blocks(self) -> None:
        snapshot_id = self._seed_snapshot(symbol='005930')
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            snapshot.request_payload = {
                'signal_decider_policy': {'current_version': self.policy_version},
                'symbol_day_context': {
                    'company': {'market': 'KOSPI'},
                    'decider_data_quality_context': self._quality_context(
                        trading_value_source='missing',
                        trading_value_krw=None,
                    ),
                    'pre_decider_enrichment_context': {
                        'schema_version': 'pre_decider_enrichment_v1',
                        'quote_orderbook_snapshot': {
                            'status': 'stale_eod',
                            'snapshot_type': 'eod_stale',
                            'quote_freshness_status': 'stale',
                        },
                        'trading_value': {'status': 'unavailable', 'source': 'missing'},
                    },
                },
            }
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(item['validation']['decision_input_quality_context']['final_judgment']['decision_band'], 'block')
        block_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        self.assertIn('decision_input_quality_liquidity_turnover_hard_block', block_codes)
        self.assertIn('decision_input_quality_source_turnover_missing', block_codes)

    def test_refresh_plan_items_blocks_buy_when_performance_reward_risk_bucket_is_weak(self) -> None:
        snapshot_id = self._seed_snapshot(symbol='005930')
        performance_criteria = {
            'schema_version': 'signal_decider_performance_criteria_v1',
            'status': 'ready',
            'sample_count': 12,
            'overall': {
                'decision_action_counts': {'buy': 10, 'wait': 2},
                'grade_label_counts': {'bad_buy': 8, 'good_buy': 2, 'correct_wait': 2},
                'positive_outcome_rate': 0.333333,
                'negative_outcome_rate': 0.666667,
            },
            'performance_buckets': [
                {
                    'bucket_key': 'decision.reward_risk_bucket',
                    'bucket_value': 'reward_risk_lt_1_3',
                    'sample_count': 5,
                    'decision_action_counts': {'buy': 5},
                    'grade_label_counts': {'bad_buy': 4, 'good_buy': 1},
                    'bad_buy_rate': 0.80,
                    'negative_rate': 0.80,
                    'avg_close_return_pct': -1.7,
                }
            ],
            'rule_candidates': [],
            'usage_policy': {
                'deterministic_gate_eligible': True,
                'manual_review_only': True,
                'allow_buy_authorization': False,
            },
        }
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            snapshot.target_price = 51000
            snapshot.stop_loss_price = 49000
            snapshot.request_payload = {
                **(snapshot.request_payload or {}),
                'signal_decider_policy': {
                    'current_version': self.policy_version,
                    'performance_criteria': performance_criteria,
                },
            }
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(item['validation']['performance_gate']['feature_values']['decision.reward_risk_bucket'], 'reward_risk_lt_1_3')
        block_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        self.assertIn('performance_reward_risk_gate_blocked', block_codes)
        self.assertIn('performance_adjusted_confidence_below_threshold', block_codes)

    def test_refresh_plan_items_applies_quote_slippage_to_signal_buy_economics(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        pre_decider_context = self._pre_decider_context()
        pre_decider_context['quote_orderbook_snapshot'].update(
            {
                'bid_price': 49_875,
                'ask_price': 50_125,
                'spread_points': 250,
                'spread_bps': 50,
            }
        )
        self._seed_snapshot(
            symbol='005930',
            target_price=50100,
            expected_return_pct=3.0,
            stop_loss_price=49000,
            pre_decider_enrichment_context=pre_decider_context,
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        economics = item['validation']['performance_gate']['expected_return_economics']
        self.assertEqual(economics['expected_slippage_bps'], '50')
        self.assertEqual(
            economics['server_non_spread_round_trip_cost_basis'],
            'deferred_to_exec_final_full_cost_check',
        )
        self.assertIsNone(economics['estimated_total_transaction_cost_bps'])
        self.assertEqual(economics['status'], 'no_positive_edge')
        block_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        self.assertIn('expected_return_edge_erased_by_slippage', block_codes)

    def test_refresh_plan_items_direct_mode_requires_execution_time_spread_in_addition_to_server_cost(self) -> None:
        settings.signal_decider_next_open_non_spread_round_trip_cost_bps = 50.0
        self._seed_snapshot(
            symbol='005930',
            target_price=51_500,
            expected_return_pct=3.0,
            stop_loss_price=48_900,
            pre_decider_enrichment_context=self._pre_decider_context(),
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50_000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        economics = item['validation']['performance_gate']['expected_return_economics']
        self.assertEqual(economics['server_non_spread_round_trip_cost_bps'], '50')
        self.assertIsNone(economics['estimated_total_transaction_cost_bps'])
        self.assertEqual(economics['status'], 'unproven')
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn(
            'transaction_cost_evidence_missing',
            {reason['code'] for reason in item['validation']['blocking_reasons']},
        )

    def test_refresh_plan_items_dispatch_prescreens_production_closed_market_eod_without_live_cost(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        for spread_bps in (None, 17.5):
            with self.subTest(spread_bps=spread_bps):
                self._seed_snapshot(
                    symbol='005930',
                    target_price=52_000,
                    expected_return_pct=5.0,
                    stop_loss_price=49_000,
                    pre_decider_enrichment_context=self._closed_market_pre_decider_context(
                        spread_bps=spread_bps
                    ),
                )
                service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

                with patch(
                    'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                    return_value=[{'trade_date': '2026-04-29', 'close_price': 50_000}],
                ):
                    result = service.refresh_plan_items(
                        target_trade_date=self.target_trade_date,
                        trigger='test',
                    )

                item = result['items'][0]
                economics = item['validation']['performance_gate']['expected_return_economics']
                self.assertEqual(item['eligibility_status'], ELIGIBILITY_ELIGIBLE)
                self.assertEqual(economics['status'], 'pending_live_cost_confirmation')
                self.assertIsNone(economics['expected_slippage_bps'])
                self.assertEqual(economics['expected_slippage_basis'], 'unavailable')
                self.assertEqual(item['validation']['blocking_reasons'], [])
                self.assertIn(
                    'transaction_cost_evidence_pending_live_delegated_to_exec_watch',
                    {warning['code'] for warning in item['validation']['warnings']},
                )

    def test_refresh_plan_items_direct_mode_blocks_production_closed_market_eod_without_live_cost(self) -> None:
        self._seed_snapshot(
            symbol='005930',
            target_price=52_000,
            expected_return_pct=5.0,
            stop_loss_price=49_000,
            pre_decider_enrichment_context=self._closed_market_pre_decider_context(),
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50_000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn(
            'transaction_cost_evidence_missing',
            {reason['code'] for reason in item['validation']['blocking_reasons']},
        )

    def test_refresh_plan_items_ignores_manual_review_performance_without_explicit_eligibility(self) -> None:
        snapshot_id = self._seed_snapshot(symbol='005930')
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            snapshot.request_payload = {
                **(snapshot.request_payload or {}),
                'signal_decider_policy': {
                    'current_version': self.policy_version,
                    'performance_criteria': {
                        'schema_version': 'signal_decider_performance_criteria_v1',
                        'status': 'ready',
                        'sample_count': 12,
                        'overall': {
                            'positive_outcome_rate': 0.2,
                            'negative_outcome_rate': 0.8,
                        },
                        'performance_buckets': [
                            {
                                'bucket_key': 'decision.reward_risk_bucket',
                                'bucket_value': 'reward_risk_1_3_to_2_0',
                                'sample_count': 8,
                                'bad_buy_rate': 0.8,
                                'negative_rate': 0.8,
                                'avg_close_return_pct': -1.7,
                            }
                        ],
                        'rule_candidates': [],
                        'usage_policy': {
                            'manual_review_only': True,
                            'allow_buy_authorization': False,
                        },
                    },
                },
            }
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(item['validation']['performance_gate']['status'], 'not_eligible')
        block_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        self.assertNotIn('performance_reward_risk_gate_blocked', block_codes)
        self.assertNotIn('performance_rule_candidate_blocked', block_codes)
        self.assertIn('transaction_cost_evidence_missing', block_codes)

    def test_refresh_plan_items_reuses_cached_policy_context_by_policy_version(self) -> None:
        self._seed_snapshot(symbol='005930')
        self._seed_snapshot(symbol='000660')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        def fake_bars(symbol: str, **_kwargs):
            if symbol == '005930':
                return [{'trade_date': '2026-04-29', 'close_price': 50000}]
            if symbol == '000660':
                return [{'trade_date': '2026-04-29', 'close_price': 250000}]
            return []

        with patch(
            'app.orders.next_open_execution.signal_decider_loop_service.get_policy_prompt_context',
            return_value={'status': 'active', 'activation_mode': 'manual_only'},
        ) as get_policy_prompt_context:
            with patch('app.orders.next_open_execution.load_daily_bars_for_symbol_range', side_effect=fake_bars):
                service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        get_policy_prompt_context.assert_called_once_with(policy_version=self.policy_version)

    def test_locked_active_policy_status_overrides_stale_draft_cache(self) -> None:
        self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.signal_decider_loop_service.get_policy_prompt_context',
            return_value={
                'status': 'draft',
                'rule_bundle': {
                    'schema_version': 'signal_decider_policy_bundle_v1'
                },
            },
        ), patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='stale_policy_cache',
            )

        self.assertEqual(
            result['items'][0]['validation']['policy_context']['status'],
            'active',
        )
        self.assertNotIn(
            'policy_not_active',
            {
                reason['code']
                for reason in result['items'][0]['validation'][
                    'blocking_reasons'
                ]
            },
        )

    def test_active_policy_rule_bundle_is_immutable_during_upsert(self) -> None:
        replacement_bundle = {
            'schema_version': 'signal_decider_policy_bundle_v1',
            'change_set': [{'rule': 'minimum_confidence', 'value': 9}],
        }

        SignalDeciderLoopRepository().bulk_upsert_policy_versions(
            items=[
                {
                    'policy_version': self.policy_version,
                    'status': 'candidate',
                    'parent_policy_version': 'unexpected-parent',
                    'source_candidate_version': 'unexpected-candidate',
                    'change_summary': 'Unexpected regenerated policy.',
                    'rule_bundle_payload': replacement_bundle,
                    'metadata_payload': {
                        'schema_version': 'signal_decider_policy_metadata_v1'
                    },
                    'created_by': 'test-regenerator',
                    'activated_by': None,
                    'activated_at': None,
                    'retired_at': None,
                    'created_at': datetime(
                        2026, 4, 29, 7, 0, tzinfo=timezone.utc
                    ),
                    'updated_at': datetime(
                        2026, 4, 29, 7, 0, tzinfo=timezone.utc
                    ),
                }
            ]
        )

        with session_scope() as session:
            policy = session.execute(
                select(SignalDeciderPolicyVersion).where(
                    SignalDeciderPolicyVersion.policy_version
                    == self.policy_version
                )
            ).scalar_one()
            self.assertEqual(policy.status, 'active')
            self.assertEqual(
                policy.change_summary,
                'Test active policy.',
            )
            self.assertEqual(
                policy.rule_bundle_payload,
                {'schema_version': 'signal_decider_policy_bundle_v1'},
            )

    def test_preopen_scheduler_revalidates_policy_status_before_reusing_plan(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ), patch(
            'app.orders.next_open_execution.signal_decider_loop_service.get_policy_prompt_context',
            return_value={'status': 'active'},
        ):
            first = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        self.assertEqual(first['items'][0]['eligibility_status'], ELIGIBILITY_ELIGIBLE)

        with session_scope() as session:
            policy = session.execute(
                select(SignalDeciderPolicyVersion).where(
                    SignalDeciderPolicyVersion.policy_version
                    == self.policy_version
                )
            ).scalar_one()
            policy.status = 'retired'
            policy.retired_at = datetime(
                2026, 4, 29, 7, 0, tzinfo=timezone.utc
            )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ), patch(
            'app.orders.next_open_execution.signal_decider_loop_service.get_policy_prompt_context',
            return_value={'status': 'active'},
        ) as get_policy_prompt_context:
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )

        self.assertNotEqual(refreshed['summary'].get('reason'), 'existing_next_open_plan_reused')
        self.assertGreaterEqual(get_policy_prompt_context.call_count, 1)
        self.assertEqual(refreshed['items'][0]['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn(
            'policy_not_active',
            {
                reason['code']
                for reason in refreshed['items'][0]['validation']['blocking_reasons']
            },
        )

    def test_preopen_scheduler_revalidates_corrected_market_data_before_reusing_plan(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(
            symbol='005930',
            target_price=54000,
            expected_return_pct=8.0,
            stop_loss_price=47000,
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            side_effect=[
                [{'trade_date': '2026-04-29', 'close_price': 50000}],
                [{'trade_date': '2026-04-29', 'close_price': 55000}],
            ],
        ) as load_bars:
            first = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )

        self.assertEqual(first['items'][0]['eligibility_status'], ELIGIBILITY_ELIGIBLE)
        self.assertEqual(load_bars.call_count, 2)
        self.assertNotEqual(refreshed['summary'].get('reason'), 'existing_next_open_plan_reused')
        self.assertEqual(refreshed['items'][0]['estimated_reference_price'], 55000)
        self.assertEqual(refreshed['items'][0]['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn(
            'expected_return_net_edge_not_positive',
            {
                reason['code']
                for reason in refreshed['items'][0]['validation']['blocking_reasons']
            },
        )

    def test_refresh_plan_items_keeps_same_symbol_different_deciders_separate(self) -> None:
        signal_snapshot_id = self._seed_snapshot(symbol='005930')
        short_term_snapshot_id = self._seed_short_term_snapshot(symbol='005930')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        self.assertEqual(result['summary']['items_total'], 2)
        self.assertEqual(result['summary']['symbol_count'], 1)
        self.assertEqual(result['summary']['eligible_symbol_count'], 0)
        self.assertEqual(result['summary']['monitor_candidate_symbol_count'], 1)
        self.assertEqual(result['summary']['blocked_symbol_count'], 1)
        self.assertEqual(result['summary']['monitor_candidate_count'], 1)
        self.assertEqual(result['summary']['blocked_count'], 1)
        self.assertEqual(result['summary']['decision_agent_counts']['short-term-decider'], 1)
        self.assertEqual(result['summary']['decision_agent_counts']['signal-decider'], 1)
        items = [item for item in result['items'] if item['symbol'] == '005930']
        self.assertEqual(len(items), 2)
        by_agent = {item['decision_agent_name']: item for item in items}
        self.assertEqual(by_agent['signal-decider']['decision_snapshot_id'], signal_snapshot_id)
        self.assertEqual(by_agent['signal-decider']['client_order_id'], 'SDNO-20260430-005930')
        self.assertEqual(by_agent['short-term-decider']['decision_snapshot_id'], short_term_snapshot_id)
        self.assertEqual(by_agent['short-term-decider']['client_order_id'], 'STDE-20260430-005930')
        self.assertEqual(by_agent['short-term-decider']['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(by_agent['short-term-decider']['raw_action'], 'watch_for_trigger')
        self.assertEqual(by_agent['short-term-decider']['tactical_action'], 'watch_for_trigger')
        self.assertEqual(by_agent['short-term-decider']['generic_action'], 'monitor_candidate')
        self.assertEqual(by_agent['short-term-decider']['handoff_intent'], 'intraday_watch_buy')
        self.assertTrue(by_agent['short-term-decider']['handoff_active'])
        self.assertTrue(by_agent['short-term-decider']['exec_monitoring_active'])
        self.assertEqual(by_agent['short-term-decider']['approval_state'], 'pending_exec_agent')
        self.assertEqual(by_agent['short-term-decider']['trigger_price'], 50500)
        self.assertEqual(by_agent['short-term-decider']['chase_limit_price'], 51500)
        self.assertEqual(by_agent['short-term-decider']['target_price'], 54000)
        self.assertEqual(by_agent['short-term-decider']['stop_loss_price'], 49000)

    async def test_pattern_entry_score_qualifies_low_model_score_wait_without_changing_its_prices(self) -> None:
        await self._check_watch_handoff(date(2026, 12, 4), 4.6, 1576, 7.024378913613376)

    async def test_individual_wait_can_reach_exec_without_a_prior_pattern_match(self) -> None:
        await self._check_watch_handoff(date(2026, 12, 18), 7.0, 1650, 7.0)

    def test_shadow_score_above_floor_never_promotes_a_low_scoring_wait(self) -> None:
        item, _, _ = self._prepare_watch(date(2026, 12, 18), 5.0, 1576)
        self.assertGreater(item['entry_selection']['shadow_score_10'], 6)
        self.assertTrue(item['entry_selection']['pattern_matched'])
        self.assertEqual(item['entry_score_10'], 5)
        self.assertFalse(item['handoff_active'])
        self.assertEqual([r['code'] for r in item['validation']['blocking_reasons']], ['confidence_below_threshold'])

    def test_static_calibration_veto_cannot_be_delegated_to_live_trigger(self) -> None:
        from app.orders.next_open_execution import evaluate_next_open_performance_gate

        def veto(**kwargs):
            gate = evaluate_next_open_performance_gate(**kwargs)
            gate['blocking_reasons'].extend([
                {'code': 'performance_rule_candidate_blocked', 'message': 'Test veto'},
                {'code': 'performance_adjusted_confidence_below_threshold', 'message': 'Adjusted floor'},
                {'code': 'reward_risk_ratio_below_threshold', 'message': 'Check at the ask'},
            ])
            return gate

        with patch('app.orders.next_open_execution.evaluate_next_open_performance_gate', side_effect=veto):
            item, _, _ = self._prepare_watch(date(2026, 12, 18), 7.0, 1650)
        self.assertEqual(item['eligibility_status'], 'blocked')
        self.assertFalse(item['handoff_active'])
        codes = {r['code'] for r in item['validation']['blocking_reasons']}
        self.assertIn('performance_rule_candidate_blocked', codes)
        self.assertIn('performance_adjusted_confidence_below_threshold', codes)
        self.assertNotIn('reward_risk_ratio_below_threshold', codes)

    def test_stricter_core_reward_floor_is_not_delegated(self) -> None:
        with patch.object(settings, 'signal_decider_next_open_min_reward_risk_ratio', 3.0):
            item, _, _ = self._prepare_watch(date(2026, 12, 18), 9.0, 1650)
        self.assertFalse(item['handoff_active'])
        self.assertIn('reward_risk_ratio_below_threshold',
                      {r['code'] for r in item['validation']['blocking_reasons']})

    def test_unavailable_score_does_not_report_a_low_score_or_qualify_on_model(self) -> None:
        item, _, _ = self._prepare_watch(date(2026, 12, 18), 9.0, 0)
        codes = {r['code'] for r in item['validation']['blocking_reasons']}
        self.assertEqual(item['eligibility_status'], 'blocked')
        self.assertIsNone(item['entry_score_10'])
        self.assertIn(item['entry_selection']['reason'], codes)
        self.assertNotIn('confidence_below_threshold', codes)
        self.assertNotIn('performance_adjusted_confidence_below_threshold', codes)

    async def test_signal_net_edge_allows_only_the_bound_watch_without_raising_its_score(self):
        def edge_for(snapshot_id):
            return {
                'net_pct': 0.15, 'cost_bps': 51, 'source_dates': 12, 'snapshot_id': snapshot_id,
                'entry_session': '2026-12-21', 'source_day': '2026-12-18', 'symbol': '016090',
                'score': 4.5, 'trigger': 1610, 'chase_limit': 1620, 'target': 1750, 'stop': 1576,
                'holding_sessions': 5,
            }

        with patch.object(settings, 'signal_rebound_enabled', True), patch(
            'app.orders.next_open_execution.load_signal_edges'
        ) as load:
            load.return_value.get.side_effect = edge_for
            item, snapshot_id, _ = await self._check_watch_handoff(
                date(2026, 12, 18), 4.5, 1650, 4.5, signal_inputs=True,
            )
        load.assert_called_once()
        self.assertEqual(item['validation']['blocking_reasons'], [])
        self.assertTrue(item['handoff_active'])
        self.assertEqual(item['entry_score_10'], 4.5)
        self.assertEqual(item['validation']['signal_rebound']['edge'], edge_for(snapshot_id))

    def _prepare_watch(self, source, model, opening, *, signal_inputs=False):
        settings.signal_decider_exec_integration_mode = 'dispatch'
        settings.signal_decider_next_open_non_spread_round_trip_cost_bps = 50.0
        self.market_date = source
        self.target_trade_date = source + timedelta(days=3)
        closed = json.loads(json.dumps(self._closed_market_pre_decider_context()).replace('2026-04-29', source.isoformat()))
        snapshot_id = self._seed_snapshot(
            symbol='016090', next_day_open_action='wait', entry_price_basis='trigger_limit',
            trigger_price=1610, chase_limit_price=1620, target_price=1750, stop_loss_price=1576,
            expected_return_pct=None, trigger_conditions=[],
            pre_decider_enrichment_context=closed,
            feedback_received_at=datetime(2026, 12, source.day, 13, 0, tzinfo=timezone.utc),
        )
        with session_scope() as session:
            stored = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            stored.confidence_score_10 = Decimal(str(model))
            request = copy.deepcopy(stored.request_payload)
            if signal_inputs:
                request['symbol_day_context']['technical_snapshot'] = {
                    'symbol': stored.symbol, 'market_date': source.isoformat(), 'atr_14': 57,
                }
                stored.response_payload = {**stored.response_payload, 'suggested_holding_period': '5거래일'}
            request['symbol_day_context']['price_context'] = {
                'trade_date': source.isoformat(), 'open_price': opening, 'close_price': 1685,
            }
            stored.request_payload = request
        service = self._service(state='PREOPEN', server_time=f'{self.target_trade_date}T08:40:00+09:00')
        with patch('app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                   return_value=[{'trade_date': source.isoformat(), 'close_price': 1685}]):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')
        item = next(row for row in result['items'] if row['decision_snapshot_id'] == snapshot_id)
        return item, snapshot_id, service

    async def _check_watch_handoff(self, source, model, opening, expected_score, *, signal_inputs=False):
        from app.orders.core_quantity_refresh import CoreQuantityRefreshService

        item, snapshot_id, service = self._prepare_watch(source, model, opening, signal_inputs=signal_inputs)
        self.assertNotIn('confidence_below_threshold', {r['code'] for r in item['validation']['blocking_reasons']})
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(item['entry_score_10'], pytest.approx(expected_score))
        self.assertEqual(item['model_confidence_score_10'], model)
        self.assertEqual(item['handoff_intent'], 'intraday_watch_buy')
        self.assertEqual(item['trigger_price'], 1610)
        self.assertEqual(item['chase_limit_price'], 1620)
        economics = item['validation']['performance_gate']['expected_return_economics']
        self.assertEqual(economics['status'], 'pending_live_cost_confirmation')
        self.assertIsNone(economics['reported_expected_return_pct'])
        self.assertEqual(economics['return_input_basis'], 'trigger_contract_gross_upside')
        self.assertEqual(economics['reference_price_basis'], 'validated_trigger_chase_limit')
        self.assertEqual(economics['reference_price'], '1620')
        self.assertEqual(economics['derived_gross_return_pct'], '8.024691')
        self.assertEqual(economics['effective_expected_return_pct'], '8.024691')
        self.assertEqual(economics['gross_reward_risk_ratio'], '2.9545')
        self.assertIn(DELEGATED_GATE_LIVE_COST_CODE, {warning['code'] for warning in item['validation']['warnings']})

        now = datetime(2026, 12, source.day + 2, 23, 40, tzinfo=timezone.utc)
        runtime = {'core_quantity_account': {
            'as_of': now.isoformat(),
            'account_submission_uncertain': False,
            'account_local_unacknowledged_buy_notional_krw': '0',
            'portfolio_risk': {
                'schema_version': 'core_quantity_portfolio_risk_v1', 'status': 'complete',
                'as_of': now.isoformat(), 'account_reference': self.account_reference,
                'positions': [], 'commitments': [],
            },
            'limits': {
                'max_symbol_budget_krw': '3000000', 'max_total_budget_krw': '9000000',
                'risk_fraction': '0.015', 'max_symbol_fraction': '0.30',
            },
        }}
        integration = SignalDeciderExecIntegrationService(client=SimpleNamespace(
            get_runtime_status=AsyncMock(return_value=runtime),
        ))
        rows = integration._load_next_open_rows(
            target_trade_date=self.target_trade_date, account_reference=self.account_reference,
        )
        snapshots = integration._load_snapshots(rows)
        self.assertEqual(len(rows), 1)
        self.assertTrue(integration._row_is_dispatchable(rows[0]))
        account_base = {'account_reference': self.account_reference, 'as_of': now.isoformat()}
        accounts = SimpleNamespace(
            get_sizing_snapshot=AsyncMock(return_value=(
                {**account_base, 'valuation': {'total_asset_value': 1000000}},
                {**account_base, 'completeness': {'status': 'complete'}, 'items': []},
            )),
            get_buying_power=AsyncMock(return_value={**account_base, 'buying_power': {'orderable_cash': 100000}}),
        )
        quantity_service = CoreQuantityRefreshService(integration, account_service=accounts)
        with (
            patch.object(settings, 'core_quantity_sizing_enabled', True),
            patch.object(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', 50.0),
        ):
            sized = await quantity_service.prepare_initial(rows, snapshots, now=now, dry_run=True)
        self.assertEqual(sized['prepared_count'], 1)
        quantity_policy = rows[0].submission_payload['core_quantity_sizing']['initial_policy']
        self.assertGreater(quantity_policy['target_quantity'], 0)
        self.assertEqual(quantity_policy['sizing_inputs']['sizing_price'], '1620')
        self.assertEqual(quantity_policy['sizing_inputs']['round_trip_cost_bps'], '50.0')
        with patch('app.orders.exec_integration._utcnow', return_value=now):
            payload, _ = integration._build_exec_plan_payload(
                rows=rows, snapshots=snapshots, trigger='test_missing_model_return_handoff',
            )
        entry, target, stop = payload['items']
        self.assertEqual(entry['intent'], EXEC_INTENT_INTRADAY_WATCH_BUY)
        self.assertEqual(entry['raw_action'], 'wait')
        self.assertEqual((entry['trigger_price'], entry['limit_price']), (1610, 1620))
        self.assertEqual((target['trigger_price'], stop['trigger_price']), (1750, 1576))
        self.assertEqual(entry['quantity_policy']['type'], 'core_sized')
        self.assertGreater(entry['quantity_policy']['target_quantity'], 0)
        risk = entry['risk_context']
        self.assertEqual(risk['trigger_direction'], 'at_or_below')
        self.assertEqual(risk['confidence_score_10'], model)
        self.assertEqual(risk['entry_selection']['entry_score_10'], pytest.approx(expected_score))
        self.assertEqual(risk['entry_selection'], quantity_policy['sizing_inputs']['entry_selection'])
        if source.day == 18:
            self.assertIs(risk['entry_selection']['pattern_matched'], False)
        self.assertIsNone(risk['expected_return_pct'])
        self.assertEqual(risk['delegated_gate_codes'], [DELEGATED_GATE_LIVE_COST_CODE])
        self.assertTrue(risk['delegated_gate_confirmation_required'])
        self.assertEqual(risk['delegated_gates'][0]['code'], DELEGATED_GATE_LIVE_COST_CODE)
        self.assertEqual(risk['delegated_gates'][0]['recheck_source'], 'exec_trigger_time_quote_and_cost_model')
        with session_scope() as session:
            stored = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            self.assertEqual(stored.confidence_score_10, Decimal(str(model)))
            self.assertIsNone(stored.expected_return_pct)
        if signal_inputs:
            self.assertEqual(risk['max_holding_close_policy']['max_holding_trading_sessions'], 5)
            self.assertTrue(risk['max_holding_close_policy']['enabled'])
            self.assertEqual(risk['max_holding_close_policy']['close_exit_at'], '2026-12-28T15:19:00+09:00')
            self.assertEqual(entry['quantity_policy']['sizing_inputs']['signal_rebound'],
                             item['validation']['signal_rebound'])
        return item, snapshot_id, service

    def test_complete_signal_wait_is_delegated_as_direct_exec_watch(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            next_day_open_action='wait',
            specialist_disagreement=['Technical and fundamental evidence diverged.'],
            entry_price_basis='trigger_limit',
            trigger_price=50_500,
            chase_limit_price=51_500,
            target_price=54_000,
            stop_loss_price=49_000,
            trigger_conditions=['Price touches 50,500 without crossing 51,500.'],
        )
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50_000}],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        item = next(
            row
            for row in result['items']
            if row['decision_snapshot_id'] == snapshot_id
        )
        self.assertEqual(item['raw_action'], 'wait')
        self.assertEqual(item['generic_action'], 'buy')
        self.assertEqual(item['handoff_intent'], 'intraday_watch_buy')
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertIn(
            'specialist_disagreement_present',
            {reason['code'] for reason in item['validation']['warnings']},
        )
        self.assertEqual(item['execution_status'], 'awaiting_trigger')
        self.assertTrue(item['exec_monitoring_active'])
        self.assertEqual(item['trigger_price'], 50_500)
        self.assertEqual(item['chase_limit_price'], 51_500)

    def test_complete_signal_wait_does_not_require_source_day_expected_return(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            next_day_open_action='wait',
            entry_price_basis='trigger_limit',
            trigger_price=50_500,
            chase_limit_price=51_500,
            target_price=54_000,
            expected_return_pct=None,
            stop_loss_price=49_000,
            trigger_conditions=['Price touches 50,500 without crossing 51,500.'],
        )
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50_000}],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        item = next(
            row
            for row in result['items']
            if row['decision_snapshot_id'] == snapshot_id
        )
        blocking_codes = {
            reason['code']
            for reason in item['validation']['blocking_reasons']
        }
        self.assertNotIn('expected_return_below_threshold', blocking_codes)
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(item['execution_status'], 'awaiting_trigger')
        self.assertTrue(item['exec_monitoring_active'])

    def test_complete_signal_wait_does_not_require_narrative_trigger_conditions(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            next_day_open_action='wait',
            entry_price_basis='trigger_limit',
            trigger_price=50_500,
            chase_limit_price=51_500,
            target_price=54_000,
            stop_loss_price=49_000,
            trigger_conditions=[],
        )
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50_000}],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        item = next(
            row
            for row in result['items']
            if row['decision_snapshot_id'] == snapshot_id
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(item['execution_status'], 'awaiting_trigger')
        self.assertTrue(item['exec_monitoring_active'])

    def test_complete_signal_wait_ignores_stale_upgrade_trigger_metadata(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            next_day_open_action='wait',
            entry_price_basis='trigger_limit',
            trigger_price=50_500,
            chase_limit_price=51_500,
            target_price=54_000,
            stop_loss_price=49_000,
            trigger_conditions=['Price touches 50,500.'],
            upgrade_target_action='buy',
        )
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            self.assertIsNotNone(snapshot)
            payload = dict(snapshot.response_payload or {})
            payload['decision_delta'] = {
                'upgrade_trigger': {
                    'target_action': 'buy',
                    'trigger_price': 49_500,
                    'chase_limit_price': 50_000,
                    'conditions': ['Stale narrative metadata.'],
                }
            }
            snapshot.response_payload = payload

        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50_000}],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        item = next(
            row
            for row in result['items']
            if row['decision_snapshot_id'] == snapshot_id
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(item['trigger_price'], 50_500)
        self.assertEqual(item['chase_limit_price'], 51_500)
        self.assertTrue(item['exec_monitoring_active'])

    def test_complete_signal_wait_uses_persisted_decision_support_prices(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            next_day_open_action='wait',
            entry_price_basis='trigger_limit',
            trigger_price=50_500,
            chase_limit_price=51_500,
            target_price=54_000,
            stop_loss_price=49_000,
        )
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            self.assertIsNotNone(snapshot)
            response_payload = dict(snapshot.response_payload or {})
            response_payload['details'] = {
                'decision_support': {
                    'trigger_price': 50_500,
                    'chase_limit_price': 51_500,
                    'target_price': 54_000,
                    'stop_loss_price': 49_000,
                }
            }
            for field in (
                'trigger_price',
                'chase_limit_price',
                'target_price',
                'stop_loss_price',
            ):
                response_payload.pop(field, None)
            snapshot.target_price = None
            snapshot.stop_loss_price = None
            snapshot.response_payload = response_payload

        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50_000}],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        item = next(
            row
            for row in result['items']
            if row['decision_snapshot_id'] == snapshot_id
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(item['trigger_price'], 50_500)
        self.assertEqual(item['chase_limit_price'], 51_500)
        self.assertEqual(item['target_price'], 54_000)
        self.assertEqual(item['stop_loss_price'], 49_000)
        self.assertTrue(item['exec_monitoring_active'])

    def test_complete_signal_wait_skips_blank_top_level_price_placeholders(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            next_day_open_action='wait',
            entry_price_basis='trigger_limit',
            trigger_price=50_500,
            chase_limit_price=51_500,
            target_price=54_000,
            stop_loss_price=49_000,
        )
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            self.assertIsNotNone(snapshot)
            response_payload = dict(snapshot.response_payload or {})
            response_payload.update(
                {
                    'trigger_price': ' ',
                    'chase_limit_price': '',
                    'target_price': '\t',
                    'stop_loss_price': '',
                    'details': {
                        'decision_support': {
                            'trigger_price': 50_500,
                            'chase_limit_price': 51_500,
                            'target_price': 54_000,
                            'stop_loss_price': 49_000,
                        }
                    },
                }
            )
            snapshot.target_price = None
            snapshot.stop_loss_price = None
            snapshot.response_payload = response_payload

        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50_000}],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        item = next(
            row
            for row in result['items']
            if row['decision_snapshot_id'] == snapshot_id
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(item['trigger_price'], 50_500)
        self.assertEqual(item['chase_limit_price'], 51_500)
        self.assertEqual(item['target_price'], 54_000)
        self.assertEqual(item['stop_loss_price'], 49_000)
        self.assertTrue(item['handoff_active'])
        self.assertTrue(item['exec_monitoring_active'])

    def test_complete_short_term_wait_skips_blank_top_level_price_placeholders(
        self,
    ) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_short_term_snapshot(
            symbol='0001A0',
            tactical_action='wait',
            trigger_price=9_900,
            chase_limit_price=10_100,
            target_price=10_600,
            stop_loss_price=9_600,
        )
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            self.assertIsNotNone(snapshot)
            response_payload = dict(snapshot.response_payload or {})
            response_payload.update(
                {
                    'trigger_price': '',
                    'chase_limit_price': ' ',
                    'target_price': '',
                    'stop_loss_price': '\n',
                }
            )
            traceability_payload = dict(snapshot.traceability_payload or {})
            traceability_payload['tactical_context'] = {
                **dict(traceability_payload.get('tactical_context') or {}),
                'trigger_price': 9_900,
                'chase_limit_price': 10_100,
                'target_price': 10_600,
                'stop_loss_price': 9_600,
            }
            snapshot.target_price = None
            snapshot.stop_loss_price = None
            snapshot.response_payload = response_payload
            snapshot.traceability_payload = traceability_payload

        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 9_800}],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        item = next(
            row
            for row in result['items']
            if row['decision_snapshot_id'] == snapshot_id
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(item['trigger_price'], 9_900)
        self.assertEqual(item['chase_limit_price'], 10_100)
        self.assertEqual(item['target_price'], 10_600)
        self.assertEqual(item['stop_loss_price'], 9_600)
        self.assertTrue(item['handoff_active'])
        self.assertTrue(item['exec_monitoring_active'])

    def test_explicit_invalid_top_level_prices_block_nested_fallback(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        signal_snapshot_id = self._seed_snapshot(
            symbol='005930',
            next_day_open_action='wait',
            entry_price_basis='trigger_limit',
            trigger_price=50_500,
            chase_limit_price=51_500,
            target_price=54_000,
            stop_loss_price=49_000,
        )
        short_snapshot_id = self._seed_short_term_snapshot(
            symbol='0001A0',
            tactical_action='watch_for_trigger',
            trigger_price=9_900,
            chase_limit_price=10_100,
            target_price=10_600,
            stop_loss_price=9_600,
        )
        with session_scope() as session:
            signal_snapshot = session.get(
                SignalDeciderDecisionSnapshot,
                signal_snapshot_id,
            )
            short_snapshot = session.get(
                SignalDeciderDecisionSnapshot,
                short_snapshot_id,
            )
            self.assertIsNotNone(signal_snapshot)
            self.assertIsNotNone(short_snapshot)

            signal_response = dict(signal_snapshot.response_payload or {})
            signal_response['trigger_price'] = 0
            signal_response['chase_limit_price'] = -1
            signal_response['details'] = {
                'decision_support': {
                    'trigger_price': 50_500,
                    'chase_limit_price': 51_500,
                    'target_price': 54_000,
                    'stop_loss_price': 49_000,
                }
            }
            signal_snapshot.response_payload = signal_response

            short_response = dict(short_snapshot.response_payload or {})
            short_response['trigger_price'] = 'not-a-price'
            short_snapshot.response_payload = short_response
            short_traceability = dict(short_snapshot.traceability_payload or {})
            short_traceability['tactical_context'] = {
                **dict(short_traceability.get('tactical_context') or {}),
                'trigger_price': 9_900,
                'chase_limit_price': 10_100,
                'target_price': 10_600,
                'stop_loss_price': 9_600,
            }
            short_snapshot.traceability_payload = short_traceability

        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 10_000}],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        by_snapshot = {
            item['decision_snapshot_id']: item for item in result['items']
        }
        for snapshot_id in (signal_snapshot_id, short_snapshot_id):
            item = by_snapshot[snapshot_id]
            self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
            self.assertFalse(item['handoff_active'])
            self.assertFalse(item['exec_monitoring_active'])
            self.assertIn(
                'trigger_price_missing',
                {
                    reason['code']
                    for reason in item['validation']['blocking_reasons']
                },
            )
        self.assertIn(
            'chase_limit_price_missing',
            {
                reason['code']
                for reason in by_snapshot[signal_snapshot_id]['validation'][
                    'blocking_reasons'
                ]
            },
        )

    def test_complete_short_term_wait_is_delegated_as_independent_exec_watch(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        signal_snapshot_id = self._seed_snapshot(
            symbol='0001A0',
            next_day_open_action='wait',
            entry_price_basis='trigger_limit',
            trigger_price=10_000,
            chase_limit_price=10_200,
            target_price=10_800,
            stop_loss_price=9_700,
            trigger_conditions=['Signal lane trigger.'],
        )
        short_snapshot_id = self._seed_short_term_snapshot(
            symbol='0001A0',
            tactical_action='wait',
            trigger_price=9_900,
            chase_limit_price=10_100,
            target_price=10_600,
            stop_loss_price=9_600,
            trigger_conditions=['Short-term lane trigger.'],
        )
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 9_800}],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        by_snapshot = {
            item['decision_snapshot_id']: item for item in result['items']
        }
        self.assertEqual(
            set(by_snapshot),
            {signal_snapshot_id, short_snapshot_id},
        )
        for item in by_snapshot.values():
            self.assertEqual(item['raw_action'], 'wait')
            self.assertEqual(item['handoff_intent'], 'intraday_watch_buy')
            self.assertEqual(
                item['eligibility_status'],
                ELIGIBILITY_MONITOR_CANDIDATE,
                item['validation']['blocking_reasons'],
            )
            self.assertTrue(item['exec_monitoring_active'])
        self.assertNotEqual(
            by_snapshot[signal_snapshot_id]['client_order_id'],
            by_snapshot[short_snapshot_id]['client_order_id'],
        )
        for snapshot_id, prices in (
            (signal_snapshot_id, (10_000, 10_200, 10_800, 9_700)),
            (short_snapshot_id, (9_900, 10_100, 10_600, 9_600)),
        ):
            item = by_snapshot[snapshot_id]
            self.assertEqual(
                (item['trigger_price'], item['chase_limit_price'], item['target_price'], item['stop_loss_price']),
                prices,
            )

    def test_signal_wait_missing_trigger_is_visible_but_not_execution_authority(self) -> None:
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            next_day_open_action='wait',
            entry_price_basis='trigger_limit',
            trigger_price=None,
            chase_limit_price=51_500,
            target_price=54_000,
            stop_loss_price=49_000,
            trigger_conditions=['Missing trigger must fail closed.'],
            upgrade_target_action='buy',
        )
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50_000}],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        item = next(
            row
            for row in result['items']
            if row['decision_snapshot_id'] == snapshot_id
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertFalse(item['handoff_active'])
        self.assertFalse(item['exec_monitoring_active'])
        self.assertIn(
            'trigger_price_missing',
            {
                reason['code']
                for reason in item['validation']['blocking_reasons']
            },
        )

    def test_signal_wait_missing_target_is_visible_but_not_execution_authority(self) -> None:
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            next_day_open_action='wait',
            entry_price_basis='trigger_limit',
            trigger_price=50_500,
            chase_limit_price=51_500,
            target_price=None,
            stop_loss_price=49_000,
        )
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50_000}],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        item = next(
            row
            for row in result['items']
            if row['decision_snapshot_id'] == snapshot_id
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertFalse(item['handoff_active'])
        self.assertFalse(item['exec_monitoring_active'])
        self.assertIn(
            'target_price_missing',
            {
                reason['code']
                for reason in item['validation']['blocking_reasons']
            },
        )

    def test_watch_for_trigger_is_a_monitor_candidate_not_a_buy_eligible_planned_order(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_short_term_snapshot(symbol='005930', tactical_action='watch_for_trigger')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        self.assertEqual(item['tactical_action'], 'watch_for_trigger')
        self.assertEqual(item['generic_action'], 'monitor_candidate')
        self.assertEqual(item['eligibility_status'], 'monitor_candidate')
        self.assertEqual(item['execution_status'], 'awaiting_trigger')
        self.assertEqual(item['approval_state'], 'pending_exec_agent')
        self.assertEqual(result['summary']['eligible_count'], 0)
        self.assertEqual(result['summary']['planned_count'], 0)
        self.assertEqual(result['summary']['monitor_candidate_count'], 1)
        self.assertEqual(result['summary']['awaiting_trigger_count'], 1)

        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, item['plan_item_id'])
            session.expunge(row)
        self.assertTrue(SignalDeciderExecIntegrationService._row_is_dispatchable(row))

    def test_refresh_preserves_watch_expired_and_prevents_redispatch(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_short_term_snapshot(
            symbol='005930',
            tactical_action='watch_for_trigger',
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            initial = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )
            initial_item = next(
                item
                for item in initial['items']
                if item['decision_snapshot_id'] == snapshot_id
            )
            plan_item_id = initial_item['plan_item_id']
            with session_scope() as session:
                row = session.get(SignalDeciderExecutionPlanItem, plan_item_id)
                row.execution_status = EXECUTION_STATUS_WATCH_EXPIRED

            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )

        item = next(
            item
            for item in refreshed['items']
            if item['plan_item_id'] == plan_item_id
        )
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_WATCH_EXPIRED)
        self.assertEqual(refreshed['summary']['watch_expired_count'], 1)
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, plan_item_id)
            session.expunge(row)
        self.assertFalse(SignalDeciderExecIntegrationService._row_is_dispatchable(row))

    def test_refresh_plan_items_never_persists_cross_lane_wait_metadata(self) -> None:
        self._seed_snapshot(symbol='005930', next_day_open_action='wait')
        self._seed_short_term_snapshot(symbol='005930')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        short_item = next(item for item in result['items'] if item['decision_agent_name'] == 'short-term-decider')
        self.assertEqual(short_item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        forbidden = {
            'signal_decider_alignment',
            'alignment_gate_action',
            'alignment_gate_reason',
            'alignment_signal_decider_decision_snapshot_id',
            'alignment_gate',
            'final_enforcement_decision',
            'requested_quantity',
            'final_quantity',
            'signal_decider_crosscheck',
        }
        serialized = json.dumps(short_item, sort_keys=True)
        for key in forbidden:
            self.assertNotIn(f'"{key}"', serialized)
        self.assertNotIn('short_term_wait_conflict_block_count', result['summary'])
        self.assertNotIn('short_term_wait_conflict_override_count', result['summary'])

    def test_signal_sibling_action_never_changes_short_lane_plan_or_quantity(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        symbols = ('005930', '000660', '035420', '068270')
        for symbol in symbols:
            self._seed_short_term_snapshot(symbol=symbol)
        self._seed_snapshot(symbol='000660', next_day_open_action='buy')
        self._seed_snapshot(symbol='035420', next_day_open_action='wait')
        self._seed_snapshot(symbol='068270', next_day_open_action='reject')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50_000}
            ],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='lane_independence',
            )

        items = {
            item['symbol']: item
            for item in result['items']
            if item['decision_agent_name'] == 'short-term-decider'
        }
        self.assertEqual(set(items), set(symbols))
        baseline = items['005930']
        forbidden = {
            'signal_decider_alignment',
            'alignment_gate_action',
            'alignment_gate_reason',
            'alignment_signal_decider_decision_snapshot_id',
            'alignment_gate',
            'final_enforcement_decision',
            'requested_quantity',
            'final_quantity',
            'signal_decider_crosscheck',
        }
        for item in items.values():
            self.assertEqual(
                item['eligibility_status'],
                baseline['eligibility_status'],
            )
            self.assertEqual(
                item['execution_status'],
                baseline['execution_status'],
            )
            self.assertEqual(
                item['planned_quantity'],
                baseline['planned_quantity'],
            )
            self.assertEqual(
                item['validation']['blocking_reasons'],
                baseline['validation']['blocking_reasons'],
            )
            serialized = json.dumps(item, sort_keys=True)
            for key in forbidden:
                self.assertNotIn(f'"{key}"', serialized)

    def test_refresh_plan_items_hard_blocks_low_confidence_short_term_buy_authority(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_short_term_snapshot(symbol='005930', confidence_score_10=6.0)
        self._seed_short_term_snapshot(
            symbol='000660',
            confidence_score_10=5.9,
            trigger_price=252000,
            chase_limit_price=255000,
            target_price=270000,
            stop_loss_price=245000,
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        def fake_bars(symbol: str, **_kwargs):
            if symbol == '005930':
                return [{'trade_date': '2026-04-29', 'close_price': 50000}]
            if symbol == '000660':
                return [{'trade_date': '2026-04-29', 'close_price': 250000}]
            return []

        with patch('app.orders.next_open_execution.load_daily_bars_for_symbol_range', side_effect=fake_bars):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        items_by_symbol = {item['symbol']: item for item in result['items']}
        self.assertEqual(result['summary']['eligible_count'], 0)
        self.assertEqual(result['summary']['monitor_candidate_count'], 1)
        self.assertEqual(items_by_symbol['005930']['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(items_by_symbol['000660']['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn(
            'confidence_below_threshold',
            {reason['code'] for reason in items_by_symbol['000660']['validation']['blocking_reasons']},
        )
        self.assertEqual(
            Decimal(str(items_by_symbol['000660']['validation']['short_term']['confidence_score_10'])),
            Decimal('5.9'),
        )
        self.assertEqual(items_by_symbol['000660']['validation']['short_term']['tactical_action'], 'watch_for_trigger')
        self.assertEqual(items_by_symbol['000660']['validation']['short_term']['handoff_intent'], 'intraday_watch_buy')
        self.assertNotEqual(items_by_symbol['000660']['validation']['handoff']['approval_state'], 'pending_exec_agent')
        self.assertEqual(items_by_symbol['000660']['validation']['short_term']['trigger_price'], 252000)
        self.assertEqual(items_by_symbol['000660']['validation']['short_term']['chase_limit_price'], 255000)
        self.assertEqual(
            Decimal(str(items_by_symbol['000660']['traceability']['confidence_score_10'])),
            Decimal('5.9'),
        )
        self.assertEqual(
            items_by_symbol['000660']['traceability']['core_execution_classification'],
            'blocked',
        )

    def test_refresh_plan_items_attaches_pre_decider_enrichment_to_short_term_validation(self) -> None:
        pre_decider_context = {
            'schema_version': 'pre_decider_enrichment_v1',
            'quote_orderbook_snapshot': {
                'status': 'stale_eod',
                'snapshot_type': 'eod_stale',
                'quote_freshness_timestamp': '2026-04-29T15:30:00+09:00',
            },
            'trading_value': {'status': 'available', 'source': 'raw', 'trading_value_krw': 9870000000},
            'flow_short_sector_context': {'status': 'available'},
        }
        self._seed_short_term_snapshot(
            symbol='005930',
            pre_decider_enrichment_context=pre_decider_context,
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        self.assertEqual(item['decision_agent_name'], 'short-term-decider')
        self.assertEqual(item['validation']['pre_decider_enrichment_context'], pre_decider_context)
        self.assertEqual(item['validation']['short_term']['pre_decider_enrichment_context'], pre_decider_context)
        self.assertEqual(item['traceability']['pre_decider_enrichment_context'], pre_decider_context)
        self.assertEqual(item['validation']['market_regime_context']['schema_version'], 'market_regime_context_v1')
        self.assertEqual(item['validation']['market_regime_context']['posture'], 'caution')
        self.assertEqual(item['validation']['short_term']['market_regime_context']['recommended_exec_action'], 'downsize')
        self.assertEqual(item['traceability']['market_regime_context']['schema_version'], 'market_regime_context_v1')
        quality_context = item['validation']['decision_input_quality_context']
        self.assertEqual(quality_context['schema_version'], 'decision_input_quality_v1')
        self.assertEqual(quality_context['execution_feasibility']['liquidity_tier'], 'medium')
        self.assertEqual(
            item['validation']['short_term']['decision_input_quality_context']['schema_version'],
            'decision_input_quality_v1',
        )
        self.assertEqual(item['traceability']['decision_input_quality_context']['schema_version'], 'decision_input_quality_v1')

    def test_refresh_plan_items_hard_blocks_non_recheckable_short_term_data_warnings(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_short_term_snapshot(
            symbol='005930',
            data_warnings=['Opening quote snapshot stale.'],
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        self.assertEqual(item['decision_agent_name'], 'short-term-decider')
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(item['execution_status'], 'planned')
        self.assertEqual(item['traceability']['core_execution_classification'], 'blocked')
        block_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        self.assertIn('data_quality_warnings_present', block_codes)

    def test_refresh_plan_items_does_not_blanket_block_modern_neutral_data_warnings(self) -> None:
        snapshot_id = self._seed_short_term_snapshot(
            symbol='005930',
            data_warnings=['Auxiliary disclosure coverage is empty; treat as neutral context.'],
        )
        self._attach_modern_quality_envelope(snapshot_id=snapshot_id)
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        block_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        warning_codes = {warning['code'] for warning in item['validation']['warnings']}
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertNotIn('data_quality_warnings_present', block_codes)
        self.assertIn('data_quality_warnings_reported', warning_codes)

    def test_refresh_plan_items_keeps_blanket_block_for_untrusted_quality_envelope(self) -> None:
        snapshot_id = self._seed_short_term_snapshot(
            symbol='005930',
            data_warnings=['Auxiliary disclosure coverage is empty.'],
        )
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            request_payload = copy.deepcopy(snapshot.request_payload or {})
            request_payload['decision_input_quality_context'] = {
                'schema_version': 'decision_input_quality_v1',
                'symbol': snapshot.symbol,
                'market_date': snapshot.market_date.isoformat(),
                'quality_provenance': {
                    'builder': 'untrusted.builder',
                    'deterministic': True,
                },
                'final_judgment': {'hard_blocks': []},
            }
            snapshot.request_payload = request_payload
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        block_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn('data_quality_warnings_present', block_codes)

    def test_refresh_plan_items_modern_quality_envelope_keeps_structured_hard_blocks(self) -> None:
        snapshot_id = self._seed_short_term_snapshot(
            symbol='005930',
            data_warnings=['Auxiliary disclosure coverage is empty.'],
        )
        self._attach_modern_quality_envelope(
            snapshot_id=snapshot_id,
            decider_data_quality_context=self._quality_context(
                trading_value_source='missing',
                trading_value_krw=None,
            ),
            pre_decider_enrichment_context={'schema_version': 'pre_decider_enrichment_v1'},
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        block_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertNotIn('data_quality_warnings_present', block_codes)
        self.assertIn('decision_input_quality_liquidity_turnover_hard_block', block_codes)

    def test_refresh_plan_items_delegates_watch_close_mismatch_to_exec(
        self,
    ) -> None:
        snapshot_id = self._seed_short_term_snapshot(symbol='005930')
        self._attach_modern_quality_envelope(snapshot_id=snapshot_id)
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            request_payload = copy.deepcopy(snapshot.request_payload or {})
            symbol_day_context = copy.deepcopy(request_payload.get('symbol_day_context') or {})
            symbol_day_context.update(
                {
                    'market_date': self.market_date.isoformat(),
                    'price_context': {
                        'trade_date': self.market_date.isoformat(),
                        'close_price': 50_000,
                        'price_source': 'daily_price_bars',
                        'adjusted': False,
                    },
                }
            )
            request_payload.update(
                {
                    'symbol_day_context': symbol_day_context,
                    'sector_peer_context': {
                        'market_date': self.market_date.isoformat(),
                        'close_price': 51_000,
                        'price_source': 'pykrx',
                        'adjusted': False,
                    },
                    'valuation_context': {
                        'market_date': self.market_date.isoformat(),
                        'valuation_snapshot': {'close_price': 50_000},
                    },
                    'liquidity_context': {
                        'turnover': {
                            'trade_date': self.market_date.isoformat(),
                            'close_price': 50_000,
                        }
                    },
                }
            )
            snapshot.request_payload = request_payload
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        block_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        warning_codes = {reason['code'] for reason in item['validation']['warnings']}
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertNotIn('structured_close_price_mismatch', block_codes)
        self.assertIn(
            'structured_close_price_mismatch_delegated_to_exec_watch',
            warning_codes,
        )
        mismatch = next(
            reason
            for reason in item['validation']['warnings']
            if reason['code']
            == 'structured_close_price_mismatch_delegated_to_exec_watch'
        )
        self.assertEqual(mismatch['comparison_status'], 'price_value_mismatch')

    def test_refresh_plan_items_keeps_direct_buy_close_mismatch_blocked(
        self,
    ) -> None:
        snapshot_id = self._seed_snapshot(symbol='005930')
        with session_scope() as session:
            snapshot = session.get(
                SignalDeciderDecisionSnapshot,
                snapshot_id,
            )
            request_payload = copy.deepcopy(snapshot.request_payload or {})
            symbol_day_context = copy.deepcopy(
                request_payload.get('symbol_day_context') or {}
            )
            symbol_day_context.update(
                {
                    'market_date': self.market_date.isoformat(),
                    'price_context': {
                        'trade_date': self.market_date.isoformat(),
                        'close_price': 50_000,
                        'price_source': 'daily_price_bars',
                        'adjusted': False,
                    },
                }
            )
            request_payload.update(
                {
                    'symbol_day_context': symbol_day_context,
                    'sector_peer_context': {
                        'market_date': self.market_date.isoformat(),
                        'close_price': 51_000,
                        'price_source': 'pykrx',
                        'adjusted': False,
                    },
                }
            )
            snapshot.request_payload = request_payload
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        item = result['items'][0]
        block_codes = {
            reason['code']
            for reason in item['validation']['blocking_reasons']
        }
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn('structured_close_price_mismatch', block_codes)

    def test_refresh_plan_items_ignores_structured_close_from_different_market_date(self) -> None:
        snapshot_id = self._seed_short_term_snapshot(symbol='005930')
        self._attach_modern_quality_envelope(snapshot_id=snapshot_id)
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            request_payload = copy.deepcopy(snapshot.request_payload or {})
            symbol_day_context = copy.deepcopy(request_payload.get('symbol_day_context') or {})
            symbol_day_context.update(
                {
                    'market_date': self.market_date.isoformat(),
                    'price_context': {
                        'trade_date': self.market_date.isoformat(),
                        'close_price': 50_000,
                    },
                }
            )
            request_payload['symbol_day_context'] = symbol_day_context
            request_payload['sector_peer_context'] = {
                'market_date': '2026-04-28',
                'close_price': 50_500,
            }
            snapshot.request_payload = request_payload
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        block_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertNotIn('structured_close_price_mismatch', block_codes)

    def test_refresh_plan_items_keeps_short_term_missing_liquidity_as_warning(self) -> None:
        self._seed_short_term_snapshot(
            symbol='005930',
            include_decider_data_quality_context=False,
            pre_decider_enrichment_context={'schema_version': 'pre_decider_enrichment_v1'},
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        self.assertEqual(item['decision_agent_name'], 'short-term-decider')
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(item['validation']['blocking_reasons'], [])
        warning_codes = {warning['code'] for warning in item['validation']['warnings']}
        self.assertIn('short_term_liquidity_unverified_warning', warning_codes)
        quality_context = item['validation']['decision_input_quality_context']
        quality_hard_codes = {block['code'] for block in quality_context['final_judgment']['hard_blocks']}
        self.assertIn('source_turnover_missing', quality_hard_codes)
        block_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        self.assertNotIn('decision_input_quality_source_turnover_missing', block_codes)
        self.assertEqual(item['validation']['handoff']['approval_state'], 'pending_exec_agent')

    def test_refresh_plan_items_still_blocks_short_term_explicit_quality_hard_blocks(self) -> None:
        self._seed_short_term_snapshot(
            symbol='005930',
            decider_data_quality_context=self._quality_context(
                trading_value_source='missing',
                trading_value_krw=None,
            ),
            pre_decider_enrichment_context={'schema_version': 'pre_decider_enrichment_v1'},
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        self.assertEqual(item['decision_agent_name'], 'short-term-decider')
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        warning_codes = {warning['code'] for warning in item['validation']['warnings']}
        self.assertIn('short_term_liquidity_unverified_warning', warning_codes)
        block_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        self.assertIn('decision_input_quality_liquidity_turnover_hard_block', block_codes)
        self.assertNotIn('decision_input_quality_source_turnover_missing', block_codes)

    def test_refresh_plan_items_short_term_rows_created_without_account_targets(self) -> None:
        self._seed_snapshot(symbol='005930')
        self._seed_short_term_snapshot(symbol='005930')
        settings.signal_decider_next_open_account_targets = ''
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        self.assertEqual(result['summary']['items_total'], 1)
        self.assertEqual(result['summary']['eligible_count'], 0)
        self.assertEqual(result['summary']['monitor_candidate_count'], 1)
        self.assertEqual(result['summary']['blocked_count'], 0)
        item = result['items'][0]
        self.assertEqual(item['decision_agent_name'], 'short-term-decider')
        self.assertEqual(item['account_reference'], 'KIS:00000000-00')
        self.assertEqual(item['account_label'], 'UNSPECIFIED_ROUTE')
        self.assertEqual(item['traceability']['allocation_mode'], 'unspecified_route')
        self.assertEqual(item['traceability']['allocation_budget_krw'], '0')
        self.assertIsNone(item['planned_quantity'])
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)

    async def test_paper_unspecified_route_has_no_cross_lane_metadata(self) -> None:
        legacy_sizing = patch.object(settings, 'core_quantity_sizing_enabled', False)
        legacy_sizing.start()
        self.addCleanup(legacy_sizing.stop)
        settings.signal_decider_exec_integration_mode = 'dispatch'
        settings.signal_decider_exec_runtime_mode = 'paper'
        self._seed_snapshot(symbol='005930', next_day_open_action='wait')
        self._seed_short_term_snapshot(symbol='005930')
        settings.signal_decider_next_open_account_targets = ''
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        self.assertEqual(result['summary']['items_total'], 1)
        self.assertEqual(result['summary']['eligible_count'], 0)
        self.assertEqual(result['summary']['monitor_candidate_count'], 1)
        self.assertEqual(result['summary']['blocked_count'], 0)
        item = result['items'][0]
        self.assertEqual(item['decision_agent_name'], 'short-term-decider')
        self.assertEqual(item['account_reference'], 'KIS:00000000-00')
        self.assertEqual(item['account_label'], 'UNSPECIFIED_ROUTE')
        self.assertEqual(item['traceability']['allocation_mode'], 'unspecified_route')
        self.assertEqual(item['traceability']['allocation_budget_krw'], '0')
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertIsNone(item['planned_quantity'])
        item_json = json.dumps(item, sort_keys=True)
        for key in (
            'alignment_gate',
            'signal_decider_alignment',
            'alignment_gate_action',
            'requested_quantity',
            'final_quantity',
            'signal_decider_crosscheck',
        ):
            self.assertNotIn(f'"{key}"', item_json)

        dispatched_payloads = []

        async def capture_dispatch(payload):
            dispatched_payloads.append(payload)
            return {
                'plan_id': payload['plan_id'],
                'execution_plan_id': payload['plan_id'],
                'contract_ack': {
                    'schema_version': EXECUTION_HANDOFF_ACK_SCHEMA_VERSION,
                    'contract_version': EXECUTION_HANDOFF_CONTRACT_VERSION,
                    'capability': EXECUTION_HANDOFF_CAPABILITY,
                    'plan_id': payload['plan_id'],
                    'status': 'accepted',
                    'dispatch_material_fingerprint': payload['metadata'][
                        'dispatch_material_fingerprint'
                    ],
                },
                'accepted_item_count': len(payload['items']),
                'rejected_item_count': 0,
                'item_acks': [
                    {
                        'core_item_key': dispatched_item['core_item_key'],
                        'execution_plan_id': payload['plan_id'],
                        'execution_plan_item_id': f'exec-item-{index}',
                        'status': 'accepted',
                    }
                    for index, dispatched_item in enumerate(payload['items'], start=1)
                ],
            }

        exec_client = AsyncMock()
        exec_client.post_execution_plan.side_effect = capture_dispatch

        async def activate_dispatch(payload):
            return {
                'plan_id': payload['plan_id'],
                'execution_plan_id': payload['execution_plan_id'],
                'contract_ack': {
                    'schema_version': EXECUTION_ACTIVATION_SCHEMA_VERSION,
                    'contract_version': EXECUTION_HANDOFF_CONTRACT_VERSION,
                    'capability': EXECUTION_ACTIVATION_CAPABILITY,
                    'plan_id': payload['plan_id'],
                    'status': 'activated',
                    'dispatch_material_fingerprint': payload[
                        'dispatch_material_fingerprint'
                    ],
                    'authority_generation_fingerprint': payload[
                        'authority_generation_fingerprint'
                    ],
                },
                'activated_item_count': len(payload['items']),
                'idempotent_replay': False,
                'item_acks': [
                    {
                        **item,
                        'execution_plan_id': payload['execution_plan_id'],
                        'status': 'activated',
                    }
                    for item in payload['items']
                ],
            }

        exec_client.post_execution_plan_activation.side_effect = (
            activate_dispatch
        )
        dispatch_result = await SignalDeciderExecIntegrationService(client=exec_client).dispatch_next_open_plan(
            target_trade_date=self.target_trade_date,
            account_reference='KIS:00000000-00',
            refresh_plan=False,
            dry_run=False,
            force=True,
            trigger='test',
        )

        self.assertTrue(
            dispatch_result['summary']['triggered'],
            dispatch_result,
        )
        self.assertEqual(len(dispatched_payloads), 1)
        self.assertEqual(dispatched_payloads[0]['metadata']['account_label'], 'UNSPECIFIED_ROUTE')
        entry = next(
            dispatched_item
            for dispatched_item in dispatched_payloads[0]['items']
            if dispatched_item['intent'] == EXEC_INTENT_INTRADAY_WATCH_BUY
        )
        self.assertEqual(entry['quantity_policy']['type'], 'exec_agent_sized')
        self.assertNotIn('max_quantity', entry['quantity_policy'])
        self.assertNotIn('enforcement_source', entry['quantity_policy'])
        self.assertNotIn('final_enforcement_decision', entry['quantity_policy'])
        self.assertNotIn('alignment_gate', entry['risk_context'])
        self.assertNotIn('signal_decider_alignment', entry['risk_context'])

    def test_refresh_plan_items_blocks_short_term_rows_with_invalid_account_targets(self) -> None:
        self._seed_short_term_snapshot(symbol='005930')
        settings.signal_decider_next_open_account_targets = 'Main=not-a-kis-account@1500000'
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        self.assertEqual(result['summary']['items_total'], 1)
        self.assertEqual(result['summary']['eligible_count'], 0)
        self.assertEqual(result['summary']['blocked_count'], 1)
        item = result['items'][0]
        self.assertEqual(item['decision_agent_name'], 'short-term-decider')
        self.assertEqual(item['account_reference'], 'KIS:00000000-00')
        self.assertEqual(item['account_label'], 'UNSPECIFIED_ROUTE')
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn(
            'account_targets_invalid',
            {reason['code'] for reason in item['validation']['blocking_reasons']},
        )

    def test_preopen_scheduler_does_not_reuse_unspecified_route_after_account_target_parse_error(
        self,
    ) -> None:
        self._seed_short_term_snapshot(symbol='005930')
        settings.signal_decider_next_open_account_targets = ''
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            initial = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )
            self.assertEqual(initial['summary']['blocked_count'], 0)

            settings.signal_decider_next_open_account_targets = (
                'Main=not-a-kis-account@1500000'
            )
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )

        self.assertNotEqual(
            refreshed['summary'].get('reason'),
            'existing_next_open_plan_reused',
        )
        self.assertEqual(refreshed['summary']['blocked_count'], 1)
        self.assertIn(
            'account_targets_invalid',
            {
                reason['code']
                for reason in refreshed['items'][0]['validation']['blocking_reasons']
            },
        )

    def test_nonbuy_short_term_decisions_do_not_change_signal_wait_plans(self) -> None:
        expected_snapshots = set()
        for symbol, action in (('035420', 'reject'), ('005930', 'avoid_chase')):
            self._seed_short_term_snapshot(symbol=symbol, tactical_action=action)
            expected_snapshots.add(self._seed_snapshot(
                symbol=symbol,
                next_day_open_action='wait',
                entry_price_basis='trigger_limit',
                trigger_price=50_500,
                chase_limit_price=51_500,
            ))
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        self.assertEqual({item['decision_snapshot_id'] for item in result['items']}, expected_snapshots)
        self.assertTrue(all(item['eligibility_status'] == ELIGIBILITY_MONITOR_CANDIDATE for item in result['items']))

    def test_latest_snapshot_selection_ranks_before_short_term_actionability_filter(self) -> None:
        actionable_id = self._seed_short_term_snapshot(
            symbol='035420',
            tactical_action='watch_for_trigger',
        )
        wait_id = self._seed_short_term_snapshot(
            symbol='035420',
            tactical_action='wait',
        )
        self.assertGreater(wait_id, actionable_id)

        snapshots = self._service()._load_latest_snapshots(
            source_market_date=self.market_date,
        )

        matching = [
            snapshot
            for snapshot in snapshots
            if snapshot.symbol == '035420'
            and snapshot.agent_name == 'short-term-decider'
        ]
        self.assertEqual([snapshot.id for snapshot in matching], [wait_id])
        self.assertEqual(matching[0].decision_action, 'wait')

    def test_latest_snapshot_selection_ignores_reuse_only_retry_parent_scope(self) -> None:
        child_run = f'child-success-{uuid4().hex[:10]}'
        parent_run = f'retry-parent-{uuid4().hex[:10]}'
        self._seed_feedback_run(
            run_id=child_run,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
        )
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            decision_run_id=child_run,
        )
        self._seed_feedback_run(
            run_id=parent_run,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 6, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
        )

        selected = self._service()._load_latest_snapshots(
            source_market_date=self.market_date,
        )

        self.assertEqual(
            [
                snapshot.id
                for snapshot in selected
                if snapshot.symbol == '005930'
                and snapshot.agent_name == 'signal-decider'
            ],
            [snapshot_id],
        )

    def test_latest_snapshot_selection_tombstones_forced_retry_parent_scope(self) -> None:
        child_run = f'child-success-{uuid4().hex[:10]}'
        parent_run = f'forced-retry-parent-{uuid4().hex[:10]}'
        self._seed_feedback_run(
            run_id=child_run,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
        )
        self._seed_snapshot(
            symbol='005930',
            decision_run_id=child_run,
        )
        self._seed_feedback_run(
            run_id=parent_run,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 6, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            force_recompute=True,
        )

        selected = self._service()._load_latest_snapshots(
            source_market_date=self.market_date,
        )

        self.assertFalse(
            any(
                snapshot.symbol == '005930'
                and snapshot.agent_name == 'signal-decider'
                for snapshot in selected
            )
        )

    def test_latest_snapshot_selection_uses_only_latest_parent_lineage(self) -> None:
        parent_a = f'parent-a-{uuid4().hex[:10]}'
        parent_b = f'parent-b-{uuid4().hex[:10]}'
        child_a = f'child-a-{uuid4().hex[:10]}'
        child_b = f'child-b-{uuid4().hex[:10]}'
        late_child_a = f'late-child-a-{uuid4().hex[:10]}'
        self._seed_feedback_run(
            run_id=parent_a,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=child_a,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
            parent_run_id=parent_a,
        )
        self._seed_snapshot(symbol='005930', decision_run_id=child_a)
        self._seed_feedback_run(
            run_id=parent_b,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=child_b,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=parent_b,
        )
        expected_snapshot_id = self._seed_snapshot(
            symbol='005930',
            decision_run_id=child_b,
        )
        self._seed_feedback_run(
            run_id=late_child_a,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 6, 0, tzinfo=timezone.utc),
            parent_run_id=parent_a,
        )
        self._seed_snapshot(symbol='005930', decision_run_id=late_child_a)

        selected = self._service()._load_latest_snapshots(
            source_market_date=self.market_date,
        )

        self.assertEqual(
            [
                snapshot.id
                for snapshot in selected
                if snapshot.symbol == '005930'
                and snapshot.agent_name == 'signal-decider'
            ],
            [expected_snapshot_id],
        )

    def test_latest_full_workflow_parent_supersedes_older_decider_only_parent(self) -> None:
        old_parent = f'old-decider-parent-{uuid4().hex[:8]}'
        old_child = f'old-decider-child-{uuid4().hex[:8]}'
        new_parent = f'new-full-parent-{uuid4().hex[:8]}'
        new_child = f'new-full-child-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=old_parent,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=old_child,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
            parent_run_id=old_parent,
        )
        self._seed_snapshot(symbol='005930', decision_run_id=old_child)
        full_roles = [
            'eod-summarizer',
            'technical-summarizer',
            'fundamental-summarizer',
            'short-term-decider',
            'signal-decider',
        ]
        self._seed_feedback_run(
            run_id=new_parent,
            symbols=['005930'],
            roles=full_roles,
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=new_child,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=new_parent,
        )
        expected_snapshot_id = self._seed_snapshot(
            symbol='005930',
            decision_run_id=new_child,
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        self.assertEqual(state['source_run']['run_id'], new_parent)
        self.assertEqual(
            state['selected_by_key'][('005930', 'signal-decider')].id,
            expected_snapshot_id,
        )

    def test_scope_state_projects_only_authority_run_metadata(self) -> None:
        parent_run_id = f'projected-parent-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=parent_run_id,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        with session_scope() as session:
            row = session.execute(
                select(AgentContextFeedbackRun).where(
                    AgentContextFeedbackRun.run_id == parent_run_id
                )
            ).scalar_one()
            row.request_payload = {
                **dict(row.request_payload or {}),
                'reuse_existing': None,
                'large_unrelated_request_context': 'x' * 100_000,
            }
            row.summary_payload = {
                **dict(row.summary_payload or {}),
                'failed_symbols_by_role': {},
                'progress_summary': {
                    'failed_symbols_by_role': {},
                    'reused_symbols_by_role': {},
                    'reused_feedback_evidence_by_role': {},
                    'large_unrelated_progress_context': 'y' * 100_000,
                },
                'request': {
                    'symbols': ['005930'],
                    'requested_symbols': ['005930'],
                    'large_unrelated_summary_request_context': 'z' * 100_000,
                },
                'large_unrelated_summary_context': 'w' * 100_000,
            }

        statements: list[str] = []

        def record_statement(
            _connection,
            _cursor,
            statement,
            _parameters,
            _context,
            _executemany,
        ) -> None:
            if 'FROM agent_context_feedback_runs' in statement:
                statements.append(statement)

        event.listen(engine, 'before_cursor_execute', record_statement)
        try:
            state = self._service()._load_latest_decider_scope_state(
                source_market_date=self.market_date,
            )
        finally:
            event.remove(engine, 'before_cursor_execute', record_statement)

        projected = next(
            run
            for run in state['run_snapshots']
            if run['run_id'] == parent_run_id
        )
        self.assertEqual(
            projected['request_payload']['child_run_lineage'][
                'parent_run_id'
            ],
            parent_run_id,
        )
        self.assertNotIn(
            'large_unrelated_request_context',
            projected['request_payload'],
        )
        self.assertIn('reuse_existing', projected['request_payload'])
        self.assertIsNone(projected['request_payload']['reuse_existing'])
        self.assertNotIn(
            'large_unrelated_summary_context',
            projected['summary_payload'],
        )
        self.assertNotIn(
            'large_unrelated_progress_context',
            projected['summary_payload']['progress_summary'],
        )
        self.assertNotIn(
            'large_unrelated_summary_request_context',
            projected['summary_payload']['request'],
        )
        self.assertEqual(len(statements), 1)
        run_query = statements[0]
        self.assertEqual(
            run_query.count('agent_context_feedback_runs.request_payload'),
            1,
        )
        self.assertEqual(
            run_query.count('agent_context_feedback_runs.summary_payload'),
            1,
        )
        self.assertNotIn('json_typeof', run_query.lower())
        self.assertNotIn('->', run_query)

    def test_scope_state_preserves_legacy_summary_request_scope_fallback(
        self,
    ) -> None:
        parent_run_id = f'legacy-summary-scope-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=parent_run_id,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
        )
        with session_scope() as session:
            row = session.execute(
                select(AgentContextFeedbackRun).where(
                    AgentContextFeedbackRun.run_id == parent_run_id
                )
            ).scalar_one()
            request_payload = dict(row.request_payload or {})
            request_payload.pop('role_symbol_scopes', None)
            request_payload.pop('symbols', None)
            request_payload.pop('requested_symbols', None)
            row.request_payload = request_payload
            row.summary_payload = {
                'request': {
                    'symbols': ['005930'],
                    'requested_symbols': ['005930'],
                }
            }

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        self.assertEqual(
            state['source_role_symbol_scopes'],
            {
                'short-term-decider': ['005930'],
                'signal-decider': ['005930'],
            },
        )

    def test_targeted_parent_overlays_only_its_symbols_on_latest_full_cohort(self) -> None:
        base_parent = f'base-parent-{uuid4().hex[:8]}'
        base_short = f'base-short-{uuid4().hex[:8]}'
        base_signal = f'base-signal-{uuid4().hex[:8]}'
        targeted_parent = f'targeted-parent-{uuid4().hex[:8]}'
        targeted_short = f'targeted-short-{uuid4().hex[:8]}'
        targeted_signal = f'targeted-signal-{uuid4().hex[:8]}'
        symbols = ['005930', '000660']
        self._seed_feedback_run(
            run_id=base_parent,
            symbols=symbols,
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='active_strategy_aware_prefilter_scoring',
        )
        self._seed_feedback_run(
            run_id=base_short,
            symbols=symbols,
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
            parent_run_id=base_parent,
        )
        self._seed_feedback_run(
            run_id=base_signal,
            symbols=symbols,
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 11, tzinfo=timezone.utc),
            parent_run_id=base_parent,
        )
        base_short_b = self._seed_short_term_snapshot(
            symbol='000660', decision_run_id=base_short
        )
        base_signal_b = self._seed_snapshot(
            symbol='000660', decision_run_id=base_signal
        )
        self._seed_short_term_snapshot(symbol='005930', decision_run_id=base_short)
        self._seed_snapshot(symbol='005930', decision_run_id=base_signal)
        self._seed_feedback_run(
            run_id=targeted_parent,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='requested_symbols_scored_by_strategy_aware_prefilter',
        )
        self._seed_feedback_run(
            run_id=targeted_short,
            symbols=['005930'],
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=targeted_parent,
        )
        self._seed_feedback_run(
            run_id=targeted_signal,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 11, tzinfo=timezone.utc),
            parent_run_id=targeted_parent,
        )
        targeted_short_a = self._seed_short_term_snapshot(
            symbol='005930', decision_run_id=targeted_short
        )
        targeted_signal_a = self._seed_snapshot(
            symbol='005930', decision_run_id=targeted_signal
        )

        service = self._service()
        scope_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        result = self.agent_context_from_state_patcher.temp_original(
            service,
            source_market_date=self.market_date,
            candidate_symbols=symbols,
            source_run=scope_state['source_run'],
            scope_state=scope_state,
        )

        self.assertEqual(scope_state['source_run']['run_id'], targeted_parent)
        self.assertEqual(
            scope_state['source_parent_run_id_by_key'][
                ('005930', 'signal-decider')
            ],
            targeted_parent,
        )
        self.assertEqual(
            scope_state['source_parent_run_id_by_key'][
                ('000660', 'signal-decider')
            ],
            base_parent,
        )
        self.assertEqual(
            scope_state['selected_by_key'][('005930', 'short-term-decider')].id,
            targeted_short_a,
        )
        self.assertEqual(
            scope_state['selected_by_key'][('005930', 'signal-decider')].id,
            targeted_signal_a,
        )
        self.assertEqual(
            scope_state['selected_by_key'][('000660', 'short-term-decider')].id,
            base_short_b,
        )
        self.assertEqual(
            scope_state['selected_by_key'][('000660', 'signal-decider')].id,
            base_signal_b,
        )
        self.assertEqual(
            result['_candidate_contexts_by_symbol']['005930']['status'],
            'complete',
        )
        self.assertEqual(
            result['_candidate_contexts_by_symbol']['000660']['status'],
            'complete',
        )

    def test_summary_intersection_authority_replaces_prior_broad_cohort(
        self,
    ) -> None:
        base_parent = f'base-parent-{uuid4().hex[:8]}'
        authoritative_parent = f'authoritative-parent-{uuid4().hex[:8]}'
        authoritative_short = f'authoritative-short-{uuid4().hex[:8]}'
        authoritative_signal = f'authoritative-signal-{uuid4().hex[:8]}'
        broad_symbols = ['005930', '000660']
        completed_symbols = ['005930']
        self._seed_feedback_run(
            run_id=base_parent,
            symbols=broad_symbols,
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='active_strategy_aware_prefilter_scoring',
        )
        self._seed_feedback_run(
            run_id=authoritative_parent,
            symbols=completed_symbols,
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='requested_symbols_scored_by_strategy_aware_prefilter',
            scope_authority={
                'schema_version': 'agent_feedback_scope_authority_v1',
                'kind': (
                    'completed_summary_intersection_authoritative_cohort'
                ),
                'source_summary_run_id': 'summary-source-run',
                'source_feedback_scope_mode': 'broad_feedback_universe',
                'decision_feedback_scope_mode': 'decider_scope_fast_path',
                'knowledge_cutoff_at': '2026-04-29T08:30:00+00:00',
                'fs_div': 'CFS',
                'completed_symbols': completed_symbols,
                'admitted_symbol_count': len(broad_symbols),
                'admitted_symbols_sha256': hashlib.sha256(
                    '\n'.join(sorted(broad_symbols)).encode('utf-8')
                ).hexdigest(),
            },
        )
        self._seed_feedback_run(
            run_id=authoritative_short,
            symbols=completed_symbols,
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=authoritative_parent,
        )
        self._seed_feedback_run(
            run_id=authoritative_signal,
            symbols=completed_symbols,
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 11, tzinfo=timezone.utc),
            parent_run_id=authoritative_parent,
        )
        self._seed_short_term_snapshot(
            symbol='005930',
            decision_run_id=authoritative_short,
        )
        self._seed_snapshot(
            symbol='005930',
            decision_run_id=authoritative_signal,
        )

        scope_state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        self.assertEqual(
            scope_state['source_role_symbol_scopes'],
            {
                'short-term-decider': completed_symbols,
                'signal-decider': completed_symbols,
            },
        )
        self.assertEqual(
            {
                parent['run_id']
                for parent in scope_state['source_parent_runs']
            },
            {authoritative_parent},
        )

    def test_malformed_summary_intersection_authority_blocks_prior_cohort(
        self,
    ) -> None:
        base_parent = f'base-parent-{uuid4().hex[:8]}'
        malformed_parent = f'malformed-parent-{uuid4().hex[:8]}'
        broad_symbols = ['005930', '000660']
        completed_symbols = ['005930']
        self._seed_feedback_run(
            run_id=base_parent,
            symbols=broad_symbols,
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='active_strategy_aware_prefilter_scoring',
        )
        self._seed_feedback_run(
            run_id=malformed_parent,
            symbols=completed_symbols,
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='requested_symbols_scored_by_strategy_aware_prefilter',
            scope_authority={
                'schema_version': 'agent_feedback_scope_authority_v1',
                'kind': (
                    'completed_summary_intersection_authoritative_cohort'
                ),
                'source_summary_run_id': 'summary-source-run',
                'source_feedback_scope_mode': 'broad_feedback_universe',
                'decision_feedback_scope_mode': 'decider_scope_fast_path',
                'knowledge_cutoff_at': '2026-04-29T08:30:00+00:00',
                'fs_div': 'CFS',
                'completed_symbols': completed_symbols,
                'admitted_symbol_count': len(broad_symbols),
                'admitted_symbols_sha256': 'not-a-valid-digest',
            },
        )

        scope_state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        self.assertEqual(scope_state['source_role_symbol_scopes'], {})
        self.assertEqual(scope_state['source_parent_runs'], [])

        malformed_broad_parent = f'malformed-broad-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=malformed_broad_parent,
            symbols=completed_symbols,
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 6, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='active_strategy_aware_prefilter_scoring',
            scope_authority={
                'schema_version': 'agent_feedback_scope_authority_v1',
                'kind': (
                    'completed_summary_intersection_authoritative_cohort'
                ),
                'source_summary_run_id': 'summary-source-run',
                'source_feedback_scope_mode': 'broad_feedback_universe',
                'decision_feedback_scope_mode': 'decider_scope_fast_path',
                'knowledge_cutoff_at': '2026-04-29T08:30:00+00:00',
                'fs_div': 'CFS',
                'completed_symbols': completed_symbols,
                'admitted_symbol_count': len(broad_symbols),
                'admitted_symbols_sha256': 'not-a-valid-digest',
            },
        )

        broad_scope_state = (
            self._service()._load_latest_decider_scope_state(
                source_market_date=self.market_date,
            )
        )

        self.assertEqual(
            broad_scope_state['source_role_symbol_scopes'],
            {},
        )
        self.assertEqual(broad_scope_state['source_parent_runs'], [])

    def test_partial_weekly_policy_rebind_blocks_its_entire_bound_cohort(
        self,
    ) -> None:
        symbol = '005930'
        parent_run = f'weekly-rebind-parent-{uuid4().hex[:8]}'
        short_child_run = f'weekly-rebind-short-{uuid4().hex[:8]}'
        roles = ['short-term-decider', 'signal-decider']
        role_symbol_scopes = {role: [symbol] for role in roles}
        scope_authority = {
            'schema_version': 'agent_feedback_scope_authority_v1',
            'kind': 'completed_summary_intersection_authoritative_cohort',
            'source_summary_run_id': 'summary-source-run',
            'source_feedback_scope_mode': 'broad_feedback_universe',
            'decision_feedback_scope_mode': 'decider_scope_fast_path',
            'knowledge_cutoff_at': '2026-04-29T08:30:00+00:00',
            'fs_div': 'CFS',
            'completed_symbols': [symbol],
            'admitted_symbol_count': 1,
            'admitted_symbols_sha256': hashlib.sha256(
                symbol.encode('utf-8')
            ).hexdigest(),
            'decider_role_symbol_scopes': role_symbol_scopes,
            'policy_binding': {
                'schema_version': 'weekly_policy_rebind_v1',
                'artifact_version': 'weekly-policy-test',
                'content_sha256': 'a' * 64,
                'source_market_date': self.market_date.isoformat(),
                'target_trade_date': self.target_trade_date.isoformat(),
                'policy_context_as_of_date': (
                    self.target_trade_date.isoformat()
                ),
                'idempotency_key': f'weekly-policy-rebind:{"b" * 64}',
            },
        }
        self._seed_feedback_run(
            run_id=parent_run,
            symbols=[symbol],
            roles=roles,
            role_symbol_scopes=role_symbol_scopes,
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            status='partial',
            symbols_total=2,
            completed_count=1,
            failed_count=1,
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='requested_symbols_scored_by_strategy_aware_prefilter',
            scope_authority=scope_authority,
            force_recompute=True,
        )
        self._seed_feedback_run(
            run_id=short_child_run,
            symbols=[symbol],
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=parent_run,
        )
        self._seed_short_term_snapshot(
            symbol=symbol,
            decision_run_id=short_child_run,
        )

        service = self._service()
        scope_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
        )
        expected_keys = {
            (symbol, 'short-term-decider'),
            (symbol, 'signal-decider'),
        }

        self.assertEqual(
            scope_state['weekly_policy_rebind_blocked_scope_keys'],
            expected_keys,
        )
        self.assertTrue(
            all(
                scope_state['selected_by_key'].get(key) is None
                for key in expected_keys
            )
        )
        result = self.agent_context_from_state_patcher.temp_original(
            service,
            source_market_date=self.market_date,
            candidate_symbols=[symbol],
            source_run=scope_state['source_run'],
            scope_state=scope_state,
        )
        self.assertEqual(result['status'], 'incomplete')
        self.assertEqual(
            result['reason'],
            'weekly_policy_rebind_cohort_incomplete',
        )
        self.assertEqual(result['completed_scope_count'], 0)

    def test_targeted_patch_cannot_escape_partial_weekly_bound_cohort(
        self,
    ) -> None:
        symbols = ['000660', '005930']
        roles = ['short-term-decider', 'signal-decider']
        role_symbol_scopes = {role: list(symbols) for role in roles}
        weekly_parent = f'weekly-rebind-parent-{uuid4().hex[:8]}'
        weekly_short_child = f'weekly-rebind-short-{uuid4().hex[:8]}'
        weekly_signal_child = f'weekly-rebind-signal-{uuid4().hex[:8]}'
        targeted_parent = f'targeted-signal-patch-{uuid4().hex[:8]}'
        scope_authority = {
            'schema_version': 'agent_feedback_scope_authority_v1',
            'kind': 'completed_summary_intersection_authoritative_cohort',
            'source_summary_run_id': 'summary-source-run',
            'source_feedback_scope_mode': 'broad_feedback_universe',
            'decision_feedback_scope_mode': 'decider_scope_fast_path',
            'knowledge_cutoff_at': '2026-04-29T08:30:00+00:00',
            'fs_div': 'CFS',
            'completed_symbols': list(symbols),
            'admitted_symbol_count': len(symbols),
            'admitted_symbols_sha256': hashlib.sha256(
                '\n'.join(sorted(symbols)).encode('utf-8')
            ).hexdigest(),
            'decider_role_symbol_scopes': role_symbol_scopes,
            'policy_binding': {
                'schema_version': 'weekly_policy_rebind_v1',
                'artifact_version': 'weekly-policy-test',
                'content_sha256': 'a' * 64,
                'source_market_date': self.market_date.isoformat(),
                'target_trade_date': self.target_trade_date.isoformat(),
                'policy_context_as_of_date': (
                    self.target_trade_date.isoformat()
                ),
                'idempotency_key': f'weekly-policy-rebind:{"b" * 64}',
            },
        }
        self._seed_feedback_run(
            run_id=weekly_parent,
            symbols=symbols,
            roles=roles,
            role_symbol_scopes=role_symbol_scopes,
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            status='partial',
            symbols_total=4,
            completed_count=3,
            failed_count=1,
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='requested_symbols_scored_by_strategy_aware_prefilter',
            scope_authority=scope_authority,
            force_recompute=True,
        )
        self._seed_feedback_run(
            run_id=weekly_short_child,
            symbols=symbols,
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=weekly_parent,
        )
        self._seed_feedback_run(
            run_id=weekly_signal_child,
            symbols=['000660'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 11, tzinfo=timezone.utc),
            parent_run_id=weekly_parent,
        )
        for symbol in symbols:
            self._seed_short_term_snapshot(
                symbol=symbol,
                decision_run_id=weekly_short_child,
            )
        self._seed_snapshot(
            symbol='000660',
            decision_run_id=weekly_signal_child,
        )

        # A newer ordinary targeted retry successfully fills the one failed
        # weekly key. It must not turn any part of the failed bound cohort into
        # actionable authority.
        self._seed_feedback_run(
            run_id=targeted_parent,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 30, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            scope='requested_symbols_scored_by_strategy_aware_prefilter',
            force_recompute=True,
        )
        self._seed_snapshot(
            symbol='005930',
            decision_run_id=targeted_parent,
        )

        scope_state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
        )
        expected_keys = {
            (symbol, role)
            for symbol in symbols
            for role in roles
        }

        self.assertEqual(
            scope_state['source_parent_run_id_by_key'][
                ('005930', 'signal-decider')
            ],
            targeted_parent,
        )
        self.assertEqual(
            scope_state['weekly_policy_rebind_blocked_scope_keys'],
            expected_keys,
        )
        self.assertTrue(
            all(
                scope_state['selected_by_key'].get(key) is None
                for key in expected_keys
            )
        )

    def test_later_child_failure_blocks_completed_weekly_bound_cohort(
        self,
    ) -> None:
        symbols = ['000660', '005930']
        _, _, signal_child = self._seed_completed_weekly_policy_cohort(
            symbols=symbols,
        )
        failed_key = ('005930', 'signal-decider')
        self.feedback_failure_symbols.append(failed_key[0])
        with session_scope() as session:
            session.add(
                AgentContextFeedbackFailure(
                    market_date=self.market_date,
                    symbol=failed_key[0],
                    agent_name=failed_key[1],
                    run_id=signal_child,
                    failure_kind='upstream_changed_during_dispatch',
                    retryable=True,
                    summary_payload={},
                    context_payload={},
                    received_at=datetime(
                        2026, 4, 29, 6, 1, tzinfo=timezone.utc
                    ),
                )
            )

        scope_state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
        )
        expected_keys = {
            (symbol, role)
            for symbol in symbols
            for role in ['short-term-decider', 'signal-decider']
        }

        self.assertIn(failed_key, scope_state['failures_by_key'])
        self.assertEqual(
            scope_state['weekly_policy_rebind_blocked_scope_keys'],
            expected_keys,
        )
        self.assertTrue(
            all(
                scope_state['selected_by_key'].get(key) is None
                for key in expected_keys
            )
        )

    def test_expired_snapshot_blocks_completed_weekly_bound_cohort(
        self,
    ) -> None:
        symbols = ['000660', '005930']
        expired_key = ('005930', 'signal-decider')
        self._seed_completed_weekly_policy_cohort(
            symbols=symbols,
            snapshot_received_at_by_key={
                expired_key: datetime(
                    2026, 4, 30, 0, 1, tzinfo=timezone.utc
                ),
            },
        )

        scope_state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
        )
        expected_keys = {
            (symbol, role)
            for symbol in symbols
            for role in ['short-term-decider', 'signal-decider']
        }

        self.assertIn(expired_key, scope_state['expired_snapshot_by_key'])
        self.assertEqual(
            scope_state['weekly_policy_rebind_blocked_scope_keys'],
            expected_keys,
        )
        self.assertTrue(
            all(
                scope_state['selected_by_key'].get(key) is None
                for key in expected_keys
            )
        )

    def test_abandoned_targeted_parent_blocks_only_its_overlay_symbols(self) -> None:
        base_parent = f'base-parent-{uuid4().hex[:8]}'
        base_short = f'base-short-{uuid4().hex[:8]}'
        base_signal = f'base-signal-{uuid4().hex[:8]}'
        targeted_parent = f'abandoned-targeted-{uuid4().hex[:8]}'
        symbols = ['005930', '000660']
        self._seed_feedback_run(
            run_id=base_parent,
            symbols=symbols,
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='active_strategy_aware_prefilter_scoring',
        )
        self._seed_feedback_run(
            run_id=base_short,
            symbols=symbols,
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
            parent_run_id=base_parent,
        )
        self._seed_feedback_run(
            run_id=base_signal,
            symbols=symbols,
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 11, tzinfo=timezone.utc),
            parent_run_id=base_parent,
        )
        for symbol in symbols:
            self._seed_short_term_snapshot(symbol=symbol, decision_run_id=base_short)
            self._seed_snapshot(symbol=symbol, decision_run_id=base_signal)
        self._seed_feedback_run(
            run_id=targeted_parent,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            status='abandoned',
            completed_count=0,
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='requested_symbols_scored_by_strategy_aware_prefilter',
        )

        service = self._service()
        scope_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        result = self.agent_context_from_state_patcher.temp_original(
            service,
            source_market_date=self.market_date,
            candidate_symbols=symbols,
            source_run=scope_state['source_run'],
            scope_state=scope_state,
        )

        self.assertIsNone(
            scope_state['selected_by_key'][('005930', 'signal-decider')]
        )
        self.assertIsNotNone(
            scope_state['selected_by_key'][('000660', 'signal-decider')]
        )
        self.assertEqual(
            result['_candidate_contexts_by_symbol']['005930']['status'],
            'incomplete',
        )
        self.assertEqual(
            result['_candidate_contexts_by_symbol']['000660']['status'],
            'complete',
        )

    def test_single_role_retry_parent_overlays_only_that_decider_role(self) -> None:
        base_parent = f'base-parent-{uuid4().hex[:8]}'
        base_short = f'base-short-{uuid4().hex[:8]}'
        base_signal = f'base-signal-{uuid4().hex[:8]}'
        signal_parent = f'signal-parent-{uuid4().hex[:8]}'
        signal_child = f'signal-child-{uuid4().hex[:8]}'
        symbol = '005930'
        base_symbols = [symbol, '000660']
        self._seed_feedback_run(
            run_id=base_parent,
            symbols=base_symbols,
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='active_strategy_aware_prefilter_scoring',
        )
        self._seed_feedback_run(
            run_id=base_short,
            symbols=base_symbols,
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
            parent_run_id=base_parent,
        )
        self._seed_feedback_run(
            run_id=base_signal,
            symbols=base_symbols,
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 11, tzinfo=timezone.utc),
            parent_run_id=base_parent,
        )
        base_short_snapshot = self._seed_short_term_snapshot(
            symbol=symbol,
            decision_run_id=base_short,
        )
        self._seed_snapshot(symbol=symbol, decision_run_id=base_signal)
        self._seed_short_term_snapshot(
            symbol='000660',
            decision_run_id=base_short,
        )
        self._seed_snapshot(symbol='000660', decision_run_id=base_signal)
        self._seed_feedback_run(
            run_id=signal_parent,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='requested_symbols_scored_by_strategy_aware_prefilter',
        )
        self._seed_feedback_run(
            run_id=signal_child,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=signal_parent,
        )
        new_signal_snapshot = self._seed_snapshot(
            symbol=symbol,
            decision_run_id=signal_child,
        )

        service = self._service()
        state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        result = self.agent_context_from_state_patcher.temp_original(
            service,
            source_market_date=self.market_date,
            candidate_symbols=[symbol],
            source_run=state['source_run'],
            scope_state=state,
        )

        self.assertEqual(
            state['source_parent_run_id_by_key'][
                (symbol, 'signal-decider')
            ],
            signal_parent,
        )
        self.assertEqual(
            state['source_parent_run_id_by_key'][
                (symbol, 'short-term-decider')
            ],
            base_parent,
        )
        self.assertEqual(
            state['selected_by_key'][(symbol, 'signal-decider')].id,
            new_signal_snapshot,
        )
        self.assertEqual(
            state['selected_by_key'][(symbol, 'short-term-decider')].id,
            base_short_snapshot,
        )
        self.assertEqual(result['status'], 'complete')
        mixed_parent_fingerprint = result['authority_fingerprint']

        unrelated_parent = f'unrelated-parent-{uuid4().hex[:8]}'
        unrelated_short = f'unrelated-short-{uuid4().hex[:8]}'
        unrelated_signal = f'unrelated-signal-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=unrelated_parent,
            symbols=['000660'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 6, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='requested_symbols_scored_by_strategy_aware_prefilter',
        )
        self._seed_feedback_run(
            run_id=unrelated_short,
            symbols=['000660'],
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 6, 10, tzinfo=timezone.utc),
            parent_run_id=unrelated_parent,
        )
        self._seed_feedback_run(
            run_id=unrelated_signal,
            symbols=['000660'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 6, 11, tzinfo=timezone.utc),
            parent_run_id=unrelated_parent,
        )
        self._seed_short_term_snapshot(
            symbol='000660',
            decision_run_id=unrelated_short,
        )
        self._seed_snapshot(
            symbol='000660',
            decision_run_id=unrelated_signal,
        )
        after_unrelated_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        after_unrelated = self.agent_context_from_state_patcher.temp_original(
            service,
            source_market_date=self.market_date,
            candidate_symbols=[symbol],
            source_run=after_unrelated_state['source_run'],
            scope_state=after_unrelated_state,
        )
        self.assertEqual(
            after_unrelated['authority_fingerprint'],
            mixed_parent_fingerprint,
        )

    def test_targeted_retry_preserves_unrelated_terminal_buy_authority(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        base_parent = f'base-parent-{uuid4().hex[:8]}'
        base_short = f'base-short-{uuid4().hex[:8]}'
        base_signal = f'base-signal-{uuid4().hex[:8]}'
        symbols = ['005930', '000660']
        self._seed_feedback_run(
            run_id=base_parent,
            symbols=symbols,
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='active_strategy_aware_prefilter_scoring',
        )
        self._seed_feedback_run(
            run_id=base_short,
            symbols=symbols,
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
            parent_run_id=base_parent,
        )
        self._seed_feedback_run(
            run_id=base_signal,
            symbols=symbols,
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 11, tzinfo=timezone.utc),
            parent_run_id=base_parent,
        )
        for symbol in symbols:
            self._seed_short_term_snapshot(
                symbol=symbol,
                tactical_action='wait',
                decision_run_id=base_short,
            )
            self._seed_snapshot(symbol=symbol, decision_run_id=base_signal)
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        before_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        before_context = self.agent_context_from_state_patcher.temp_original(
            service,
            source_market_date=self.market_date,
            candidate_symbols=['005930'],
            source_run=before_state['source_run'],
            scope_state=before_state,
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='base_cohort',
            )
        self._mark_row_as_handed_off(
            symbol='005930',
            decision_agent_name='signal-decider',
        )

        targeted_parent = f'targeted-parent-{uuid4().hex[:8]}'
        targeted_short = f'targeted-short-{uuid4().hex[:8]}'
        targeted_signal = f'targeted-signal-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=targeted_parent,
            symbols=['000660'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            scope='requested_symbols_scored_by_strategy_aware_prefilter',
        )
        self._seed_feedback_run(
            run_id=targeted_short,
            symbols=['000660'],
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=targeted_parent,
        )
        self._seed_feedback_run(
            run_id=targeted_signal,
            symbols=['000660'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 11, tzinfo=timezone.utc),
            parent_run_id=targeted_parent,
        )
        self._seed_short_term_snapshot(
            symbol='000660',
            tactical_action='wait',
            decision_run_id=targeted_short,
        )
        self._seed_snapshot(symbol='000660', decision_run_id=targeted_signal)
        after_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        after_context = self.agent_context_from_state_patcher.temp_original(
            service,
            source_market_date=self.market_date,
            candidate_symbols=['005930'],
            source_run=after_state['source_run'],
            scope_state=after_state,
        )

        self.assertEqual(
            after_context['authority_fingerprint'],
            before_context['authority_fingerprint'],
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='targeted_other_symbol',
            )
        unrelated = next(
            item
            for item in refreshed['items']
            if item['symbol'] == '005930'
            and item['decision_agent_name'] == 'signal-decider'
        )
        self.assertEqual(unrelated['execution_status'], EXECUTION_STATUS_SUBMITTED)
        self.assertNotIn('revocation', unrelated['submission'])

    def test_abandoned_newer_parent_blocks_older_buy_authority(self) -> None:
        old_parent = f'old-buy-parent-{uuid4().hex[:8]}'
        old_child = f'old-buy-child-{uuid4().hex[:8]}'
        abandoned_parent = f'abandoned-parent-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=old_parent,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=old_child,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
            parent_run_id=old_parent,
        )
        self._seed_snapshot(symbol='005930', decision_run_id=old_child)
        self._seed_feedback_run(
            run_id=abandoned_parent,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            status='abandoned',
            completed_count=0,
            failed_count=0,
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        self.assertEqual(state['source_run']['run_id'], abandoned_parent)
        self.assertIsNone(
            state['selected_by_key'][('005930', 'signal-decider')],
        )
        self.assertNotIn(
            ('005930', 'signal-decider'),
            state['evidenced_scope_keys'],
        )

    def test_latest_snapshot_selection_preserves_explicit_child_reuse(self) -> None:
        old_run = f'old-child-{uuid4().hex[:10]}'
        parent_run = f'parent-{uuid4().hex[:10]}'
        reuse_child = f'reuse-child-{uuid4().hex[:10]}'
        self._seed_feedback_run(
            run_id=old_run,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
        )
        expected_snapshot_id = self._seed_snapshot(
            symbol='005930',
            decision_run_id=old_run,
            feedback_received_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
        )
        self._seed_feedback_run(
            run_id=parent_run,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=reuse_child,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=parent_run,
            reused_symbols_by_role={'signal-decider': ['005930']},
            reused_feedback_evidence_by_role=self._reuse_evidence(
                symbol='005930',
                feedback_run_id=old_run,
                feedback_received_at=datetime(
                    2026, 4, 29, 4, 10, tzinfo=timezone.utc
                ),
                decision_snapshot_id=expected_snapshot_id,
            ),
        )
        with session_scope() as session:
            row = session.execute(
                select(AgentContextFeedbackRun).where(
                    AgentContextFeedbackRun.run_id == reuse_child
                )
            ).scalar_one()
            request_payload = dict(row.request_payload or {})
            request_payload.pop('reuse_existing', None)
            row.request_payload = request_payload

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        self.assertEqual(
            state['selected_by_key'][('005930', 'signal-decider')].id,
            expected_snapshot_id,
        )
        self.assertEqual(
            state['authoritative_run_id_by_key'][('005930', 'signal-decider')],
            reuse_child,
        )
        self.assertIn(
            ('005930', 'signal-decider'),
            state['evidenced_scope_keys'],
        )

    def test_next_open_reuses_only_verified_child_of_lease_lost_parent(self) -> None:
        symbol = '005930'
        role = 'signal-decider'
        key = (symbol, role)
        roles = list(DECISION_SUPPORT_AGENT_NAMES)
        summary_id, prior_id, child_id, current_id = [uuid4().hex for _ in range(4)]
        started = datetime(2026, 4, 29, 4, tzinfo=UTC)
        cutoff = (started - timedelta(hours=1)).isoformat()
        observed = started + timedelta(minutes=15)
        ended = started + timedelta(minutes=20)
        admitted = ['000660', symbol]
        scopes = {name: [symbol] for name in roles}
        authority = {
            'schema_version': 'agent_feedback_scope_authority_v1',
            'kind': 'completed_summary_intersection_authoritative_cohort',
            'source_summary_run_id': summary_id,
            'source_feedback_scope_mode': 'broad_feedback_universe',
            'decision_feedback_scope_mode': 'decider_scope_fast_path',
            'knowledge_cutoff_at': cutoff, 'fs_div': 'CFS',
            'completed_symbols': [symbol],
            'completed_scope_proof': {
                'schema_version': 'completed_summarizer_intersection_v1',
                'completed_symbols': [symbol], 'admitted_symbols': admitted,
            },
            'admitted_symbol_count': len(admitted),
            'admitted_symbols_sha256': hashlib.sha256('\n'.join(admitted).encode()).hexdigest(),
        }
        mode = 'daily_retry_cycle_role_sequenced'
        self._seed_feedback_run(
            run_id=summary_id, symbols=admitted, roles=list(SUMMARIZER_AGENT_NAMES),
            role_symbol_scopes={name: admitted if name == 'eod-summarizer' else [symbol]
                                for name in SUMMARIZER_AGENT_NAMES},
            mode=mode, symbols_total=4, completed_count=4,
            started_at=started - timedelta(minutes=10),
        )
        self._seed_feedback_run(
            run_id=prior_id, symbols=[symbol], roles=roles, started_at=started,
            mode=mode, child_run_lineage=True, scope_authority=authority,
            status='abandoned', symbols_total=2, completed_count=0, failed_count=2,
        )
        self._seed_feedback_run(
            run_id=child_id, symbols=[symbol], roles=[role], parent_run_id=prior_id,
            started_at=started + timedelta(minutes=5),
        )
        snapshot_id = self._seed_snapshot(
            symbol=symbol, decision_run_id=child_id, feedback_received_at=observed,
        )
        self._seed_feedback_run(
            run_id=current_id, symbols=[symbol], roles=roles, started_at=started + timedelta(hours=1),
            mode=mode, child_run_lineage=True, scope_authority=authority,
            symbols_total=2, completed_count=2, reused_symbols_by_role={role: [symbol]},
            reused_feedback_evidence_by_role=self._reuse_evidence(
                symbol=symbol, feedback_run_id=child_id,
                feedback_received_at=observed, decision_snapshot_id=snapshot_id,
            ),
        )
        with session_scope() as session:
            rows = {row.run_id: row for row in session.query(AgentContextFeedbackRun).filter(
                AgentContextFeedbackRun.run_id.in_(self.feedback_run_ids)
            )}
            summary = rows[summary_id]
            summary.request_payload = {
                **summary.request_payload, 'request_run_id': summary_id,
                'feedback_scope_mode': 'broad_feedback_universe', 'fs_div': 'CFS',
                'knowledge_cutoff_at': cutoff, 'admission_knowledge_cutoff_at': cutoff,
                'prepared_decider_role_symbol_scopes': scopes,
            }
            prior = rows[prior_id]
            prior.completed_at = ended
            prior.request_payload = {
                **prior.request_payload, 'market_date': self.market_date.isoformat(),
                'request_run_id': prior_id, 'source_summary_run_id': summary_id,
                'requested_knowledge_cutoff_at': cutoff, 'admission_scope_by_role': scopes,
                'role_symbol_counts': {name: 1 for name in roles},
                'retry_admission': {
                    'schema_version': 'agent_feedback_retry_admission_v1',
                    'claimed_at': started.isoformat(), 'owner_token_hash': 'a' * 64,
                },
            }
            prior.summary_payload = {'admission_lease_loss': {
                'schema_version': 'agent_feedback_retry_admission_lease_loss_v1',
                'reason': 'heartbeat_refresh_grace_exceeded',
                'stage': 'before_checkpoint:role_batch_completed',
                'detected_at': ended.isoformat(), 'owner_token_fingerprint': 'a' * 16,
            }}
            rows[child_id].completed_at = observed + timedelta(seconds=1)
            current = rows[current_id]
            current.request_payload = {**current.request_payload, 'source_summary_run_id': summary_id}

        def selection():
            return self._service()._load_latest_decider_scope_state(source_market_date=self.market_date)

        state = selection()
        self.assertIn(key, state['evidenced_scope_keys'])
        self.assertEqual(state['selected_by_key'][key].id, snapshot_id)
        self.assertEqual(state['authoritative_run_id_by_key'][key], current_id)
        for case in (
            'missing_receipt', 'conflicting_receipt', 'before_child_start',
            'child_mode_changed', 'retry_mode_changed', 'null_mode',
        ):
            with self.subTest(case=case), session_scope() as session:
                child = session.query(AgentContextFeedbackRun).filter_by(run_id=child_id).one()
                current = session.query(AgentContextFeedbackRun).filter_by(run_id=current_id).one()
                if case == 'missing_receipt':
                    snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
                    snapshot.created_at = observed
                    snapshot.feedback_received_at = None
                elif case == 'conflicting_receipt':
                    summary = copy.deepcopy(current.summary_payload)
                    receipt = summary['reused_feedback_evidence_by_role'][role][symbol]
                    receipt['feedback_received_at'] = (observed - timedelta(seconds=1)).isoformat()
                    current.summary_payload = summary
                elif case == 'before_child_start':
                    child.started_at = observed + timedelta(seconds=1)
                else:
                    changed = current if case == 'retry_mode_changed' else child
                    changed.request_payload = {
                        **changed.request_payload,
                        'point_in_time_recovery': None if case == 'null_mode' else True,
                    }
                session.flush()
                altered = self._service()._load_latest_decider_scope_state(
                    source_market_date=self.market_date, _session=session,
                )
                session.rollback()
                self.assertIsNone(altered['selected_by_key'][key])
        with session_scope() as session:
            child = session.query(AgentContextFeedbackRun).filter_by(run_id=child_id).one()
            child.completed_at = ended + timedelta(seconds=1)
        self.assertIsNone(selection()['selected_by_key'][key])
        with session_scope() as session:
            child = session.query(AgentContextFeedbackRun).filter_by(run_id=child_id).one()
            child.completed_at = observed + timedelta(seconds=1)
            current = session.query(AgentContextFeedbackRun).filter_by(run_id=current_id).one()
            current.request_payload = {**current.request_payload, 'source_summary_run_id': 'other-summary'}
        self.assertIsNone(selection()['selected_by_key'][key])
        with session_scope() as session:
            current = session.query(AgentContextFeedbackRun).filter_by(run_id=current_id).one()
            current.request_payload = {**current.request_payload, 'source_summary_run_id': summary_id}
            prior = session.query(AgentContextFeedbackRun).filter_by(run_id=prior_id).one()
            prior.summary_payload = {'admission_lease_loss': {
                **prior.summary_payload['admission_lease_loss'], 'owner_token_fingerprint': 'b' * 16,
            }}
        self.assertIsNone(selection()['selected_by_key'][key])

    def test_latest_snapshot_selection_reuses_prior_parent_child_snapshot(self) -> None:
        parent_a = f'parent-a-{uuid4().hex[:10]}'
        child_a = f'child-a-{uuid4().hex[:10]}'
        parent_b = f'parent-b-{uuid4().hex[:10]}'
        child_b = f'child-b-{uuid4().hex[:10]}'
        self._seed_feedback_run(
            run_id=parent_a,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=child_a,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
            parent_run_id=parent_a,
        )
        expected_snapshot_id = self._seed_snapshot(
            symbol='005930',
            decision_run_id=child_a,
            feedback_received_at=datetime(2026, 4, 29, 4, 20, tzinfo=timezone.utc),
        )
        self._seed_feedback_run(
            run_id=parent_b,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=child_b,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=parent_b,
            reused_symbols_by_role={'signal-decider': ['005930']},
            reused_feedback_evidence_by_role=self._reuse_evidence(
                symbol='005930',
                feedback_run_id=child_a,
                feedback_received_at=datetime(
                    2026, 4, 29, 4, 20, tzinfo=timezone.utc
                ),
                decision_snapshot_id=expected_snapshot_id,
            ),
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        self.assertEqual(
            state['selected_by_key'][('005930', 'signal-decider')].id,
            expected_snapshot_id,
        )
        self.assertEqual(
            state['authoritative_run_id_by_key'][('005930', 'signal-decider')],
            child_b,
        )
        self.assertIn(
            ('005930', 'signal-decider'),
            state['evidenced_scope_keys'],
        )

    def test_exact_reuse_survives_identical_duplicate_feedback_receipt_update(self) -> None:
        symbol = f'D{uuid4().hex[:10].upper()}'
        source_run = f'duplicate-source-{uuid4().hex[:8]}'
        parent_run = f'duplicate-parent-{uuid4().hex[:8]}'
        snapshot_observed_at = datetime(
            2026, 4, 29, 4, 10, tzinfo=timezone.utc
        )
        self._seed_feedback_run(
            run_id=source_run,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
        )
        expected_snapshot_id = self._seed_snapshot(
            symbol=symbol,
            decision_run_id=source_run,
            feedback_received_at=snapshot_observed_at,
        )
        self._seed_feedback_run(
            run_id=parent_run,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            reused_symbols_by_role={'signal-decider': [symbol]},
            reused_feedback_evidence_by_role=self._reuse_evidence(
                symbol=symbol,
                feedback_run_id=source_run,
                feedback_received_at=datetime(
                    2026, 4, 29, 4, 30, tzinfo=timezone.utc
                ),
                decision_snapshot_id=expected_snapshot_id,
                decision_snapshot_observed_at=snapshot_observed_at,
            ),
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        self.assertEqual(
            state['selected_by_key'][(symbol, 'signal-decider')].id,
            expected_snapshot_id,
        )
        self.assertIn(
            (symbol, 'signal-decider'),
            state['evidenced_scope_keys'],
        )

    def test_reuse_does_not_admit_slow_old_lineage_result_received_after_parent(self) -> None:
        parent_a = f'slow-parent-a-{uuid4().hex[:8]}'
        slow_child_a = f'slow-child-a-{uuid4().hex[:8]}'
        parent_b = f'slow-parent-b-{uuid4().hex[:8]}'
        reuse_child_b = f'reuse-child-b-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=parent_a,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=slow_child_a,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 50, tzinfo=timezone.utc),
            parent_run_id=parent_a,
        )
        slow_snapshot_id = self._seed_snapshot(
            symbol='005930',
            decision_run_id=slow_child_a,
            feedback_received_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
        )
        self._seed_feedback_run(
            run_id=parent_b,
            symbols=['005930'],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=reuse_child_b,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 20, tzinfo=timezone.utc),
            parent_run_id=parent_b,
            reused_symbols_by_role={'signal-decider': ['005930']},
            reused_feedback_evidence_by_role=self._reuse_evidence(
                symbol='005930',
                feedback_run_id=slow_child_a,
                feedback_received_at=datetime(
                    2026, 4, 29, 5, 10, tzinfo=timezone.utc
                ),
                decision_snapshot_id=slow_snapshot_id,
            ),
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        self.assertIsNone(
            state['selected_by_key'][('005930', 'signal-decider')],
        )
        self.assertNotIn(
            ('005930', 'signal-decider'),
            state['evidenced_scope_keys'],
        )

    def test_third_parent_reuse_keeps_exact_second_parent_authority_after_late_first_child(
        self,
    ) -> None:
        symbol = f'P{uuid4().hex[:10].upper()}'
        parent_one = f'parent-one-{uuid4().hex[:8]}'
        child_one = f'child-one-{uuid4().hex[:8]}'
        parent_two = f'parent-two-{uuid4().hex[:8]}'
        child_two = f'child-two-{uuid4().hex[:8]}'
        late_child_one = f'late-child-one-{uuid4().hex[:8]}'
        parent_three = f'parent-three-{uuid4().hex[:8]}'

        for run_id, started_at in (
            (parent_one, datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc)),
            (parent_two, datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc)),
        ):
            self._seed_feedback_run(
                run_id=run_id,
                symbols=[symbol],
                roles=['short-term-decider', 'signal-decider'],
                started_at=started_at,
                mode='daily_retry_cycle_role_sequenced',
                child_run_lineage=True,
            )
        self._seed_feedback_run(
            run_id=child_one,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
            parent_run_id=parent_one,
        )
        child_one_snapshot_id = self._seed_snapshot(
            symbol=symbol,
            decision_run_id=child_one,
            feedback_received_at=datetime(2026, 4, 29, 4, 20, tzinfo=timezone.utc),
        )
        self._seed_feedback_run(
            run_id=child_two,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=parent_two,
        )
        expected_snapshot_id = self._seed_snapshot(
            symbol=symbol,
            decision_run_id=child_two,
            feedback_received_at=datetime(2026, 4, 29, 5, 20, tzinfo=timezone.utc),
        )
        self._seed_feedback_run(
            run_id=late_child_one,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 6, 0, tzinfo=timezone.utc),
            parent_run_id=parent_one,
        )
        late_snapshot_id = self._seed_snapshot(
            symbol=symbol,
            decision_run_id=late_child_one,
            feedback_received_at=datetime(2026, 4, 29, 6, 10, tzinfo=timezone.utc),
        )
        self._seed_feedback_run(
            run_id=parent_three,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 7, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            reused_symbols_by_role={'signal-decider': [symbol]},
            reused_feedback_evidence_by_role=self._reuse_evidence(
                symbol=symbol,
                feedback_run_id=child_two,
                feedback_received_at=datetime(
                    2026, 4, 29, 5, 20, tzinfo=timezone.utc
                ),
                decision_snapshot_id=expected_snapshot_id,
            ),
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        selected = state['selected_by_key'][(symbol, 'signal-decider')]

        self.assertEqual(selected.id, expected_snapshot_id)
        self.assertNotEqual(selected.id, late_snapshot_id)
        self.assertEqual(
            state['authoritative_run_id_by_key'][(symbol, 'signal-decider')],
            parent_three,
        )

    def test_third_parent_reuse_rejects_evidence_from_older_parent_lineage(
        self,
    ) -> None:
        symbol = f'Q{uuid4().hex[:10].upper()}'
        parent_one = f'parent-one-{uuid4().hex[:8]}'
        child_one = f'child-one-{uuid4().hex[:8]}'
        parent_two = f'parent-two-{uuid4().hex[:8]}'
        parent_three = f'parent-three-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=parent_one,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=child_one,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
            parent_run_id=parent_one,
        )
        child_one_snapshot_id = self._seed_snapshot(
            symbol=symbol,
            decision_run_id=child_one,
            feedback_received_at=datetime(2026, 4, 29, 4, 20, tzinfo=timezone.utc),
        )
        self._seed_feedback_run(
            run_id=parent_two,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=parent_three,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 7, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            reused_symbols_by_role={'signal-decider': [symbol]},
            reused_feedback_evidence_by_role=self._reuse_evidence(
                symbol=symbol,
                feedback_run_id=child_one,
                feedback_received_at=datetime(
                    2026, 4, 29, 4, 20, tzinfo=timezone.utc
                ),
                decision_snapshot_id=child_one_snapshot_id,
            ),
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        self.assertIsNone(
            state['selected_by_key'][(symbol, 'signal-decider')]
        )
        self.assertNotIn(
            (symbol, 'signal-decider'),
            state['evidenced_scope_keys'],
        )

    def test_reuse_rejects_late_older_sibling_from_immediate_parent(self) -> None:
        symbol = f'S{uuid4().hex[:10].upper()}'
        parent_two = f'parent-two-{uuid4().hex[:8]}'
        child_a = f'child-a-{uuid4().hex[:8]}'
        child_b = f'child-b-{uuid4().hex[:8]}'
        parent_three = f'parent-three-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=parent_two,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=child_a,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=parent_two,
        )
        self._seed_feedback_run(
            run_id=child_b,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 20, tzinfo=timezone.utc),
            parent_run_id=parent_two,
        )
        self._seed_snapshot(
            symbol=symbol,
            decision_run_id=child_b,
            feedback_received_at=datetime(2026, 4, 29, 5, 25, tzinfo=timezone.utc),
        )
        child_a_snapshot_id = self._seed_snapshot(
            symbol=symbol,
            decision_run_id=child_a,
            feedback_received_at=datetime(2026, 4, 29, 5, 30, tzinfo=timezone.utc),
        )
        self._seed_feedback_run(
            run_id=parent_three,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 7, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            reused_symbols_by_role={'signal-decider': [symbol]},
            reused_feedback_evidence_by_role=self._reuse_evidence(
                symbol=symbol,
                feedback_run_id=child_a,
                feedback_received_at=datetime(
                    2026, 4, 29, 5, 30, tzinfo=timezone.utc
                ),
                decision_snapshot_id=child_a_snapshot_id,
            ),
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        self.assertIsNone(
            state['selected_by_key'][(symbol, 'signal-decider')]
        )
        self.assertNotIn(
            (symbol, 'signal-decider'),
            state['evidenced_scope_keys'],
        )

    def test_newer_abandoned_sibling_blocks_older_success_from_same_parent(
        self,
    ) -> None:
        symbol = f'A{uuid4().hex[:10].upper()}'
        parent_run = f'parent-{uuid4().hex[:8]}'
        older_child = f'older-child-{uuid4().hex[:8]}'
        abandoned_child = f'abandoned-child-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=parent_run,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=older_child,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=parent_run,
        )
        self._seed_snapshot(
            symbol=symbol,
            decision_run_id=older_child,
            feedback_received_at=datetime(
                2026, 4, 29, 5, 11, tzinfo=timezone.utc
            ),
        )
        self._seed_feedback_run(
            run_id=abandoned_child,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 20, tzinfo=timezone.utc),
            status='abandoned',
            completed_count=0,
            parent_run_id=parent_run,
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        key = (symbol, 'signal-decider')
        self.assertIsNone(state['selected_by_key'][key])
        self.assertEqual(
            state['authoritative_run_id_by_key'][key],
            abandoned_child,
        )
        self.assertNotIn(key, state['evidenced_scope_keys'])

    def test_newer_running_child_with_snapshot_blocks_older_terminal_authority(
        self,
    ) -> None:
        symbol = f'R{uuid4().hex[:10].upper()}'
        parent_run = f'parent-{uuid4().hex[:8]}'
        older_child = f'older-child-{uuid4().hex[:8]}'
        running_child = f'running-child-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=parent_run,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=older_child,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=parent_run,
        )
        self._seed_snapshot(
            symbol=symbol,
            decision_run_id=older_child,
            feedback_received_at=datetime(
                2026, 4, 29, 5, 11, tzinfo=timezone.utc
            ),
        )
        self._seed_feedback_run(
            run_id=running_child,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 20, tzinfo=timezone.utc),
            status='running',
            completed_count=0,
            parent_run_id=parent_run,
        )
        self._seed_snapshot(
            symbol=symbol,
            decision_run_id=running_child,
            feedback_received_at=datetime(
                2026, 4, 29, 5, 21, tzinfo=timezone.utc
            ),
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        key = (symbol, 'signal-decider')
        self.assertIsNone(state['selected_by_key'][key])
        self.assertEqual(
            state['authoritative_run_id_by_key'][key],
            running_child,
        )
        self.assertNotIn(key, state['evidenced_scope_keys'])

    def test_equal_parent_start_time_uses_row_id_to_find_running_barrier(
        self,
    ) -> None:
        symbol = f'T{uuid4().hex[:10].upper()}'
        older_parent = f'equal-parent-a-{uuid4().hex[:8]}'
        newer_parent = f'equal-parent-b-{uuid4().hex[:8]}'
        shared_started_at = datetime(
            2026, 4, 29, 5, 0, tzinfo=timezone.utc
        )
        self._seed_feedback_run(
            run_id=older_parent,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=shared_started_at,
            status='running',
            completed_count=0,
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        snapshot_observed_at = datetime(
            2026, 4, 29, 4, 59, tzinfo=timezone.utc
        )
        older_snapshot_id = self._seed_snapshot(
            symbol=symbol,
            decision_run_id=older_parent,
            feedback_received_at=snapshot_observed_at,
        )
        self._seed_feedback_run(
            run_id=newer_parent,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=shared_started_at,
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            reused_symbols_by_role={'signal-decider': [symbol]},
            reused_feedback_evidence_by_role=self._reuse_evidence(
                symbol=symbol,
                feedback_run_id=older_parent,
                feedback_received_at=snapshot_observed_at,
                decision_snapshot_id=older_snapshot_id,
            ),
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        key = (symbol, 'signal-decider')
        self.assertEqual(state['source_run']['run_id'], newer_parent)
        self.assertIsNone(state['selected_by_key'][key])
        self.assertNotIn(key, state['evidenced_scope_keys'])

    def test_reuse_uses_snapshot_created_at_when_feedback_receipt_is_missing(self) -> None:
        symbol = f'N{uuid4().hex[:10].upper()}'
        old_parent = f'null-receipt-parent-a-{uuid4().hex[:8]}'
        slow_child = f'null-receipt-child-a-{uuid4().hex[:8]}'
        new_parent = f'null-receipt-parent-b-{uuid4().hex[:8]}'
        reuse_child = f'null-receipt-child-b-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=old_parent,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=slow_child,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 50, tzinfo=timezone.utc),
            parent_run_id=old_parent,
        )
        snapshot_id = self._seed_snapshot(
            symbol=symbol,
            decision_run_id=slow_child,
        )
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            snapshot.feedback_received_at = None
            snapshot.created_at = datetime(
                2026, 4, 29, 5, 10, tzinfo=timezone.utc
            )
        self._seed_feedback_run(
            run_id=new_parent,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=reuse_child,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 20, tzinfo=timezone.utc),
            parent_run_id=new_parent,
            reused_symbols_by_role={'signal-decider': [symbol]},
        )

        state = self._service()._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        self.assertIsNone(
            state['selected_by_key'][(symbol, 'signal-decider')]
        )
        self.assertNotIn(
            (symbol, 'signal-decider'),
            state['evidenced_scope_keys'],
        )

    def test_late_old_failure_does_not_change_current_parent_authority(self) -> None:
        symbol = f'F{uuid4().hex[:10].upper()}'
        parent_run = f'current-parent-{uuid4().hex[:8]}'
        short_child = f'current-short-{uuid4().hex[:8]}'
        signal_child = f'current-signal-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=parent_run,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=short_child,
            symbols=[symbol],
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=parent_run,
        )
        self._seed_feedback_run(
            run_id=signal_child,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 11, tzinfo=timezone.utc),
            parent_run_id=parent_run,
        )
        self._seed_short_term_snapshot(symbol=symbol, decision_run_id=short_child)
        self._seed_snapshot(symbol=symbol, decision_run_id=signal_child)
        service = self._service()
        before_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        before = self.agent_context_from_state_patcher.temp_original(
            service,
            source_market_date=self.market_date,
            candidate_symbols=[symbol],
            source_run=before_state['source_run'],
            scope_state=before_state,
        )
        self.feedback_failure_symbols.append(symbol)
        with session_scope() as session:
            session.add(
                AgentContextFeedbackFailure(
                    market_date=self.market_date,
                    symbol=symbol,
                    agent_name='signal-decider',
                    run_id=f'older-lineage-{uuid4().hex[:8]}',
                    failure_kind='dispatch_failed',
                    retryable=True,
                    summary_payload={},
                    context_payload={},
                    received_at=datetime(
                        2026, 4, 29, 7, 0, tzinfo=timezone.utc
                    ),
                )
            )
        after_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        after = self.agent_context_from_state_patcher.temp_original(
            service,
            source_market_date=self.market_date,
            candidate_symbols=[symbol],
            source_run=after_state['source_run'],
            scope_state=after_state,
        )

        self.assertEqual(after['status'], 'complete')
        self.assertEqual(after['failure_count'], 0)
        self.assertEqual(
            after['authority_fingerprint'],
            before['authority_fingerprint'],
        )

    def test_later_failure_in_same_child_run_invalidates_snapshot(self) -> None:
        symbol = f'F{uuid4().hex[:10].upper()}'
        parent_run = f'failure-parent-{uuid4().hex[:8]}'
        short_child = f'failure-short-{uuid4().hex[:8]}'
        signal_child = f'failure-signal-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=parent_run,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=short_child,
            symbols=[symbol],
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            parent_run_id=parent_run,
        )
        self._seed_feedback_run(
            run_id=signal_child,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 11, tzinfo=timezone.utc),
            parent_run_id=parent_run,
        )
        self._seed_short_term_snapshot(
            symbol=symbol,
            decision_run_id=short_child,
            feedback_received_at=datetime(
                2026, 4, 29, 6, 0, tzinfo=timezone.utc
            ),
        )
        self._seed_snapshot(
            symbol=symbol,
            decision_run_id=signal_child,
            feedback_received_at=datetime(
                2026, 4, 29, 6, 0, tzinfo=timezone.utc
            ),
        )
        self.feedback_failure_symbols.append(symbol)
        with session_scope() as session:
            session.add(
                AgentContextFeedbackFailure(
                    market_date=self.market_date,
                    symbol=symbol,
                    agent_name='signal-decider',
                    run_id=signal_child,
                    failure_kind='upstream_changed_during_dispatch',
                    retryable=True,
                    summary_payload={},
                    context_payload={},
                    received_at=datetime(
                        2026, 4, 29, 6, 1, tzinfo=timezone.utc
                    ),
                )
            )

        service = self._service()
        scope_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        completeness = self.agent_context_from_state_patcher.temp_original(
            service,
            source_market_date=self.market_date,
            candidate_symbols=[symbol],
            source_run=scope_state['source_run'],
            scope_state=scope_state,
        )

        key = (symbol, 'signal-decider')
        self.assertIsNone(scope_state['selected_by_key'][key])
        self.assertNotIn(key, scope_state['evidenced_scope_keys'])
        self.assertEqual(completeness['status'], 'incomplete')
        self.assertEqual(completeness['failure_count'], 1)

    def test_failed_child_run_prevents_snapshot_resurrection_after_late_old_failure(
        self,
    ) -> None:
        symbol = f'F{uuid4().hex[:10].upper()}'
        old_parent = f'old-parent-{uuid4().hex[:8]}'
        old_child = f'old-child-{uuid4().hex[:8]}'
        current_parent = f'current-parent-{uuid4().hex[:8]}'
        current_child = f'current-child-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=old_parent,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=old_child,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
            status='failed',
            completed_count=0,
            failed_count=1,
            parent_run_id=old_parent,
        )
        self._seed_feedback_run(
            run_id=current_parent,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )
        self._seed_feedback_run(
            run_id=current_child,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 10, tzinfo=timezone.utc),
            status='completed_with_failures',
            completed_count=0,
            failed_count=1,
            parent_run_id=current_parent,
        )
        self._seed_snapshot(
            symbol=symbol,
            decision_run_id=current_child,
            feedback_received_at=datetime(
                2026, 4, 29, 6, 0, tzinfo=timezone.utc
            ),
        )
        self.feedback_failure_symbols.append(symbol)
        with session_scope() as session:
            session.add(
                AgentContextFeedbackFailure(
                    market_date=self.market_date,
                    symbol=symbol,
                    agent_name='signal-decider',
                    run_id=current_child,
                    failure_kind='upstream_changed_during_dispatch',
                    retryable=True,
                    summary_payload={},
                    context_payload={},
                    received_at=datetime(
                        2026, 4, 29, 6, 1, tzinfo=timezone.utc
                    ),
                )
            )

        service = self._service()
        key = (symbol, 'signal-decider')
        before = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        self.assertIsNone(before['selected_by_key'][key])

        with session_scope() as session:
            failure = session.execute(
                select(AgentContextFeedbackFailure).where(
                    AgentContextFeedbackFailure.market_date
                    == self.market_date,
                    AgentContextFeedbackFailure.symbol == symbol,
                    AgentContextFeedbackFailure.agent_name
                    == 'signal-decider',
                )
            ).scalar_one()
            failure.run_id = old_child
            failure.received_at = datetime(
                2026, 4, 29, 6, 2, tzinfo=timezone.utc
            )

        after = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        self.assertIsNone(after['selected_by_key'][key])
        self.assertNotIn(key, after['evidenced_scope_keys'])

    def test_partial_lineage_parent_does_not_accept_unattested_old_snapshots(self) -> None:
        symbol = f'P{uuid4().hex[:10].upper()}'
        old_short = f'old-short-{uuid4().hex[:8]}'
        old_signal = f'old-signal-{uuid4().hex[:8]}'
        parent_run = f'partial-parent-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=old_short,
            symbols=[symbol],
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
        )
        self._seed_short_term_snapshot(symbol=symbol, decision_run_id=old_short)
        self._seed_feedback_run(
            run_id=old_signal,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 1, tzinfo=timezone.utc),
        )
        self._seed_snapshot(symbol=symbol, decision_run_id=old_signal)
        self._seed_feedback_run(
            run_id=parent_run,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            status='partial',
            completed_count=0,
            failed_count=2,
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
        )

        service = self._service()
        scope_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        real_builder = self.agent_context_from_state_patcher.temp_original
        result = real_builder(
            service,
            source_market_date=self.market_date,
            candidate_symbols=[symbol],
            source_run=scope_state['source_run'],
            scope_state=scope_state,
        )

        self.assertEqual(result['status'], 'incomplete')
        self.assertEqual(result['completed_scope_count'], 0)
        self.assertEqual(result['pending_scope_count'], 2)

    def test_legacy_partial_parent_does_not_accept_unattested_old_snapshots(self) -> None:
        symbol = f'L{uuid4().hex[:10].upper()}'
        old_short = f'legacy-short-{uuid4().hex[:8]}'
        old_signal = f'legacy-signal-{uuid4().hex[:8]}'
        parent_run = f'legacy-partial-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=old_short,
            symbols=[symbol],
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
        )
        self._seed_short_term_snapshot(symbol=symbol, decision_run_id=old_short)
        self._seed_feedback_run(
            run_id=old_signal,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 1, tzinfo=timezone.utc),
        )
        self._seed_snapshot(symbol=symbol, decision_run_id=old_signal)
        self._seed_feedback_run(
            run_id=parent_run,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            status='partial',
            completed_count=0,
            failed_count=2,
            mode='daily_retry_cycle_role_sequenced',
        )
        service = self._service()
        scope_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        result = self.agent_context_from_state_patcher.temp_original(
            service,
            source_market_date=self.market_date,
            candidate_symbols=[symbol],
            source_run=scope_state['source_run'],
            scope_state=scope_state,
        )

        self.assertFalse(scope_state['strict_source_lineage'])
        self.assertEqual(result['status'], 'incomplete')
        self.assertEqual(result['completed_scope_count'], 0)
        self.assertEqual(result['pending_scope_count'], 2)

    def test_legacy_completed_parent_does_not_accept_unattested_old_snapshots(self) -> None:
        symbol = f'C{uuid4().hex[:10].upper()}'
        old_short = f'legacy-complete-short-{uuid4().hex[:8]}'
        old_signal = f'legacy-complete-signal-{uuid4().hex[:8]}'
        parent_run = f'legacy-complete-parent-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=old_short,
            symbols=[symbol],
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
        )
        self._seed_short_term_snapshot(symbol=symbol, decision_run_id=old_short)
        self._seed_feedback_run(
            run_id=old_signal,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 1, tzinfo=timezone.utc),
        )
        self._seed_snapshot(symbol=symbol, decision_run_id=old_signal)
        self._seed_feedback_run(
            run_id=parent_run,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            status='completed',
            completed_count=1,
            failed_count=0,
            mode='daily_retry_cycle_role_sequenced',
        )
        service = self._service()
        scope_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        result = self.agent_context_from_state_patcher.temp_original(
            service,
            source_market_date=self.market_date,
            candidate_symbols=[symbol],
            source_run=scope_state['source_run'],
            scope_state=scope_state,
        )

        self.assertFalse(scope_state['strict_source_lineage'])
        self.assertEqual(result['status'], 'incomplete')
        self.assertEqual(result['completed_scope_count'], 0)
        self.assertEqual(result['pending_scope_count'], 2)

    def test_lineage_parent_exact_reuse_attestation_is_complete(self) -> None:
        symbol = f'R{uuid4().hex[:10].upper()}'
        old_short = f'reused-short-{uuid4().hex[:8]}'
        old_signal = f'reused-signal-{uuid4().hex[:8]}'
        parent_run = f'reuse-parent-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=old_short,
            symbols=[symbol],
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
        )
        old_short_snapshot_id = self._seed_short_term_snapshot(
            symbol=symbol,
            decision_run_id=old_short,
            feedback_received_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
        )
        self._seed_feedback_run(
            run_id=old_signal,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 1, tzinfo=timezone.utc),
        )
        old_signal_snapshot_id = self._seed_snapshot(
            symbol=symbol,
            decision_run_id=old_signal,
            feedback_received_at=datetime(2026, 4, 29, 4, 10, tzinfo=timezone.utc),
        )
        self._seed_feedback_run(
            run_id=parent_run,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
            child_run_lineage=True,
            reused_symbols_by_role={
                'short-term-decider': [symbol],
                'signal-decider': [symbol],
            },
            reused_feedback_evidence_by_role={
                **self._reuse_evidence(
                    symbol=symbol,
                    role='short-term-decider',
                    feedback_run_id=old_short,
                    feedback_received_at=datetime(
                        2026, 4, 29, 4, 10, tzinfo=timezone.utc
                    ),
                    decision_snapshot_id=old_short_snapshot_id,
                ),
                **self._reuse_evidence(
                    symbol=symbol,
                    feedback_run_id=old_signal,
                    feedback_received_at=datetime(
                        2026, 4, 29, 4, 10, tzinfo=timezone.utc
                    ),
                    decision_snapshot_id=old_signal_snapshot_id,
                ),
            },
        )
        service = self._service()
        scope_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )

        result = self.agent_context_from_state_patcher.temp_original(
            service,
            source_market_date=self.market_date,
            candidate_symbols=[symbol],
            source_run=scope_state['source_run'],
            scope_state=scope_state,
        )

        self.assertEqual(result['status'], 'complete')
        self.assertEqual(result['completed_scope_count'], 2)
        self.assertEqual(
            {
                scope_state['selected_by_key'][(symbol, agent_name)].id
                for agent_name in ('short-term-decider', 'signal-decider')
            },
            {old_short_snapshot_id, old_signal_snapshot_id},
        )
        self.assertEqual(
            scope_state['reused_scope_keys'],
            {
                (symbol, 'short-term-decider'),
                (symbol, 'signal-decider'),
            },
        )

    def test_agent_context_completeness_is_assessed_per_candidate_symbol(self) -> None:
        source_run = {
            'run_id': 'per-symbol-source',
            'status': 'partial',
            'request_payload': {
                'mode': 'daily_retry_cycle_role_sequenced',
                'roles': ['short-term-decider', 'signal-decider'],
                'role_symbol_scopes': {
                    'short-term-decider': ['005930', '000660'],
                    'signal-decider': ['005930', '000660'],
                },
            },
        }
        failed_key = ('000660', 'short-term-decider')
        scope_state = {
            'source_run': source_run,
            'selected_by_key': {
                ('005930', 'short-term-decider'): object(),
                ('005930', 'signal-decider'): object(),
                failed_key: None,
                ('000660', 'signal-decider'): object(),
            },
            'authoritative_run_id_by_key': {
                ('005930', 'short-term-decider'): 'short-a',
                ('005930', 'signal-decider'): 'signal-a',
                failed_key: 'short-b-failed',
                ('000660', 'signal-decider'): 'signal-b',
            },
            'evidenced_scope_keys': {
                ('005930', 'short-term-decider'),
                ('005930', 'signal-decider'),
                ('000660', 'signal-decider'),
            },
            'failures_by_key': {
                failed_key: {
                    'symbol': '000660',
                    'agent_name': 'short-term-decider',
                    'run_id': 'short-b-failed',
                    'failure_kind': 'response_contract_invalid',
                    'retryable': True,
                },
            },
            'run_snapshots': [],
        }
        real_builder = self.agent_context_from_state_patcher.temp_original
        service = self._service()
        result = real_builder(
            service,
            source_market_date=self.market_date,
            candidate_symbols=['005930', '000660'],
            source_run=source_run,
            scope_state=scope_state,
        )

        by_symbol = result['_candidate_contexts_by_symbol']
        self.assertEqual(result['status'], 'incomplete')
        self.assertEqual(by_symbol['005930']['status'], 'complete')
        self.assertFalse(by_symbol['005930']['candidate_set_definitive'])
        self.assertEqual(by_symbol['000660']['status'], 'incomplete')
        self.assertEqual(by_symbol['000660']['failure_count'], 1)

    def test_completeness_uses_latest_actual_child_and_ignores_stale_failure(self) -> None:
        symbol = f'T{uuid4().hex[:10].upper()}'
        source_parent = f'source-parent-{uuid4().hex[:8]}'
        short_success = f'short-success-{uuid4().hex[:8]}'
        signal_success = f'signal-success-{uuid4().hex[:8]}'
        signal_failure = f'signal-failure-{uuid4().hex[:8]}'
        signal_repair = f'signal-repair-{uuid4().hex[:8]}'
        self._seed_feedback_run(
            run_id=source_parent,
            symbols=[symbol],
            roles=['short-term-decider', 'signal-decider'],
            started_at=datetime(2026, 4, 29, 4, 0, tzinfo=timezone.utc),
            mode='daily_retry_cycle_role_sequenced',
        )
        self._seed_feedback_run(
            run_id=short_success,
            symbols=[symbol],
            roles=['short-term-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
        )
        self._seed_short_term_snapshot(
            symbol=symbol,
            decision_run_id=short_success,
        )
        self._seed_feedback_run(
            run_id=signal_success,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 1, tzinfo=timezone.utc),
        )
        self._seed_snapshot(symbol=symbol, decision_run_id=signal_success)
        self._seed_feedback_run(
            run_id=signal_failure,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 6, 0, tzinfo=timezone.utc),
            status='completed_with_failures',
            completed_count=0,
            failed_count=1,
        )
        self.feedback_failure_symbols.append(symbol)
        with session_scope() as session:
            session.add(
                AgentContextFeedbackFailure(
                    market_date=self.market_date,
                    symbol=symbol,
                    agent_name='signal-decider',
                    run_id=signal_failure,
                    failure_kind='response_contract_invalid',
                    retryable=True,
                    summary_payload={},
                    context_payload={},
                    received_at=datetime(2026, 4, 29, 6, 1, tzinfo=timezone.utc),
                )
            )

        real_builder = self.agent_context_from_state_patcher.temp_original
        service = self._service()
        failed_scope_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        failed_result = real_builder(
            service,
            source_market_date=self.market_date,
            candidate_symbols=[symbol],
            source_run=failed_scope_state['source_run'],
            scope_state=failed_scope_state,
        )

        self.assertEqual(failed_result['status'], 'incomplete')
        self.assertEqual(failed_result['completed_scope_count'], 1)
        self.assertEqual(failed_result['failure_count'], 1)
        self.assertEqual(failed_result['pending_scope_count'], 0)
        self.assertEqual(
            failed_result['by_failure_kind'],
            {'response_contract_invalid': 1},
        )

        self._seed_feedback_run(
            run_id=signal_repair,
            symbols=[symbol],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 7, 0, tzinfo=timezone.utc),
        )
        self._seed_snapshot(symbol=symbol, decision_run_id=signal_repair)
        repaired_scope_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
        )
        repaired_result = real_builder(
            service,
            source_market_date=self.market_date,
            candidate_symbols=[symbol],
            source_run=repaired_scope_state['source_run'],
            scope_state=repaired_scope_state,
        )

        self.assertEqual(repaired_result['status'], 'complete')
        self.assertEqual(repaired_result['completed_scope_count'], 2)
        self.assertEqual(repaired_result['failure_count'], 0)
        self.assertEqual(repaired_result['pending_scope_count'], 0)

    def test_latest_run_cohort_missing_symbol_revokes_prior_delegated_buy(self) -> None:
        run_a = f'cohort-a-{uuid4().hex[:10]}'
        run_b = f'cohort-b-{uuid4().hex[:10]}'
        symbols = ['005930', '000660']
        self._seed_feedback_run(
            run_id=run_a,
            symbols=symbols,
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
        )
        original_x = self._seed_snapshot(symbol='005930', decision_run_id=run_a)
        self._seed_snapshot(symbol='000660', decision_run_id=run_a)
        service = self._service()
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='cohort_a')
        self._mark_row_as_handed_off(symbol='005930')

        self._seed_feedback_run(
            run_id=run_b,
            symbols=symbols,
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 6, 0, tzinfo=timezone.utc),
            status='completed_with_failures',
            completed_count=1,
            failed_count=1,
        )
        self._seed_snapshot(symbol='000660', decision_run_id=run_b)
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='cohort_b_partial',
            )

        x_item = next(item for item in refreshed['items'] if item['symbol'] == '005930')
        self.assertEqual(x_item['decision_snapshot_id'], original_x)
        self.assertEqual(x_item['execution_status'], EXECUTION_STATUS_REVOCATION_PENDING)
        self.assertEqual(x_item['submission']['revocation']['reason_code'], 'candidate_removed')

    def test_strict_parent_proof_drives_actual_next_open_response(self) -> None:
        parent_run_id, _, _ = self._seed_completed_weekly_policy_cohort(
            symbols=['005930'],
        )
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        parent_proof = self._strict_completion_parent_proof(
            service=service,
            parent_run_id=parent_run_id,
            symbols=['005930'],
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            result = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='strict_parent_response',
                completion_parent_proof=parent_proof,
            )

        self.assertEqual(result['status'], 'completed')
        manifest = result['completion_manifest']
        self.assertEqual(manifest['parent_run_id'], parent_run_id)
        self.assertEqual(manifest['incomplete_decision_count'], 0)
        self.assertEqual(manifest['decision_count'], 2)
        self.assertEqual(
            {
                (item['symbol'], item['decision_agent_name'])
                for item in result['items']
            },
            {
                ('005930', 'short-term-decider'),
                ('005930', 'signal-decider'),
            },
        )
        identities = {
            (
                identity['symbol'],
                identity['decision_agent_name'],
            ): (
                identity['decision_snapshot_id'],
                identity['decision_run_id'],
            )
            for identity in parent_proof['decision_identities']
        }
        self.assertEqual(
            {
                (entry['symbol'], entry['decision_agent_name']): (
                    entry['decision_snapshot_id'],
                    entry['decision_run_id'],
                )
                for entry in manifest['decision_partition']
            },
            identities,
        )

    def test_strict_parent_all_rejected_is_completed_with_zero_items(self) -> None:
        parent_run_id, _, _ = self._seed_completed_weekly_policy_cohort(
            symbols=['005930'],
            short_term_action='reject',
            signal_action='reject',
        )
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        parent_proof = self._strict_completion_parent_proof(
            service=service,
            parent_run_id=parent_run_id,
            symbols=['005930'],
        )

        result = service.refresh_plan_items(
            target_trade_date=self.target_trade_date,
            trigger='strict_parent_zero_items',
            completion_parent_proof=parent_proof,
        )

        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['items'], [])
        manifest = result['completion_manifest']
        self.assertEqual(manifest['decision_count'], 2)
        self.assertEqual(manifest['included_decision_count'], 0)
        self.assertEqual(manifest['excluded_decision_count'], 2)
        self.assertEqual(manifest['incomplete_decision_count'], 0)
        self.assertEqual(manifest['included_item_count'], 0)
        self.assertEqual(
            {
                entry['disposition']
                for entry in manifest['decision_partition']
            },
            {'non_actionable'},
        )

    def test_strict_parent_excludes_stale_prior_cohort_rows_from_response(
        self,
    ) -> None:
        old_parent_run_id, _, _ = (
            self._seed_completed_weekly_policy_cohort(
                symbols=['000660', '005930'],
                started_at=datetime(
                    2026,
                    4,
                    29,
                    4,
                    0,
                    tzinfo=timezone.utc,
                ),
                short_term_action='wait',
            )
        )
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        old_parent_proof = self._strict_completion_parent_proof(
            service=service,
            parent_run_id=old_parent_run_id,
            symbols=['000660', '005930'],
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='strict_old_parent',
                completion_parent_proof=old_parent_proof,
            )
        stale_row_id = self._mark_row_as_handed_off(
            symbol='005930',
            decision_agent_name='signal-decider',
        )

        new_parent_run_id, _, _ = (
            self._seed_completed_weekly_policy_cohort(
                symbols=['000660'],
                started_at=datetime(
                    2026,
                    4,
                    29,
                    6,
                    0,
                    tzinfo=timezone.utc,
                ),
                short_term_action='wait',
            )
        )
        new_parent_proof = self._strict_completion_parent_proof(
            service=service,
            parent_run_id=new_parent_run_id,
            symbols=['000660'],
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='strict_new_parent',
                completion_parent_proof=new_parent_proof,
            )

        self.assertEqual(refreshed['status'], 'completed')
        self.assertEqual(
            {item['symbol'] for item in refreshed['items']},
            {'000660'},
        )
        self.assertEqual(
            refreshed['completion_manifest']['role_symbol_scopes'],
            {
                role: ['000660']
                for role in DECISION_SUPPORT_AGENT_NAMES
            },
        )
        with session_scope() as session:
            stale_row = session.get(
                SignalDeciderExecutionPlanItem,
                stale_row_id,
            )
            self.assertIsNotNone(stale_row)
            self.assertEqual(
                stale_row.eligibility_status,
                ELIGIBILITY_BLOCKED,
            )
            self.assertIn(
                stale_row.execution_status,
                {
                    EXECUTION_STATUS_REVOCATION_PENDING,
                    EXECUTION_STATUS_REVOKED,
                },
            )
            self.assertFalse(
                bool(stale_row.traceability_payload['handoff_active'])
            )
            self.assertFalse(
                bool(
                    stale_row.traceability_payload[
                        'exec_monitoring_active'
                    ]
                )
            )

    def test_partial_decider_cohort_tombstones_failed_symbol_without_older_fallback(
        self,
    ) -> None:
        old_run = f'cohort-old-{uuid4().hex[:10]}'
        partial_run = f'cohort-partial-{uuid4().hex[:10]}'
        symbol_seed = 100_000 + int(uuid4().hex[:6], 16) % 800_000
        succeeded_symbol = f'{symbol_seed:06d}'
        failed_symbol = f'{symbol_seed + 1:06d}'
        symbols = [succeeded_symbol, failed_symbol]
        self._seed_feedback_run(
            run_id=old_run,
            symbols=symbols,
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 22, 0, tzinfo=timezone.utc),
        )
        self._seed_snapshot(
            symbol=succeeded_symbol,
            decision_run_id=old_run,
            feedback_received_at=datetime(
                2026, 4, 29, 22, 1, tzinfo=timezone.utc
            ),
        )
        older_failed_snapshot_id = self._seed_snapshot(
            symbol=failed_symbol,
            decision_run_id=old_run,
            feedback_received_at=datetime(
                2026, 4, 29, 22, 1, tzinfo=timezone.utc
            ),
        )
        self._seed_feedback_run(
            run_id=partial_run,
            symbols=symbols,
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 23, 0, tzinfo=timezone.utc),
            status='partial',
            completed_count=1,
            failed_count=1,
            progress_summary={
                'failed_symbols_by_role': {
                    'signal-decider': [failed_symbol],
                },
            },
        )
        succeeded_snapshot_id = self._seed_snapshot(
            symbol=succeeded_symbol,
            decision_run_id=partial_run,
            feedback_received_at=datetime(
                2026, 4, 29, 23, 1, tzinfo=timezone.utc
            ),
        )
        self.feedback_failure_symbols.append(failed_symbol)
        with session_scope() as session:
            session.add(
                AgentContextFeedbackFailure(
                    market_date=self.market_date,
                    symbol=failed_symbol,
                    agent_name='signal-decider',
                    run_id=partial_run,
                    failure_kind='response_contract_invalid',
                    retryable=True,
                    summary_payload={},
                    context_payload={},
                    received_at=datetime(
                        2026, 4, 29, 23, 2, tzinfo=timezone.utc
                    ),
                )
            )

        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        scope_state = service._load_latest_decider_scope_state(
            source_market_date=self.market_date,
            target_trade_date=self.target_trade_date,
        )

        self.assertEqual(
            scope_state['selected_by_key'][
                (succeeded_symbol, 'signal-decider')
            ].id,
            succeeded_snapshot_id,
        )
        failed_key = (failed_symbol, 'signal-decider')
        self.assertIsNone(scope_state['selected_by_key'][failed_key])
        self.assertEqual(
            scope_state['authoritative_run_id_by_key'][failed_key],
            partial_run,
        )
        self.assertEqual(
            scope_state['failures_by_key'][failed_key]['run_id'],
            partial_run,
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='partial_cohort',
            )

        plan_items = {
            item['symbol']: item
            for item in refreshed['items']
            if item['symbol'] in symbols
        }
        self.assertEqual(set(plan_items), {succeeded_symbol})
        self.assertEqual(
            plan_items[succeeded_symbol]['decision_snapshot_id'],
            succeeded_snapshot_id,
        )
        self.assertNotIn(
            older_failed_snapshot_id,
            {
                item['decision_snapshot_id']
                for item in refreshed['items']
            },
        )

    def test_latest_run_cohort_narrower_scope_does_not_remove_unrequested_symbol(self) -> None:
        run_a = f'cohort-full-{uuid4().hex[:10]}'
        run_b = f'cohort-narrow-{uuid4().hex[:10]}'
        self._seed_feedback_run(
            run_id=run_a,
            symbols=['005930', '000660'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
        )
        x_id = self._seed_snapshot(symbol='005930', decision_run_id=run_a)
        self._seed_snapshot(symbol='000660', decision_run_id=run_a)
        self._seed_feedback_run(
            run_id=run_b,
            symbols=['000660'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 6, 0, tzinfo=timezone.utc),
        )
        y_id = self._seed_snapshot(symbol='000660', decision_run_id=run_b)

        selected = self._service()._load_latest_snapshots(source_market_date=self.market_date)
        by_symbol = {
            snapshot.symbol: snapshot.id
            for snapshot in selected
            if snapshot.symbol in {'005930', '000660'}
        }

        self.assertEqual(by_symbol['005930'], x_id)
        self.assertEqual(by_symbol['000660'], y_id)

    def test_latest_complete_run_cohort_replaces_every_requested_symbol(self) -> None:
        run_a = f'cohort-old-{uuid4().hex[:10]}'
        run_b = f'cohort-new-{uuid4().hex[:10]}'
        symbols = ['005930', '000660']
        self._seed_feedback_run(
            run_id=run_a,
            symbols=symbols,
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
        )
        self._seed_snapshot(symbol='005930', decision_run_id=run_a)
        self._seed_snapshot(symbol='000660', decision_run_id=run_a)
        self._seed_feedback_run(
            run_id=run_b,
            symbols=symbols,
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 6, 0, tzinfo=timezone.utc),
        )
        new_x = self._seed_snapshot(symbol='005930', decision_run_id=run_b)
        new_y = self._seed_snapshot(symbol='000660', decision_run_id=run_b)

        selected = self._service()._load_latest_snapshots(source_market_date=self.market_date)
        by_symbol = {
            snapshot.symbol: snapshot.id
            for snapshot in selected
            if snapshot.symbol in {'005930', '000660'}
        }

        self.assertEqual(by_symbol, {'005930': new_x, '000660': new_y})

    def test_refresh_plan_items_blocks_short_term_rows_missing_trigger_fields(self) -> None:
        self._seed_short_term_snapshot(
            symbol='000660',
            tactical_action='watch_for_trigger',
            trigger_price=None,
            chase_limit_price=255000,
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 250000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = next(item for item in result['items'] if item['symbol'] == '000660')
        self.assertEqual(item['decision_agent_name'], 'short-term-decider')
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(item['validation']['blocking_reasons'][0]['code'], 'trigger_price_missing')

    def test_refresh_plan_items_delegates_watch_quality_blocks_to_exec_monitoring(self) -> None:
        snapshot_id = self._seed_short_term_snapshot(
            symbol='000660',
            tactical_action='watch_for_trigger',
            trigger_price=250000,
            chase_limit_price=255000,
            target_price=260000,
            stop_loss_price=245000,
        )
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            snapshot.request_payload = {
                **(snapshot.request_payload or {}),
                'decision_input_quality_context': {
                    'final_judgment': {
                        'buy_quality_score': 45,
                        'decision_band': 'watch',
                    },
                },
                'liquidity_context': {
                    'turnover': {
                        'trading_value_source': 'raw',
                        'raw_trading_value_krw': 250_000_000,
                    },
                },
            }
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 250000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = next(item for item in result['items'] if item['symbol'] == '000660')
        self.assertEqual(item['decision_agent_name'], 'short-term-decider')
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertTrue(item['handoff_active'])
        self.assertTrue(item['exec_monitoring_active'])
        block_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        self.assertNotIn('short_term_buy_quality_score_block', block_codes)
        warning_codes = {warning['code'] for warning in item['validation']['warnings']}
        self.assertIn('short_term_buy_quality_score_block_delegated_to_exec_watch', warning_codes)
        self.assertIn('short_term_liquidity_floor_block_delegated_to_exec_watch', warning_codes)

    def test_watch_delegation_keeps_monitoring_active_for_entry_quality_blocks(self) -> None:
        blocks = [
            {'code': code, 'message': code}
            for code in (
                'short_term_buy_quality_score_block',
                'short_term_high_atr_chase_block',
                'short_term_high_atr_weak_trend_block',
                'short_term_very_weak_relative_strength_block',
                'short_term_liquidity_floor_block',
                'short_term_reward_risk_ratio_block',
            )
        ]

        remaining, warnings = _delegate_short_term_watch_entry_quality_blocks_to_warnings(
            tactical_action='watch_for_trigger',
            handoff_intent='intraday_watch_buy',
            blocks=blocks,
            warnings=[],
        )

        self.assertEqual(remaining, [])
        self.assertEqual(
            {warning['code'] for warning in warnings},
            {
                'short_term_liquidity_floor_block_delegated_to_exec_watch',
                'short_term_reward_risk_ratio_block_delegated_to_exec_watch',
                'short_term_buy_quality_score_block_delegated_to_exec_watch',
                'short_term_high_atr_chase_block_delegated_to_exec_watch',
                'short_term_high_atr_weak_trend_block_delegated_to_exec_watch',
                'short_term_very_weak_relative_strength_block_delegated_to_exec_watch',
            },
        )

    def test_refresh_plan_items_monitors_short_term_rows_above_chase_limit(self) -> None:
        self._seed_short_term_snapshot(
            symbol='000660',
            tactical_action='watch_for_trigger',
            trigger_price=250000,
            chase_limit_price=255000,
            target_price=275000,
            stop_loss_price=240000,
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 260000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = next(item for item in result['items'] if item['symbol'] == '000660')
        self.assertEqual(item['decision_agent_name'], 'short-term-decider')
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertTrue(item['handoff_active'])
        self.assertTrue(item['exec_monitoring_active'])
        self.assertIn(
            'reference_price_above_chase_limit_delegated_to_exec_watch',
            {warning['code'] for warning in item['validation']['warnings']},
        )

    def test_refresh_plan_items_short_term_missing_target_and_stop_are_blocked(self) -> None:
        self._seed_short_term_snapshot(
            symbol='000660',
            tactical_action='watch_for_trigger',
            target_price=None,
            stop_loss_price=None,
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 250000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = next(item for item in result['items'] if item['symbol'] == '000660')
        self.assertEqual(item['decision_agent_name'], 'short-term-decider')
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertFalse(item['handoff_active'])
        self.assertFalse(item['exec_monitoring_active'])
        self.assertEqual(item['approval_state'], 'blocked')
        blocking_codes = {reason['code'] for reason in item['validation']['blocking_reasons']}
        self.assertIn('target_price_missing', blocking_codes)
        self.assertIn('stop_loss_price_missing', blocking_codes)
        self.assertEqual(item['blocker_reason']['code'], 'target_price_missing')

    def test_refresh_plan_items_maps_scalp_candidate_to_tactical_buy_handoff(self) -> None:
        self._seed_short_term_snapshot(
            symbol='005930',
            tactical_action='scalp_buy_candidate',
            objective_technical_snapshot={
                'trend_state': 'uptrend',
                'breakout_20d': True,
                'breakdown_20d': False,
            },
        )
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        self.assertEqual(item['decision_agent_name'], 'short-term-decider')
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_ELIGIBLE)
        self.assertEqual(item['raw_action'], 'scalp_buy_candidate')
        self.assertEqual(item['tactical_action'], 'scalp_buy_candidate')
        self.assertEqual(item['generic_action'], 'buy')
        self.assertEqual(item['handoff_intent'], 'tactical_buy')
        self.assertEqual(item['entry_execution_mode'], 'guarded_tactical_buy')
        self.assertTrue(item['handoff_active'])
        self.assertTrue(item['exec_monitoring_active'])

    def test_scalp_gate_treats_llm_breakout_text_as_audit_only(self) -> None:
        snapshot_id = self._seed_short_term_snapshot(
            symbol='005930',
            tactical_action='scalp_buy_candidate',
            objective_technical_snapshot={
                'trend_state': 'sideways',
                'breakout_20d': False,
                'breakdown_20d': False,
            },
        )
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            snapshot.thesis_summary = 'Breakout failed.'
            snapshot.supporting_evidence_payload = ['No breakout was observed.']
            snapshot.decision_risks_payload = ['Breakout failure remains possible.']
            snapshot.invalidation_conditions_payload = ['No breakout confirmation.']
            snapshot.response_payload = {
                **(snapshot.response_payload or {}),
                'thesis_summary': 'Breakout failed.',
                'supporting_evidence': ['No breakout was observed.'],
                'tactical_risks': ['Breakout failure remains possible.'],
                'invalidation_conditions': ['No breakout confirmation.'],
            }
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        quality = item['validation']['short_term_entry_quality']
        self.assertFalse(quality['continuation_setup_detected'])
        self.assertEqual(quality['continuation_evidence_source'], 'objective_request_payload')
        self.assertIn(
            'short_term_scalp_requires_continuation_setup',
            {reason['code'] for reason in item['validation']['blocking_reasons']},
        )

    def test_short_term_gate_ignores_response_and_feature_snapshot_quality_spoofing(self) -> None:
        snapshot_id = self._seed_short_term_snapshot(
            symbol='005930',
            input_feature_snapshot_payload={
                'buy_quality_score': 99,
                'return_percentile': 0.99,
                'volume_percentile': 0.99,
                'raw_trading_value_krw': 99_000_000_000,
            },
        )
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            request_payload = dict(snapshot.request_payload or {})
            market_regime = dict(request_payload.get('market_regime_context') or {})
            market_regime['relative_strength_context'] = {
                'return_percentile': 0.20,
                'volume_percentile': 0.20,
            }
            request_payload['market_regime_context'] = market_regime
            snapshot.request_payload = request_payload
            snapshot.response_payload = {
                **(snapshot.response_payload or {}),
                'buy_quality_score': 99,
                'return_percentile': 0.99,
                'volume_percentile': 0.99,
                'raw_trading_value_krw': 99_000_000_000,
            }
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        quality = item['validation']['short_term_entry_quality']
        self.assertEqual(quality['return_percentile'], '0.2')
        self.assertEqual(quality['volume_percentile'], '0.2')
        self.assertIn(
            'short_term_very_weak_relative_strength_block_delegated_to_exec_watch',
            {warning['code'] for warning in item['validation']['warnings']},
        )

    def test_short_term_gate_blocks_invalid_objective_percentiles(self) -> None:
        snapshot_id = self._seed_short_term_snapshot(symbol='005930')
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            request_payload = dict(snapshot.request_payload or {})
            symbol_day_context = dict(request_payload.get('symbol_day_context') or {})
            symbol_day_context['market_relative_context'] = {
                'relative_strength': {
                    'return_percentile': 82,
                    'volume_percentile': 'NaN',
                },
            }
            request_payload['symbol_day_context'] = symbol_day_context
            snapshot.request_payload = request_payload
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        item = result['items'][0]
        quality = item['validation']['short_term_entry_quality']
        self.assertEqual(quality['return_percentile_status'], 'invalid')
        self.assertEqual(quality['volume_percentile_status'], 'invalid')
        self.assertIsNone(quality['return_percentile'])
        self.assertIsNone(quality['volume_percentile'])
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertTrue(
            {
                'short_term_return_percentile_invalid_block',
                'short_term_volume_percentile_invalid_block',
            }.issubset({reason['code'] for reason in item['validation']['blocking_reasons']})
        )

    def test_refresh_plan_items_reuses_short_term_candidate_for_duplicate_refreshes(self) -> None:
        self._seed_short_term_snapshot(symbol='005930', tactical_action='watch_for_trigger')
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ) as load_bars:
            first = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')
            second = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test_retry')

        self.assertEqual(load_bars.call_count, 2)
        self.assertEqual(first['summary']['items_total'], 1)
        self.assertEqual(second['summary']['items_total'], 1)
        self.assertEqual(first['items'][0]['plan_item_id'], second['items'][0]['plan_item_id'])

    def test_refresh_plan_items_reuses_short_term_candidate_with_string_json_payloads(self) -> None:
        snapshot_id = self._seed_short_term_snapshot(symbol='005930', tactical_action='watch_for_trigger')
        with session_scope() as session:
            snapshot = session.get(SignalDeciderDecisionSnapshot, snapshot_id)
            self.assertIsNotNone(snapshot)
            snapshot.response_payload = json.dumps(snapshot.response_payload)
            snapshot.request_payload = json.dumps(snapshot.request_payload)
            snapshot.traceability_payload = json.dumps(snapshot.traceability_payload)
            snapshot.input_feature_snapshot_payload = json.dumps(snapshot.input_feature_snapshot_payload)
            snapshot.response_summary_payload = json.dumps(snapshot.response_summary_payload)
        service = self._service(state='PREOPEN', server_time='2026-04-30T08:40:00+09:00')

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            first = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')
            second = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test_retry')

        self.assertEqual(first['summary']['items_total'], 1)
        self.assertEqual(first['summary']['ready_count'], 1)
        self.assertEqual(second['summary']['items_total'], 1)
        self.assertEqual(second['summary']['ready_count'], 1)
        self.assertEqual(first['items'][0]['plan_item_id'], second['items'][0]['plan_item_id'])
        self.assertEqual(second['items'][0]['eligibility_status'], ELIGIBILITY_MONITOR_CANDIDATE)
        self.assertEqual(second['items'][0]['validation']['short_term']['tactical_action'], 'watch_for_trigger')

    async def test_run_market_open_execution_blocks_source_day_quote_without_execution_time_recheck(self) -> None:
        self._seed_snapshot(symbol='005930')
        fake_order_service = FakeOrderService()
        service = self._service(order_service=fake_order_service)

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            refresh_result = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        with session_scope() as session:
            row = (
                session.query(SignalDeciderExecutionPlanItem)
                .filter(SignalDeciderExecutionPlanItem.account_reference == self.account_reference)
                .one()
            )
            row.eligibility_status = ELIGIBILITY_ELIGIBLE
            row.planned_quantity = 5

        settings.signal_decider_exec_integration_mode = 'dispatch'
        with patch.object(service, 'refresh_plan_items', return_value={'enrichment_preflight': None}):
            result = await service.run_market_open_execution_if_due(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        item = refresh_result['items'][0]
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn(
            'transaction_cost_evidence_missing',
            {reason['code'] for reason in item['validation']['blocking_reasons']},
        )
        self.assertEqual(result['summary']['selected_count'], 0)
        self.assertEqual(result['summary']['submitted_count'], 0)
        self.assertEqual(result['summary']['reason'], 'exec_dispatch_owns_submission')
        self.assertEqual(len(fake_order_service.calls), 0)

    async def test_run_market_open_execution_dry_run_does_not_bypass_execution_time_cost_gate(self) -> None:
        settings.signal_decider_next_open_enabled = False
        settings.signal_decider_next_open_dry_run = True
        self._seed_snapshot(symbol='005930')
        fake_order_service = FakeOrderService()
        service = self._service(order_service=fake_order_service)

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')
            result = await service.run_market_open_execution_if_due(
                target_trade_date=self.target_trade_date,
                trigger='test',
            )

        self.assertEqual(result['summary']['selected_count'], 0)
        self.assertEqual(result['summary']['dry_run_count'], 0)
        self.assertEqual(len(fake_order_service.calls), 0)
        self.assertEqual(result['items'], [])

    async def test_run_market_open_execution_fails_closed_on_calendar_fallback(self) -> None:
        fake_order_service = FakeOrderService()
        fallback_market_state = MarketState(
            market='KRX',
            state='OPEN',
            is_trading_day=True,
            is_open=True,
            server_time='2026-04-30T09:01:00+09:00',
            session_open_at='2026-04-30T09:00:00+09:00',
            session_close_at='2026-04-30T15:30:00+09:00',
            calendar_source='exchange_calendars',
            calendar_source_status='fallback',
            calendar_source_error='kis calendar unavailable',
        )
        service = SignalDeciderNextOpenExecutionService(
            order_service=fake_order_service,
            market_state_getter=lambda: fallback_market_state,
        )

        result = await service.run_market_open_execution_if_due(
            target_trade_date=self.target_trade_date,
            trigger='test',
        )

        self.assertFalse(result['summary']['triggered'])
        self.assertEqual(result['summary']['reason'], 'calendar_unavailable')
        self.assertEqual(result['summary']['calendar_source'], 'exchange_calendars')
        self.assertEqual(len(fake_order_service.calls), 0)

    async def test_refresh_plan_items_revokes_old_buy_before_rebinding_new_buy(self) -> None:
        original_snapshot_id = self._seed_snapshot(symbol='005930')
        service = self._service()

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')

        submitted_at = datetime(2026, 4, 30, 0, 1, tzinfo=timezone.utc)
        with session_scope() as session:
            row = (
                session.query(SignalDeciderExecutionPlanItem)
                .filter(
                    SignalDeciderExecutionPlanItem.account_reference == self.account_reference,
                    SignalDeciderExecutionPlanItem.symbol == '005930',
                )
                .one()
            )
            row.execution_status = EXECUTION_STATUS_SUBMITTED
            row.submitted_at = submitted_at
            row.submission_payload = {
                'mode': 'exec_dispatch',
                'exec_dispatch': {
                    'plan_id': 'old-plan',
                    'plan_fingerprint': 'old-fingerprint',
                    'dispatch_status': 'accepted',
                    'last_success_at': submitted_at.isoformat(),
                    'item_links': [
                        {
                            'core_item_key': f'core-plan-{row.id}:{intent}',
                            'intent': intent,
                            'exec_plan_id': 'exec-old-plan',
                            'exec_plan_item_id': f'exec-{intent}',
                            'remote_status': 'accepted',
                        }
                        for intent in ('next_open_buy', 'target_sell', 'stop_sell')
                    ],
                },
            }
            row_id = row.id

        submitted_item = service.list_plan_items(target_trade_date=self.target_trade_date)['items'][0]
        replacement_snapshot_id = self._seed_snapshot(symbol='005930')
        self.assertNotEqual(replacement_snapshot_id, original_snapshot_id)

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 51000}],
        ):
            refreshed = service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test_refresh')

        refreshed_item = next(
            item
            for item in refreshed['items']
            if item['symbol'] == '005930'
            and item['account_reference'] == self.account_reference
        )
        self.assertEqual(refreshed_item['execution_status'], EXECUTION_STATUS_REVOCATION_PENDING)
        self.assertEqual(refreshed_item['decision_snapshot_id'], submitted_item['decision_snapshot_id'])
        self.assertEqual(refreshed_item['traceability'], submitted_item['traceability'])
        self.assertEqual(refreshed_item['estimated_reference_price'], submitted_item['estimated_reference_price'])
        self.assertEqual(refreshed_item['planned_quantity'], submitted_item['planned_quantity'])
        self.assertEqual(refreshed_item['submitted_at'], submitted_item['submitted_at'])
        revocation = refreshed_item['submission']['revocation']
        self.assertEqual(revocation['plan_id'], 'old-plan')
        self.assertEqual(revocation['replacement_decision_snapshot_id'], str(replacement_snapshot_id))
        self.assertTrue(revocation['replacement_actionable'])
        self.assertEqual(
            refreshed_item['submission']['revision_history'][0]['validation_payload'],
            submitted_item['validation'],
        )

        request_payload = {
            'plan_id': 'old-plan',
            'replacement_decision_snapshot_id': str(replacement_snapshot_id),
            'items': [
                {
                    'core_item_key': link['core_item_key'],
                    'execution_plan_item_id': link['exec_plan_item_id'],
                }
                for link in revocation['item_links']
            ],
        }
        response_payload = {
            'contract_ack': {'status': 'revoked'},
            'item_acks': [
                {
                    'core_item_key': item['core_item_key'],
                    'execution_plan_item_id': item['execution_plan_item_id'],
                    'status': 'revoked',
                }
                for item in request_payload['items']
            ],
        }
        service.apply_exec_revocation_ack(
            row_id=row_id,
            request_payload=request_payload,
            response_payload=response_payload,
            ack_status='revoked',
        )

        acknowledged = service.list_plan_items(target_trade_date=self.target_trade_date)['items'][0]
        self.assertEqual(acknowledged['execution_status'], EXECUTION_STATUS_PLANNED)
        self.assertIsNone(acknowledged['submitted_at'])
        self.assertNotIn('exec_dispatch', acknowledged['submission'])
        self.assertEqual(len(acknowledged['submission']['revision_history']), 1)
        self.assertEqual(len(acknowledged['submission']['revocation_history']), 1)

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 51000}],
        ):
            rebound = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='revocation_ack',
            )['items'][0]
        self.assertEqual(rebound['decision_snapshot_id'], replacement_snapshot_id)
        self.assertNotIn('exec_dispatch', rebound['submission'])
        self.assertEqual(len(rebound['submission']['revision_history']), 1)

    def test_stale_buy_refresh_cannot_overwrite_newer_wait_refresh(self) -> None:
        self._seed_snapshot(symbol='005930', next_day_open_action='buy')
        stale_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:45:00+09:00',
        )
        latest_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:45:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            stale_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='seed_buy_plan',
            )
            stale_snapshot_generation_state = (
                stale_service._load_latest_snapshot_generation_state(
                    source_market_date=self.market_date
                )
            )
            load_latest_generation_state = (
                stale_service._load_latest_snapshot_generation_state
            )
            load_count = 0

            def expose_newer_wait_after_stale_read(
                *,
                source_market_date: date,
                target_trade_date: date | None = None,
                allow_post_open_intraday_watch: bool = False,
                completion_scope_authority=None,
            ):
                nonlocal load_count
                load_count += 1
                if load_count == 1:
                    self._seed_snapshot(
                        symbol='005930',
                        next_day_open_action='wait',
                    )
                    latest_service.refresh_plan_items(
                        target_trade_date=self.target_trade_date,
                        trigger='newer_wait_refresh',
                    )
                    return stale_snapshot_generation_state
                return load_latest_generation_state(
                    source_market_date=source_market_date,
                    target_trade_date=target_trade_date,
                    allow_post_open_intraday_watch=(
                        allow_post_open_intraday_watch
                    ),
                    completion_scope_authority=(
                        completion_scope_authority
                    ),
                )

            with patch.object(
                stale_service,
                '_load_latest_snapshot_generation_state',
                side_effect=expose_newer_wait_after_stale_read,
            ):
                stale_result = stale_service.refresh_plan_items(
                    target_trade_date=self.target_trade_date,
                    trigger='stale_buy_refresh',
                )

        item = next(
            row
            for row in stale_result['items']
            if row['account_reference'] == self.account_reference
            and row['symbol'] == '005930'
        )
        self.assertGreaterEqual(load_count, 2)
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertTrue(
            {
                'latest_snapshot_not_actionable',
                'candidate_removed',
            }
            & {reason['code'] for reason in item['validation']['blocking_reasons']},
        )

    def test_refresh_retries_when_snapshot_crosses_target_open_cutoff(
        self,
    ) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            feedback_received_at=datetime(
                2026,
                4,
                29,
                23,
                59,
                59,
                tzinfo=timezone.utc,
            ),
        )
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='seed_preopen_plan',
            )
            stale_state = service._load_latest_snapshot_generation_state(
                source_market_date=self.market_date,
                target_trade_date=self.target_trade_date,
            )
            load_current_state = service._load_latest_snapshot_generation_state
            load_count = 0

            def cross_cutoff_after_initial_read(
                *,
                source_market_date: date,
                target_trade_date: date | None = None,
                allow_post_open_intraday_watch: bool = False,
                completion_scope_authority=None,
            ):
                nonlocal load_count
                load_count += 1
                if load_count == 1:
                    with session_scope() as session:
                        snapshot = session.get(
                            SignalDeciderDecisionSnapshot,
                            snapshot_id,
                        )
                        snapshot.feedback_received_at = datetime(
                            2026,
                            4,
                            30,
                            0,
                            0,
                            tzinfo=timezone.utc,
                        )
                    return stale_state
                return load_current_state(
                    source_market_date=source_market_date,
                    target_trade_date=target_trade_date,
                    allow_post_open_intraday_watch=(
                        allow_post_open_intraday_watch
                    ),
                    completion_scope_authority=(
                        completion_scope_authority
                    ),
                )

            with patch.object(
                service,
                '_load_latest_snapshot_generation_state',
                side_effect=cross_cutoff_after_initial_read,
            ):
                refreshed = service.refresh_plan_items(
                    target_trade_date=self.target_trade_date,
                    trigger='cross_target_open_cutoff',
                )

        item = next(
            row for row in refreshed['items'] if row['symbol'] == '005930'
        )
        self.assertGreaterEqual(load_count, 2)
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn(
            'decision_snapshot_after_target_open',
            {
                reason['code']
                for reason in item['validation']['blocking_reasons']
            },
        )

    def test_stale_policy_refresh_cannot_overwrite_newer_account_budget(self) -> None:
        self._seed_snapshot(symbol='005930', next_day_open_action='buy')
        stale_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:45:00+09:00',
        )
        latest_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:45:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            stale_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='seed_original_budget',
            )
            old_targets = stale_service._parse_account_targets()
            parse_account_targets = stale_service._parse_account_targets
            parse_count = 0

            def expose_newer_budget_after_stale_read():
                nonlocal parse_count
                parse_count += 1
                if parse_count == 2:
                    settings.signal_decider_next_open_account_targets = (
                        f'Main={self.account_reference}@900000'
                    )
                    latest_service.refresh_plan_items(
                        target_trade_date=self.target_trade_date,
                        trigger='newer_budget_refresh',
                    )
                    return old_targets
                return parse_account_targets()

            with patch.object(
                stale_service,
                '_parse_account_targets',
                side_effect=expose_newer_budget_after_stale_read,
            ):
                stale_result = stale_service.refresh_plan_items(
                    target_trade_date=self.target_trade_date,
                    trigger='stale_budget_refresh',
                )

        item = next(
            row
            for row in stale_result['items']
            if row['account_reference'] == self.account_reference
            and row['symbol'] == '005930'
        )
        self.assertGreaterEqual(parse_count, 3)
        self.assertEqual(Decimal(item['allocation_budget_krw']), Decimal('900000'))
        self.assertEqual(
            item['validation']['preopen_policy_fingerprint'],
            _next_open_policy_fingerprint(
                [
                    NextOpenAccountTarget(
                        label='Main',
                        account_reference=self.account_reference,
                        budget_krw=Decimal('900000'),
                    )
                ]
            ),
        )

    def test_regular_session_refresh_keeps_fresh_normal_authority_after_strategy_window(self) -> None:
        self._seed_snapshot(symbol='005930')
        preopen_service = self._service(
            state='PREOPEN', server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            preopen_service.refresh_plan_items(target_trade_date=self.target_trade_date)
        self._mark_row_as_handed_off()

        for session_time in ('14:31:00', '15:00:00'):
            with self.subTest(session_time=session_time):
                server_time = f'2026-04-30T{session_time}+09:00'
                live_snapshot = self._live_market_snapshot_context(
                    observed_at=datetime.fromisoformat(server_time),
                    advancers=650, unchanged=50, decliners=250,
                )
                service = self._service(state='OPEN', server_time=server_time)
                with (
                    patch(
                        'app.orders.next_open_execution.load_current_market_snapshot_context',
                        return_value=live_snapshot,
                    ),
                    patch(
                        'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                        return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
                    ),
                ):
                    item = service.refresh_plan_items(
                        target_trade_date=self.target_trade_date,
                    )['items'][0]

                authority = item['validation']['current_live_market_authority']
                self.assertEqual(authority['action'], 'allow')
                self.assertEqual(authority['market_regime'], 'normal')
                self.assertTrue(authority['authoritative'])
                self.assertEqual(item['execution_status'], EXECUTION_STATUS_SUBMITTED)
                self.assertNotIn('revocation', item['submission'])

    def test_open_refresh_revokes_preopen_authority_on_fresh_severe_live_breadth(self) -> None:
        snapshot_id = self._seed_snapshot(symbol='005930')
        preopen_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            preopen_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )
        self._mark_row_as_handed_off()
        with session_scope() as session:
            immutable_request_before = json.loads(
                json.dumps(session.get(SignalDeciderDecisionSnapshot, snapshot_id).request_payload)
            )

        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:00+09:00',
        )
        live_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                9,
                30,
                tzinfo=timezone(timedelta(hours=9)),
            )
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=live_snapshot,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            refreshed = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='market_open_scheduler',
            )

        item = refreshed['items'][0]
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_REVOCATION_PENDING)
        self.assertEqual(
            item['submission']['revocation']['reason_code'],
            'current_live_market_risk_off',
        )
        self.assertEqual(item['submission']['revocation']['replacement_action'], 'buy')
        self.assertTrue(item['submission']['revocation']['replacement_actionable'])
        self.assertEqual(
            item['validation']['current_live_market_authority']['posture'],
            'risk_off',
        )
        with session_scope() as session:
            self.assertEqual(
                session.get(SignalDeciderDecisionSnapshot, snapshot_id).request_payload,
                immutable_request_before,
            )

        self._ack_pending_revocation(service=open_service, item=item)
        acknowledged = open_service.list_plan_items(
            target_trade_date=self.target_trade_date,
        )['items'][0]
        self.assertEqual(acknowledged['execution_status'], EXECUTION_STATUS_PLANNED)

        self.assertNotIn('exec_dispatch', acknowledged['submission'])

        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=live_snapshot,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            still_risk_off = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='revocation_ack_revalidation',
            )['items'][0]
        self.assertEqual(still_risk_off['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertNotIn('exec_dispatch', still_risk_off['submission'])

        healthy_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                10,
                tzinfo=timezone(timedelta(hours=9)),
            ),
            advancers=650,
            unchanged=50,
            decliners=250,
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=healthy_snapshot,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            recovered = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='live_market_recovered',
            )['items'][0]
        self.assertEqual(recovered['execution_status'], EXECUTION_STATUS_PLANNED)
        self.assertTrue(
            {
                'current_live_market_risk_off',
                'current_live_market_evidence_unavailable',
            }.isdisjoint(
                {reason['code'] for reason in recovered['validation']['blocking_reasons']}
            )
        )
        self.assertEqual(
            recovered['validation']['current_live_market_authority']['action'],
            'allow',
        )
        self.assertNotIn('exec_dispatch', recovered['submission'])

    def test_refresh_resamples_preopen_to_open_transition_under_plan_lock(self) -> None:
        self._seed_snapshot(symbol='005930')
        preopen_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            preopen_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )
        self._mark_row_as_handed_off()

        preopen_state = MarketState(
            market='KRX',
            state='PREOPEN',
            is_trading_day=True,
            is_open=False,
            server_time='2026-04-30T08:59:59+09:00',
            session_open_at='2026-04-30T09:00:00+09:00',
            session_close_at='2026-04-30T15:30:00+09:00',
        )
        open_state = MarketState(
            market='KRX',
            state='OPEN',
            is_trading_day=True,
            is_open=True,
            server_time='2026-04-30T09:00:01+09:00',
            session_open_at='2026-04-30T09:00:00+09:00',
            session_close_at='2026-04-30T15:30:00+09:00',
        )
        state_reads = 0

        def transitioning_market_state() -> MarketState:
            nonlocal state_reads
            state_reads += 1
            return preopen_state if state_reads == 1 else open_state

        transition_service = SignalDeciderNextOpenExecutionService(
            market_state_getter=transitioning_market_state,
        )
        severe_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                0,
                tzinfo=timezone(timedelta(hours=9)),
            )
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=severe_snapshot,
            ) as load_snapshot,
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            item = transition_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_open_transition',
            )['items'][0]

        self.assertGreaterEqual(state_reads, 2)
        self.assertGreaterEqual(load_snapshot.call_count, 1)
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_REVOCATION_PENDING)
        self.assertEqual(
            item['submission']['revocation']['reason_code'],
            'current_live_market_risk_off',
        )

    def test_healthy_live_refresh_retires_acked_transient_revocation_authority(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        preopen_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            preopen_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )
        row_id = self._mark_row_as_handed_off()

        staged = preopen_service.stage_market_evidence_unavailable_revocations(
            target_trade_date=self.target_trade_date,
            failure_source='market_snapshot_refresh_if_due_failed',
        )
        self.assertEqual(staged, {'staged_count': 1, 'pending_count': 1})
        with session_scope() as session:
            pending_row = session.get(SignalDeciderExecutionPlanItem, row_id)
            original_revocation = copy.deepcopy(
                pending_row.submission_payload['revocation']
            )
            preopen_service._stage_terminal_revocation(
                row=pending_row,
                replacement_snapshot=None,
                replacement_observation_id='observation:newer-generation',
                replacement_action='watch_for_trigger',
                reason={
                    'code': 'latest_snapshot_replaced',
                    'message': 'newer planner generation',
                },
                now=datetime.now(timezone.utc),
            )
            self.assertEqual(
                pending_row.submission_payload['revocation'],
                original_revocation,
            )
        pending = preopen_service.list_plan_items(
            target_trade_date=self.target_trade_date,
        )['items'][0]
        self._ack_pending_revocation(service=preopen_service, item=pending)

        acknowledged = preopen_service.list_plan_items(
            target_trade_date=self.target_trade_date,
        )['items'][0]
        self.assertEqual(acknowledged['execution_status'], EXECUTION_STATUS_REVOKED)
        self.assertIn('exec_dispatch', acknowledged['submission'])

        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            row.submission_payload = {
                **row.submission_payload,
                'core_quantity_sizing': {
                    'initial_policy': {'type': 'core_sized', 'target_quantity': 10, 'revision': 1},
                    'policy': {'type': 'core_sized', 'target_quantity': 7, 'revision': 3},
                    'source_binding': 'retired-family',
                },
            }

        healthy_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                10,
                tzinfo=timezone(timedelta(hours=9)),
            ),
            advancers=650,
            unchanged=50,
            decliners=250,
        )
        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:30+09:00',
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=healthy_snapshot,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            recovered = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='healthy_authority_recovery',
            )['items'][0]

        self.assertEqual(recovered['eligibility_status'], ELIGIBILITY_ELIGIBLE)
        self.assertEqual(recovered['execution_status'], EXECUTION_STATUS_PLANNED)
        self.assertIsNone(recovered['submitted_at'])
        self.assertNotIn('exec_dispatch', recovered['submission'])
        self.assertNotIn('core_quantity_sizing', recovered['submission'])
        self.assertEqual(recovered['submission']['revision_history'][-1]['retired_core_quantity_policy']['revision'], 3)
        self.assertEqual(
            recovered['submission']['revocation']['recovery']['status'],
            'authority_revalidated',
        )
        archived_dispatch = recovered['submission']['revision_history'][-1][
            'dispatch_evidence'
        ]
        self.assertEqual(archived_dispatch['plan_id'], f'old-plan-{row_id}')
        self.assertEqual(archived_dispatch['dispatch_status'], 'accepted')

        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            guarded, pending_rows = _partition_exec_dispatch_rows([row], force=False)
            guarded_ids = [item.id for item in guarded]
            pending_ids = [item.id for item in pending_rows]
            first_generation = _delta_dispatch_batch_key(pending_rows)
            second_generation = _delta_dispatch_batch_key(pending_rows)

        self.assertEqual(guarded_ids, [])
        self.assertEqual(pending_ids, [row_id])
        self.assertEqual(first_generation, second_generation)

    def test_preopen_refresh_rearms_acked_monitor_only_market_evidence_revocation(
        self,
    ) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_short_term_snapshot(
            symbol='005930',
            tactical_action='watch_for_trigger',
        )
        preopen_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            initial = preopen_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_monitor_seed',
            )['items'][0]
        self.assertEqual(
            initial['eligibility_status'],
            ELIGIBILITY_MONITOR_CANDIDATE,
        )
        row_id = self._mark_row_as_handed_off()

        staged = preopen_service.stage_market_evidence_unavailable_revocations(
            target_trade_date=self.target_trade_date,
            failure_source='api_core_activation_failed',
        )
        self.assertEqual(staged, {'staged_count': 1, 'pending_count': 1})
        pending = preopen_service.list_plan_items(
            target_trade_date=self.target_trade_date,
        )['items'][0]
        self._ack_pending_revocation(service=preopen_service, item=pending)

        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            submission = copy.deepcopy(row.submission_payload)
            for link in submission['exec_dispatch']['item_links']:
                link['remote_status'] = 'revoked'
            revision = submission['revision_history'][-1]
            revision.setdefault('validation_payload', {})[
                'oversized_context'
            ] = 'x' * 100_000
            submission['latest'] = {'oversized_context': 'x' * 100_000}
            revocation = submission['revocation']
            row.validation_payload = {
                **copy.deepcopy(row.validation_payload),
                'exec_terminal_state_sync': {
                    'schema_version': 'exec_terminal_state_sync_v1',
                    'derived_status': 'cancelled',
                    'terminal_status': 'revoked',
                    'acknowledged_revocation_stable': True,
                    'acknowledged_revocation': {
                        'plan_id': revocation['plan_id'],
                        'reason_code': revocation['reason_code'],
                        'item_count': len(revocation['item_links']),
                    },
                    'core_state_after': {
                        'eligibility_status': ELIGIBILITY_BLOCKED,
                        'execution_status': EXECUTION_STATUS_REVOKED,
                    },
                },
            }
            slimmed = slim_signal_decider_exec_submission_payload(submission)
            self.assertTrue(slimmed.truncated)
            self.assertEqual(
                slimmed.payload['revision_history'][-1]['row_authority_fingerprint'],
                submission['revocation']['prior_row_authority_fingerprint'],
            )
            row.submission_payload = slimmed.payload

        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            submission = copy.deepcopy(row.submission_payload)
            original_exec_item_id = submission['exec_dispatch']['item_links'][0][
                'exec_plan_item_id'
            ]
            submission['exec_dispatch']['item_links'][0][
                'exec_plan_item_id'
            ] = 'mismatched-revoked-item'
            row.submission_payload = submission
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            identity_mismatch = preopen_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_monitor_identity_mismatch',
            )['items'][0]
        self.assertEqual(
            identity_mismatch['execution_status'],
            EXECUTION_STATUS_REVOKED,
        )
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            submission = copy.deepcopy(row.submission_payload)
            submission['exec_dispatch']['item_links'][0][
                'exec_plan_item_id'
            ] = original_exec_item_id
            row.submission_payload = submission

        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:00+09:00',
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=None,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[
                    {'trade_date': '2026-04-29', 'close_price': 50000}
                ],
            ),
        ):
            still_revoked = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='open_monitor_evidence_still_unavailable',
            )['items'][0]
        self.assertEqual(still_revoked['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(
            still_revoked['execution_status'],
            EXECUTION_STATUS_REVOKED,
        )
        self.assertNotIn(
            'recovery',
            still_revoked['submission']['revocation'],
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            recovered = preopen_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_monitor_recovery',
            )['items'][0]

        self.assertEqual(recovered['plan_item_id'], row_id)
        self.assertEqual(
            recovered['eligibility_status'],
            ELIGIBILITY_MONITOR_CANDIDATE,
        )
        self.assertEqual(
            recovered['execution_status'],
            EXECUTION_STATUS_AWAITING_TRIGGER,
        )
        self.assertIsNone(recovered['submitted_at'])
        self.assertNotIn('exec_dispatch', recovered['submission'])
        self.assertEqual(
            recovered['submission']['revocation']['recovery']['status'],
            'authority_revalidated',
        )

    def test_risk_off_refresh_recovers_acked_monitor_generation_drift(
        self,
    ) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_short_term_snapshot(
            symbol='005930',
            tactical_action='watch_for_trigger',
        )
        preopen_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            preopen_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_monitor_generation',
            )
        row_id = self._mark_row_as_handed_off()

        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            submission = copy.deepcopy(row.submission_payload)
            exec_dispatch = copy.deepcopy(submission['exec_dispatch'])
            item_links = copy.deepcopy(exec_dispatch['item_links'])
            item_links[0]['core_item_key'] = (
                f'core-plan-{row.id}:intraday_watch_buy'
            )
            item_links[0]['intent'] = 'intraday_watch_buy'
            item_links[0]['handoff_intent'] = 'intraday_watch_buy'
            dispatch_write_ahead_links = [
                {
                    key: value
                    for key, value in link.items()
                    if key
                    not in {
                        'exec_plan_id',
                        'exec_plan_item_id',
                        'handoff_intent',
                        'remote_status',
                    }
                }
                for link in item_links
            ]
            exec_dispatch['item_links'] = dispatch_write_ahead_links
            prior_fingerprint = _execution_plan_row_authority_fingerprint(row)
            exec_dispatch['dispatch_revision_fingerprint'] = prior_fingerprint
            exec_dispatch['dispatch_status'] = 'pending_remote_ack'
            submission['exec_dispatch'] = exec_dispatch
            submission['revision_history'] = [
                {
                    'decision_snapshot_id': str(row.decision_snapshot_id),
                    'decision_agent_name': row.decision_agent_name,
                    'symbol': row.symbol,
                    'dispatch_evidence': {
                        'plan_id': exec_dispatch['plan_id'],
                        'dispatch_revision_fingerprint': prior_fingerprint,
                        'dispatch_status': 'accepted',
                        'item_links': copy.deepcopy(item_links),
                    },
                }
            ]
            replacement_observation_id = (
                'observation:dispatch_authority_generation:test-monitor-drift'
            )
            revocation = {
                'schema_version': 'core_execution_revocation_state_v1',
                'status': 'acknowledged',
                'ack_status': 'revoked',
                'reason_code': 'latest_snapshot_replaced',
                'requested_at': '2026-04-30T00:05:00+00:00',
                'acknowledged_at': '2026-04-30T00:05:01+00:00',
                'prior_decision_snapshot_id': str(row.decision_snapshot_id),
                'replacement_decision_snapshot_id': (
                    replacement_observation_id
                ),
                'replacement_observation_id': replacement_observation_id,
                'prior_dispatch_revision_fingerprint': prior_fingerprint,
                'replacement_dispatch_revision_fingerprint': prior_fingerprint,
                'prior_authority_generation_fingerprint': 'a' * 64,
                'replacement_authority_generation_fingerprint': 'b' * 64,
                'replacement_action': 'wait',
                'replacement_actionable': False,
                'plan_id': exec_dispatch['plan_id'],
                'destination_binding': exec_dispatch.get(
                    'destination_binding'
                ),
                'item_links': copy.deepcopy(item_links),
            }
            request_payload = {
                'plan_id': exec_dispatch['plan_id'],
                'replacement_decision_snapshot_id': (
                    replacement_observation_id
                ),
                'items': [
                    {
                        'core_item_key': link['core_item_key'],
                        'execution_plan_item_id': link['exec_plan_item_id'],
                    }
                    for link in item_links
                ],
            }
            response_payload = {
                'contract_ack': {'status': 'revoked'},
                'item_acks': [
                    {**item, 'status': 'revoked'}
                    for item in request_payload['items']
                ],
            }
            submission['revocation'] = revocation
            submission['revocation_history'] = [
                {
                    'acknowledged_at': revocation['acknowledged_at'],
                    'request': request_payload,
                    'response': response_payload,
                }
            ]
            row.submission_payload = submission
            row.eligibility_status = ELIGIBILITY_BLOCKED
            row.execution_status = EXECUTION_STATUS_REVOKED
            row.validation_payload = {
                **copy.deepcopy(row.validation_payload),
                'blocking_reasons': [
                    {
                        'code': 'latest_snapshot_replaced',
                        'message': 'Only the live risk-off observation changed.',
                    }
                ],
            }

        risk_off_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                8,
                50,
                tzinfo=timezone(timedelta(hours=9)),
            )
        )
        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:30+09:00',
        )
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            row.planned_order_type = 'market'
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=risk_off_snapshot,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            tampered = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='reject_tampered_monitor_generation_drift',
            )['items'][0]

        self.assertEqual(tampered['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(tampered['execution_status'], EXECUTION_STATUS_REVOKED)
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            row.planned_order_type = 'limit'
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=risk_off_snapshot,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            recovered = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='recover_monitor_generation_drift',
            )['items'][0]

        self.assertEqual(
            recovered['eligibility_status'],
            ELIGIBILITY_MONITOR_CANDIDATE,
        )
        self.assertEqual(
            recovered['execution_status'],
            EXECUTION_STATUS_AWAITING_TRIGGER,
        )
        self.assertNotIn('exec_dispatch', recovered['submission'])
        self.assertEqual(
            recovered['submission']['revocation']['recovery']['status'],
            'authority_revalidated',
        )
        self.assertEqual(
            recovered['submission']['revision_history'][-1][
                'dispatch_evidence'
            ]['retirement_reason'],
            'monitor_only_generation_drift_recovered',
        )

    def test_short_term_contract_quarantine_recovery_requires_newer_live_allow_and_new_watch_identity(
        self,
    ) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        (
            preopen_service,
            row_id,
            old_plan_id,
            accepted_links,
        ) = self._stage_contract_quarantine_fixture(short_term=True)
        pending = preopen_service.list_plan_items(
            target_trade_date=self.target_trade_date,
        )['items'][0]
        original_revocation = copy.deepcopy(pending['submission']['revocation'])
        self.assertEqual(
            pending['execution_status'],
            EXECUTION_STATUS_REVOCATION_PENDING,
        )

        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            preopen_service.stage_exec_contract_quarantine_retirement(
                row=row,
                item_links=[
                    link
                    for link in accepted_links
                    if link['intent'] == 'intraday_watch_buy'
                ],
                quarantine_observed_at='2026-04-30T09:11:00+09:00',
                trigger='repeated_exec_readback',
                now=datetime(
                    2026,
                    4,
                    30,
                    0,
                    11,
                    1,
                    tzinfo=timezone.utc,
                ),
            )
        repeated_readback = preopen_service.list_plan_items(
            target_trade_date=self.target_trade_date,
        )['items'][0]
        self.assertEqual(
            repeated_readback['submission']['revocation'],
            original_revocation,
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            for trigger in ('planner_retry_one', 'planner_retry_two'):
                stable = preopen_service.refresh_plan_items(
                    target_trade_date=self.target_trade_date,
                    trigger=trigger,
                )['items'][0]
                self.assertEqual(
                    stable['execution_status'],
                    EXECUTION_STATUS_REVOCATION_PENDING,
                )
                self.assertEqual(
                    stable['submission']['revocation'],
                    original_revocation,
                )

        self._ack_pending_revocation(service=preopen_service, item=pending)
        acknowledged = preopen_service.list_plan_items(
            target_trade_date=self.target_trade_date,
        )['items'][0]
        acknowledged_revocation = copy.deepcopy(
            acknowledged['submission']['revocation']
        )
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            preopen_service.stage_exec_contract_quarantine_retirement(
                row=row,
                item_links=[accepted_links[0]],
                quarantine_observed_at='2026-04-30T09:11:00+09:00',
                trigger='post_ack_exec_readback',
                now=datetime(
                    2026,
                    4,
                    30,
                    0,
                    11,
                    1,
                    tzinfo=timezone.utc,
                ),
            )
        acknowledged_readback = preopen_service.list_plan_items(
            target_trade_date=self.target_trade_date,
        )['items'][0]
        self.assertEqual(
            acknowledged_readback['submission']['revocation'],
            acknowledged_revocation,
        )
        self.assertEqual(
            acknowledged_readback['execution_status'],
            EXECUTION_STATUS_REVOKED,
        )
        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:30+09:00',
        )
        stale_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                10,
                tzinfo=timezone(timedelta(hours=9)),
            ),
            advancers=650,
            unchanged=50,
            decliners=250,
        )
        stale = self._refresh_with_live_snapshot(
            service=open_service,
            snapshot_context=stale_snapshot,
            trigger='equal_timestamp_authority',
        )
        self.assertEqual(stale['execution_status'], EXECUTION_STATUS_REVOKED)
        self.assertIn('exec_dispatch', stale['submission'])

        fresh_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                10,
                1,
                tzinfo=timezone(timedelta(hours=9)),
            ),
            advancers=650,
            unchanged=50,
            decliners=250,
        )
        recovered = self._refresh_with_live_snapshot(
            service=open_service,
            snapshot_context=fresh_snapshot,
            trigger='strictly_newer_authority',
        )

        self.assertEqual(
            recovered['execution_status'],
            EXECUTION_STATUS_AWAITING_TRIGGER,
        )
        self.assertEqual(
            recovered['eligibility_status'],
            ELIGIBILITY_MONITOR_CANDIDATE,
        )
        self.assertNotIn('exec_dispatch', recovered['submission'])
        self.assertEqual(
            recovered['submission']['revocation']['recovery']['status'],
            'authority_revalidated',
        )
        self.assertEqual(
            recovered['submission']['revision_history'][-1][
                'dispatch_evidence'
            ]['retirement_reason'],
            'exec_contract_quarantine_recovered',
        )
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            snapshot = session.get(
                SignalDeciderDecisionSnapshot,
                row.decision_snapshot_id,
            )
            payload, _ = SignalDeciderExecIntegrationService()._build_exec_plan_payload(
                rows=[row],
                snapshots={int(snapshot.id): snapshot},
                trigger='replacement_generation',
            )
        self.assertNotEqual(payload['plan_id'], old_plan_id)
        self.assertEqual(payload['items'][0]['intent'], 'intraday_watch_buy')

    def test_signal_contract_quarantine_recovery_revalidates_active_policy_authority(
        self,
    ) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        preopen_service, row_id, old_plan_id, _ = (
            self._stage_contract_quarantine_fixture(short_term=False)
        )
        pending = preopen_service.list_plan_items(
            target_trade_date=self.target_trade_date,
        )['items'][0]
        self._ack_pending_revocation(service=preopen_service, item=pending)

        healthy_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                10,
                1,
                tzinfo=timezone(timedelta(hours=9)),
            ),
            advancers=650,
            unchanged=50,
            decliners=250,
        )
        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:30+09:00',
        )
        with session_scope() as session:
            policy = (
                session.query(SignalDeciderPolicyVersion)
                .filter(
                    SignalDeciderPolicyVersion.policy_version
                    == self.policy_version
                )
                .one()
            )
            policy.status = 'retired'
            policy.retired_at = datetime(
                2026,
                4,
                30,
                0,
                10,
                tzinfo=timezone.utc,
            )
        stale_policy = self._refresh_with_live_snapshot(
            service=open_service,
            snapshot_context=healthy_snapshot,
            trigger='retired_policy_authority',
        )
        self.assertEqual(stale_policy['execution_status'], EXECUTION_STATUS_REVOKED)
        self.assertIn('exec_dispatch', stale_policy['submission'])

        with session_scope() as session:
            policy = (
                session.query(SignalDeciderPolicyVersion)
                .filter(
                    SignalDeciderPolicyVersion.policy_version
                    == self.policy_version
                )
                .one()
            )
            policy.status = 'active'
            policy.retired_at = None
        recovered = self._refresh_with_live_snapshot(
            service=open_service,
            snapshot_context=healthy_snapshot,
            trigger='strictly_newer_policy_revalidation',
        )

        self.assertEqual(recovered['eligibility_status'], ELIGIBILITY_ELIGIBLE)
        self.assertEqual(recovered['execution_status'], EXECUTION_STATUS_PLANNED)
        self.assertNotIn('exec_dispatch', recovered['submission'])
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            snapshot = session.get(
                SignalDeciderDecisionSnapshot,
                row.decision_snapshot_id,
            )
            payload, _ = SignalDeciderExecIntegrationService()._build_exec_plan_payload(
                rows=[row],
                snapshots={int(snapshot.id): snapshot},
                trigger='replacement_generation',
            )
        self.assertNotEqual(payload['plan_id'], old_plan_id)
        self.assertEqual(payload['items'][0]['intent'], 'next_open_buy')

    def test_transient_revocation_recovery_refuses_changed_row_authority(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )
        row_id = self._mark_row_as_handed_off()
        service.stage_market_evidence_unavailable_revocations(
            target_trade_date=self.target_trade_date,
            failure_source='decision_plan_refresh_failed',
        )
        pending = service.list_plan_items(
            target_trade_date=self.target_trade_date,
        )['items'][0]
        self._ack_pending_revocation(service=service, item=pending)

        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            row.planned_order_type = 'limit'

        healthy_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                10,
                tzinfo=timezone(timedelta(hours=9)),
            ),
            advancers=650,
            unchanged=50,
            decliners=250,
        )
        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:30+09:00',
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=healthy_snapshot,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            unchanged = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='tampered_authority_recovery',
            )['items'][0]

        self.assertEqual(unchanged['execution_status'], EXECUTION_STATUS_REVOKED)
        self.assertEqual(unchanged['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn('exec_dispatch', unchanged['submission'])
        self.assertNotIn('recovery', unchanged['submission']['revocation'])

    def test_open_refresh_retries_when_live_market_snapshot_changes_before_plan_lock(self) -> None:
        self._seed_snapshot(symbol='005930')
        preopen_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            preopen_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )
        self._mark_row_as_handed_off()

        healthy_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                9,
                20,
                tzinfo=timezone(timedelta(hours=9)),
            ),
            advancers=650,
            unchanged=50,
            decliners=250,
        )
        severe_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                9,
                30,
                tzinfo=timezone(timedelta(hours=9)),
            )
        )
        live_snapshot_loader = MagicMock(
            side_effect=[
                healthy_snapshot,
                severe_snapshot,
                severe_snapshot,
                severe_snapshot,
            ]
        )
        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:00+09:00',
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                live_snapshot_loader,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            item = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='market_snapshot_revision_race',
            )['items'][0]

        self.assertEqual(live_snapshot_loader.call_count, 4)
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_REVOCATION_PENDING)
        self.assertEqual(
            item['submission']['revocation']['reason_code'],
            'current_live_market_risk_off',
        )

    def test_open_refresh_samples_live_snapshot_after_expensive_generation_validation(self) -> None:
        self._seed_snapshot(symbol='005930')
        stale_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                0,
                tzinfo=timezone(timedelta(hours=9)),
            )
        )
        fresh_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                9,
                30,
                tzinfo=timezone(timedelta(hours=9)),
            ),
            advancers=650,
            unchanged=50,
            decliners=250,
        )
        events: list[str] = []
        snapshot_state = {'value': stale_snapshot}
        generation_validator = self.snapshot_generation_mock.side_effect

        def track_generation_validation(**kwargs):
            events.append('generation_validation')
            return generation_validator(**kwargs)

        def refresh_live_snapshot(**kwargs):
            events.append('live_snapshot_refresh')
            self.assertEqual(
                kwargs,
                {
                    'trigger': 'next_open_plan:post_validation_refresh',
                    'force_index': True,
                },
            )
            snapshot_state['value'] = fresh_snapshot

        def load_snapshot():
            events.append('live_snapshot_load')
            return copy.deepcopy(snapshot_state['value'])

        self.snapshot_generation_mock.side_effect = track_generation_validation
        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:00+09:00',
            live_market_snapshot_refresher=refresh_live_snapshot,
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                side_effect=load_snapshot,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            result = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='post_validation_refresh',
            )

        item = next(
            row
            for row in result['items']
            if row['account_reference'] == self.account_reference
            and row['symbol'] == '005930'
        )

        self.assertEqual(
            events,
            [
                'generation_validation',
                'live_snapshot_refresh',
                'live_snapshot_load',
                'live_snapshot_load',
                'generation_validation',
            ],
        )
        self.assertEqual(
            item['validation']['current_live_market_authority']['action'],
            'allow',
        )
        self.assertNotIn(
            'current_live_market_evidence_unavailable',
            {
                reason['code']
                for reason in item['validation']['blocking_reasons']
            },
        )

    def test_open_refresh_failure_does_not_reuse_cached_live_authority(self) -> None:
        self._seed_snapshot(symbol='005930')
        cached_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                9,
                30,
                tzinfo=timezone(timedelta(hours=9)),
            ),
            advancers=650,
            unchanged=50,
            decliners=250,
        )

        def fail_live_snapshot_refresh(**_kwargs):
            raise RuntimeError('synthetic refresh failure')

        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:00+09:00',
            live_market_snapshot_refresher=fail_live_snapshot_refresh,
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=cached_snapshot,
            ) as load_snapshot,
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            result = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='failed_live_refresh',
            )

        item = next(
            row
            for row in result['items']
            if row['account_reference'] == self.account_reference
            and row['symbol'] == '005930'
        )

        load_snapshot.assert_not_called()
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn(
            'current_live_market_evidence_unavailable',
            {
                reason['code']
                for reason in item['validation']['blocking_reasons']
            },
        )
        self.assertEqual(
            item['validation']['current_live_market_authority']['reason_code'],
            'market_snapshot_storage_unavailable',
        )

    def test_open_refresh_revokes_accepted_authority_on_stale_live_breadth(self) -> None:
        self._seed_snapshot(symbol='005930')
        preopen_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            preopen_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )
        self._mark_row_as_handed_off()

        stale_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                0,
                tzinfo=timezone(timedelta(hours=9)),
            )
        )
        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:00+09:00',
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=stale_snapshot,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            refreshed = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='market_open_scheduler',
            )

        item = refreshed['items'][0]
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_REVOCATION_PENDING)
        self.assertEqual(
            item['submission']['revocation']['reason_code'],
            'current_live_market_evidence_unavailable',
        )
        self.assertEqual(
            item['validation']['current_live_market_authority']['action'],
            'block_new_buy',
        )

    def test_open_refresh_revokes_accepted_authority_on_severe_breadth_when_flow_is_missing(self) -> None:
        self._seed_snapshot(symbol='005930')
        preopen_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            preopen_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )
        self._mark_row_as_handed_off()

        partial_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                9,
                30,
                tzinfo=timezone(timedelta(hours=9)),
            ),
            partial=True,
        )
        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:00+09:00',
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=partial_snapshot,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            refreshed = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='market_open_scheduler',
            )

        item = refreshed['items'][0]
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_REVOCATION_PENDING)
        self.assertEqual(
            item['submission']['revocation']['reason_code'],
            'current_live_market_risk_off',
        )
        self.assertEqual(
            item['validation']['current_live_market_authority']['action'],
            'reject',
        )

    def test_open_refresh_preserves_accepted_authority_on_healthy_breadth_when_fx_is_missing(self) -> None:
        self._seed_snapshot(symbol='005930')
        preopen_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            preopen_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )
        self._mark_row_as_handed_off()

        partial_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                9,
                30,
                tzinfo=timezone(timedelta(hours=9)),
            ),
            advancers=650,
            unchanged=50,
            decliners=250,
            partial=True,
        )
        partial_snapshot['payload']['missing_fields'] = [
            'usd_krw.rate',
            'usd_krw.effective_date',
        ]
        partial_snapshot['payload']['legs']['flow']['status'] = 'ready'
        partial_snapshot['payload']['legs']['fx']['status'] = 'missing'
        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:00+09:00',
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=partial_snapshot,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            refreshed = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='market_open_scheduler',
            )

        item = refreshed['items'][0]
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_SUBMITTED)
        self.assertNotIn('revocation', item['submission'])
        self.assertEqual(
            item['validation']['current_live_market_authority']['action'],
            'allow',
        )

    def test_open_refresh_uses_fresh_market_leg_when_unrelated_refresh_leg_failed(self) -> None:
        self._seed_snapshot(symbol='005930')
        live_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                9,
                30,
                tzinfo=timezone(timedelta(hours=9)),
            ),
            advancers=650,
            unchanged=50,
            decliners=250,
            partial=True,
        )
        live_snapshot['last_refresh_status'] = 'error'
        live_snapshot['payload']['missing_fields'] = ['usd_krw.rate']
        live_snapshot['payload']['legs']['flow']['status'] = 'ready'
        live_snapshot['payload']['legs']['fx']['status'] = 'missing'
        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:00+09:00',
        )

        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=live_snapshot,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            result = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='unrelated_refresh_leg_failed',
            )

        item = result['items'][0]
        self.assertEqual(
            item['validation']['current_live_market_authority']['action'],
            'allow',
        )
        self.assertNotIn(
            'current_live_market_evidence_unavailable',
            {
                reason['code']
                for reason in item['validation']['blocking_reasons']
            },
        )

    def test_open_refresh_revokes_accepted_authority_for_ambiguous_krx_market(self) -> None:
        self._seed_snapshot(symbol='005930', market='KRX')
        preopen_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            preopen_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )
        self._mark_row_as_handed_off()

        fresh_snapshot = self._live_market_snapshot_context(
            observed_at=datetime(
                2026,
                4,
                30,
                9,
                9,
                30,
                tzinfo=timezone(timedelta(hours=9)),
            )
        )
        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:00+09:00',
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=fresh_snapshot,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            refreshed = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='market_open_scheduler',
            )

        item = refreshed['items'][0]
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_REVOCATION_PENDING)
        self.assertEqual(
            item['submission']['revocation']['reason_code'],
            'current_live_market_evidence_unavailable',
        )
        self.assertEqual(
            item['validation']['current_live_market_authority']['reason_code'],
            'market_identity_missing_or_ambiguous',
        )

    def test_open_refresh_revokes_accepted_authority_when_live_snapshot_is_missing(self) -> None:
        self._seed_snapshot(symbol='005930')
        preopen_service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            preopen_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )
        self._mark_row_as_handed_off()

        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:00+09:00',
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=None,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            refreshed = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='market_open_scheduler',
            )

        item = refreshed['items'][0]
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_REVOCATION_PENDING)
        self.assertEqual(
            item['submission']['revocation']['reason_code'],
            'current_live_market_evidence_unavailable',
        )
        self.assertEqual(
            item['validation']['current_live_market_authority']['action'],
            'block_new_buy',
        )

    def test_open_refresh_fails_closed_for_new_buy_without_live_market_evidence(self) -> None:
        self._seed_snapshot(symbol='005930')
        open_service = self._service(
            state='OPEN',
            server_time='2026-04-30T09:10:00+09:00',
        )
        with (
            patch(
                'app.orders.next_open_execution.load_current_market_snapshot_context',
                return_value=None,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            refreshed = open_service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='market_open_scheduler',
            )

        item = refreshed['items'][0]
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertIn(
            'current_live_market_evidence_unavailable',
            {reason['code'] for reason in item['validation']['blocking_reasons']},
        )
        self.assertEqual(
            item['validation']['current_live_market_authority']['action'],
            'block_new_buy',
        )

    def test_refresh_revokes_terminal_buy_when_latest_candidate_disappears(self) -> None:
        self._seed_snapshot(symbol='005930')
        service = self._service()
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')
        self._mark_row_as_handed_off()

        with (
            patch.object(service, '_load_latest_snapshots', return_value=[]),
            patch.object(
                service,
                '_load_latest_decider_scope_state',
                return_value={
                    'selected_by_key': {},
                    'authoritative_run_id_by_key': {},
                    'failures_by_key': {},
                    'run_snapshots': [],
                },
            ),
        ):
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='candidate_removed',
            )
        item = next(
            row for row in refreshed['items']
            if row['account_reference'] == self.account_reference and row['symbol'] == '005930'
        )
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_REVOCATION_PENDING)
        self.assertEqual(item['submission']['revocation']['reason_code'], 'candidate_removed')
        self.assertTrue(
            item['submission']['revocation']['replacement_decision_snapshot_id'].startswith(
                'observation:'
            )
        )

        self._ack_pending_revocation(service=service, item=item)
        revoked = service.list_plan_items(target_trade_date=self.target_trade_date)['items'][0]
        self.assertEqual(revoked['execution_status'], EXECUTION_STATUS_REVOKED)

    def test_refresh_reports_invalid_generation_instead_of_candidate_removed(self) -> None:
        snapshot_id = self._seed_snapshot(symbol='005930')
        service = self._service()
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='store_valid_generation',
            )

        def reject_snapshot_generation(*, market_date, snapshots, **_kwargs):
            return {
                'schema_version': 'persisted_decider_generation_validation_v1',
                'market_date': str(market_date),
                'valid_snapshot_ids': [],
                'invalid_snapshot_ids': [int(snapshot.id) for snapshot in snapshots],
                'validations': [
                    {
                        'snapshot_id': int(snapshot.id),
                        'symbol': snapshot.symbol,
                        'agent_name': snapshot.agent_name,
                        'status': 'invalid',
                        'reason': 'durable_decider_inputs_changed',
                    }
                    for snapshot in snapshots
                ],
                'generation_fingerprint': f'test-snapshot-generation:invalid:{snapshot_id}',
            }

        self.snapshot_generation_mock.side_effect = reject_snapshot_generation
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='generation_changed',
            )

        item = next(
            row
            for row in refreshed['items']
            if row['account_reference'] == self.account_reference
            and row['symbol'] == '005930'
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_PLANNED)
        self.assertEqual(item['decision_snapshot_id'], snapshot_id)
        self.assertEqual(
            [reason['code'] for reason in item['validation']['blocking_reasons']],
            ['decision_input_generation_changed'],
        )

    def test_next_open_refresh_revalidates_policy_for_target_trade_date(self) -> None:
        self._seed_short_term_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='target_policy_generation',
            )

        self.assertTrue(self.snapshot_generation_mock.call_args_list)
        self.assertTrue(
            all(
                call.kwargs['policy_context_as_of_date']
                == self.target_trade_date
                for call in self.snapshot_generation_mock.call_args_list
            )
        )

    def test_preopen_policy_rebind_regenerates_and_rebinds_latest_snapshot(
        self,
    ) -> None:
        stale_snapshot_id = self._seed_short_term_snapshot(
            symbol='005930',
            decision_run_id='short-run-stale-policy',
        )
        rebound_snapshot_id: int | None = None

        def coordinate_policy_rebind(*, target_trade_date):
            nonlocal rebound_snapshot_id
            self.assertEqual(target_trade_date, self.target_trade_date)
            rebound_snapshot_id = self._seed_short_term_snapshot(
                symbol='005930',
                decision_run_id='short-run-rebound-policy',
                feedback_received_at=datetime(
                    2026,
                    4,
                    29,
                    6,
                    5,
                    tzinfo=timezone.utc,
                ),
            )
            return {'status': 'completed', 'reason': 'test_rebound'}

        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
            weekly_policy_rebind_coordinator=coordinate_policy_rebind,
        )
        validation_calls = 0

        def policy_generation_validation(*, market_date, snapshots, **_kwargs):
            nonlocal validation_calls
            validation_calls += 1
            snapshot_ids = [int(snapshot.id) for snapshot in snapshots]
            if validation_calls == 1:
                self.assertEqual(snapshot_ids, [stale_snapshot_id])
                return {
                    'schema_version': (
                        'persisted_decider_generation_validation_v1'
                    ),
                    'market_date': market_date.isoformat(),
                    'valid_snapshot_ids': [],
                    'invalid_snapshot_ids': snapshot_ids,
                    'validations': [
                        {
                            'snapshot_id': stale_snapshot_id,
                            'symbol': '005930',
                            'agent_name': 'short-term-decider',
                            'status': 'invalid',
                            'reason': 'durable_decider_inputs_changed',
                            'details': {
                                'reason': (
                                    'decider_inputs_changed_during_dispatch'
                                ),
                                'reasons': [
                                    {'code': 'policy_context_changed'}
                                ],
                            },
                        }
                    ],
                    'generation_fingerprint': 'test-policy-stale',
                }
            return {
                'schema_version': (
                    'persisted_decider_generation_validation_v1'
                ),
                'market_date': market_date.isoformat(),
                'valid_snapshot_ids': snapshot_ids,
                'invalid_snapshot_ids': [],
                'validations': [
                    {
                        'snapshot_id': snapshot_id,
                        'symbol': '005930',
                        'agent_name': 'short-term-decider',
                        'status': 'valid',
                        'reason': 'durable_decider_inputs_unchanged',
                    }
                    for snapshot_id in snapshot_ids
                ],
                'generation_fingerprint': 'test-policy-rebound',
            }

        self.snapshot_generation_mock.side_effect = (
            policy_generation_validation
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='preopen_scheduler',
            )

        self.assertIsNotNone(rebound_snapshot_id)
        self.assertEqual(
            refreshed['weekly_policy_rebind']['status'],
            'completed',
        )
        item = next(
            item
            for item in refreshed['items']
            if item['symbol'] == '005930'
            and item['account_reference'] == self.account_reference
        )
        self.assertEqual(item['decision_snapshot_id'], rebound_snapshot_id)
        self.assertNotEqual(item['decision_snapshot_id'], stale_snapshot_id)

    def test_feedback_active_watch_excludes_same_generation_and_blocked_rows(self) -> None:
        self._seed_snapshot(symbol='005930')
        service = self._service()
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='store_plan_row',
            )

        with session_scope() as session:
            row = session.execute(
                select(SignalDeciderExecutionPlanItem).where(
                    SignalDeciderExecutionPlanItem.account_reference
                    == self.account_reference,
                    SignalDeciderExecutionPlanItem.symbol == '005930',
                )
            ).scalar_one()
            row.eligibility_status = ELIGIBILITY_MONITOR_CANDIDATE
            row.execution_status = EXECUTION_STATUS_AWAITING_TRIGGER
            row.source_market_date = self.market_date

        same_generation_reasons: dict[str, list[dict]] = {}
        same_generation = _load_active_watch_reasons(
            market_date=self.market_date,
            symbols=['005930'],
            reasons_by_symbol=same_generation_reasons,
        )
        self.assertEqual(same_generation['matched_rows'], 0)
        self.assertEqual(same_generation_reasons, {})

        with session_scope() as session:
            row = session.execute(
                select(SignalDeciderExecutionPlanItem).where(
                    SignalDeciderExecutionPlanItem.account_reference
                    == self.account_reference,
                    SignalDeciderExecutionPlanItem.symbol == '005930',
                )
            ).scalar_one()
            row.source_market_date = self.market_date - timedelta(days=1)

        prior_generation_reasons: dict[str, list[dict]] = {}
        prior_generation = _load_active_watch_reasons(
            market_date=self.market_date,
            symbols=['005930'],
            reasons_by_symbol=prior_generation_reasons,
        )
        self.assertEqual(prior_generation['matched_rows'], 1)
        self.assertEqual(
            prior_generation_reasons['005930'][0]['code'],
            'active_exec_watch_item',
        )

        with session_scope() as session:
            row = session.execute(
                select(SignalDeciderExecutionPlanItem).where(
                    SignalDeciderExecutionPlanItem.account_reference
                    == self.account_reference,
                    SignalDeciderExecutionPlanItem.symbol == '005930',
                )
            ).scalar_one()
            row.eligibility_status = ELIGIBILITY_BLOCKED

        blocked_reasons: dict[str, list[dict]] = {}
        blocked = _load_active_watch_reasons(
            market_date=self.market_date,
            symbols=['005930'],
            reasons_by_symbol=blocked_reasons,
        )
        self.assertEqual(blocked['matched_rows'], 0)
        self.assertEqual(blocked_reasons, {})

    def test_snapshot_scope_selection_hydrates_only_selected_payloads(self) -> None:
        older_snapshot_id = self._seed_snapshot(
            symbol='005930',
            decision_run_id='scope-projection-older',
            feedback_received_at=datetime(
                2026, 4, 29, 5, 0, tzinfo=timezone.utc
            ),
        )
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            decision_run_id='scope-projection-selected',
            feedback_received_at=datetime(
                2026, 4, 29, 6, 0, tzinfo=timezone.utc
            ),
        )
        service = self._service()
        statements: list[tuple[str, object]] = []

        def record_statement(
            _connection,
            _cursor,
            statement,
            _parameters,
            _context,
            _executemany,
        ) -> None:
            if 'FROM signal_decider_decision_snapshots' in statement:
                statements.append((statement, _parameters))

        event.listen(engine, 'before_cursor_execute', record_statement)
        try:
            state = service._load_latest_decider_scope_state(
                source_market_date=self.market_date,
                target_trade_date=self.target_trade_date,
            )
        finally:
            event.remove(engine, 'before_cursor_execute', record_statement)

        selected = state['selected_by_key'][('005930', 'signal-decider')]
        self.assertEqual(selected.id, snapshot_id)
        self.assertIsInstance(selected.supporting_evidence_payload, (dict, list))
        metadata_queries = [
            (statement, parameters)
            for statement, parameters in statements
            if 'market_date' in statement and 'id IN' not in statement
        ]
        hydration_queries = [
            (statement, parameters)
            for statement, parameters in statements
            if 'id IN' in statement
        ]
        self.assertEqual(len(metadata_queries), 1)
        self.assertNotIn(
            'supporting_evidence_payload',
            metadata_queries[0][0],
        )
        self.assertEqual(len(hydration_queries), 1)
        self.assertIn(
            'supporting_evidence_payload',
            hydration_queries[0][0],
        )
        hydration_parameters = hydration_queries[0][1]
        self.assertIsInstance(hydration_parameters, dict)
        hydrated_ids = {
            int(value)
            for value in hydration_parameters.values()
            if isinstance(value, int)
        }
        self.assertIn(snapshot_id, hydrated_ids)
        self.assertNotIn(older_snapshot_id, hydrated_ids)

    def test_refresh_revokes_terminal_buy_when_account_route_is_removed(self) -> None:
        self._seed_snapshot(symbol='005930')
        service = self._service()
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')
        self._mark_row_as_handed_off()
        settings.signal_decider_next_open_account_targets = ''

        refreshed = service.refresh_plan_items(
            target_trade_date=self.target_trade_date,
            trigger='account_route_removed',
        )
        item = next(
            row for row in refreshed['items']
            if row['account_reference'] == self.account_reference and row['symbol'] == '005930'
        )
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_REVOCATION_PENDING)
        self.assertEqual(item['submission']['revocation']['reason_code'], 'account_route_removed')
        self.assertTrue(
            item['submission']['revocation']['replacement_decision_snapshot_id'].startswith(
                'observation:'
            )
        )

        self._ack_pending_revocation(service=service, item=item)
        revoked = service.list_plan_items(target_trade_date=self.target_trade_date)['items'][0]
        self.assertEqual(revoked['execution_status'], EXECUTION_STATUS_REVOKED)

    def test_refresh_revokes_and_replans_terminal_buy_when_policy_budget_changes(self) -> None:
        self._seed_snapshot(symbol='005930')
        service = self._service()
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(target_trade_date=self.target_trade_date, trigger='test')
        self._mark_row_as_handed_off()
        settings.signal_decider_next_open_account_targets = (
            f'Main={self.account_reference}@900000'
        )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='policy_budget_changed',
            )
        item = next(
            row for row in refreshed['items']
            if row['account_reference'] == self.account_reference and row['symbol'] == '005930'
        )
        self.assertEqual(item['execution_status'], EXECUTION_STATUS_REVOCATION_PENDING)
        revocation = item['submission']['revocation']
        self.assertEqual(revocation['reason_code'], 'policy_scope_changed')
        self.assertTrue(revocation['replacement_actionable'])
        self.assertTrue(
            revocation['replacement_decision_snapshot_id'].startswith(
                'observation:policy_scope_changed:'
            )
        )

        self._ack_pending_revocation(service=service, item=item)
        acknowledged = service.list_plan_items(
            target_trade_date=self.target_trade_date,
        )['items'][0]
        self.assertEqual(acknowledged['execution_status'], EXECUTION_STATUS_PLANNED)

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            rebound = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='policy_revocation_ack',
            )['items'][0]
        self.assertEqual(Decimal(rebound['allocation_budget_krw']), Decimal('900000'))
        self.assertNotIn('exec_dispatch', rebound['submission'])

    def test_dispatch_rejects_regressed_agent_context_authority(self) -> None:
        self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        stored_context = {
            'schema_version': 'agent_context_completeness_v1',
            'source_market_date': self.market_date.isoformat(),
            'candidate_symbols': ['005930'],
            'candidate_set_basis': 'latest_signal_decider_snapshots',
            'status': 'complete',
            'cohort_status': 'complete',
            'has_incomplete_agent_context': False,
            'candidate_set_definitive': True,
            'authority_fingerprint': 'stored-complete-authority',
            'latest_run': {'run_id': 'stored-parent', 'status': 'completed'},
            'failure_count': 0,
            'failure_groups': [],
        }
        with (
            patch.object(
                service,
                '_build_agent_context_completeness_context',
                return_value=stored_context,
            ),
            patch.object(
                service,
                '_build_agent_context_completeness_from_state',
                return_value=stored_context,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='store_complete_agent_context',
            )
        self._mark_row_as_handed_off()

        with session_scope() as session:
            row = (
                session.query(SignalDeciderExecutionPlanItem)
                .filter(
                    SignalDeciderExecutionPlanItem.account_reference
                    == self.account_reference,
                    SignalDeciderExecutionPlanItem.symbol == '005930',
                )
                .one()
            )
            expected_row_bindings = {
                int(row.id): {
                    'decision_snapshot_id': int(row.decision_snapshot_id),
                    'row_revision_fingerprint': (
                        _execution_plan_row_authority_fingerprint(row)
                    ),
                }
            }

        current_contexts = [
            {
                **stored_context,
                'authority_fingerprint': 'new-complete-authority',
                'latest_run': {'run_id': 'new-parent', 'status': 'completed'},
            },
            {
                **stored_context,
                'status': 'incomplete',
                'cohort_status': 'incomplete',
                'has_incomplete_agent_context': True,
                'candidate_set_definitive': False,
                'authority_fingerprint': 'new-running-authority',
                'latest_run': {'run_id': 'new-parent', 'status': 'running'},
            },
        ]
        for current_context in current_contexts:
            with self.subTest(
                status=current_context['status'],
                authority_fingerprint=current_context['authority_fingerprint'],
            ):
                with (
                    patch.object(
                        service,
                        '_build_agent_context_completeness_context',
                        return_value=current_context,
                    ),
                    patch.object(
                        service,
                        '_build_agent_context_completeness_from_state',
                        return_value=current_context,
                    ),
                ):
                    generation = service.inspect_dispatch_authority_generation(
                        target_trade_date=self.target_trade_date,
                        expected_row_bindings=expected_row_bindings,
                    )

                self.assertEqual(generation['status'], 'invalid')
                self.assertTrue(generation['issues'])
                self.assertEqual(
                    generation['issues'][0]['reason_code'],
                    'agent_context_authority_changed',
                )
                self.assertEqual(
                    generation['issues'][0]['replacement_action'],
                    'reject',
                )

    def test_dispatch_compares_row_candidate_agent_context_authority(self) -> None:
        self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        candidate_context = {
            'schema_version': 'agent_context_completeness_v1',
            'source_market_date': self.market_date.isoformat(),
            'candidate_symbols': ['005930'],
            'decision_agent_name': 'signal-decider',
            'candidate_set_basis': 'latest_signal_decider_snapshots',
            'status': 'complete',
            'cohort_status': 'complete',
            'has_incomplete_agent_context': False,
            'candidate_set_definitive': True,
            'authority_fingerprint': 'candidate-authority',
            'latest_run': {'run_id': 'parent', 'status': 'completed'},
            'failure_count': 0,
            'failure_groups': [],
        }

        def cohort_context(global_fingerprint: str) -> dict:
            return {
                **candidate_context,
                'candidate_symbols': ['005930', '000660'],
                'authority_fingerprint': global_fingerprint,
                '_candidate_contexts_by_key': {
                    ('005930', 'signal-decider'): copy.deepcopy(
                        candidate_context
                    ),
                },
            }

        with (
            patch.object(
                service,
                '_build_agent_context_completeness_context',
                return_value=cohort_context('stored-global-authority'),
            ),
            patch.object(
                service,
                '_build_agent_context_completeness_from_state',
                return_value=cohort_context('stored-global-authority'),
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='store_candidate_scoped_agent_context',
            )

        with session_scope() as session:
            row = (
                session.query(SignalDeciderExecutionPlanItem)
                .filter(
                    SignalDeciderExecutionPlanItem.account_reference
                    == self.account_reference,
                    SignalDeciderExecutionPlanItem.symbol == '005930',
                )
                .one()
            )
            expected_row_bindings = {
                int(row.id): {
                    'decision_snapshot_id': int(row.decision_snapshot_id),
                    'row_revision_fingerprint': (
                        _execution_plan_row_authority_fingerprint(row)
                    ),
                }
            }

        with patch.object(
            service,
            '_build_agent_context_completeness_from_state',
            return_value=cohort_context('different-global-authority'),
        ):
            generation = service.inspect_dispatch_authority_generation(
                target_trade_date=self.target_trade_date,
                expected_row_bindings=expected_row_bindings,
            )

        self.assertEqual(generation['status'], 'valid')
        self.assertEqual(generation['issues'], [])

    def test_terminal_buy_revokes_when_agent_context_authority_regresses(self) -> None:
        self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        stored_context = {
            'schema_version': 'agent_context_completeness_v1',
            'source_market_date': self.market_date.isoformat(),
            'candidate_symbols': ['005930'],
            'candidate_set_basis': 'latest_signal_decider_snapshots',
            'status': 'complete',
            'cohort_status': 'complete',
            'has_incomplete_agent_context': False,
            'candidate_set_definitive': True,
            'authority_fingerprint': 'stored-complete-authority',
            'latest_run': {'run_id': 'stored-parent', 'status': 'completed'},
            'failure_count': 0,
            'failure_groups': [],
        }
        with (
            patch.object(
                service,
                '_build_agent_context_completeness_context',
                return_value=stored_context,
            ),
            patch.object(
                service,
                '_build_agent_context_completeness_from_state',
                return_value=stored_context,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='store_complete_agent_context',
            )
        self._mark_row_as_handed_off()

        regressed_context = {
            **stored_context,
            'status': 'incomplete',
            'cohort_status': 'incomplete',
            'has_incomplete_agent_context': True,
            'candidate_set_definitive': False,
            'authority_fingerprint': 'new-running-authority',
            'latest_run': {'run_id': 'new-parent', 'status': 'running'},
        }
        with (
            patch.object(
                service,
                '_build_agent_context_completeness_context',
                return_value=regressed_context,
            ),
            patch.object(
                service,
                '_build_agent_context_completeness_from_state',
                return_value=regressed_context,
            ),
            patch(
                'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
            ),
        ):
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='agent_context_regressed',
            )

        item = next(
            row
            for row in refreshed['items']
            if row['account_reference'] == self.account_reference
            and row['symbol'] == '005930'
        )
        self.assertEqual(
            item['execution_status'],
            EXECUTION_STATUS_REVOCATION_PENDING,
        )
        self.assertEqual(
            item['submission']['revocation']['reason_code'],
            'agent_context_authority_changed',
        )

    def test_terminal_buy_revokes_when_bound_decision_policy_is_retired(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='store_active_policy_authority',
            )
        self._mark_row_as_handed_off()
        with session_scope() as session:
            policy = session.execute(
                select(SignalDeciderPolicyVersion).where(
                    SignalDeciderPolicyVersion.policy_version
                    == self.policy_version
                )
            ).scalar_one()
            policy.status = 'retired'
            policy.retired_at = datetime(
                2026, 4, 29, 7, 0, tzinfo=timezone.utc
            )

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='policy_retired_after_handoff',
            )

        item = refreshed['items'][0]
        self.assertEqual(
            item['execution_status'],
            EXECUTION_STATUS_REVOCATION_PENDING,
        )
        self.assertEqual(
            item['submission']['revocation']['reason_code'],
            'policy_scope_changed',
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)

    def test_terminal_buy_revokes_when_active_policy_bundle_changes(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='store_policy_bundle_authority',
            )
        self._mark_row_as_handed_off()

        with session_scope() as session:
            policy = session.execute(
                select(SignalDeciderPolicyVersion).where(
                    SignalDeciderPolicyVersion.policy_version
                    == self.policy_version
                )
            ).scalar_one()
            policy.rule_bundle_payload = {
                'schema_version': 'signal_decider_policy_bundle_v1',
                'change_set': [{'rule': 'minimum_confidence', 'value': 8}],
            }

        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='policy_bundle_changed_after_handoff',
            )

        item = refreshed['items'][0]
        self.assertEqual(
            item['execution_status'],
            EXECUTION_STATUS_REVOCATION_PENDING,
        )
        self.assertEqual(
            item['submission']['revocation']['reason_code'],
            'policy_scope_changed',
        )
        self.assertEqual(item['eligibility_status'], ELIGIBILITY_BLOCKED)

    def test_dispatch_generation_rejects_retired_decision_policy(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='store_active_policy_generation',
            )
        with session_scope() as session:
            row = session.execute(
                select(SignalDeciderExecutionPlanItem).where(
                    SignalDeciderExecutionPlanItem.account_reference
                    == self.account_reference,
                    SignalDeciderExecutionPlanItem.symbol == '005930',
                )
            ).scalar_one()
            expected_row_bindings = {
                int(row.id): {
                    'decision_snapshot_id': int(row.decision_snapshot_id),
                    'row_revision_fingerprint': (
                        _execution_plan_row_authority_fingerprint(row)
                    ),
                }
            }
            policy = session.execute(
                select(SignalDeciderPolicyVersion).where(
                    SignalDeciderPolicyVersion.policy_version
                    == self.policy_version
                )
            ).scalar_one()
            policy.status = 'retired'
            policy.retired_at = datetime(
                2026, 4, 29, 7, 0, tzinfo=timezone.utc
            )

        generation = service.inspect_dispatch_authority_generation(
            target_trade_date=self.target_trade_date,
            expected_row_bindings=expected_row_bindings,
        )

        self.assertEqual(generation['status'], 'invalid')
        self.assertEqual(generation['reason_code'], 'policy_scope_changed')
        self.assertEqual(
            generation['issues'][0]['reason_code'],
            'policy_scope_changed',
        )

    def test_dispatch_generation_rejects_changed_durable_decision_inputs(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='store_durable_generation',
            )
        with session_scope() as session:
            row = session.execute(
                select(SignalDeciderExecutionPlanItem).where(
                    SignalDeciderExecutionPlanItem.account_reference
                    == self.account_reference,
                    SignalDeciderExecutionPlanItem.symbol == '005930',
                )
            ).scalar_one()
            expected_row_bindings = {
                int(row.id): {
                    'decision_snapshot_id': int(row.decision_snapshot_id),
                    'row_revision_fingerprint': (
                        _execution_plan_row_authority_fingerprint(row)
                    ),
                }
            }

        self.snapshot_generation_mock.side_effect = None
        self.snapshot_generation_mock.return_value = {
            'schema_version': 'persisted_decider_generation_validation_v1',
            'market_date': self.market_date.isoformat(),
            'valid_snapshot_ids': [],
            'invalid_snapshot_ids': [snapshot_id],
            'validations': [
                {
                    'snapshot_id': snapshot_id,
                    'symbol': '005930',
                    'agent_name': 'signal-decider',
                    'status': 'invalid',
                    'reason': 'durable_decider_inputs_changed',
                }
            ],
            'generation_fingerprint': 'test-snapshot-generation:changed',
        }

        generation = service.inspect_dispatch_authority_generation(
            target_trade_date=self.target_trade_date,
            expected_row_bindings=expected_row_bindings,
        )

        self.assertEqual(generation['status'], 'invalid')
        self.assertEqual(
            generation['reason_code'],
            'decision_input_generation_changed',
        )
        self.assertFalse(generation['replacement_actionable'])
        self.assertIs(
            self.snapshot_generation_mock.call_args.kwargs.get(
                'full_source_revalidation_actionable_only'
            ),
            True,
        )

    def test_dispatch_generation_rejects_snapshot_observed_at_target_open(
        self,
    ) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        snapshot_id = self._seed_snapshot(
            symbol='005930',
            feedback_received_at=datetime(
                2026,
                4,
                29,
                23,
                59,
                59,
                tzinfo=timezone.utc,
            ),
        )
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[
                {'trade_date': '2026-04-29', 'close_price': 50000}
            ],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='store_preopen_generation',
            )
        with session_scope() as session:
            row = session.execute(
                select(SignalDeciderExecutionPlanItem).where(
                    SignalDeciderExecutionPlanItem.account_reference
                    == self.account_reference,
                    SignalDeciderExecutionPlanItem.symbol == '005930',
                )
            ).scalar_one()
            expected_row_bindings = {
                int(row.id): {
                    'decision_snapshot_id': int(row.decision_snapshot_id),
                    'row_revision_fingerprint': (
                        _execution_plan_row_authority_fingerprint(row)
                    ),
                }
            }
            snapshot = session.get(
                SignalDeciderDecisionSnapshot,
                snapshot_id,
            )
            snapshot.feedback_received_at = datetime(
                2026,
                4,
                30,
                0,
                0,
                tzinfo=timezone.utc,
            )

        generation = service.inspect_dispatch_authority_generation(
            target_trade_date=self.target_trade_date,
            expected_row_bindings=expected_row_bindings,
        )

        self.assertEqual(generation['status'], 'invalid')
        self.assertEqual(
            generation['reason_code'],
            'decision_snapshot_after_target_open',
        )
        self.assertFalse(generation['replacement_actionable'])

    def test_revoked_buy_recovers_after_agent_context_becomes_complete_again(self) -> None:
        settings.signal_decider_exec_integration_mode = 'dispatch'
        self._seed_snapshot(symbol='005930')
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        initial_context = {
            'schema_version': 'agent_context_completeness_v1',
            'source_market_date': self.market_date.isoformat(),
            'candidate_symbols': ['005930'],
            'candidate_set_basis': 'latest_signal_decider_snapshots',
            'status': 'complete',
            'cohort_status': 'complete',
            'has_incomplete_agent_context': False,
            'candidate_set_definitive': True,
            'authority_fingerprint': 'initial-complete-authority',
            'latest_run': {'run_id': 'initial-parent', 'status': 'completed'},
            'failure_count': 0,
            'failure_groups': [],
        }

        def refresh_with_context(context: dict, trigger: str) -> dict:
            with (
                patch.object(
                    service,
                    '_build_agent_context_completeness_context',
                    return_value=context,
                ),
                patch.object(
                    service,
                    '_build_agent_context_completeness_from_state',
                    return_value=context,
                ),
                patch(
                    'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
                    return_value=[
                        {'trade_date': '2026-04-29', 'close_price': 50000}
                    ],
                ),
            ):
                return service.refresh_plan_items(
                    target_trade_date=self.target_trade_date,
                    trigger=trigger,
                )['items'][0]

        refresh_with_context(initial_context, 'store_initial_context')
        self._mark_row_as_handed_off()
        regressed_context = {
            **initial_context,
            'status': 'incomplete',
            'cohort_status': 'incomplete',
            'has_incomplete_agent_context': True,
            'candidate_set_definitive': False,
            'authority_fingerprint': 'running-authority',
            'latest_run': {'run_id': 'running-parent', 'status': 'running'},
        }
        pending = refresh_with_context(
            regressed_context,
            'agent_context_temporarily_incomplete',
        )
        self.assertEqual(
            pending['execution_status'],
            EXECUTION_STATUS_REVOCATION_PENDING,
        )
        self._ack_pending_revocation(service=service, item=pending)
        revoked = service.list_plan_items(
            target_trade_date=self.target_trade_date,
        )['items'][0]
        self.assertEqual(revoked['execution_status'], EXECUTION_STATUS_REVOKED)

        recovered_context = {
            **initial_context,
            'authority_fingerprint': 'recovered-complete-authority',
            'latest_run': {'run_id': 'recovered-parent', 'status': 'completed'},
        }
        recovered = refresh_with_context(
            recovered_context,
            'agent_context_recovered',
        )

        self.assertEqual(recovered['eligibility_status'], ELIGIBILITY_ELIGIBLE)
        self.assertEqual(recovered['execution_status'], EXECUTION_STATUS_PLANNED)
        self.assertNotIn('exec_dispatch', recovered['submission'])
        self.assertEqual(
            recovered['submission']['revocation']['recovery']['status'],
            'authority_revalidated',
        )

    def test_blocked_pykrx_still_revokes_terminal_buy_removed_by_child_tombstone(
        self,
    ) -> None:
        initial_run = f'pykrx-candidate-{uuid4().hex[:10]}'
        tombstone_run = f'pykrx-tombstone-{uuid4().hex[:10]}'
        self._seed_feedback_run(
            run_id=initial_run,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 5, 0, tzinfo=timezone.utc),
        )
        self._seed_snapshot(symbol='005930', decision_run_id=initial_run)
        service = self._service(
            state='PREOPEN',
            server_time='2026-04-30T08:40:00+09:00',
        )
        with patch(
            'app.orders.next_open_execution.load_daily_bars_for_symbol_range',
            return_value=[{'trade_date': '2026-04-29', 'close_price': 50000}],
        ):
            service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='seed_terminal_buy',
            )
        self._mark_row_as_handed_off()
        self._seed_feedback_run(
            run_id=tombstone_run,
            symbols=['005930'],
            roles=['signal-decider'],
            started_at=datetime(2026, 4, 29, 6, 0, tzinfo=timezone.utc),
            force_recompute=True,
        )
        blocked_preflight = {
            'market_date': self.market_date.isoformat(),
            'status': 'blocked',
            'allowed': False,
            'required_categories': [
                'sector_classification',
                'investor_flow_symbol',
                'short_selling',
            ],
            'failed_categories': ['investor_flow_symbol'],
            'zero_coverage_categories': ['investor_flow_symbol'],
            'category_row_counts': {
                'sector_classification': 1,
                'investor_flow_symbol': 0,
                'short_selling': 1,
            },
        }

        with patch(
            'app.orders.next_open_execution.inspect_pykrx_enrichment_preflight',
            return_value=blocked_preflight,
        ):
            refreshed = service.refresh_plan_items(
                target_trade_date=self.target_trade_date,
                trigger='blocked_pykrx_after_tombstone',
            )

        item = next(
            row
            for row in refreshed['items']
            if row['account_reference'] == self.account_reference
            and row['symbol'] == '005930'
        )
        self.assertEqual(
            item['execution_status'],
            EXECUTION_STATUS_REVOCATION_PENDING,
        )
        self.assertEqual(
            item['submission']['revocation']['reason_code'],
            'candidate_removed',
        )
        self.assertEqual(
            refreshed['summary']['reason'],
            'pykrx_enrichment_preflight_blocked',
        )


class CandidateEnrichmentRepairTests(unittest.TestCase):
    @patch('app.orders.next_open_execution.load_daily_pykrx_enrichment_rows')
    def test_candidate_inspection_rejects_all_zero_investor_payload(
        self,
        load_rows_mock,
    ):
        rows = _usable_candidate_pykrx_rows('005930')
        investor_row = next(
            row for row in rows if row['category'] == 'investor_flow_symbol'
        )
        for metrics in investor_row['payload']['investor_groups'].values():
            metrics.update(
                sell_volume=0,
                buy_volume=0,
                net_volume=0,
                sell_value=0,
                buy_value=0,
                net_value=0,
            )
        load_rows_mock.return_value = rows
        service = SignalDeciderNextOpenExecutionService.__new__(
            SignalDeciderNextOpenExecutionService
        )

        result = service._inspect_candidate_pykrx_enrichment(
            source_market_date=date(2026, 9, 18),
            symbols=['005930'],
            categories=['sector_classification', 'investor_flow_symbol', 'short_selling'],
        )

        self.assertFalse(result['005930']['allowed'])
        self.assertEqual(
            result['005930']['missing_categories'],
            ['investor_flow_symbol'],
        )

    @patch('app.orders.next_open_execution.load_daily_pykrx_enrichment_rows')
    def test_candidate_inspection_rejects_time_sensitive_carry_forward_rows(
        self,
        load_rows_mock,
    ):
        load_rows_mock.return_value = [
            {
                'symbol': '004370',
                'category': 'sector_classification',
                'source': 'pykrx_carry_forward',
                'payload': _usable_candidate_pykrx_rows('004370')[0]['payload'],
            },
            {
                'symbol': '004370',
                'category': 'investor_flow_symbol',
                'source': 'pykrx_carry_forward',
                'payload': _usable_candidate_pykrx_rows('004370')[1]['payload'],
            },
            {
                'symbol': '004370',
                'market': 'KOSPI',
                'category': 'short_selling',
                'source': 'pykrx',
                'payload': {
                    'short_volume': {
                        'short_volume': 1,
                        'total_volume': 10,
                        'short_volume_ratio_pct': 10.0,
                    }
                },
            },
        ]
        service = SignalDeciderNextOpenExecutionService.__new__(
            SignalDeciderNextOpenExecutionService
        )

        result = service._inspect_candidate_pykrx_enrichment(
            source_market_date=date(2026, 9, 18),
            symbols=['004370'],
            categories=[
                'sector_classification',
                'investor_flow_symbol',
                'short_selling',
            ],
        )

        self.assertEqual(
            result['004370']['missing_categories'],
            ['sector_classification', 'investor_flow_symbol'],
        )
        load_rows_mock.assert_called_once_with(
            market_date=date(2026, 9, 18),
            categories=['sector_classification', 'investor_flow_symbol', 'short_selling'],
            symbols=['004370'],
            limit=None,
        )

    @patch('app.orders.next_open_execution.load_daily_pykrx_enrichment_rows')
    def test_candidate_inspection_rejects_unsupported_konex_market(
        self,
        load_rows_mock,
    ):
        investor_group = {
            'sell_volume': 1,
            'buy_volume': 2,
            'net_volume': 1,
            'sell_value': 10,
            'buy_value': 20,
            'net_value': 10,
        }
        load_rows_mock.return_value = [
            {
                'symbol': '900001',
                'market': 'KONEX',
                'category': 'sector_classification',
                'source': 'pykrx',
                'payload': {'sector_name': '테스트'},
            },
            {
                'symbol': '900001',
                'market': 'KONEX',
                'category': 'investor_flow_symbol',
                'source': 'pykrx',
                'payload': {
                    'investor_groups': {
                        group: dict(investor_group)
                        for group in ('개인', '외국인', '기관합계')
                    }
                },
            },
            {
                'symbol': '900001',
                'market': 'KONEX',
                'category': 'short_selling',
                'source': 'pykrx',
                'payload': {
                    'short_volume': {
                        'short_volume': 1,
                        'total_volume': 10,
                        'short_volume_ratio_pct': 10.0,
                    }
                },
            },
        ]
        service = SignalDeciderNextOpenExecutionService.__new__(
            SignalDeciderNextOpenExecutionService
        )

        result = service._inspect_candidate_pykrx_enrichment(
            source_market_date=date(2026, 9, 18),
            symbols=['900001'],
            categories=['sector_classification', 'investor_flow_symbol', 'short_selling'],
        )

        self.assertFalse(result['900001']['allowed'])
        self.assertEqual(result['900001']['market'], 'KONEX')
        self.assertEqual(result['900001']['reason'], 'unsupported_decision_market')

    @patch('app.orders.next_open_execution.load_daily_pykrx_enrichment_rows')
    def test_candidate_inspection_rejects_short_row_without_core_metrics(
        self,
        load_rows_mock,
    ):
        investor_group = {
            'sell_volume': 1,
            'buy_volume': 2,
            'net_volume': 1,
            'sell_value': 10,
            'buy_value': 20,
            'net_value': 10,
        }
        load_rows_mock.return_value = [
            {
                'symbol': '005930',
                'market': 'KOSPI',
                'category': 'sector_classification',
                'source': 'pykrx',
                'payload': {'sector_name': '반도체'},
            },
            {
                'symbol': '005930',
                'market': 'KOSPI',
                'category': 'investor_flow_symbol',
                'source': 'pykrx',
                'payload': {
                    'investor_groups': {
                        group: dict(investor_group)
                        for group in ('개인', '외국인', '기관합계')
                    }
                },
            },
            {
                'symbol': '005930',
                'market': 'KOSPI',
                'category': 'short_selling',
                'source': 'pykrx',
                'payload': {
                    'short_volume': {
                        'short_volume': None,
                        'total_volume': None,
                        'short_volume_ratio_pct': None,
                    }
                },
            },
        ]
        service = SignalDeciderNextOpenExecutionService.__new__(
            SignalDeciderNextOpenExecutionService
        )

        result = service._inspect_candidate_pykrx_enrichment(
            source_market_date=date(2026, 9, 18),
            symbols=['005930'],
            categories=['sector_classification', 'investor_flow_symbol', 'short_selling'],
        )

        self.assertFalse(result['005930']['allowed'])
        self.assertEqual(result['005930']['missing_categories'], ['short_selling'])

    @patch('app.eod.pykrx_enrichment.pykrx_enrichment_service')
    def test_repairs_only_missing_candidate_categories_then_reinspects(self, enrichment_service):
        service = SignalDeciderNextOpenExecutionService.__new__(SignalDeciderNextOpenExecutionService)
        service._inspect_candidate_pykrx_enrichment = MagicMock(side_effect=[
            {
                '004370': {
                    'missing_categories': ['investor_flow_symbol', 'short_selling'],
                },
                '005930': {'missing_categories': []},
            },
            {
                '004370': {'missing_categories': []},
                '005930': {'missing_categories': []},
            },
        ])

        result = service._repair_and_inspect_candidate_pykrx_enrichment(
            source_market_date=date(2026, 8, 19),
            symbols=['004370', '005930'],
            categories=['sector_classification', 'investor_flow_symbol', 'short_selling'],
        )

        enrichment_service.collect_for_market_date.assert_called_once_with(
            market_date=date(2026, 8, 19),
            markets=['KOSPI', 'KOSDAQ', 'KONEX'],
            symbols=['004370'],
            categories=['investor_flow_symbol', 'short_selling'],
            allow_kis_candidate_fallback=True,
            point_in_time_recovery=True,
        )
        self.assertEqual(result['004370']['missing_categories'], [])

    @patch('app.eod.pykrx_enrichment.pykrx_enrichment_service')
    def test_prior_date_repair_remains_blocked_without_historical_enrichment(
        self,
        enrichment_service,
    ):
        service = SignalDeciderNextOpenExecutionService.__new__(
            SignalDeciderNextOpenExecutionService
        )
        missing = {
            '004370': {
                'missing_categories': [
                    'investor_flow_symbol',
                    'short_selling',
                ],
                'allowed': False,
            }
        }
        service._inspect_candidate_pykrx_enrichment = MagicMock(
            side_effect=[missing, missing]
        )

        result = service._repair_and_inspect_candidate_pykrx_enrichment(
            source_market_date=date(2026, 9, 11),
            symbols=['004370'],
            categories=['investor_flow_symbol', 'short_selling'],
        )

        enrichment_service.collect_for_market_date.assert_called_once_with(
            market_date=date(2026, 9, 11),
            markets=['KOSPI', 'KOSDAQ', 'KONEX'],
            symbols=['004370'],
            categories=['investor_flow_symbol', 'short_selling'],
            allow_kis_candidate_fallback=True,
            point_in_time_recovery=True,
        )
        self.assertFalse(result['004370']['allowed'])
        self.assertEqual(
            result['004370']['missing_categories'],
            ['investor_flow_symbol', 'short_selling'],
        )


class NextOpenSetupCleanupSafetyTests(unittest.TestCase):
    def test_failed_setup_cleanup_restores_mutated_runtime_settings(self) -> None:
        original_targets = settings.signal_decider_next_open_account_targets
        case = NextOpenExecutionServiceTests(
            methodName='test_previous_trading_day_uses_kis_calendar_helper'
        )

        with patch.object(
            case,
            '_seed_policy_version',
            side_effect=RuntimeError('fixture seed failed'),
        ):
            result = unittest.TestResult()
            case.run(result)

        self.assertEqual(len(result.errors), 1)
        self.assertIn('fixture seed failed', result.errors[0][1])
        self.assertEqual(
            settings.signal_decider_next_open_account_targets,
            original_targets,
        )
