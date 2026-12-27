from __future__ import annotations

import asyncio
from collections import Counter
import copy
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_DOWN
import hashlib
import inspect
import json
import logging
import math
import time
from typing import Any, Callable, Mapping, Sequence
from zoneinfo import ZoneInfo

from sqlalchemy import select, text
from sqlalchemy.exc import OperationalError, SQLAlchemyError
from sqlalchemy.orm import defer

from app.agent_context.read_service import (
    _build_market_open_drive_context,
    _build_market_regime_context,
)
from app.agent_context.decision_input_quality import (
    DECISION_INPUT_QUALITY_SCHEMA_VERSION,
    build_decision_input_quality_envelope,
)
from app.agent_context.eligibility import AGENT_FEEDBACK_SCOPE_REQUESTED
from app.agent_context.feedback_failure_taxonomy import build_failure_groups
from app.agent_context.lease_loss_evidence import lease_loss_child_receipt_matches
from app.agent_context.orchestrator import agent_feedback_orchestrator
from app.agent_context.retry_service import lease_loss_parent_is_reusable
from app.agent_context.roles import (
    DECISION_SUPPORT_AGENT_NAMES,
    SHORT_TERM_DECIDER_AGENT_NAME,
    SIGNAL_DECIDER_AGENT_NAME,
)
from app.agent_context.run_modes import (
    DAILY_RETRY_CYCLE_MODE,
    FEEDBACK_SCOPE_AUTHORITY_COMPLETED_SUMMARY_INTERSECTION,
    FEEDBACK_SCOPE_AUTHORITY_SCHEMA_VERSION,
    FEEDBACK_SCOPE_MODE_BROAD_FEEDBACK_UNIVERSE,
    FEEDBACK_SCOPE_MODE_DECIDER_SCOPE_FAST_PATH,
)
from app.agent_context.run_state_service import agent_context_feedback_run_state_service
from app.agent_context.signal_decider_snapshot_validity import (
    decision_snapshot_observed_at_utc,
    decision_snapshot_target_open_at_utc,
    is_decision_snapshot_pre_target_open,
)
from app.agent_context.weekly_policy_rebind_service import (
    WEEKLY_POLICY_REBIND_SCHEMA_VERSION,
    weekly_policy_rebind_preparation_service,
)
from app.agent_context.signal_decider_loop_service import signal_decider_loop_service
from app.core.settings import settings
from app.db import session_scope
from app.db_models import (
    AgentContextFeedback,
    AgentContextFeedbackFailure,
    AgentContextFeedbackRun,
    BrokerOrder,
    CoreExecBuyAuthorityState,
    CurrentMarketSnapshotCache,
    DailyActionSummary,
    DailyAdvancedValueFactorResult,
    DailyBetaFactorResult,
    DailyCompositeFactorResult,
    DailyLowRiskFactorResult,
    DailyMarketRiskFilterResult,
    DailyMomentumFactorResult,
    DailyPiotroskiFilterResult,
    DailyPriceBar,
    DailyPriceContext,
    DailyPykrxEnrichmentRow,
    DailyQualityFactorResult,
    DailySignalFeature,
    DailyTechnicalSnapshot,
    DailyUnifiedValueFactorResult,
    DailyValueFactorResult,
    DartDisclosureEvent,
    DartFundamentalsHighlight,
    DartFundamentalsRow,
    DartFundamentalsSnapshot,
    EODCollectionRun,
    ExternalNewsItem,
    ExternalNewsItemClassification,
    ExternalNewsItemSymbol,
    MacroContextObservation,
    OrderRequest,
    SignalDeciderDecisionSnapshot,
    SignalDeciderEvaluation,
    SignalDeciderExecutionPlanItem,
    SignalDeciderPolicyVersion,
    SignalDeciderRealizedOutcome,
    Symbol,
)
from app.eod.pykrx_enrichment_gate import (
    REQUIRED_EXEC_DECIDER_PYKRX_ENRICHMENT_CATEGORIES,
    inspect_pykrx_enrichment_preflight,
)
from app.eod.pykrx_enrichment import is_decision_usable_pykrx_enrichment_row
from app.market.clock import MarketState, async_get_market_state, get_market_state
from app.market.symbol_codes import is_canonical_krx_short_code
from app.market.snapshot import market_snapshot_service
from app.market.session import (
    CALENDAR_SOURCE_EXCHANGE_CALENDARS,
    CALENDAR_SOURCE_STATUS_FALLBACK,
    CALENDAR_SOURCE_STATUS_MISSING_DATE,
    CALENDAR_SOURCE_STATUS_UNAVAILABLE,
    async_next_krx_open_date_on_or_after,
    async_previous_krx_trading_date,
    next_krx_open_date_on_or_after,
    previous_krx_trading_date,
)
from app.market_data_store import (
    load_current_market_snapshot_context,
    load_daily_bars_for_symbol_range,
    load_daily_pykrx_enrichment_rows,
)
from app.orders.account_scope import parse_kis_account_reference
from app.orders.buy_authority_contract import OBSERVED_ONLY_MARKET_POLICY
from app.orders.signal_entry_policy import MODEL as SIGNAL_REBOUND_MODEL, signal_policy
from app.orders.signal_rebound import load_signal_edges
from app.orders.entry_pattern_entry_score import (
    ENTRY_SELECTION_POLICY_FINGERPRINT, resolve_snapshot_entry_selection, uses_individual_wait_score,
)
from app.orders.execution_handoff_contract import (
    EXECUTION_HANDOFF_CONTRACT_VERSION,
    EXECUTION_REVOCATION_CAPABILITY,
    EXECUTION_REVOCATION_SCHEMA_VERSION,
    serialize_execution_revocation_payload,
    validate_execution_revocation_ack,
)
from app.orders.signal_decider_execution_outcomes import (
    EXECUTION_STATUS_WATCH_EXPIRED,
    signal_decider_execution_outcome_service,
)
from app.orders.signal_decider_performance_gates import (
    SHORT_TERM_MIN_REWARD_RISK_RATIO,
    evaluate_next_open_performance_gate,
)
from app.orders.service import (
    TradingOrderPendingSubmissionError,
    TradingOrderRejectedError,
    TradingOrderService,
    TradingOrderUpstreamError,
    TradingOrderValidationError,
    trading_order_service,
)
from app.orders.store import load_broker_order, load_order_request

# Exec enforces this for intraday_watch_buy in monitoring and again at
# broker submission (SHORT_TERM_LIVE_MIN_NET_REWARD_RISK, both KRX roles).
_EXEC_LIVE_WATCH_MIN_NET_REWARD_RISK = Decimal('1.80')
EXECUTION_WINDOW_NEXT_OPEN = 'next_open'
ELIGIBILITY_ELIGIBLE = 'eligible'
ELIGIBILITY_BLOCKED = 'blocked'
ELIGIBILITY_MONITOR_CANDIDATE = 'monitor_candidate'
EXECUTION_STATUS_PLANNED = 'planned'
EXECUTION_STATUS_AWAITING_TRIGGER = 'awaiting_trigger'
EXECUTION_STATUS_DRY_RUN = 'dry_run'
EXECUTION_STATUS_SUBMITTED = 'submitted'
EXECUTION_STATUS_SUBMIT_FAILED = 'submit_failed'
EXECUTION_STATUS_DELEGATED_FOR_EXEC_AGENT_SIZING = 'delegated_for_exec_agent_sizing'
EXECUTION_STATUS_DISPATCH_PENDING_REMOTE_ACK = 'dispatch_pending_remote_ack'
EXECUTION_STATUS_REVOCATION_PENDING = 'revocation_pending'
EXECUTION_STATUS_REVOCATION_MANUAL_REVIEW = 'revocation_manual_review'
EXECUTION_STATUS_REVOKED = 'revoked'

DECISION_INPUT_QUALITY_BUILDER = (
    'app.agent_context.decision_input_quality.build_decision_input_quality_envelope'
)
EXECUTION_REVISION_HISTORY_LIMIT = 5
TERMINAL_READBACK_PREIMAGE_SCHEMA_VERSION = 'exec_terminal_authority_preimage_v1'
TERMINAL_READBACK_TRACE_FIELDS = (
    'exec_terminal_state_sync', 'handoff_active', 'exec_monitoring_active',
    'exec_agent_approved', 'approval_state', 'exec_agent_reason_code',
)
PLAN_REFRESH_REVISION_RETRY_ATTEMPTS = 6
PLAN_REFRESH_REVISION_RETRY_DELAY_SECONDS = 0.025
PLAN_REFRESH_IDLE_TRANSACTION_TIMEOUT_MIN_MS = 360_000
PLAN_REFRESH_IDLE_TRANSACTION_TIMEOUT_MAX_MS = 1_200_000
# Durable validation performs several bounded reads while the authority lock is
# held.  The idle budget therefore needs process-level headroom, not just one
# query's statement/lock budget.  Keep it finite so abandoned refreshes are
# still reclaimed by PostgreSQL.
PLAN_REFRESH_IDLE_TRANSACTION_TIMEOUT_HEADROOM_MS = 600_000
EXECUTION_REVOCATION_LOCKED_STATUSES = frozenset(
    {
        EXECUTION_STATUS_DISPATCH_PENDING_REMOTE_ACK,
        EXECUTION_STATUS_REVOCATION_PENDING,
        EXECUTION_STATUS_REVOCATION_MANUAL_REVIEW,
    }
)
ORDER_SOURCE = 'signal_decider_next_open'
NEXT_OPEN_COST_EVIDENCE_POLICY_VERSION = 'next_open_cost_evidence_v1'
NEXT_OPEN_PREOPEN_POLICY_FINGERPRINT_VERSION = 'next_open_preopen_policy_v1'
CURRENT_LIVE_MARKET_AUTHORITY_SCHEMA_VERSION = 'current_live_market_buy_authority_v1'
NEXT_OPEN_COMPLETION_MANIFEST_SCHEMA_VERSION = 'next_open_completion_manifest_v1'
STRICT_DECIDER_COMPLETION_SCOPE_PROOF_VERSION = 'stage_completion_scope_v1'
AGENT_FEEDBACK_CHILD_RUN_LINEAGE_SCHEMA_VERSION = (
    'agent_feedback_child_run_lineage_v1'
)
AGENT_FEEDBACK_REUSE_EVIDENCE_SCHEMA_VERSION = (
    'agent_feedback_reuse_evidence_v1'
)
SIGNAL_DECIDER_POLICY_AUTHORITY_SCHEMA_VERSION = (
    'signal_decider_policy_authority_v2'
)
KRX_NEXT_OPEN_MARKETS = frozenset({'KRX', 'KOSPI', 'KOSDAQ', 'KONEX'})
SIGNAL_TRIGGER_ENTRY_PRICE_BASES = frozenset({'trigger_limit'})
SHORT_TERM_ACTIONABLE_ACTIONS = {'scalp_buy_candidate', 'watch_for_trigger'}
SHORT_TERM_GENERIC_ACTION_BY_TACTICAL_ACTION = {
    'scalp_buy_candidate': 'buy',
    'watch_for_trigger': 'monitor_candidate',
    'avoid_chase': 'wait',
    'wait': 'wait',
    'reject': 'reject',
}
SHORT_TERM_HANDOFF_INTENT_BY_TACTICAL_ACTION = {
    'scalp_buy_candidate': 'tactical_buy',
    'watch_for_trigger': 'intraday_watch_buy',
}
SHORT_TERM_MIN_RETURN_PERCENTILE = Decimal('0.60')
SHORT_TERM_HARD_MIN_RETURN_PERCENTILE = Decimal('0.50')
SHORT_TERM_MIN_VOLUME_PERCENTILE = Decimal('0.45')
SHORT_TERM_MIN_RAW_TRADING_VALUE_KRW = Decimal('3000000000')
SHORT_TERM_MIN_BUY_QUALITY_SCORE = Decimal('60')
SHORT_TERM_HARD_MIN_BUY_QUALITY_SCORE = Decimal('50')
# Daily contexts can be captured at slightly different points in the same session.
# Only a material (>1%) same-date divergence is execution-blocking; smaller drift
# remains below this fail-closed boundary until all producers publish a basis flag.
STRUCTURED_CLOSE_MISMATCH_TOLERANCE_BPS = Decimal('100')
SHORT_TERM_RELAXED_DECISION_INPUT_HARD_BLOCK_CODES = frozenset({'source_turnover_missing'})
SHORT_TERM_WATCH_DELEGATED_ENTRY_QUALITY_BLOCK_CODES = frozenset(
    {
        'short_term_downtrend_or_breakdown_block',
        'short_term_ret20_deep_negative_block',
        'short_term_high_atr_weak_trend_block',
        'short_term_high_atr_chase_block',
        'short_term_buy_quality_score_block',
        'short_term_very_weak_relative_strength_block',
        'short_term_liquidity_floor_block',
        'short_term_reward_risk_ratio_block',
        'short_term_scalp_requires_continuation_setup',
    }
)
UNSPECIFIED_ROUTE_ACCOUNT_REFERENCE = 'KIS:00000000-00'
UNSPECIFIED_ROUTE_ACCOUNT_LABEL = 'UNSPECIFIED_ROUTE'
UNSPECIFIED_ROUTE_ACCOUNT_BUDGET_KRW = Decimal('0')
CALENDAR_FALLBACK_STATUSES = {
    CALENDAR_SOURCE_STATUS_FALLBACK,
    CALENDAR_SOURCE_STATUS_MISSING_DATE,
    CALENDAR_SOURCE_STATUS_UNAVAILABLE,
}
# Short-term candidates are no longer blocked when account routing is omitted.
# They still need a concrete row shape for exec routing; this synthetic rail
# is treated as a routing/budget placeholder and does not drive fixed sizing.

logger = logging.getLogger(__name__)
KST = ZoneInfo('Asia/Seoul')


class _PlanRefreshRevisionConflict(RuntimeError):
    pass


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _normalize_strict_decider_completion_authority(
    proof: Mapping[str, Any] | None,
) -> dict[str, Any] | None:
    """Validate the exact parent cohort and decision identities fail closed.

    The daily pipeline proof is intentionally revalidated here instead of
    trusting its caller.  The next-open service is also invoked by schedulers
    and operator endpoints, so its strict mode must remain an independent
    authority boundary.
    """

    if not isinstance(proof, Mapping):
        return None
    payload = dict(proof)
    digest = str(payload.get('proof_digest') or '').strip()
    canonical_payload = {
        str(key): value
        for key, value in payload.items()
        if str(key) != 'proof_digest'
    }
    expected_digest = hashlib.sha256(
        json.dumps(
            canonical_payload,
            sort_keys=True,
            separators=(',', ':'),
            ensure_ascii=True,
        ).encode('utf-8')
    ).hexdigest()
    raw_symbols = payload.get('completed_symbols')
    raw_identities = payload.get('decision_identities')
    parent_run_id = str(payload.get('source_run_id') or '').strip()
    if not (
        payload.get('schema_version')
        == STRICT_DECIDER_COMPLETION_SCOPE_PROOF_VERSION
        and payload.get('kind')
        == 'signal_decider_terminal_progression'
        and digest == expected_digest
        and parent_run_id
        and isinstance(raw_symbols, list)
        and raw_symbols
        and isinstance(raw_identities, list)
    ):
        return None
    symbols = [str(symbol or '').strip().upper() for symbol in raw_symbols]
    if not (
        symbols == raw_symbols
        and symbols == sorted(set(symbols))
        and all(is_canonical_krx_short_code(symbol) for symbol in symbols)
    ):
        return None

    identities_by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for raw_identity in raw_identities:
        if not isinstance(raw_identity, Mapping):
            return None
        identity = dict(raw_identity)
        if set(identity) != {
            'symbol',
            'decision_agent_name',
            'decision_snapshot_id',
            'decision_run_id',
        }:
            return None
        symbol = str(identity.get('symbol') or '').strip().upper()
        decision_agent_name = _normalize_agent_name(
            identity.get('decision_agent_name')
        )
        decision_snapshot_id = identity.get('decision_snapshot_id')
        decision_run_id = str(
            identity.get('decision_run_id') or ''
        ).strip()
        key = (symbol, decision_agent_name)
        if not (
            symbol in symbols
            and decision_agent_name in DECISION_SUPPORT_AGENT_NAMES
            and type(decision_snapshot_id) is int
            and decision_snapshot_id > 0
            and decision_run_id
            and key not in identities_by_key
        ):
            return None
        identities_by_key[key] = {
            'symbol': symbol,
            'decision_agent_name': decision_agent_name,
            'decision_snapshot_id': decision_snapshot_id,
            'decision_run_id': decision_run_id,
        }
    if (
        not identities_by_key
        or {symbol for symbol, _role in identities_by_key} != set(symbols)
    ):
        return None
    identities = sorted(
        identities_by_key.values(),
        key=lambda item: (
            item['symbol'],
            item['decision_agent_name'],
        ),
    )
    if identities != raw_identities:
        return None
    return {
        'parent_run_id': parent_run_id,
        'symbols': symbols,
        'decision_identities': identities,
        'identities_by_key': identities_by_key,
        'proof_digest': digest,
    }


def _parse_aware_datetime(value: Any) -> datetime | None:
    normalized = _normalize_optional_text(value)
    if normalized is None:
        return None
    try:
        parsed = datetime.fromisoformat(normalized.replace('Z', '+00:00'))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed


def _load_projected_decider_feedback_runs(
    *,
    session: Any,
    market_date: date,
) -> list[dict[str, Any]]:
    """Load only run metadata needed to reconstruct decider authority.

    Feedback run payloads also contain large diagnostics and model artifacts.
    Read each JSON document once, then retain only the bounded scope, lineage,
    failure, and reuse fields below.  Extracting every field in PostgreSQL
    repeatedly detoasts and parses the same documents on the authority path.
    """

    rows = session.execute(
        select(
            AgentContextFeedbackRun.id,
            AgentContextFeedbackRun.run_id,
            AgentContextFeedbackRun.market_date,
            AgentContextFeedbackRun.status,
            AgentContextFeedbackRun.symbols_total,
            AgentContextFeedbackRun.completed_count,
            AgentContextFeedbackRun.failed_count,
            AgentContextFeedbackRun.started_at,
            AgentContextFeedbackRun.completed_at,
            AgentContextFeedbackRun.created_at,
            AgentContextFeedbackRun.updated_at,
            AgentContextFeedbackRun.request_payload,
            AgentContextFeedbackRun.summary_payload,
        )
        .where(AgentContextFeedbackRun.market_date == market_date)
        .order_by(
            AgentContextFeedbackRun.started_at.desc(),
            AgentContextFeedbackRun.id.desc(),
        )
    ).mappings().all()

    request_fields = (
        'mode',
        'roles',
        'scope',
        'role_symbol_scopes',
        'requested_symbols',
        'symbols',
        'parent_run_id',
        'force_recompute',
        'child_run_lineage',
        'feedback_scope_mode',
        'fs_div',
        'knowledge_cutoff_at',
        'admission_knowledge_cutoff_at',
        'idempotency_key',
        'scope_authority',
        'source_summary_run_id',
        'source_context_overlay_event_ids',
    )
    summary_fields = (
        'failed_symbols_by_role',
        'reused_symbols_by_role',
        'reused_feedback_evidence_by_role',
    )
    progress_fields = (
        'failed_symbols_by_role',
        'reused_symbols_by_role',
        'reused_feedback_evidence_by_role',
        'completed_feedback_count',
        'computed_feedback_count',
        'reused_feedback_count',
        'failed_items',
    )
    summary_request_fields = (
        'symbols',
        'requested_symbols',
    )

    def projected_fields(
        payload: dict[str, Any],
        fields: Sequence[str],
    ) -> dict[str, Any]:
        return {
            key: payload[key]
            for key in fields
            if key in payload and payload[key] is not None
        }

    rows_by_run_id = {row['run_id']: row for row in rows}
    projected_runs: list[dict[str, Any]] = []
    for row in rows:
        raw_request = (
            row['request_payload']
            if isinstance(row['request_payload'], dict)
            else {}
        )
        raw_summary = (
            row['summary_payload']
            if isinstance(row['summary_payload'], dict)
            else {}
        )
        raw_progress = raw_summary.get('progress_summary')
        if not isinstance(raw_progress, dict):
            raw_progress = {}
        raw_summary_request = raw_summary.get('request')
        if not isinstance(raw_summary_request, dict):
            raw_summary_request = {}

        projected_request = projected_fields(raw_request, request_fields)
        # Only an absent flag can take its legacy default. Keep explicit nulls.
        for flag in ('reuse_existing', 'point_in_time_recovery'):
            if flag in raw_request:
                projected_request[flag] = raw_request[flag]
        projected_summary = projected_fields(raw_summary, summary_fields)
        projected_progress = projected_fields(raw_progress, progress_fields)
        projected_summary_request = projected_fields(
            raw_summary_request,
            summary_request_fields,
        )
        if projected_progress:
            projected_summary['progress_summary'] = projected_progress
        if projected_summary_request:
            projected_summary['request'] = projected_summary_request
        projected_runs.append(
            {
                'id': row['id'],
                'run_id': row['run_id'],
                'market_date': row['market_date'],
                'status': row['status'],
                'symbols_total': row['symbols_total'],
                'completed_count': row['completed_count'],
                'failed_count': row['failed_count'],
                'request_payload': projected_request,
                'summary_payload': projected_summary,
                'verified_lease_loss': (
                    row['status'] == 'abandoned'
                    and raw_request.get('mode') == DAILY_RETRY_CYCLE_MODE
                    and isinstance(raw_summary.get('admission_lease_loss'), dict)
                    and lease_loss_parent_is_reusable(
                        row, market_date=market_date, rows_by_run_id=rows_by_run_id,
                    )
                ),
                'started_at': row['started_at'],
                'completed_at': row['completed_at'],
                'created_at': row['created_at'],
                'updated_at': row['updated_at'],
            }
        )
    return projected_runs


def _normalize_date(value: str | date | None, *, default: date) -> date:
    if value is None:
        return default
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def _normalize_optional_text(value: Any) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip()
    return normalized or None


def _normalize_action(value: Any) -> str:
    normalized = _normalize_optional_text(value)
    return normalized.lower() if normalized else 'wait'


def _normalize_agent_name(value: Any) -> str:
    normalized = _normalize_optional_text(value)
    return normalized.lower() if normalized else SIGNAL_DECIDER_AGENT_NAME


def _to_decimal(value: Any) -> Decimal | None:
    if value is None or value == '':
        return None
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    try:
        parsed = Decimal(str(value))
        return parsed if parsed.is_finite() else None
    except (InvalidOperation, ValueError):
        return None


def _decimal_to_float(value: Decimal | None) -> float | None:
    if value is None or not value.is_finite():
        return None
    try:
        rendered = float(value)
    except (OverflowError, ValueError):
        return None
    return rendered if math.isfinite(rendered) else None


def _decimal_to_text(value: Decimal | None) -> str | None:
    if value is None or not value.is_finite():
        return None
    return format(value, 'f')


def _to_json_safe(value: Any) -> Any:
    if isinstance(value, Decimal):
        return _decimal_to_text(value)
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _to_json_safe(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_to_json_safe(item) for item in value]
    if isinstance(value, tuple):
        return [_to_json_safe(item) for item in value]
    return value


def _canonical_payload_fingerprint(value: Any) -> str:
    encoded = json.dumps(
        _to_json_safe(value),
        ensure_ascii=False,
        sort_keys=True,
        separators=(',', ':'),
    ).encode('utf-8')
    return 'sha256:' + hashlib.sha256(encoded).hexdigest()


def _snapshot_cohort_fingerprint(
    snapshots: Sequence[SignalDeciderDecisionSnapshot],
) -> str:
    material = [
        {
            column.key: getattr(snapshot, column.key, None)
            for column in SignalDeciderDecisionSnapshot.__table__.columns
        }
        for snapshot in sorted(snapshots, key=lambda item: int(item.id))
    ]
    canonical = json.dumps(
        _to_json_safe(material),
        default=str,
        ensure_ascii=True,
        sort_keys=True,
        separators=(',', ':'),
    )
    return hashlib.sha256(canonical.encode('utf-8')).hexdigest()


def _snapshot_scope_selection_fingerprint(
    scope_state: dict[str, Any],
) -> str:
    selected_snapshots = [
        snapshot
        for snapshot in (scope_state.get('selected_by_key') or {}).values()
        if snapshot is not None
    ]
    expired_snapshot_by_key = scope_state.get('expired_snapshot_by_key') or {}
    late_intraday_watch_by_key = (
        scope_state.get('late_intraday_watch_by_key') or {}
    )
    late_intraday_context_by_key = (
        scope_state.get('late_intraday_context_by_key') or {}
    )
    material = {
        'selected_snapshot_cohort': _snapshot_cohort_fingerprint(
            selected_snapshots
        ),
        'expired_snapshots': [
            {
                'symbol': key[0],
                'agent_name': key[1],
                **copy.deepcopy(value),
            }
            for key, value in sorted(expired_snapshot_by_key.items())
            if isinstance(key, tuple)
            and len(key) == 2
            and isinstance(value, dict)
        ],
        'late_intraday_watches': [
            {
                'symbol': key[0],
                'agent_name': key[1],
                **copy.deepcopy(value),
            }
            for key, value in sorted(late_intraday_watch_by_key.items())
            if isinstance(key, tuple)
            and len(key) == 2
            and isinstance(value, dict)
        ],
        'late_intraday_context': [
            {
                'symbol': key[0],
                'agent_name': key[1],
                **copy.deepcopy(value),
            }
            for key, value in sorted(late_intraday_context_by_key.items())
            if isinstance(key, tuple)
            and len(key) == 2
            and isinstance(value, dict)
        ],
    }
    canonical = json.dumps(
        _to_json_safe(material),
        default=str,
        ensure_ascii=True,
        sort_keys=True,
        separators=(',', ':'),
    )
    return hashlib.sha256(canonical.encode('utf-8')).hexdigest()


def _snapshot_generation_authority_fingerprint(
    generation_validation: dict[str, Any],
) -> str:
    """Fingerprint only fields that can change execution authority.

    Revalidation diagnostics can improve from a transient storage error to a
    concrete mismatch while the snapshot remains invalid. That must not keep
    the whole plan in a retry loop; a valid/invalid transition still changes
    this fingerprint and therefore remains fail-closed.
    """
    validations = [
        {
            'snapshot_id': item.get('snapshot_id'),
            'symbol': item.get('symbol'),
            'agent_name': item.get('agent_name'),
            'status': item.get('status'),
            'reason': item.get('reason'),
        }
        for item in generation_validation.get('validations') or []
        if isinstance(item, dict)
    ]
    validations.sort(
        key=lambda item: (
            int(item.get('snapshot_id') or 0),
            str(item.get('symbol') or ''),
            str(item.get('agent_name') or ''),
        )
    )
    return _canonical_payload_fingerprint(
        {
            'schema_version': generation_validation.get('schema_version'),
            'market_date': generation_validation.get('market_date'),
            'valid_snapshot_ids': sorted(
                int(snapshot_id)
                for snapshot_id in generation_validation.get(
                    'valid_snapshot_ids'
                )
                or []
            ),
            'invalid_snapshot_ids': sorted(
                int(snapshot_id)
                for snapshot_id in generation_validation.get(
                    'invalid_snapshot_ids'
                )
                or []
            ),
            'validations': validations,
        }
    )


def _generation_requires_policy_rebind(
    generation_validation: dict[str, Any],
) -> bool:
    for item in generation_validation.get('validations') or []:
        if not isinstance(item, dict) or item.get('status') != 'invalid':
            continue
        details = item.get('details')
        if not isinstance(details, dict):
            continue
        reasons = details.get('reasons')
        reason_codes = {
            str(reason.get('code') or '').strip()
            for reason in reasons or []
            if isinstance(reason, dict)
        }
        if (
            details.get('reason') == 'decider_inputs_changed_during_dispatch'
            and isinstance(reasons, list)
            and 'policy_context_changed' in reason_codes
        ):
            return True
    return False


def _snapshot_generation_authority_changes(
    initial: dict[str, Any],
    locked: dict[str, Any],
) -> dict[str, dict[str, Any]]:
    """Return only snapshot authority rows that changed across the proof lock."""

    def rows(validation: dict[str, Any]) -> dict[str, dict[str, Any]]:
        return {
            str(item.get('snapshot_id')): {
                'snapshot_id': item.get('snapshot_id'),
                'symbol': item.get('symbol'),
                'agent_name': item.get('agent_name'),
                'status': item.get('status'),
                'reason': item.get('reason'),
            }
            for item in validation.get('validations') or []
            if isinstance(item, dict) and item.get('snapshot_id') is not None
        }

    initial_rows = rows(initial)
    locked_rows = rows(locked)
    return {
        snapshot_id: {
            'initial': initial_rows.get(snapshot_id),
            'locked': locked_rows.get(snapshot_id),
        }
        for snapshot_id in sorted(
            set(initial_rows) | set(locked_rows),
            key=lambda value: int(value),
        )
        if initial_rows.get(snapshot_id) != locked_rows.get(snapshot_id)
    }


def _live_market_snapshot_fingerprint(
    snapshot_context: dict[str, Any] | None,
    *,
    load_error: bool,
) -> str:
    canonical = json.dumps(
        _to_json_safe(
            {
                'load_error': load_error,
                'snapshot_context': snapshot_context,
            }
        ),
        default=str,
        ensure_ascii=True,
        sort_keys=True,
        separators=(',', ':'),
    )
    return hashlib.sha256(canonical.encode('utf-8')).hexdigest()


def _load_live_market_snapshot_context() -> tuple[dict[str, Any] | None, bool]:
    try:
        return load_current_market_snapshot_context(), False
    except (SQLAlchemyError, TimeoutError):
        return None, True


def _plan_refresh_advisory_lock_key(target_trade_date: date) -> int:
    digest = hashlib.sha256(
        f'signal-decider-next-open-refresh:{target_trade_date.isoformat()}'.encode('utf-8')
    ).digest()
    return int.from_bytes(digest[:8], byteorder='big', signed=False) & ((1 << 63) - 1)


def _acquire_plan_refresh_advisory_lock(
    session: Any,
    *,
    target_trade_date: date,
) -> None:
    """Acquire the date-scoped lock without pinning a waiting pool connection."""
    bind = session.get_bind()
    if bind is None or bind.dialect.name != 'postgresql':
        return
    acquired = session.execute(
        text('SELECT pg_try_advisory_xact_lock(:lock_key)'),
        {'lock_key': _plan_refresh_advisory_lock_key(target_trade_date)},
    ).scalar_one()
    if acquired is not True:
        raise _PlanRefreshRevisionConflict(
            f'next-open plan refresh already active for {target_trade_date.isoformat()}'
        )


def _set_plan_refresh_transaction_timeouts(session: Any) -> None:
    """Give the locked proof the same bounded DB budget as signal decisions."""
    bind = session.get_bind()
    if bind is None or bind.dialect.name != 'postgresql':
        return
    statement_timeout_ms = int(settings.signal_decider_db_statement_timeout_ms)
    lock_timeout_ms = int(settings.signal_decider_db_lock_timeout_ms)
    configured_runtime_ms = (
        statement_timeout_ms
        + lock_timeout_ms
        + PLAN_REFRESH_IDLE_TRANSACTION_TIMEOUT_HEADROOM_MS
    )
    timeout_ms = min(
        PLAN_REFRESH_IDLE_TRANSACTION_TIMEOUT_MAX_MS,
        max(PLAN_REFRESH_IDLE_TRANSACTION_TIMEOUT_MIN_MS, configured_runtime_ms),
    )
    session.execute(text(f'SET LOCAL statement_timeout = {statement_timeout_ms}'))
    session.execute(text(f'SET LOCAL lock_timeout = {lock_timeout_ms}'))
    session.execute(
        text(f'SET LOCAL idle_in_transaction_session_timeout = {timeout_ms}')
    )


def _can_defer_preopen_refresh(
    session: Any, *, source_market_date: date, target_trade_date: date, scope_state: dict[str, Any],
) -> bool:
    """Only a single blocked cohort with no existing authority can wait."""
    parents = scope_state.get('source_parent_run_id_by_key') or {}
    blocked = scope_state.get('blocked_source_scope_keys') or set()
    if (
        len(set(parents.values())) != 1
        or not parents.keys() <= blocked
        or not (scope_state.get('selected_by_key') or {}).keys() <= blocked
    ):
        return False

    run = AgentContextFeedbackRun
    parent = session.execute(select(run.status, run.updated_at).where(
        run.run_id == next(iter(parents.values())),
        run.market_date == source_market_date,
        run.status == 'running',
        run.completed_at.is_(None),
    )).mappings().one_or_none()
    if parent is None or agent_context_feedback_run_state_service._is_stale_running_row(dict(parent)):
        return False
    if session.scalar(select(CoreExecBuyAuthorityState.scope_key).where(
        CoreExecBuyAuthorityState.market_date == target_trade_date,
    ).limit(1)) is not None:
        return False

    plan = SignalDeciderExecutionPlanItem
    trace = plan.traceability_payload
    rows = session.execute(select(
        plan.source_market_date, plan.execution_window, plan.planned_side,
        plan.symbol, plan.decision_agent_name, plan.eligibility_status, plan.execution_status,
        plan.first_ready_at, plan.submitted_at, plan.order_request_id, plan.broker_order_row_id,
        plan.submission_payload, trace['handoff_active'].label('handoff_active'),
        trace['exec_monitoring_active'].label('monitoring_active'),
        trace['exec_agent_approved'].label('approved'),
        trace['approval_state'].label('approval_state'),
        plan.validation_payload['handoff'].label('handoff'),
        plan.validation_payload['blocking_reasons'].label('reasons'),
    ).where(plan.target_trade_date == target_trade_date))
    return all(
        row.source_market_date == source_market_date
        and (row.symbol, row.decision_agent_name) in parents
        and row.execution_window == EXECUTION_WINDOW_NEXT_OPEN
        and row.planned_side == 'buy'
        and row.execution_status == EXECUTION_STATUS_PLANNED
        and row.eligibility_status == ELIGIBILITY_BLOCKED
        and row.first_ready_at is None
        and row.submitted_at is None
        and row.order_request_id is None
        and row.broker_order_row_id is None
        and row.submission_payload in (None, {})
        and row.handoff_active is False
        and row.monitoring_active is False
        and row.approved is None
        and row.approval_state == 'blocked'
        and isinstance(row.handoff, dict)
        and row.handoff.get('approval_state') == 'blocked'
        and row.handoff.get('exec_monitoring_active') is False
        and isinstance(row.reasons, list)
        and any(
            isinstance(reason, dict) and reason.get('code') == 'agent_context_incomplete_candidate_set'
            for reason in row.reasons
        )
        for row in rows
    )


def _lock_dispatch_authority_source_tables(session: Any) -> None:
    bind = session.get_bind()
    if bind is None or bind.dialect.name != 'postgresql':
        return
    preparer = bind.dialect.identifier_preparer
    def lock_tables(tables: Sequence[Any], *, mode: str) -> None:
        formatted_tables = ', '.join(
            preparer.format_table(table) for table in tables
        )
        try:
            session.execute(
                text(
                    f'LOCK TABLE {formatted_tables} IN {mode} MODE NOWAIT'
                )
            )
        except OperationalError as exc:
            original = getattr(exc, 'orig', None)
            sqlstate = getattr(original, 'sqlstate', None) or getattr(
                original,
                'pgcode',
                None,
            )
            if sqlstate == '55P03':
                raise _PlanRefreshRevisionConflict(
                    'dispatch authority source generation is being updated'
                ) from exc
            raise

    # Both tables have writers that take FOR UPDATE before UPDATE. SHARE and
    # SHARE ROW EXCLUSIVE admit their ROW SHARE lock, allowing the writer to
    # hold a tuple we need while it waits for our table lock. EXCLUSIVE admits
    # plain SELECT (including the independent validators) but stops that cycle
    # before either side acquires a conflicting tuple.
    lock_tables(
        (SignalDeciderExecutionPlanItem.__table__, CurrentMarketSnapshotCache.__table__),
        mode='EXCLUSIVE',
    )

    # Durable revalidation deliberately uses the existing read services, whose
    # queries run in short independent sessions. The surrounding activation-ACK
    # transaction therefore fences every table that can change that proof until
    # its own commit. NOWAIT turns an active source writer into the same bounded,
    # fail-closed revision retry used by the date advisory lock.
    source_tables = sorted(
        (
            AgentContextFeedback.__table__,
            AgentContextFeedbackFailure.__table__,
            AgentContextFeedbackRun.__table__,
            BrokerOrder.__table__,
            DailyActionSummary.__table__,
            DailyAdvancedValueFactorResult.__table__,
            DailyBetaFactorResult.__table__,
            DailyCompositeFactorResult.__table__,
            DailyLowRiskFactorResult.__table__,
            DailyMarketRiskFilterResult.__table__,
            DailyMomentumFactorResult.__table__,
            DailyPiotroskiFilterResult.__table__,
            DailyPriceBar.__table__,
            DailyPriceContext.__table__,
            DailyPykrxEnrichmentRow.__table__,
            DailyQualityFactorResult.__table__,
            DailySignalFeature.__table__,
            DailyTechnicalSnapshot.__table__,
            DailyUnifiedValueFactorResult.__table__,
            DailyValueFactorResult.__table__,
            DartDisclosureEvent.__table__,
            DartFundamentalsHighlight.__table__,
            DartFundamentalsRow.__table__,
            DartFundamentalsSnapshot.__table__,
            EODCollectionRun.__table__,
            ExternalNewsItemClassification.__table__,
            ExternalNewsItemSymbol.__table__,
            ExternalNewsItem.__table__,
            MacroContextObservation.__table__,
            OrderRequest.__table__,
            SignalDeciderDecisionSnapshot.__table__,
            SignalDeciderEvaluation.__table__,
            SignalDeciderPolicyVersion.__table__,
            SignalDeciderRealizedOutcome.__table__,
            Symbol.__table__,
        ),
        key=lambda table: table.name,
    )
    lock_tables(source_tables, mode='SHARE')


def _load_signal_decider_policy_authority(
    session: Any,
    *,
    policy_versions: Sequence[str],
) -> dict[str, dict[str, Any]]:
    normalized_versions = sorted(
        {
            str(policy_version or '').strip()
            for policy_version in policy_versions
            if str(policy_version or '').strip()
        }
    )
    if not normalized_versions:
        return {}
    rows = session.execute(
        select(SignalDeciderPolicyVersion).where(
            SignalDeciderPolicyVersion.policy_version.in_(normalized_versions)
        )
    ).scalars().all()
    by_version = {row.policy_version: row for row in rows}
    return {
        policy_version: {
            'schema_version': SIGNAL_DECIDER_POLICY_AUTHORITY_SCHEMA_VERSION,
            'policy_version': policy_version,
            'status': (
                str(by_version[policy_version].status or '').strip().lower()
                if policy_version in by_version
                else 'missing'
            ),
            'activated_at': (
                by_version[policy_version].activated_at.isoformat()
                if policy_version in by_version
                and by_version[policy_version].activated_at is not None
                else None
            ),
            'retired_at': (
                by_version[policy_version].retired_at.isoformat()
                if policy_version in by_version
                and by_version[policy_version].retired_at is not None
                else None
            ),
            'rule_bundle_fingerprint': (
                _canonical_payload_fingerprint(
                    by_version[policy_version].rule_bundle_payload
                )
                if policy_version in by_version
                else None
            ),
            'rule_bundle': (
                copy.deepcopy(by_version[policy_version].rule_bundle_payload)
                if policy_version in by_version
                else None
            ),
        }
        for policy_version in normalized_versions
    }


def _execution_plan_row_authority_fingerprint_for_validation(
    row: SignalDeciderExecutionPlanItem,
    validation_payload: dict[str, Any] | None,
    *,
    stabilize_monitor_live_authority: bool,
    traceability_payload: dict[str, Any] | None = None,
) -> str:
    normalized_validation = copy.deepcopy(
        validation_payload if isinstance(validation_payload, dict) else {}
    )
    if stabilize_monitor_live_authority and _row_has_intraday_watch_intent(row):
        normalized_validation.pop('current_live_market_authority', None)
    material = _to_json_safe(
        {
            'id': row.id,
            'execution_window': row.execution_window,
            'decision_snapshot_id': row.decision_snapshot_id,
            'decision_agent_name': row.decision_agent_name,
            'broker_name': row.broker_name,
            'target_trade_date': row.target_trade_date,
            'source_market_date': row.source_market_date,
            'account_reference': row.account_reference,
            'account_label': row.account_label,
            'symbol': row.symbol,
            'policy_version': row.policy_version,
            'planned_side': row.planned_side,
            'planned_order_type': row.planned_order_type,
            'planned_time_in_force': row.planned_time_in_force,
            'allocation_budget_krw': row.allocation_budget_krw,
            'estimated_reference_price': row.estimated_reference_price,
            'planned_quantity': row.planned_quantity,
            'estimated_notional_krw': row.estimated_notional_krw,
            'client_order_id': row.client_order_id,
            'validation_payload': normalized_validation,
            'traceability_payload': row.traceability_payload if traceability_payload is None else traceability_payload,
        }
    )
    encoded = json.dumps(
        material,
        ensure_ascii=False,
        sort_keys=True,
        separators=(',', ':'),
    ).encode('utf-8')
    return hashlib.sha256(encoded).hexdigest()


def _execution_plan_row_authority_fingerprint(
    row: SignalDeciderExecutionPlanItem,
) -> str:
    return _execution_plan_row_authority_fingerprint_for_validation(
        row,
        (
            row.validation_payload
            if isinstance(row.validation_payload, dict)
            else {}
        ),
        stabilize_monitor_live_authority=True,
    )


def _legacy_execution_plan_row_authority_fingerprint(
    row: SignalDeciderExecutionPlanItem,
    validation_payload: dict[str, Any],
) -> str:
    return _execution_plan_row_authority_fingerprint_for_validation(
        row,
        validation_payload,
        stabilize_monitor_live_authority=False,
    )


def _validated_terminal_authority_preimage_fingerprint(
    row: SignalDeciderExecutionPlanItem,
    preimage: Any,
    *,
    now: datetime,
) -> str | None:
    """Verify the complete frozen material after reversing only owned telemetry paths."""
    submission = row.submission_payload if isinstance(row.submission_payload, dict) else {}
    revocation = submission.get('revocation') or {}
    if not isinstance(revocation, dict) or not isinstance(preimage, dict):
        return None
    captured_at = _parse_aware_datetime(preimage.get('captured_at'))
    fingerprint = revocation.get('revoked_row_authority_fingerprint')
    if not (
        preimage.get('schema_version') == TERMINAL_READBACK_PREIMAGE_SCHEMA_VERSION
        and isinstance(preimage.get('source'), str)
        and preimage.get('source') in {'exec_readback', 'canonical_core_ack'}
        and type(preimage.get('row_id')) is int and preimage['row_id'] == row.id
        and preimage.get('plan_id') == revocation.get('plan_id')
        and preimage.get('replacement_decision_snapshot_id') == revocation.get('replacement_decision_snapshot_id')
        and isinstance(fingerprint, str) and len(fingerprint) == 64
        and preimage.get('authority_fingerprint') == fingerprint
        and captured_at is not None and captured_at <= now
    ):
        return None
    validation = copy.deepcopy(_row_validation_payload(row))
    traceability = copy.deepcopy(row.traceability_payload) if isinstance(row.traceability_payload, dict) else {}
    for block, target, expected_keys in (
        ('validation', validation, {'exec_terminal_state_sync'}),
        ('traceability', traceability, set(TERMINAL_READBACK_TRACE_FIELDS)),
    ):
        before = preimage.get(block)
        if not isinstance(before, dict) or set(before) != expected_keys:
            return None
        for key, evidence in before.items():
            if (
                not isinstance(evidence, dict) or set(evidence) != {'present', 'value'}
                or type(evidence.get('present')) is not bool
                or (evidence['present'] is False and evidence.get('value') is not None)
            ):
                return None
            if evidence['present']:
                target[key] = copy.deepcopy(evidence['value'])
            else:
                target.pop(key, None)
    actual = _execution_plan_row_authority_fingerprint_for_validation(
        row, validation, stabilize_monitor_live_authority=True,
        traceability_payload=traceability,
    )
    return actual if actual == fingerprint else None


def _to_int(value: Any) -> int | None:
    if value is None or value == '':
        return None
    if isinstance(value, int):
        return value
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    if not parsed.is_finite():
        return None
    if parsed != parsed.to_integral_value():
        return None
    return int(parsed)


def _normalize_text_list(value: Any) -> list[str]:
    if isinstance(value, str):
        normalized = value.strip()
        return [normalized] if normalized else []
    if not isinstance(value, list):
        return []
    items: list[str] = []
    for item in value:
        normalized = _normalize_optional_text(item)
        if normalized:
            items.append(normalized)
    return items


def _snapshot_agent_name(snapshot: SignalDeciderDecisionSnapshot) -> str:
    return _normalize_agent_name(snapshot.agent_name)


def _json_object_payload(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        normalized = value.strip()
        if not normalized:
            return {}
        try:
            parsed = json.loads(normalized)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _snapshot_response_payload(snapshot: SignalDeciderDecisionSnapshot) -> dict[str, Any]:
    return _json_object_payload(getattr(snapshot, 'response_payload', None))


def _snapshot_request_payload(snapshot: SignalDeciderDecisionSnapshot) -> dict[str, Any]:
    return _json_object_payload(getattr(snapshot, 'request_payload', None))


def _snapshot_market_claims(
    snapshot: SignalDeciderDecisionSnapshot,
) -> tuple[str, ...]:
    projected_claims = [
        market.upper()
        for market in (
            _normalize_optional_text(
                getattr(snapshot, 'symbol_day_market_claim', None)
            ),
            _normalize_optional_text(
                getattr(snapshot, 'company_market_claim', None)
            ),
        )
        if market
    ]
    if projected_claims:
        return tuple(projected_claims)
    symbol_day_context = _snapshot_request_payload(snapshot).get('symbol_day_context')
    if not isinstance(symbol_day_context, dict):
        return ()
    company = (
        symbol_day_context.get('company')
        if isinstance(symbol_day_context.get('company'), dict)
        else {}
    )
    claims: list[str] = []
    for value in (symbol_day_context.get('market'), company.get('market')):
        market = _normalize_optional_text(value)
        if market:
            claims.append(market.upper())
    return tuple(claims)


def _is_krx_next_open_snapshot(snapshot: SignalDeciderDecisionSnapshot) -> bool:
    market_claims = _snapshot_market_claims(snapshot)
    if not market_claims or any(
        market not in KRX_NEXT_OPEN_MARKETS for market in market_claims
    ):
        return False
    specific_markets = set(market_claims) - {'KRX'}
    return len(specific_markets) <= 1


def _current_live_market_authority_applies(
    *,
    market_state: object,
    target_trade_date: date,
) -> bool:
    if (
        str(getattr(market_state, 'market', '') or '').strip().upper() != 'KRX'
        or str(getattr(market_state, 'state', '') or '').strip().upper() != 'OPEN'
        or not bool(getattr(market_state, 'is_trading_day', False))
    ):
        return False
    raw_server_time = getattr(market_state, 'server_time', None)
    if not raw_server_time:
        return True
    try:
        parsed = datetime.fromisoformat(str(raw_server_time).replace('Z', '+00:00'))
    except ValueError:
        return True
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return True
    return parsed.date() == target_trade_date


def _specific_snapshot_krx_market(
    snapshot: SignalDeciderDecisionSnapshot,
) -> str | None:
    specific_markets = set(_snapshot_market_claims(snapshot)) - {'KRX'}
    if len(specific_markets) != 1:
        return None
    market = next(iter(specific_markets))
    return market if market in {'KOSPI', 'KOSDAQ'} else None


def _current_live_market_buy_authority(
    *,
    snapshot: SignalDeciderDecisionSnapshot,
    target_trade_date: date,
    market_state: object,
    snapshot_context: dict[str, Any] | None,
    snapshot_load_error: bool = False,
) -> dict[str, Any]:
    applies = _current_live_market_authority_applies(
        market_state=market_state,
        target_trade_date=target_trade_date,
    )
    base = {
        'schema_version': CURRENT_LIVE_MARKET_AUTHORITY_SCHEMA_VERSION,
        'applies': applies,
        'market_date': target_trade_date.isoformat(),
        'source': 'current_market_snapshot_cache',
        'session_state': str(
            getattr(market_state, 'state', '') or ''
        ).strip().upper(),
        'is_trading_day': bool(
            getattr(market_state, 'is_trading_day', False)
        ),
    }
    if not applies:
        return {
            **base,
            'status': 'not_applicable',
            'authoritative': False,
            'action': 'not_applicable',
            'reason_code': 'market_session_not_open',
        }

    market = _specific_snapshot_krx_market(snapshot)
    if market is None:
        return {
            **base,
            'status': 'unavailable',
            'authoritative': False,
            'action': 'block_new_buy',
            'reason_code': 'market_identity_missing_or_ambiguous',
        }
    if snapshot_load_error or not isinstance(snapshot_context, dict):
        return {
            **base,
            'market': market,
            'status': 'unavailable',
            'authoritative': False,
            'action': 'block_new_buy',
            'reason_code': (
                'market_snapshot_storage_unavailable'
                if snapshot_load_error
                else 'market_snapshot_unavailable'
            ),
        }

    open_drive = _build_market_open_drive_context(
        requested_market_date=target_trade_date,
        market=market,
        decision_time=getattr(market_state, 'server_time', None),
        snapshot_context=snapshot_context,
        prior_market_turnover_baseline=None,
        regular_session_breadth=True,
    )
    breadth = (
        open_drive.get('market_breadth_context')
        if isinstance(open_drive.get('market_breadth_context'), dict)
        else {}
    )
    breadth_provenance = (
        open_drive.get('market_breadth_provenance')
        if isinstance(open_drive.get('market_breadth_provenance'), dict)
        else {}
    )
    breadth_authoritative = bool(
        breadth.get('status') == 'available'
        and breadth.get('market') == market
        and breadth_provenance.get('freshness_status') == 'fresh'
        and breadth_provenance.get('provenance_status') == 'provider_sourced'
        and breadth_provenance.get('as_of_market_date') == target_trade_date.isoformat()
        and breadth.get('captured_at') == breadth_provenance.get('as_of_timestamp')
    )
    if not breadth_authoritative:
        return {
            **base,
            'market': market,
            'status': 'unavailable',
            'authoritative': False,
            'action': 'block_new_buy',
            'reason_code': str(
                breadth.get('reason')
                or open_drive.get('reason')
                or 'live_market_breadth_unavailable'
            ),
            'observed_at': breadth.get('captured_at') or open_drive.get('observed_at'),
        }

    unavailable_context = {'status': 'unavailable', 'missing_fields': ['context']}
    unavailable_provenance = {
        'freshness_status': 'missing',
        'provenance_status': 'missing',
    }
    regime = _build_market_regime_context(
        requested_market_date=target_trade_date,
        market=market,
        market_breadth_context=breadth,
        market_breadth_provenance=breadth_provenance,
        sector_peer_context=unavailable_context,
        sector_peer_provenance=unavailable_provenance,
        market_relative_context=unavailable_context,
        market_relative_provenance=unavailable_provenance,
        open_drive_context=open_drive,
    )
    # Core owns market admission; Exec sizing posture must not replace this decision.
    risk_off = bool(
        regime.get('posture') == 'risk_off'
        and regime.get('recommended_exec_action') == 'reject'
    )
    return {
        **base,
        'market': market,
        'status': 'available',
        'authoritative': True,
        'action': 'reject' if risk_off else 'allow',
        'posture': regime.get('posture'),
        'market_regime': regime.get('market_regime'),
        'recommended_exec_action': regime.get('recommended_exec_action'),
        'reason_code': regime.get('reason_code'),
        'observed_at': breadth.get('captured_at'),
        'market_breadth': {
            key: breadth.get(key)
            for key in (
                'market_symbol_count',
                'up_count',
                'down_count',
                'flat_count',
                'advance_decline_ratio',
                'expected_symbol_count',
                'observed_symbol_count',
                'unobserved_symbol_count',
                'risk_count_basis',
                'raw_buckets',
                'limit_bucket_semantics',
            )
        },
        'provenance': breadth_provenance,
    }


def _stable_live_market_authority_generation_material(
    authority: dict[str, Any] | None,
) -> dict[str, Any] | None:
    if not isinstance(authority, dict):
        return None
    return {
        key: copy.deepcopy(authority.get(key))
        for key in (
            'schema_version',
            'applies',
            'market_date',
            'source',
            'market',
            'status',
            'authoritative',
            'action',
            'posture',
            'market_regime',
            'recommended_exec_action',
            'reason_code',
            'observed_at',
            'market_breadth',
            'provenance',
        )
        if key in authority
    }


def _current_route_live_market_buy_authority(
    *,
    target_trade_date: date,
    market_state: object,
    snapshot_context: dict[str, Any] | None,
    snapshot_load_error: bool = False,
) -> dict[str, Any]:
    """Aggregate the complete KRX route without depending on candidate rows."""

    class _MarketSnapshot:
        def __init__(self, market: str) -> None:
            self.request_payload = {
                'symbol_day_context': {
                    'market': market,
                    'company': {'market': market},
                }
            }

    evaluated_at = _parse_aware_datetime(
        getattr(market_state, 'server_time', None)
    ) or _utcnow()
    market_authorities = [
        _current_live_market_buy_authority(
            snapshot=_MarketSnapshot(market),  # type: ignore[arg-type]
            target_trade_date=target_trade_date,
            market_state=market_state,
            snapshot_context=snapshot_context,
            snapshot_load_error=snapshot_load_error,
        )
        for market in ('KOSPI', 'KOSDAQ')
    ]
    evidence: list[dict[str, Any]] = []
    for market, authority in zip(
        ('KOSPI', 'KOSDAQ'),
        market_authorities,
        strict=True,
    ):
        observed_at = _parse_aware_datetime(authority.get('observed_at'))
        observed_at_is_trusted = bool(
            observed_at is not None
            and observed_at <= evaluated_at
            and observed_at.astimezone(KST).date() == target_trade_date
        )
        source_ready = bool(
            authority.get('status') == 'available'
            and authority.get('authoritative') is True
            and observed_at_is_trusted
        )
        source_allows = bool(source_ready and authority.get('action') == 'allow')
        evidence.append(
            {
                'market': market,
                'status': 'available' if source_ready else 'unavailable',
                'authoritative': source_ready,
                'action': 'allow' if source_allows else 'block_new_buy',
                'market_breadth': authority.get('market_breadth') if source_ready else None,
                'observed_at': (
                    observed_at.isoformat()
                    if source_ready and observed_at is not None
                    else None
                ),
                'reason_code': str(
                    authority.get('reason_code')
                    or (
                        'market_authority_timestamp_unavailable'
                        if observed_at is None
                        else 'market_authority_unavailable'
                    )
                ),
            }
        )
    observed_at_values = [
        parsed
        for item in evidence
        if (parsed := _parse_aware_datetime(item.get('observed_at'))) is not None
    ]
    complete = bool(
        len(observed_at_values) == 2
        and all(
            item['status'] == 'available' and item['authoritative'] is True
            for item in evidence
        )
    )
    allow = complete and all(item['action'] == 'allow' for item in evidence)
    reason_codes = list(
        dict.fromkeys(
            str(item['reason_code'])
            for item in evidence
            if item['action'] != 'allow'
        )
    )
    if not reason_codes:
        reason_codes = ['current_live_market_authority_allow']
    return {
        'schema_version': CURRENT_LIVE_MARKET_AUTHORITY_SCHEMA_VERSION,
        'applies': _current_live_market_authority_applies(
            market_state=market_state,
            target_trade_date=target_trade_date,
        ),
        'market_date': target_trade_date.isoformat(),
        'source': 'current_market_snapshot_cache',
        'market': 'KRX',
        'status': 'available' if complete else 'unavailable',
        'authoritative': complete,
        'action': 'allow' if allow else 'block_new_buy',
        'reason_codes': reason_codes,
        'observed_at': (
            min(observed_at_values).isoformat()
            if len(observed_at_values) == 2
            else None
        ),
        'evaluated_at': max([evaluated_at, *observed_at_values]).isoformat(),
        'market_policy': OBSERVED_ONLY_MARKET_POLICY,
        'required_markets': ['KOSPI', 'KOSDAQ'],
        'market_evidence': evidence,
    }


def _stable_market_state_generation_material(
    market_state: object,
) -> dict[str, Any]:
    raw_server_time = getattr(market_state, 'server_time', None)
    server_market_date: str | None = None
    if raw_server_time:
        try:
            parsed = datetime.fromisoformat(
                str(raw_server_time).replace('Z', '+00:00')
            )
        except ValueError:
            server_market_date = 'invalid'
        else:
            server_market_date = (
                parsed.date().isoformat()
                if parsed.tzinfo is not None and parsed.utcoffset() is not None
                else 'timezone_naive'
            )
    return {
        'market': str(getattr(market_state, 'market', '') or '').strip().upper(),
        'state': str(getattr(market_state, 'state', '') or '').strip().upper(),
        'is_trading_day': bool(getattr(market_state, 'is_trading_day', False)),
        'server_market_date': server_market_date,
    }


def _dispatch_authority_issue_reason(reason_code: str) -> dict[str, str]:
    messages = {
        'agent_context_authority_changed': (
            'The latest decision-agent evidence is incomplete or no longer matches '
            'the authority stored with this BUY; stale authority is blocked.'
        ),
        'current_live_market_risk_off': (
            'Fresh authoritative live market breadth is severely weak; new BUY '
            'authority is blocked.'
        ),
        'current_live_market_evidence_unavailable': (
            'The open-session live market breadth proof is unavailable, stale, or '
            'ambiguous; new BUY authority fails closed.'
        ),
        'latest_snapshot_not_actionable': (
            'The latest bound decision is no longer actionable; stale BUY authority '
            'is blocked.'
        ),
        'latest_snapshot_replaced': (
            'The decision snapshot bound to this BUY was replaced; stale authority '
            'is blocked.'
        ),
        'candidate_removed': (
            'The decision candidate bound to this BUY is no longer present; stale '
            'authority is blocked.'
        ),
        'decision_input_generation_changed': (
            'The source, policy, eligibility, prior-decision, or upstream evidence '
            'bound to this decision changed; stale BUY authority is blocked.'
        ),
        'decision_snapshot_after_target_open': (
            'The latest decision was observed at or after the target session '
            'opened; expired next-open BUY authority is blocked.'
        ),
        'late_intraday_watch_scope_changed': (
            'Late feedback is valid only as a same-day trigger-gated intraday '
            'watch; direct or retrospective next-open BUY authority is blocked.'
        ),
        'policy_scope_changed': (
            'The execution policy, route, or dispatch material changed; stale BUY '
            'authority is blocked.'
        ),
    }
    return _reason(
        reason_code,
        messages.get(
            reason_code,
            'Dispatch authority changed; the stale BUY is blocked.',
        ),
    )


def _candidate_agent_context(
    context: dict[str, Any] | None,
    *,
    symbol: str,
    decision_agent_name: str | None = None,
) -> dict[str, Any]:
    if not isinstance(context, dict):
        return {}
    normalized_symbol = str(symbol or '').strip().upper()
    normalized_agent_name = (
        _normalize_agent_name(decision_agent_name)
        if decision_agent_name is not None
        else None
    )
    by_key = context.get('_candidate_contexts_by_key')
    if isinstance(by_key, dict) and normalized_agent_name is not None:
        candidate_context = by_key.get(
            (normalized_symbol, normalized_agent_name)
        )
        if isinstance(candidate_context, dict):
            return candidate_context
    by_symbol = context.get('_candidate_contexts_by_symbol')
    if isinstance(by_symbol, dict):
        candidate_context = by_symbol.get(normalized_symbol)
        if isinstance(candidate_context, dict):
            return candidate_context
    return context


def _public_agent_context(context: dict[str, Any] | None) -> dict[str, Any]:
    if not isinstance(context, dict):
        return {}
    return {
        key: value
        for key, value in context.items()
        if not str(key).startswith('_')
    }


def _agent_context_authority_matches(
    *,
    stored: dict[str, Any] | None,
    current: dict[str, Any] | None,
) -> bool:
    if not isinstance(stored, dict) or not isinstance(current, dict):
        return False
    if str(stored.get('status') or '').strip().lower() != 'complete':
        return False
    if str(current.get('status') or '').strip().lower() != 'complete':
        return False
    stored_fingerprint = str(stored.get('authority_fingerprint') or '').strip()
    current_fingerprint = str(current.get('authority_fingerprint') or '').strip()
    return bool(
        stored_fingerprint
        and current_fingerprint
        and stored_fingerprint == current_fingerprint
    )


def _snapshot_traceability_payload(snapshot: SignalDeciderDecisionSnapshot) -> dict[str, Any]:
    return _json_object_payload(snapshot.traceability_payload)


def _snapshot_response_summary_payload(snapshot: SignalDeciderDecisionSnapshot) -> dict[str, Any]:
    return _json_object_payload(snapshot.response_summary_payload)


def _snapshot_pre_decider_enrichment_context(snapshot: SignalDeciderDecisionSnapshot) -> dict[str, Any]:
    request_payload = _snapshot_request_payload(snapshot)
    context = request_payload.get('pre_decider_enrichment_context')
    if isinstance(context, dict):
        return context
    symbol_day_context = request_payload.get('symbol_day_context')
    if isinstance(symbol_day_context, dict) and isinstance(symbol_day_context.get('pre_decider_enrichment_context'), dict):
        return symbol_day_context['pre_decider_enrichment_context']
    return {}


def _snapshot_market_regime_context(snapshot: SignalDeciderDecisionSnapshot) -> dict[str, Any]:
    request_payload = _snapshot_request_payload(snapshot)
    context = request_payload.get('market_regime_context')
    if isinstance(context, dict):
        return context
    symbol_day_context = request_payload.get('symbol_day_context')
    if isinstance(symbol_day_context, dict) and isinstance(symbol_day_context.get('market_regime_context'), dict):
        return symbol_day_context['market_regime_context']
    return {}


def _snapshot_decider_data_quality_context(snapshot: SignalDeciderDecisionSnapshot) -> dict[str, Any]:
    request_payload = _snapshot_request_payload(snapshot)
    context = request_payload.get('decider_data_quality_context')
    if isinstance(context, dict):
        return context
    symbol_day_context = request_payload.get('symbol_day_context')
    if isinstance(symbol_day_context, dict) and isinstance(symbol_day_context.get('decider_data_quality_context'), dict):
        return symbol_day_context['decider_data_quality_context']
    return {}


def _stored_decision_input_quality_envelope(
    snapshot: SignalDeciderDecisionSnapshot,
) -> dict[str, Any]:
    request_payload = _snapshot_request_payload(snapshot)
    context = request_payload.get('decision_input_quality_context')
    if isinstance(context, dict):
        return context
    symbol_day_context = request_payload.get('symbol_day_context')
    if isinstance(symbol_day_context, dict):
        context = symbol_day_context.get('decision_input_quality_context')
        if isinstance(context, dict):
            return context
    return {}


def _has_trustworthy_decision_input_quality_envelope(
    snapshot: SignalDeciderDecisionSnapshot,
) -> bool:
    """Accept only the canonical deterministic envelope persisted with its inputs."""

    stored = _stored_decision_input_quality_envelope(snapshot)
    if stored.get('schema_version') != DECISION_INPUT_QUALITY_SCHEMA_VERSION:
        return False
    provenance = stored.get('quality_provenance')
    final_judgment = stored.get('final_judgment')
    if not isinstance(provenance, dict) or not isinstance(final_judgment, dict):
        return False
    if provenance.get('deterministic') is not True:
        return False
    if provenance.get('builder') != DECISION_INPUT_QUALITY_BUILDER:
        return False
    if not isinstance(final_judgment.get('hard_blocks'), list):
        return False
    return bool(
        stored.get('symbol') == snapshot.symbol
        and stored.get('market_date') == snapshot.market_date.isoformat()
        and isinstance(stored.get('data_quality'), dict)
        and isinstance(stored.get('market_setup_edge'), dict)
        and isinstance(stored.get('execution_feasibility'), dict)
    )


def _context_market_date(
    *contexts: dict[str, Any],
    default: date | None,
) -> date | None:
    for context in contexts:
        if not isinstance(context, dict):
            continue
        for key in ('trade_date', 'market_date', 'as_of_market_date'):
            raw_value = context.get(key)
            if raw_value in (None, ''):
                continue
            try:
                return _normalize_date(raw_value, default=default)
            except (TypeError, ValueError):
                return None
    return default


def _normalize_price_evidence(
    price_payload: dict[str, Any],
    enclosing_payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    enclosing = enclosing_payload if isinstance(enclosing_payload, dict) else {}
    source = _normalize_optional_text(
        price_payload.get('price_source')
        or price_payload.get('source')
        or enclosing.get('price_source')
        or enclosing.get('source')
    )
    explicit_basis = None
    for payload in (price_payload, enclosing):
        for key in ('adjustment_basis', 'price_adjustment_basis'):
            value = _normalize_optional_text(payload.get(key))
            if value is not None:
                normalized = value.lower()
                if normalized in {'adjusted', 'split_adjusted', 'total_return_adjusted'}:
                    explicit_basis = 'adjusted'
                elif normalized in {'raw', 'unadjusted', 'as_traded'}:
                    explicit_basis = 'unadjusted'
                else:
                    explicit_basis = 'unknown'
                break
        if explicit_basis is not None:
            break
        for key in ('adjusted', 'is_adjusted', 'price_adjusted'):
            if key not in payload:
                continue
            value = payload.get(key)
            if isinstance(value, bool):
                explicit_basis = 'adjusted' if value else 'unadjusted'
            break
        if explicit_basis is not None:
            break
    return {
        'source': source or 'unknown',
        'adjustment_basis': explicit_basis or 'unknown',
        'basis_explicit': explicit_basis is not None,
    }


def _structured_close_price_mismatch(
    snapshot: SignalDeciderDecisionSnapshot,
) -> dict[str, Any] | None:
    """Compare only typed close prices that describe the snapshot market date."""

    request_payload = _snapshot_request_payload(snapshot)
    symbol_day_context = (
        request_payload.get('symbol_day_context')
        if isinstance(request_payload.get('symbol_day_context'), dict)
        else {}
    )
    price_context = (
        symbol_day_context.get('price_context')
        if isinstance(symbol_day_context.get('price_context'), dict)
        else {}
    )
    canonical_close = _to_decimal(price_context.get('close_price'))
    canonical_date = _context_market_date(
        price_context,
        symbol_day_context,
        request_payload,
        default=snapshot.market_date,
    )
    if canonical_close is None or canonical_close <= 0 or canonical_date != snapshot.market_date:
        return None
    canonical_evidence = _normalize_price_evidence(price_context, symbol_day_context)

    def request_context(key: str) -> dict[str, Any]:
        context = request_payload.get(key)
        if isinstance(context, dict):
            return context
        context = symbol_day_context.get(key)
        return context if isinstance(context, dict) else {}

    sector_peer_context = request_context('sector_peer_context')
    valuation_context = request_context('valuation_context')
    valuation_snapshot = (
        valuation_context.get('valuation_snapshot')
        if isinstance(valuation_context.get('valuation_snapshot'), dict)
        else {}
    )
    liquidity_context = request_context('liquidity_context')
    turnover_context = (
        liquidity_context.get('turnover')
        if isinstance(liquidity_context.get('turnover'), dict)
        else {}
    )
    candidates = (
        ('sector_peer_context.close_price', sector_peer_context, sector_peer_context),
        (
            'valuation_context.valuation_snapshot.close_price',
            valuation_snapshot,
            valuation_context,
        ),
        ('liquidity_context.turnover.close_price', turnover_context, liquidity_context),
    )
    conflicts: list[dict[str, Any]] = []
    for source, price_payload, enclosing_payload in candidates:
        close_price = _to_decimal(price_payload.get('close_price'))
        source_date = _context_market_date(
            price_payload,
            enclosing_payload,
            default=None,
        )
        if (
            close_price is None
            or close_price <= 0
            or source_date != canonical_date
            or close_price == canonical_close
        ):
            continue
        difference_bps = (
            abs(close_price - canonical_close)
            / canonical_close
            * Decimal('10000')
        )
        if difference_bps <= STRUCTURED_CLOSE_MISMATCH_TOLERANCE_BPS:
            continue
        price_evidence = _normalize_price_evidence(price_payload, enclosing_payload)
        canonical_basis = canonical_evidence['adjustment_basis']
        source_basis = price_evidence['adjustment_basis']
        comparison_status = (
            'price_basis_unverified_fail_closed'
            if 'unknown' in {canonical_basis, source_basis}
            else 'price_basis_mismatch_fail_closed'
            if canonical_basis != source_basis
            else 'price_value_mismatch'
        )
        conflicts.append(
            {
                'source': source,
                'close_price': _decimal_to_text(close_price) or str(close_price),
                'market_date': source_date.isoformat(),
                'price_evidence': price_evidence,
                'comparison_status': comparison_status,
                'difference_bps': _decimal_to_text(difference_bps),
            }
        )
    if not conflicts:
        return None
    comparison_status = (
        'price_basis_unverified_fail_closed'
        if any(conflict['comparison_status'] == 'price_basis_unverified_fail_closed' for conflict in conflicts)
        else 'price_basis_mismatch_fail_closed'
        if any(conflict['comparison_status'] == 'price_basis_mismatch_fail_closed' for conflict in conflicts)
        else 'price_value_mismatch'
    )
    return {
        'canonical_source': 'symbol_day_context.price_context.close_price',
        'canonical_close_price': _decimal_to_text(canonical_close) or str(canonical_close),
        'canonical_price_evidence': canonical_evidence,
        'market_date': canonical_date.isoformat(),
        'comparison_status': comparison_status,
        'material_difference_tolerance_bps': _decimal_to_text(
            STRUCTURED_CLOSE_MISMATCH_TOLERANCE_BPS
        ),
        'conflicts': conflicts,
    }


def _preserve_market_setup_order(previous: dict[str, Any], validation: dict[str, Any]) -> None:
    """Retain a prior plan's evidence order only for an otherwise identical envelope."""
    key = 'decision_input_quality_context'
    before, after = previous.get(key), validation.get(key)
    if not isinstance(before, dict) or not isinstance(after, dict):
        return
    old, new = before.get('market_setup_edge'), after.get('market_setup_edge')
    if not isinstance(old, dict) or not isinstance(new, dict) or old == new:
        return
    # Older processes iterated a frozenset. Only the setup lists and their
    # prefixes in the final judgment may move, never the underlying evidence.
    candidate = copy.deepcopy(after)
    judgment = candidate.get('final_judgment')
    if not isinstance(judgment, dict):
        return
    for field in ('positive_confirmations', 'quality_penalties', 'missing_context'):
        old_list, new_list = old.get(field), new.get(field)
        if not isinstance(old_list, list) or not isinstance(new_list, list):
            return
        if Counter(map(_canonical_payload_fingerprint, old_list)) != Counter(map(_canonical_payload_fingerprint, new_list)):
            return
        candidate['market_setup_edge'][field] = copy.deepcopy(old_list)
        if field != 'quality_penalties':
            values = judgment.get(field)
            if not isinstance(values, list) or values[:len(new_list)] != new_list:
                return
            values[:len(new_list)] = copy.deepcopy(old_list)
    if _canonical_payload_fingerprint(candidate) == _canonical_payload_fingerprint(before):
        validation[key] = candidate
        if isinstance(validation.get('short_term'), dict) and validation['short_term'].get(key) is after:
            validation['short_term'][key] = candidate


def _snapshot_decision_input_quality_context(
    snapshot: SignalDeciderDecisionSnapshot,
    *,
    target: NextOpenAccountTarget | None = None,
    estimated_reference_price: Any = None,
    estimated_notional_krw: Any = None,
) -> dict[str, Any]:
    request_payload = _snapshot_request_payload(snapshot)
    context = request_payload.get('decision_input_quality_context')
    if not isinstance(context, dict):
        symbol_day_context = request_payload.get('symbol_day_context')
        if isinstance(symbol_day_context, dict) and isinstance(symbol_day_context.get('decision_input_quality_context'), dict):
            context = symbol_day_context['decision_input_quality_context']
        else:
            context = {}
    if context and target is None and estimated_reference_price is None and estimated_notional_krw is None:
        return context
    decider_quality_context = _snapshot_decider_data_quality_context(snapshot)
    pre_decider_context = _snapshot_pre_decider_enrichment_context(snapshot)
    if context and not decider_quality_context and not pre_decider_context:
        return context
    return build_decision_input_quality_envelope(
        symbol=snapshot.symbol,
        market_date=snapshot.market_date.isoformat(),
        decider_data_quality_context=decider_quality_context,
        pre_decider_enrichment_context=pre_decider_context,
        allocation_budget_krw=target.budget_krw if target is not None else None,
        estimated_reference_price=estimated_reference_price,
        planned_notional_krw=estimated_notional_krw,
    )


def _short_term_tactical_action(snapshot: SignalDeciderDecisionSnapshot) -> str:
    payload = _snapshot_response_payload(snapshot)
    action = _normalize_optional_text(
        str(
            payload.get('tactical_action')
            or payload.get('preferred_action')
            or getattr(snapshot, 'projected_tactical_action', None)
        )
        if (
            payload.get('tactical_action') is not None
            or payload.get('preferred_action') is not None
            or getattr(snapshot, 'projected_tactical_action', None) is not None
        )
        else None
    )
    action = action.lower() if action else 'wait'
    if action in SHORT_TERM_ACTIONABLE_ACTIONS or action in {'avoid_chase', 'wait', 'reject'}:
        return action
    return 'wait'


def _trigger_entry_price_values(
    snapshot: SignalDeciderDecisionSnapshot,
) -> dict[str, Decimal | None]:
    response_payload = _snapshot_response_payload(snapshot)
    details_payload = _json_object_payload(response_payload.get('details'))
    decision_context = _json_object_payload(
        details_payload.get(
            'tactical_decision_support'
            if _snapshot_agent_name(snapshot) == SHORT_TERM_DECIDER_AGENT_NAME
            else 'decision_support'
        )
    )
    traceability_payload = _json_object_payload(
        getattr(snapshot, 'traceability_payload', None)
    )
    tactical_context = _json_object_payload(
        traceability_payload.get('tactical_context')
    )
    final_action_rationale = _json_object_payload(
        traceability_payload.get('final_action_rationale')
    )

    def _first_persisted_value(*values: Any) -> Any:
        for value in values:
            if value is None:
                continue
            if isinstance(value, str) and not value.strip():
                continue
            return value
        return None

    trigger_price = _to_decimal(
        _first_persisted_value(
            response_payload.get('trigger_price'),
            decision_context.get('trigger_price'),
            tactical_context.get('trigger_price'),
        )
    )
    chase_limit_price = _to_decimal(
        _first_persisted_value(
            response_payload.get('chase_limit_price'),
            decision_context.get('chase_limit_price'),
            tactical_context.get('chase_limit_price'),
        )
    )
    target_price = _to_decimal(
        _first_persisted_value(
            getattr(snapshot, 'target_price', None),
            response_payload.get('target_price'),
            decision_context.get('target_price'),
            tactical_context.get('target_price'),
            final_action_rationale.get('target_price'),
        )
    )
    stop_loss_price = _to_decimal(
        _first_persisted_value(
            getattr(snapshot, 'stop_loss_price', None),
            response_payload.get('stop_loss_price'),
            decision_context.get('stop_loss_price'),
            tactical_context.get('stop_loss_price'),
            final_action_rationale.get('stop_loss_price'),
        )
    )
    return {
        'trigger_price': trigger_price,
        'chase_limit_price': chase_limit_price,
        'target_price': target_price,
        'stop_loss_price': stop_loss_price,
    }


def _trigger_entry_levels(
    snapshot: SignalDeciderDecisionSnapshot,
) -> dict[str, Decimal] | None:
    values = _trigger_entry_price_values(snapshot)
    trigger_price = values['trigger_price']
    chase_limit_price = values['chase_limit_price']
    target_price = values['target_price']
    stop_loss_price = values['stop_loss_price']
    if not (
        str(getattr(snapshot, 'entry_price_basis', None) or '')
        .strip()
        .lower()
        in SIGNAL_TRIGGER_ENTRY_PRICE_BASES
        and trigger_price is not None
        and chase_limit_price is not None
        and target_price is not None
        and stop_loss_price is not None
        and stop_loss_price
        < trigger_price
        <= chase_limit_price
        < target_price
    ):
        return None
    return {
        'trigger_price': trigger_price,
        'chase_limit_price': chase_limit_price,
        'target_price': target_price,
        'stop_loss_price': stop_loss_price,
    }


def _signal_trigger_entry_price_reasons(
    snapshot: SignalDeciderDecisionSnapshot,
) -> list[dict[str, str]]:
    values = _trigger_entry_price_values(snapshot)
    reasons: list[dict[str, str]] = []
    field_messages = {
        'trigger_price': 'Signal trigger entry requires an explicit positive trigger_price.',
        'chase_limit_price': 'Signal trigger entry requires an explicit positive chase_limit_price.',
        'target_price': 'Signal trigger entry requires an explicit positive target_price.',
        'stop_loss_price': 'Signal trigger entry requires an explicit positive stop_loss_price.',
    }
    for field_name, message in field_messages.items():
        value = values[field_name]
        if value is None or value <= 0:
            reasons.append(_reason(f'{field_name}_missing', message))
    if reasons:
        return reasons

    trigger_price = values['trigger_price']
    chase_limit_price = values['chase_limit_price']
    target_price = values['target_price']
    stop_loss_price = values['stop_loss_price']
    if not (
        stop_loss_price
        < trigger_price
        <= chase_limit_price
        < target_price
    ):
        reasons.append(
            _reason(
                'invalid_signal_trigger_geometry',
                'Signal trigger prices must satisfy stop < trigger <= chase < target.',
            )
        )
    return reasons


def _is_direct_exec_wait_snapshot(
    snapshot: SignalDeciderDecisionSnapshot,
) -> bool:
    agent_name = _snapshot_agent_name(snapshot)
    if agent_name == SIGNAL_DECIDER_AGENT_NAME:
        raw_action = _normalize_action(
            snapshot.next_day_open_action or snapshot.decision_action
        )
    elif agent_name == SHORT_TERM_DECIDER_AGENT_NAME:
        raw_action = _short_term_tactical_action(snapshot)
    else:
        return False
    return bool(
        raw_action == 'wait'
        and _trigger_entry_levels(snapshot) is not None
    )


def _effective_signal_action(
    snapshot: SignalDeciderDecisionSnapshot,
) -> str:
    raw_action = _normalize_action(
        snapshot.next_day_open_action or snapshot.decision_action
    )
    if raw_action == 'wait' and _is_direct_exec_wait_snapshot(snapshot):
        return 'buy'
    return raw_action


def _effective_short_term_tactical_action(
    snapshot: SignalDeciderDecisionSnapshot,
) -> str:
    raw_action = _short_term_tactical_action(snapshot)
    if raw_action == 'wait' and _is_direct_exec_wait_snapshot(snapshot):
        return 'watch_for_trigger'
    return raw_action


def _has_execution_intent(snapshot: SignalDeciderDecisionSnapshot) -> bool:
    decision_agent_name = _snapshot_agent_name(snapshot)
    if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME:
        raw_action = _normalize_action(
            getattr(snapshot, 'next_day_open_action', None)
            or getattr(snapshot, 'decision_action', None)
        )
        return raw_action in {'buy', 'wait'}
    if decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME:
        raw_action = _short_term_tactical_action(snapshot)
        return raw_action in {*SHORT_TERM_ACTIONABLE_ACTIONS, 'wait'}
    return False


def _is_actionable_snapshot(snapshot: SignalDeciderDecisionSnapshot) -> bool:
    if not _is_krx_next_open_snapshot(snapshot):
        return False
    decision_agent_name = _snapshot_agent_name(snapshot)
    if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME:
        effective_action = _effective_signal_action(snapshot)
        return effective_action == 'buy'
    if decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME:
        return (
            _effective_short_term_tactical_action(snapshot)
            in SHORT_TERM_ACTIONABLE_ACTIONS
        )
    return False


def _is_bounded_intraday_watch_snapshot(
    snapshot: SignalDeciderDecisionSnapshot,
) -> bool:
    """Return whether a late decision can only create a trigger-gated watch."""

    return bool(
        _is_krx_next_open_snapshot(snapshot)
        and _is_actionable_snapshot(snapshot)
        and (
            (
                _snapshot_agent_name(snapshot)
                == SHORT_TERM_DECIDER_AGENT_NAME
                and _effective_short_term_tactical_action(snapshot)
                == 'watch_for_trigger'
                and _trigger_entry_levels(snapshot) is not None
            )
            or _signal_trigger_entry_levels(snapshot) is not None
        )
    )


def _decision_authority_context(
    *,
    snapshot: SignalDeciderDecisionSnapshot,
    target_trade_date: date,
    late_intraday_watch: dict[str, Any] | None,
) -> dict[str, Any]:
    tactical_action = (
        _effective_short_term_tactical_action(snapshot)
        if _snapshot_agent_name(snapshot) == SHORT_TERM_DECIDER_AGENT_NAME
        else None
    )
    observed_at = decision_snapshot_observed_at_utc(snapshot)
    target_open_at = decision_snapshot_target_open_at_utc(target_trade_date)
    is_late_intraday_watch = isinstance(late_intraday_watch, dict)
    return {
        'schema_version': 'decision_execution_authority_v1',
        'scope': (
            'same_day_intraday_watch'
            if is_late_intraday_watch
            else 'preopen_intraday_watch'
            if tactical_action == 'watch_for_trigger'
            else 'tactical_trigger_entry'
            if tactical_action == 'scalp_buy_candidate'
            else 'next_open_at_open'
        ),
        'snapshot_observed_at': (
            observed_at.isoformat() if observed_at is not None else None
        ),
        'target_open_at': target_open_at.isoformat(),
        'observed_after_target_open': bool(
            observed_at is not None and observed_at >= target_open_at
        ),
        'trigger_gated': bool(
            tactical_action in SHORT_TERM_ACTIONABLE_ACTIONS
            or _is_signal_trigger_entry_snapshot(snapshot)
        ),
        'market_order_authority': bool(
            tactical_action is None
            and not _is_signal_trigger_entry_snapshot(snapshot)
        ),
        'late_feedback_exception': is_late_intraday_watch,
    }


def _actionable_signal_policy_versions(
    snapshots: Sequence[SignalDeciderDecisionSnapshot],
) -> list[str]:
    return sorted(
        {
            snapshot.policy_version
            for snapshot in snapshots
            if _snapshot_agent_name(snapshot) == SIGNAL_DECIDER_AGENT_NAME
            and _is_actionable_snapshot(snapshot)
        }
    )


def _is_actionable_short_term_snapshot(snapshot: SignalDeciderDecisionSnapshot) -> bool:
    return _snapshot_agent_name(snapshot) == SHORT_TERM_DECIDER_AGENT_NAME and _is_actionable_snapshot(snapshot)


def _short_term_generic_action(tactical_action: str) -> str:
    return SHORT_TERM_GENERIC_ACTION_BY_TACTICAL_ACTION.get(tactical_action, 'wait')


def _short_term_handoff_intent(tactical_action: str) -> str | None:
    return SHORT_TERM_HANDOFF_INTENT_BY_TACTICAL_ACTION.get(tactical_action)


def _short_term_entry_execution_mode(tactical_action: str) -> str | None:
    if tactical_action == 'scalp_buy_candidate':
        return 'guarded_tactical_buy'
    if tactical_action == 'watch_for_trigger':
        return 'pending_trigger_limit'
    return None


def _is_signal_trigger_entry_snapshot(
    snapshot: SignalDeciderDecisionSnapshot,
) -> bool:
    raw_action = _normalize_action(
        snapshot.next_day_open_action or snapshot.decision_action
    )
    return bool(
        _snapshot_agent_name(snapshot) == SIGNAL_DECIDER_AGENT_NAME
        and raw_action in {'buy', 'wait'}
        and str(snapshot.entry_price_basis or '').strip().lower()
        in SIGNAL_TRIGGER_ENTRY_PRICE_BASES
    )


def _signal_trigger_entry_levels(
    snapshot: SignalDeciderDecisionSnapshot,
) -> dict[str, Decimal] | None:
    if not _is_signal_trigger_entry_snapshot(snapshot):
        return None
    return _trigger_entry_levels(snapshot)


def _short_term_field_text(snapshot: SignalDeciderDecisionSnapshot, key: str) -> str | None:
    payload = _snapshot_response_payload(snapshot)
    value = payload.get(key)
    return _normalize_optional_text(str(value)) if value is not None else None


def _normalize_objective_percentile(value: Any, *, unit: Any = None) -> Decimal | None:
    """Normalize only explicitly bounded objective percentile evidence.

    Untagged values use the unit interval. Values on a 0..100 scale must say
    so explicitly; silently treating ``82`` as ``0.82`` lets malformed or LLM
    supplied values become executable gate evidence.
    """

    parsed = _to_decimal(value)
    if parsed is None or parsed < Decimal('0'):
        return None
    normalized_unit = str(unit or '').strip().lower()
    if normalized_unit in {'percent', 'percentage', 'pct', '0_to_100'}:
        if parsed > Decimal('100'):
            return None
        return parsed / Decimal('100')
    if normalized_unit not in {'', 'ratio', 'fraction', 'unit_interval', '0_to_1'}:
        return None
    return parsed if parsed <= Decimal('1') else None


def _resolve_raw_trading_value_evidence(
    *,
    liquidity_turnover: dict[str, Any],
    pre_decider_trading_value: dict[str, Any],
) -> tuple[Decimal | None, str | None, str | None, str | None]:
    candidates = (
        (
            'liquidity_context.turnover.raw_trading_value_krw',
            liquidity_turnover,
        ),
        (
            'pre_decider_enrichment_context.trading_value.raw_trading_value_krw',
            pre_decider_trading_value,
        ),
    )
    fallback_source: str | None = None
    fallback_provider: str | None = None
    for evidence_path, payload in candidates:
        source = _normalize_optional_text(
            payload.get('trading_value_source') or payload.get('source')
        )
        provider = _normalize_optional_text(
            payload.get('provider')
            or payload.get('source_provider')
            or payload.get('source')
        )
        if fallback_source is None and source is not None:
            fallback_source = source
            fallback_provider = provider
        raw_value = _to_decimal(payload.get('raw_trading_value_krw'))
        if str(source or '').lower() == 'raw' and raw_value is not None and raw_value >= 0:
            return raw_value, 'raw', evidence_path, provider
    return None, fallback_source, None, fallback_provider


def _short_term_objective_gate_features(
    snapshot: SignalDeciderDecisionSnapshot,
) -> dict[str, Any]:
    """Read executable gate inputs from server-built request context only."""

    request_payload = _snapshot_request_payload(snapshot)
    symbol_day_context = (
        request_payload.get('symbol_day_context')
        if isinstance(request_payload.get('symbol_day_context'), dict)
        else {}
    )
    technical = (
        symbol_day_context.get('technical_snapshot')
        if isinstance(symbol_day_context.get('technical_snapshot'), dict)
        else {}
    )
    action_summary = (
        symbol_day_context.get('action_summary')
        if isinstance(symbol_day_context.get('action_summary'), dict)
        else {}
    )
    action_summary_payload = (
        action_summary.get('summary_payload')
        if isinstance(action_summary.get('summary_payload'), dict)
        else {}
    )
    market_relative_context = (
        symbol_day_context.get('market_relative_context')
        if isinstance(symbol_day_context.get('market_relative_context'), dict)
        else {}
    )
    relative_strength = (
        market_relative_context.get('relative_strength')
        if isinstance(market_relative_context.get('relative_strength'), dict)
        else {}
    )
    if not relative_strength:
        market_regime = _snapshot_market_regime_context(snapshot)
        relative_strength = (
            market_regime.get('relative_strength_context')
            if isinstance(market_regime.get('relative_strength_context'), dict)
            else {}
        )
    pre_decider = _snapshot_pre_decider_enrichment_context(snapshot)
    pre_decider_trading_value = (
        pre_decider.get('trading_value')
        if isinstance(pre_decider.get('trading_value'), dict)
        else {}
    )
    liquidity_context = (
        request_payload.get('liquidity_context')
        if isinstance(request_payload.get('liquidity_context'), dict)
        else symbol_day_context.get('liquidity_context')
        if isinstance(symbol_day_context.get('liquidity_context'), dict)
        else {}
    )
    liquidity_turnover = (
        liquidity_context.get('turnover')
        if isinstance(liquidity_context.get('turnover'), dict)
        else {}
    )
    decision_input_quality = (
        request_payload.get('decision_input_quality_context')
        if isinstance(request_payload.get('decision_input_quality_context'), dict)
        else symbol_day_context.get('decision_input_quality_context')
        if isinstance(symbol_day_context.get('decision_input_quality_context'), dict)
        else {}
    )
    final_judgment = (
        decision_input_quality.get('final_judgment')
        if isinstance(decision_input_quality.get('final_judgment'), dict)
        else {}
    )

    return_raw = relative_strength.get('return_percentile')
    volume_raw = relative_strength.get('volume_percentile')
    common_percentile_unit = relative_strength.get('percentile_unit')
    return_percentile = _normalize_objective_percentile(
        return_raw,
        unit=relative_strength.get('return_percentile_unit') or common_percentile_unit,
    )
    volume_percentile = _normalize_objective_percentile(
        volume_raw,
        unit=relative_strength.get('volume_percentile_unit') or common_percentile_unit,
    )
    setup_state = _normalize_optional_text(action_summary_payload.get('setup_state'))
    normalized_setup_state = setup_state.lower() if setup_state else None
    trend_state = _normalize_optional_text(technical.get('trend_state'))
    normalized_trend_state = trend_state.lower() if trend_state else None
    breakout_20d = technical.get('breakout_20d') is True
    breakdown_20d = technical.get('breakdown_20d') is True
    continuation_setup_detected = bool(
        not breakdown_20d
        and (
            breakout_20d
            or normalized_setup_state
            in {'confirmed', 'continuation', 'breakout', 'pullback_support', 'reclaim'}
        )
    )
    (
        raw_trading_value_krw,
        trading_value_source,
        trading_value_evidence_path,
        trading_value_provider,
    ) = _resolve_raw_trading_value_evidence(
        liquidity_turnover=liquidity_turnover,
        pre_decider_trading_value=pre_decider_trading_value,
    )
    return {
        'atr_pct_14': _to_decimal(technical.get('atr_pct_14')),
        'ret20': _to_decimal(technical.get('return_20d')),
        'ret5': _to_decimal(technical.get('return_5d')),
        'return_percentile': return_percentile,
        'return_percentile_status': (
            'missing' if return_raw is None else 'available' if return_percentile is not None else 'invalid'
        ),
        'volume_percentile': volume_percentile,
        'volume_percentile_status': (
            'missing' if volume_raw is None else 'available' if volume_percentile is not None else 'invalid'
        ),
        'raw_trading_value_krw': raw_trading_value_krw,
        'buy_quality_score': _to_decimal(final_judgment.get('buy_quality_score')),
        'decision_band': _normalize_optional_text(final_judgment.get('decision_band')),
        'trading_value_source': trading_value_source,
        'trading_value_evidence_path': trading_value_evidence_path,
        'trading_value_provider': trading_value_provider,
        'trend_state': normalized_trend_state,
        'setup_state': normalized_setup_state,
        'continuation_setup_detected': continuation_setup_detected,
    }


def _short_term_entry_quality_blocks(
    *,
    snapshot: SignalDeciderDecisionSnapshot,
    tactical_action: str | None,
) -> tuple[list[dict[str, str]], list[dict[str, str]], dict[str, Any]]:
    objective_features = _short_term_objective_gate_features(snapshot)
    atr_pct = objective_features['atr_pct_14']
    ret20 = objective_features['ret20']
    ret5 = objective_features['ret5']
    return_percentile = objective_features['return_percentile']
    volume_percentile = objective_features['volume_percentile']
    raw_trading_value_krw = objective_features['raw_trading_value_krw']
    buy_quality_score = objective_features['buy_quality_score']
    decision_band = objective_features['decision_band']
    trading_value_source = objective_features['trading_value_source']
    response_payload = _snapshot_response_payload(snapshot)
    trigger_price = _to_decimal(response_payload.get('trigger_price'))
    target_price = _to_decimal(snapshot.target_price) or _to_decimal(
        response_payload.get('target_price')
    )
    stop_loss_price = _to_decimal(snapshot.stop_loss_price) or _to_decimal(
        response_payload.get('stop_loss_price')
    )
    trend_state = objective_features['trend_state']
    setup_state = objective_features['setup_state']
    reward_risk_ratio: Decimal | None = None
    if trigger_price is not None and target_price is not None and stop_loss_price is not None:
        upside = target_price - trigger_price
        downside = trigger_price - stop_loss_price
        if upside > 0 and downside > 0:
            reward_risk_ratio = upside / downside
    feature_snapshot = {
        'schema_version': 'short_term_entry_quality_v2',
        'atr_pct_14': _to_json_safe(atr_pct),
        'ret20': _to_json_safe(ret20),
        'ret5': _to_json_safe(ret5),
        'return_percentile': _to_json_safe(return_percentile),
        'return_percentile_status': objective_features['return_percentile_status'],
        'volume_percentile': _to_json_safe(volume_percentile),
        'volume_percentile_status': objective_features['volume_percentile_status'],
        'raw_trading_value_krw': _to_json_safe(raw_trading_value_krw),
        'buy_quality_score': _to_json_safe(buy_quality_score),
        'decision_band': decision_band,
        'trading_value_source': trading_value_source,
        'reward_risk_ratio': _to_json_safe(reward_risk_ratio),
        'trend_state': trend_state,
        'setup_state': setup_state,
        'continuation_evidence_source': 'objective_request_payload',
    }
    blocks: list[dict[str, str]] = []
    warnings: list[dict[str, str]] = []

    trend_text = f'{trend_state or ""} {setup_state or ""}'.lower()
    if any(marker in trend_text for marker in ('downtrend', 'bearish', 'breakdown_20d', 'breakdown')):
        blocks.append(
            _reason(
                'short_term_downtrend_or_breakdown_block',
                'Short-term candidate is in a downtrend/bearish/breakdown setup.',
            )
        )
    if ret20 is not None and ret20 < Decimal('-10'):
        blocks.append(
            _reason(
                'short_term_ret20_deep_negative_block',
                '20-day return is deeply negative for a short-term buy candidate.',
            )
        )
    if atr_pct is not None and atr_pct >= Decimal('9') and ret20 is not None and ret20 <= Decimal('0'):
        blocks.append(
            _reason(
                'short_term_high_atr_weak_trend_block',
                'ATR is high while 20-day return is non-positive; recent stop-loss history shows this pattern is fragile.',
            )
        )
    if atr_pct is not None and atr_pct > Decimal('9') and ret5 is not None and ret5 > Decimal('15'):
        blocks.append(
            _reason(
                'short_term_high_atr_chase_block',
                '5-day return is already extended while ATR is high; avoid chasing the spike.',
            )
        )
    if buy_quality_score is not None and buy_quality_score < SHORT_TERM_HARD_MIN_BUY_QUALITY_SCORE:
        blocks.append(
            _reason(
                'short_term_buy_quality_score_block',
                'Decision input buy-quality score is too weak for short-term buy handoff.',
            )
        )
    elif buy_quality_score is not None and buy_quality_score < SHORT_TERM_MIN_BUY_QUALITY_SCORE:
        warnings.append(
            _reason(
                'short_term_buy_quality_score_warning',
                'Decision input buy-quality score is below the preferred threshold; exec should size conservatively.',
            )
        )
    if objective_features['return_percentile_status'] == 'invalid':
        blocks.append(
            _reason(
                'short_term_return_percentile_invalid_block',
                'Market-relative return percentile is non-finite, out of range, or missing an explicit percent unit.',
            )
        )
    elif return_percentile is None:
        warnings.append(
            _reason(
                'short_term_relative_strength_unverified_warning',
                'Market-relative return evidence is missing; exec should require stricter trigger-time confirmation.',
            )
        )
    elif return_percentile < SHORT_TERM_HARD_MIN_RETURN_PERCENTILE:
        blocks.append(
            _reason(
                'short_term_very_weak_relative_strength_block',
                'Short-term buy candidate has very weak market-relative return evidence.',
            )
        )
    elif return_percentile < SHORT_TERM_MIN_RETURN_PERCENTILE:
        warnings.append(
            _reason(
                'short_term_weak_relative_strength_warning',
                'Market-relative return percentile is below the preferred leadership threshold; exec should size conservatively.',
            )
        )
    if objective_features['volume_percentile_status'] == 'invalid':
        blocks.append(
            _reason(
                'short_term_volume_percentile_invalid_block',
                'Market-relative volume percentile is non-finite, out of range, or missing an explicit percent unit.',
            )
        )
    elif volume_percentile is None:
        warnings.append(
            _reason(
                'short_term_relative_volume_unverified_warning',
                'Market-relative participation evidence is missing; exec should require stricter trigger-time confirmation.',
            )
        )
    elif volume_percentile < SHORT_TERM_MIN_VOLUME_PERCENTILE:
        warnings.append(
            _reason(
                'short_term_weak_relative_volume_warning',
                'Market-relative volume percentile is below the preferred participation threshold; exec should size conservatively.',
            )
        )
    if raw_trading_value_krw is not None and raw_trading_value_krw < SHORT_TERM_MIN_RAW_TRADING_VALUE_KRW:
        blocks.append(
            _reason(
                'short_term_liquidity_floor_block',
                'Raw trading value is below the short-term liquidity floor for reliable entry and exit.',
            )
        )
    elif raw_trading_value_krw is None:
        warnings.append(
            _reason(
                'short_term_liquidity_unverified_warning',
                'Objective trading-value evidence is missing; exec should size conservatively and require live liquidity confirmation.',
            )
        )
    if reward_risk_ratio is not None and reward_risk_ratio < SHORT_TERM_MIN_REWARD_RISK_RATIO:
        blocks.append(
            _reason(
                'short_term_reward_risk_ratio_block',
                'Short-term candidate does not offer enough upside versus stop distance.',
            )
        )
    has_continuation_setup = bool(objective_features['continuation_setup_detected'])
    feature_snapshot['continuation_setup_detected'] = has_continuation_setup
    if tactical_action == 'scalp_buy_candidate' and not has_continuation_setup:
        blocks.append(
            _reason(
                'short_term_scalp_requires_continuation_setup',
                'Immediate scalp buy requires explicit pullback, reclaim, breakout, support, volume, or relative-strength continuation evidence.',
            )
        )
    elif tactical_action == 'watch_for_trigger' and not has_continuation_setup:
        warnings.append(
            _reason(
                'short_term_watch_needs_continuation_confirmation',
                'Watch buy lacks explicit continuation setup language; exec must require strict trigger-time confirmation.',
            )
        )
    return blocks, warnings, feature_snapshot


def _first_blocking_reason(validation_payload: dict[str, Any] | None) -> dict[str, Any] | None:
    if not isinstance(validation_payload, dict):
        return None
    for reason in validation_payload.get('blocking_reasons') or []:
        if isinstance(reason, dict):
            return reason
        normalized = _normalize_optional_text(reason)
        if normalized:
            return {'code': 'blocked', 'message': normalized}
    return None


def normalize_next_open_target_trade_date(
    value: str | date | None,
    *,
    default: date,
    allow_fallback: bool = True,
) -> date:
    candidate = _normalize_date(value, default=default)
    normalized = next_krx_open_date_on_or_after(candidate, allow_fallback=allow_fallback)
    if normalized is None:
        raise ValueError(f'Could not resolve next KRX open date on or after {candidate.isoformat()}')
    return normalized


async def async_normalize_next_open_target_trade_date(
    value: str | date | None,
    *,
    default: date,
    allow_fallback: bool = True,
) -> date:
    candidate = _normalize_date(value, default=default)
    normalized = await async_next_krx_open_date_on_or_after(candidate, allow_fallback=allow_fallback)
    if normalized is None:
        raise ValueError(f'Could not resolve next KRX open date on or after {candidate.isoformat()}')
    return normalized


def _previous_trading_day(value: date, *, allow_fallback: bool = True) -> date:
    previous = previous_krx_trading_date(value, allow_fallback=allow_fallback)
    if previous is None:
        raise ValueError(f'Could not resolve previous KRX trading date before {value.isoformat()}')
    return previous


async def _async_previous_trading_day(value: date, *, allow_fallback: bool = True) -> date:
    previous = await async_previous_krx_trading_date(value, allow_fallback=allow_fallback)
    if previous is None:
        raise ValueError(f'Could not resolve previous KRX trading date before {value.isoformat()}')
    return previous


def _calendar_requires_operator_override(market_state: MarketState) -> bool:
    source = _normalize_optional_text(getattr(market_state, 'calendar_source', None))
    status = _normalize_optional_text(getattr(market_state, 'calendar_source_status', None))
    if source == CALENDAR_SOURCE_EXCHANGE_CALENDARS:
        return True
    return bool(status and status in CALENDAR_FALLBACK_STATUSES)


def _reason(code: str, message: str) -> dict[str, str]:
    return {'code': code, 'message': message}


def _market_evidence_revocation_reason() -> dict[str, str]:
    return _reason(
        'current_live_market_evidence_unavailable',
        'The critical market evidence or decision-plan refresh failed; '
        'unfilled delegated BUY authority must be revoked.',
    )


def _latest_revoked_watch_is_flat(
    dispatch: dict[str, Any], terminal_sync: dict[str, Any],
) -> bool:
    """A later failed or non-flat readback supersedes the old terminal witness."""
    readback = dispatch.get('readback')
    if not isinstance(readback, dict) or readback.get('last_synced_at') != terminal_sync.get('observed_at'):
        return False
    state = readback.get('derived_state')
    if not isinstance(state, dict):
        return False
    endpoints = state.get('endpoint_statuses')
    count = state.get('matched_order_count')
    rejected = (
        state.get('historical_broker_rejection_count', 0),
        state.get('historical_prebroker_rejection_count', 0),
    )
    links = dispatch.get('item_links')
    return bool(
        isinstance(links, list) and links
        and isinstance(endpoints, dict)
        and all(endpoints.get(key) == 'ok' for key in ('plans', 'orders', 'executions', 'positions'))
        and state.get('derived_status') == 'cancelled'
        and state.get('plan_item_status_counts') == {'revoked': len(links)}
        and state.get('has_plan_attributed_fill_evidence') is False
        and state.get('matched_execution_count') == 0
        and state.get('entry_filled_quantity') is None and state.get('exit_filled_quantity') is None
        and all(_to_decimal(state.get(key)) == 0
                for key in ('open_quantity', 'closed_quantity', 'scoped_position_exposure_quantity'))
        and type(count) is int and all(type(n) is int and n >= 0 for n in rejected)
        and count == sum(rejected)
        and state.get('order_status_counts') == ({'rejected': count} if count else {})
    )


def _live_market_watch_warning() -> dict[str, str]:
    return _reason(
        'current_live_market_buy_authority_delegated_to_exec_watch',
        'Live market BUY authority is unavailable or risk-off; keep monitoring the '
        'trigger-gated candidate while Exec continues to block order submission.',
    )


def _legacy_market_watch_matches(
    row: SignalDeciderExecutionPlanItem,
    revocation: dict[str, Any],
    dispatch: dict[str, Any],
) -> bool:
    """Recognize the exact accepted and revoked watch before terminal telemetry existed."""
    prior = revocation.get('prior_row_authority_fingerprint')
    validation = dict(_row_validation_payload(row))
    if (
        not prior or prior != dispatch.get('dispatch_revision_fingerprint')
        or validation.get('blocking_reasons') != [_market_evidence_revocation_reason()]
    ):
        return False
    # Only reverse the seven fields written by _sync_exec_terminal_state.
    validation.pop('exec_terminal_state_sync', None)
    trace = dict(row.traceability_payload)
    for field in ('exec_terminal_state_sync', 'exec_agent_reason_code', 'exec_agent_approved'):
        trace.pop(field, None)
    trace.update(handoff_active=True, exec_monitoring_active=True, approval_state='pending_exec_agent')

    def revoked_matches() -> bool:
        return _execution_plan_row_authority_fingerprint_for_validation(
            row, validation, stabilize_monitor_live_authority=True, traceability_payload=trace,
        ) == revocation.get('revoked_row_authority_fingerprint')

    if not revoked_matches():
        # During a rejected-order reassessment, Core may append this one live
        # warning after revocation. Compare on the copy only. Never discard
        # a warning that is part of either original authority.
        warnings = validation.get('warnings')
        if not isinstance(warnings, list) or not warnings or warnings[-1] != _live_market_watch_warning():
            return False
        validation['warnings'] = warnings[:-1]
        if not revoked_matches():
            return False
    # The original watch had no other blocker. Demand its complete accepted material too.
    validation['blocking_reasons'] = []
    return _execution_plan_row_authority_fingerprint_for_validation(
        row, validation, stabilize_monitor_live_authority=True, traceability_payload=trace,
    ) == prior


def _delegate_short_term_watch_entry_quality_blocks_to_warnings(
    *,
    tactical_action: str | None,
    handoff_intent: str | None,
    blocks: Sequence[dict[str, str]],
    warnings: Sequence[dict[str, str]],
) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    if tactical_action != 'watch_for_trigger' or handoff_intent != 'intraday_watch_buy':
        return list(blocks), list(warnings)
    delegated_blocks: list[dict[str, str]] = []
    delegated_warnings = list(warnings)
    existing_warning_codes = {
        str(warning.get('code') or '').strip() for warning in delegated_warnings if isinstance(warning, dict)
    }
    for block in blocks:
        code = str(block.get('code') or '').strip()
        if code not in SHORT_TERM_WATCH_DELEGATED_ENTRY_QUALITY_BLOCK_CODES:
            delegated_blocks.append(block)
            continue
        warning_code = f'{code}_delegated_to_exec_watch'
        if warning_code not in existing_warning_codes:
            delegated_warnings.append(
                _reason(
                    warning_code,
                    (
                        f"{block.get('message') or 'Short-term entry quality needs trigger-time confirmation.'} "
                        'Delegated to exec intraday watch; trigger-time exec-agent must confirm before any buy.'
                    ),
                )
            )
            existing_warning_codes.add(warning_code)
    return delegated_blocks, delegated_warnings


def _should_relax_short_term_decision_input_hard_block(
    *,
    decision_agent_name: str,
    handoff_intent: str | None,
    hard_block: dict[str, Any],
    warnings: Sequence[dict[str, str]],
) -> bool:
    if decision_agent_name != SHORT_TERM_DECIDER_AGENT_NAME or handoff_intent is None:
        return False
    code = str(hard_block.get('code') or '').strip()
    if code not in SHORT_TERM_RELAXED_DECISION_INPUT_HARD_BLOCK_CODES:
        return False
    warning_codes = {str(warning.get('code') or '').strip() for warning in warnings if isinstance(warning, dict)}
    return 'short_term_liquidity_unverified_warning' in warning_codes


def _exec_agent_sizing_dispatch_enabled() -> bool:
    return str(settings.signal_decider_exec_integration_mode or '').strip().lower() == 'dispatch'


def _has_canonical_completed_eod_phase(
    pre_decider_enrichment_context: dict[str, Any],
) -> bool:
    phase_contract = pre_decider_enrichment_context.get('market_data_phase_contract')
    quote = pre_decider_enrichment_context.get('quote_orderbook_snapshot')
    if not isinstance(phase_contract, dict) or not isinstance(quote, dict):
        return False
    quote_shape = (
        str(quote.get('status') or '').strip().lower(),
        str(quote.get('snapshot_type') or '').strip().lower(),
        str(quote.get('quote_freshness_status') or '').strip().lower(),
    )
    return bool(
        phase_contract.get('schema_version') == 'market_data_phase_contract_v1'
        and phase_contract.get('recommendation_basis') == 'latest_completed_eod'
        and phase_contract.get('realtime_quote_orderbook_required') is False
        and phase_contract.get('eod_reference_price_accepted') is True
        and phase_contract.get('not_applicable_realtime_is_expected') is True
        and quote_shape
        in {
            ('stale_eod', 'eod_stale', 'stale'),
            ('not_applicable', 'closed_market_no_eod_price', 'not_applicable'),
        }
    )


def _is_dispatch_terminal_status(value: Any) -> bool:
    return _normalize_optional_text(value) in {
        EXECUTION_STATUS_SUBMITTED,
        EXECUTION_STATUS_DELEGATED_FOR_EXEC_AGENT_SIZING,
        EXECUTION_STATUS_WATCH_EXPIRED,
    }


def _uses_exec_agent_sizing_for_dispatch(decision_agent_name: str) -> bool:
    return _exec_agent_sizing_dispatch_enabled() and decision_agent_name in {
        SIGNAL_DECIDER_AGENT_NAME,
        SHORT_TERM_DECIDER_AGENT_NAME,
    }


def _next_open_performance_cost_evidence(
    *,
    dispatches_to_exec: bool,
    execution_feasibility_context: dict[str, Any],
    pre_decider_enrichment_context: dict[str, Any],
) -> tuple[Any, str]:
    quote = pre_decider_enrichment_context.get('quote_orderbook_snapshot')
    if (
        not dispatches_to_exec
        or pre_decider_enrichment_context.get('schema_version') != 'pre_decider_enrichment_v1'
        or not isinstance(quote, dict)
        or not quote
    ):
        return None, 'unavailable'
    return (
        execution_feasibility_context.get('expected_slippage_bps'),
        str(execution_feasibility_context.get('expected_slippage_basis') or 'unavailable'),
    )


def _is_canonical_closed_market_cost_absence(
    *,
    pre_decider_enrichment_context: dict[str, Any],
    execution_feasibility_context: dict[str, Any],
) -> bool:
    if (
        execution_feasibility_context.get('expected_slippage_bps') is not None
        or execution_feasibility_context.get('expected_slippage_basis') != 'unavailable'
    ):
        return False
    quote = pre_decider_enrichment_context.get('quote_orderbook_snapshot')
    if not isinstance(quote, dict):
        return False
    status_and_reason = (
        execution_feasibility_context.get('expected_slippage_status'),
        execution_feasibility_context.get('expected_slippage_reason'),
    )
    raw_spread = (
        quote.get('spread_bps')
        if 'spread_bps' in quote
        else quote.get('quote_spread_bps_of_price')
    )
    if status_and_reason == ('missing', 'quote_spread_missing'):
        if raw_spread is not None:
            return False
    elif status_and_reason == ('unavailable', 'quote_spread_not_executable_eod'):
        parsed_spread = _to_decimal(raw_spread)
        if parsed_spread is None or parsed_spread < 0:
            return False
    else:
        return False
    return _has_canonical_completed_eod_phase(pre_decider_enrichment_context)


def _pykrx_preflight_has_partial_coverage(preflight: dict[str, Any] | None) -> bool:
    if not isinstance(preflight, dict):
        return False
    if preflight.get('warning_categories'):
        return True
    category_gates = preflight.get('category_gates')
    if not isinstance(category_gates, list):
        return False
    for item in category_gates:
        if not isinstance(item, dict):
            continue
        coverage_status = _normalize_optional_text(item.get('coverage_status'))
        if item.get('gate_status') == 'ready' and coverage_status and coverage_status != 'complete':
            return True
    return False


def _should_inspect_short_term_candidate_pykrx(preflight: dict[str, Any] | None) -> bool:
    if not isinstance(preflight, dict):
        return False
    return not preflight.get('allowed') or _pykrx_preflight_has_partial_coverage(preflight)


def _row_validation_payload(row: SignalDeciderExecutionPlanItem) -> dict[str, Any]:
    payload = row.__dict__.get('validation_payload')
    return payload if isinstance(payload, dict) else {}


def _row_has_intraday_watch_intent(
    row: SignalDeciderExecutionPlanItem,
) -> bool:
    if _normalize_optional_text(
        getattr(row, 'planned_side', None)
    ) != 'buy':
        return False
    validation_payload = getattr(row, 'validation_payload', None)
    validation = (
        validation_payload if isinstance(validation_payload, dict) else {}
    )
    traceability_payload = getattr(row, 'traceability_payload', None)
    traceability = (
        traceability_payload
        if isinstance(traceability_payload, dict)
        else {}
    )
    handoff = (
        validation.get('handoff')
        if isinstance(validation.get('handoff'), dict)
        else {}
    )
    short_term = (
        validation.get('short_term')
        if isinstance(validation.get('short_term'), dict)
        else {}
    )
    handoff_intent = _normalize_optional_text(
        validation.get('handoff_intent')
        or traceability.get('handoff_intent')
        or handoff.get('handoff_intent')
        or short_term.get('handoff_intent')
    )
    return handoff_intent == 'intraday_watch_buy'


def _row_is_monitor_only_intraday_watch(
    row: SignalDeciderExecutionPlanItem,
) -> bool:
    return bool(
        getattr(row, 'eligibility_status', None)
        == ELIGIBILITY_MONITOR_CANDIDATE
        and _row_has_intraday_watch_intent(row)
    )


def _dispatch_write_ahead_links_match_accepted_links(
    dispatch_links: Any,
    accepted_links: Any,
) -> bool:
    if (
        not isinstance(dispatch_links, list)
        or not dispatch_links
        or not isinstance(accepted_links, list)
        or len(dispatch_links) != len(accepted_links)
    ):
        return False
    dispatch_by_key = {
        str(link.get('core_item_key')): link
        for link in dispatch_links
        if isinstance(link, dict) and link.get('core_item_key')
    }
    accepted_by_key = {
        str(link.get('core_item_key')): link
        for link in accepted_links
        if isinstance(link, dict) and link.get('core_item_key')
    }
    if (
        len(dispatch_by_key) != len(dispatch_links)
        or len(accepted_by_key) != len(accepted_links)
        or set(dispatch_by_key) != set(accepted_by_key)
    ):
        return False
    for core_item_key, dispatch_link in dispatch_by_key.items():
        accepted_link = accepted_by_key[core_item_key]
        if (
            not accepted_link.get('exec_plan_id')
            or not accepted_link.get('exec_plan_item_id')
            or accepted_link.get('remote_status') != 'accepted'
            or any(
                accepted_link.get(key) != value
                for key, value in dispatch_link.items()
            )
        ):
            return False
    return True


def _revoked_dispatch_links_match_staged_links(
    dispatch_links: Any,
    staged_links: Any,
) -> bool:
    """Match an acknowledged revoked readback to its immutable staged items."""
    if (
        not isinstance(dispatch_links, list)
        or not dispatch_links
        or not isinstance(staged_links, list)
        or len(dispatch_links) != len(staged_links)
    ):
        return False
    dispatch_by_key = {
        str(link.get('core_item_key')): link
        for link in dispatch_links
        if isinstance(link, dict) and link.get('core_item_key')
    }
    staged_by_key = {
        str(link.get('core_item_key')): link
        for link in staged_links
        if isinstance(link, dict) and link.get('core_item_key')
    }
    if (
        len(dispatch_by_key) != len(dispatch_links)
        or len(staged_by_key) != len(staged_links)
        or set(dispatch_by_key) != set(staged_by_key)
    ):
        return False
    immutable_keys = (
        'core_item_key',
        'intent',
        'side',
        'symbol',
        'trigger_price',
        'limit_price',
        'exec_plan_id',
        'exec_plan_item_id',
    )
    for core_item_key, dispatch_link in dispatch_by_key.items():
        staged_link = staged_by_key[core_item_key]
        if (
            not staged_link.get('exec_plan_id')
            or not staged_link.get('exec_plan_item_id')
            or any(
                dispatch_link.get(key) != staged_link.get(key)
                for key in immutable_keys
            )
            or str(dispatch_link.get('remote_status') or '').strip().lower()
            != 'revoked'
        ):
            return False
    return True


@dataclass(frozen=True)
class NextOpenAccountTarget:
    label: str
    account_reference: str
    budget_krw: Decimal


@dataclass(frozen=True)
class _DecisionSnapshotAuthorityProjection:
    id: int
    feedback_id: int | None
    content_fingerprint: str | None
    market_date: date
    symbol: str
    agent_name: str
    decision_run_id: str | None
    feedback_received_at: datetime | None
    created_at: datetime
    updated_at: datetime
    decision_action: str
    next_day_open_action: str
    entry_price_basis: str
    target_price: int | None
    stop_loss_price: int | None
    response_payload: dict[str, Any] | None
    projected_tactical_action: str | None
    symbol_day_market_claim: str | None
    company_market_claim: str | None


def _decision_snapshot_authority_token(snapshot: Any) -> tuple[Any, ...]:
    return (
        int(snapshot.id),
        snapshot.feedback_id,
        snapshot.content_fingerprint,
        snapshot.market_date,
        snapshot.symbol,
        snapshot.agent_name,
        snapshot.decision_run_id,
        snapshot.feedback_received_at,
        snapshot.created_at,
        snapshot.updated_at,
    )


def _next_open_policy_fingerprint(account_targets: Sequence[NextOpenAccountTarget]) -> str:
    payload = {
        'schema_version': NEXT_OPEN_PREOPEN_POLICY_FINGERPRINT_VERSION,
        'integration_mode': str(settings.signal_decider_exec_integration_mode or '').strip().lower(),
        'next_open_execution_enabled': bool(settings.signal_decider_next_open_enabled),
        'execution_cost_evidence_policy_version': NEXT_OPEN_COST_EVIDENCE_POLICY_VERSION,
        'entry_selection_policy_fingerprint': ENTRY_SELECTION_POLICY_FINGERPRINT,
        **({'signal_watch_policy': SIGNAL_REBOUND_MODEL} if settings.signal_rebound_enabled else {}),
        'trigger_contract_return_policy_version': 'pattern_wait_contract_return_v1',
        'non_spread_round_trip_cost_bps': _decimal_to_text(
            _to_decimal(settings.signal_decider_next_open_non_spread_round_trip_cost_bps)
        ),
        'min_confidence_score_10': _decimal_to_text(
            _to_decimal(settings.signal_decider_next_open_min_confidence_score_10)
        ) or 'invalid',
        'min_expected_return_pct': _decimal_to_text(
            _to_decimal(settings.signal_decider_next_open_min_expected_return_pct)
        ) or 'invalid',
        'min_reward_risk_ratio': _decimal_to_text(
            _to_decimal(settings.signal_decider_next_open_min_reward_risk_ratio)
        ),
        'require_active_policy': bool(
            settings.signal_decider_next_open_require_active_policy
        ),
        'block_on_data_warnings': bool(
            settings.signal_decider_next_open_block_on_data_warnings
        ),
        'require_target_and_stop': bool(
            settings.signal_decider_next_open_require_target_and_stop
        ),
        'account_targets': sorted(
            (
                {
                    'label': target.label,
                    'account_reference': target.account_reference,
                    'budget_krw': _decimal_to_text(target.budget_krw),
                }
                for target in account_targets
            ),
            key=lambda item: (item['account_reference'], item['label'], item['budget_krw'] or ''),
        ),
    }
    canonical = json.dumps(payload, ensure_ascii=True, sort_keys=True, separators=(',', ':'))
    return f'{NEXT_OPEN_PREOPEN_POLICY_FINGERPRINT_VERSION}:{hashlib.sha256(canonical.encode("utf-8")).hexdigest()}'


def _preopen_plan_covers_latest_snapshots(
    *,
    existing_rows: Sequence[SignalDeciderExecutionPlanItem],
    snapshots: Sequence[SignalDeciderDecisionSnapshot],
    account_targets: Sequence[NextOpenAccountTarget],
    agent_context_authority_fingerprint: str | None = None,
    agent_context_completeness: dict[str, Any] | None = None,
) -> bool:
    if any(
        not _is_dispatch_terminal_status(row.execution_status)
        for row in existing_rows
    ):
        return False
    if any(
        _has_execution_intent(snapshot) and not _is_actionable_snapshot(snapshot)
        for snapshot in snapshots
    ):
        return False
    latest_by_symbol_agent = {
        (snapshot.symbol, _snapshot_agent_name(snapshot)): snapshot
        for snapshot in snapshots
    }
    targets_by_reference = {target.account_reference: target for target in account_targets}
    for row in existing_rows:
        latest = latest_by_symbol_agent.get(
            (row.symbol, _normalize_agent_name(row.decision_agent_name))
        )
        if (
            latest is None
            or not _is_actionable_snapshot(latest)
            or int(row.decision_snapshot_id) != int(latest.id)
        ):
            return False
        target = targets_by_reference.get(row.account_reference)
        if target is None and _normalize_agent_name(row.decision_agent_name) == SHORT_TERM_DECIDER_AGENT_NAME:
            target = NextOpenAccountTarget(
                label=UNSPECIFIED_ROUTE_ACCOUNT_LABEL,
                account_reference=UNSPECIFIED_ROUTE_ACCOUNT_REFERENCE,
                budget_krw=UNSPECIFIED_ROUTE_ACCOUNT_BUDGET_KRW,
            )
        validation = _row_validation_payload(row)
        if (
            target is None
            or validation.get('preopen_policy_fingerprint')
            != _next_open_policy_fingerprint([target])
        ):
            return False
        stored_agent_context = validation.get('agent_context_completeness')
        if isinstance(agent_context_completeness, dict):
            current_agent_context = _candidate_agent_context(
                agent_context_completeness,
                symbol=row.symbol,
                decision_agent_name=row.decision_agent_name,
            )
            if not _agent_context_authority_matches(
                stored=(
                    stored_agent_context
                    if isinstance(stored_agent_context, dict)
                    else None
                ),
                current=current_agent_context,
            ):
                return False
        elif agent_context_authority_fingerprint:
            if (
                not isinstance(stored_agent_context, dict)
                or stored_agent_context.get('authority_fingerprint')
                != agent_context_authority_fingerprint
            ):
                return False

    expected_snapshots: dict[tuple[str, str, str], SignalDeciderDecisionSnapshot] = {}
    for snapshot in snapshots:
        if not _is_actionable_snapshot(snapshot):
            continue
        decision_agent_name = _snapshot_agent_name(snapshot)
        targets = list(account_targets)
        if not targets and decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME:
            targets = [
                NextOpenAccountTarget(
                    label=UNSPECIFIED_ROUTE_ACCOUNT_LABEL,
                    account_reference=UNSPECIFIED_ROUTE_ACCOUNT_REFERENCE,
                    budget_krw=UNSPECIFIED_ROUTE_ACCOUNT_BUDGET_KRW,
                )
            ]
        for target in targets:
            key = (target.account_reference, snapshot.symbol, decision_agent_name)
            expected_snapshots[key] = snapshot

    existing_by_key = {
        (row.account_reference, row.symbol, _normalize_agent_name(row.decision_agent_name)): row
        for row in existing_rows
    }
    if set(existing_by_key) != set(expected_snapshots):
        return False
    for key, snapshot in expected_snapshots.items():
        row = existing_by_key.get(key)
        if row is None or int(row.decision_snapshot_id) != int(snapshot.id):
            return False
    return True


async def _invoke_live_market_snapshot_refresher(
    refresher: Callable[..., Any],
    *,
    trigger: str,
) -> Any:
    result = refresher(
        trigger=trigger,
        force_index=True,
    )
    if inspect.isawaitable(result):
        return await result
    return result


def _run_live_market_snapshot_refresher_on_loop(
    refresher: Callable[..., Any],
    *,
    event_loop: asyncio.AbstractEventLoop | None,
    trigger: str,
) -> Any:
    """Run a shared async refresher only on the loop that owns its state."""
    if event_loop is None:
        result = refresher(
            trigger=trigger,
            force_index=True,
        )
        if inspect.isawaitable(result):
            if inspect.iscoroutine(result):
                result.close()
            raise RuntimeError(
                'async live market snapshot refresh requires the owning event loop'
            )
        return result
    if event_loop.is_closed() or not event_loop.is_running():
        raise RuntimeError('live market snapshot owning event loop is not running')
    try:
        running_loop = asyncio.get_running_loop()
    except RuntimeError:
        running_loop = None
    if running_loop is event_loop:
        raise RuntimeError(
            'live market snapshot refresh cannot synchronously wait on its owning event loop'
        )

    invocation = _invoke_live_market_snapshot_refresher(
        refresher,
        trigger=trigger,
    )
    try:
        future = asyncio.run_coroutine_threadsafe(invocation, event_loop)
    except BaseException:
        invocation.close()
        raise
    return future.result()


class SignalDeciderNextOpenExecutionService:
    def __init__(
        self,
        *,
        order_service: TradingOrderService | None = None,
        market_state_getter: Callable[[], Any] | None = None,
        live_market_snapshot_refresher: Callable[..., Any] | None = None,
        weekly_policy_rebind_coordinator: Callable[..., dict[str, Any]]
        | None = None,
    ) -> None:
        self.order_service = order_service or trading_order_service
        self.market_state_getter = market_state_getter or get_market_state
        self._uses_default_market_state_getter = market_state_getter is None
        self.live_market_snapshot_refresher = live_market_snapshot_refresher
        self.weekly_policy_rebind_coordinator = (
            weekly_policy_rebind_coordinator
        )

    def runtime_status(self) -> dict[str, Any]:
        targets, errors = self._parse_account_targets()
        return {
            'execution_enabled': bool(settings.signal_decider_next_open_enabled),
            'dry_run': bool(settings.signal_decider_next_open_dry_run),
            'account_targets_configured': bool(settings.signal_decider_next_open_account_targets.strip()),
            'account_targets_valid': not errors,
            'account_target_errors': errors,
            'account_targets': [
                {
                    'label': target.label,
                    'account_reference': target.account_reference,
                    'budget_krw': _decimal_to_text(target.budget_krw),
                }
                for target in targets
            ],
            'safety_rails': {
                'min_confidence_score_10': settings.signal_decider_next_open_min_confidence_score_10,
                'min_expected_return_pct': settings.signal_decider_next_open_min_expected_return_pct,
                'require_active_policy': bool(settings.signal_decider_next_open_require_active_policy),
                'block_on_data_warnings': bool(settings.signal_decider_next_open_block_on_data_warnings),
                'block_on_specialist_disagreement': False,
                'require_target_and_stop': bool(settings.signal_decider_next_open_require_target_and_stop),
            },
        }

    def inspect_dispatch_authority_generation(
        self,
        *,
        target_trade_date: str | date,
        expected_row_bindings: dict[int, dict[str, Any]],
        _session: Any | None = None,
    ) -> dict[str, Any]:
        resolved_target_date = self._resolve_target_trade_date(target_trade_date)
        source_market_date = _previous_trading_day(resolved_target_date)
        normalized_bindings = {
            int(row_id): copy.deepcopy(binding)
            for row_id, binding in expected_row_bindings.items()
            if isinstance(binding, dict)
        }
        row_ids = sorted(normalized_bindings)
        snapshot_context: dict[str, Any] | None = None
        snapshot_load_error = False

        session_context = session_scope() if _session is None else nullcontext(_session)
        with session_context as session:
            _set_plan_refresh_transaction_timeouts(session)
            _acquire_plan_refresh_advisory_lock(
                session,
                target_trade_date=resolved_target_date,
            )
            _lock_dispatch_authority_source_tables(session)
            market_state = self.market_state_getter()
            live_market_authority_applies = _current_live_market_authority_applies(
                market_state=market_state,
                target_trade_date=resolved_target_date,
            )
            if live_market_authority_applies:
                session.execute(
                    select(CurrentMarketSnapshotCache.id)
                    .where(CurrentMarketSnapshotCache.cache_key == 'dashboard')
                    .with_for_update(read=True)
                ).scalar_one_or_none()
                snapshot_context, snapshot_load_error = (
                    _load_live_market_snapshot_context()
                )
            # This inspection invokes durable source revalidation below.  Do
            # not hold row locks across that nested validation: the validator
            # uses an independent session and may need the same plan rows,
            # which otherwise self-deadlocks until the statement timeout.  The
            # activation ACK path re-locks and rechecks every revision before
            # it persists authority.
            rows = session.execute(
                select(SignalDeciderExecutionPlanItem)
                .where(SignalDeciderExecutionPlanItem.id.in_(row_ids))
                .order_by(SignalDeciderExecutionPlanItem.id.asc())
            ).scalars().all()
            current_scope_state = self._load_latest_decider_scope_state(
                source_market_date=source_market_date,
                target_trade_date=resolved_target_date,
                allow_post_open_intraday_watch=live_market_authority_applies,
                _session=session,
            )
            raw_latest_snapshots = sorted(
                (
                    snapshot
                    for snapshot in current_scope_state['selected_by_key'].values()
                    if snapshot is not None
                ),
                key=lambda snapshot: (
                    snapshot.symbol,
                    _snapshot_agent_name(snapshot),
                    snapshot.id,
                ),
            )
            generation_validation = (
                agent_feedback_orchestrator.revalidate_persisted_decider_snapshots(
                    market_date=source_market_date,
                    snapshots=raw_latest_snapshots,
                    full_source_revalidation_actionable_only=True,
                    policy_context_as_of_date=resolved_target_date,
                )
            )
            valid_snapshot_ids = {
                int(snapshot_id)
                for snapshot_id in generation_validation.get(
                    'valid_snapshot_ids'
                )
                or []
            }
            invalid_snapshot_ids = {
                int(snapshot_id)
                for snapshot_id in generation_validation.get(
                    'invalid_snapshot_ids'
                )
                or []
            }
            latest_snapshots = [
                snapshot
                for snapshot in raw_latest_snapshots
                if int(snapshot.id) in valid_snapshot_ids
            ]
            current_source_run = current_scope_state.get('source_run')
            expired_snapshot_by_key = (
                current_scope_state.get('expired_snapshot_by_key') or {}
            )
            late_intraday_watch_by_key = (
                current_scope_state.get('late_intraday_watch_by_key') or {}
            )

            account_targets, account_target_errors = self._parse_account_targets()
            account_targets_by_reference = {
                target.account_reference: target for target in account_targets
            }
            latest_by_scope = {
                (snapshot.symbol.upper(), _snapshot_agent_name(snapshot)): snapshot
                for snapshot in latest_snapshots
            }
            raw_latest_by_scope = {
                (snapshot.symbol.upper(), _snapshot_agent_name(snapshot)): snapshot
                for snapshot in raw_latest_snapshots
            }
            rows_by_id = {int(row.id): row for row in rows}
            decision_policy_authority_by_version = (
                _load_signal_decider_policy_authority(
                    session,
                    policy_versions=[
                        row.policy_version
                        for row in rows
                        if _normalize_agent_name(row.decision_agent_name)
                        == SIGNAL_DECIDER_AGENT_NAME
                    ],
                )
            )
            issues: list[dict[str, Any]] = []
            row_generation: list[dict[str, Any]] = []
            generation_binds_live_market_snapshot = False

            for row_id in row_ids:
                expected = normalized_bindings[row_id]
                row = rows_by_id.get(row_id)
                if row is None:
                    issues.append(
                        {
                            'row_id': row_id,
                            'reason_code': 'latest_snapshot_replaced',
                            'replacement_action': 'wait',
                            'replacement_actionable': False,
                        }
                    )
                    continue

                decision_agent_name = _normalize_agent_name(row.decision_agent_name)
                scope = (str(row.symbol or '').strip().upper(), decision_agent_name)
                latest = latest_by_scope.get(scope)
                raw_latest = raw_latest_by_scope.get(scope)
                expired_latest = expired_snapshot_by_key.get(scope)
                latest_action = (
                    _effective_short_term_tactical_action(latest)
                    if latest is not None
                    and decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
                    else _effective_signal_action(latest)
                    if latest is not None
                    else 'wait'
                )
                reason_code: str | None = None
                replacement_action = latest_action
                replacement_actionable = bool(
                    latest is not None and _is_actionable_snapshot(latest)
                )
                row_validation = _row_validation_payload(row)
                stored_agent_context = row_validation.get(
                    'agent_context_completeness'
                )
                stored_candidate_symbols = (
                    stored_agent_context.get('candidate_symbols')
                    if isinstance(stored_agent_context, dict)
                    and isinstance(
                        stored_agent_context.get('candidate_symbols'), list
                    )
                    else None
                )
                current_agent_context = (
                    self._build_agent_context_completeness_from_state(
                        source_market_date=source_market_date,
                        candidate_symbols=(
                            stored_candidate_symbols or [scope[0]]
                        ),
                        source_run=(
                            current_source_run
                            if isinstance(current_source_run, dict)
                            else None
                        ),
                        scope_state=current_scope_state,
                    )
                )
                current_agent_context = self._attach_snapshot_generation_validation(
                    agent_context_completeness=current_agent_context,
                    generation_validation=generation_validation,
                )
                current_agent_context = _candidate_agent_context(
                    current_agent_context,
                    symbol=scope[0],
                    decision_agent_name=decision_agent_name,
                )

                if (
                    row.target_trade_date != resolved_target_date
                    or row.source_market_date != source_market_date
                    or row.execution_window != EXECUTION_WINDOW_NEXT_OPEN
                ):
                    reason_code = 'latest_snapshot_replaced'
                elif (
                    raw_latest is not None
                    and int(raw_latest.id) in invalid_snapshot_ids
                ):
                    reason_code = 'decision_input_generation_changed'
                    replacement_action = 'reject'
                    replacement_actionable = False
                elif isinstance(expired_latest, dict):
                    reason_code = 'decision_snapshot_after_target_open'
                    replacement_action = 'reject'
                    replacement_actionable = False
                elif latest is None:
                    reason_code = 'candidate_removed'
                    replacement_action = 'wait'
                    replacement_actionable = False
                elif not _is_actionable_snapshot(latest):
                    reason_code = 'latest_snapshot_not_actionable'
                    replacement_actionable = False
                elif int(row.decision_snapshot_id) != int(latest.id):
                    reason_code = 'latest_snapshot_replaced'
                elif int(expected.get('decision_snapshot_id') or 0) != int(
                    row.decision_snapshot_id
                ):
                    reason_code = 'latest_snapshot_replaced'
                elif expected.get('row_revision_fingerprint') != (
                    _execution_plan_row_authority_fingerprint(row)
                ):
                    reason_code = 'policy_scope_changed'
                elif not _agent_context_authority_matches(
                    stored=(
                        stored_agent_context
                        if isinstance(stored_agent_context, dict)
                        else None
                    ),
                    current=current_agent_context,
                ):
                    reason_code = 'agent_context_authority_changed'
                    replacement_action = 'reject'
                    replacement_actionable = False
                elif scope in late_intraday_watch_by_key:
                    decision_authority = row_validation.get(
                        'decision_authority'
                    )
                    if not (
                        _is_bounded_intraday_watch_snapshot(latest)
                        and isinstance(decision_authority, dict)
                        and decision_authority.get('scope')
                        == 'same_day_intraday_watch'
                        and decision_authority.get('trigger_gated') is True
                        and decision_authority.get('market_order_authority')
                        is False
                        and row_validation.get('handoff_intent')
                        == 'intraday_watch_buy'
                    ):
                        reason_code = 'late_intraday_watch_scope_changed'
                        replacement_action = 'reject'
                        replacement_actionable = False

                target = account_targets_by_reference.get(row.account_reference)
                if (
                    target is None
                    and decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
                    and row.account_reference == UNSPECIFIED_ROUTE_ACCOUNT_REFERENCE
                ):
                    target = NextOpenAccountTarget(
                        label=UNSPECIFIED_ROUTE_ACCOUNT_LABEL,
                        account_reference=UNSPECIFIED_ROUTE_ACCOUNT_REFERENCE,
                        budget_krw=UNSPECIFIED_ROUTE_ACCOUNT_BUDGET_KRW,
                    )
                current_policy_fingerprint = (
                    _next_open_policy_fingerprint([target])
                    if target is not None
                    else None
                )
                if reason_code is None and (
                    account_target_errors
                    or current_policy_fingerprint is None
                    or row_validation.get('preopen_policy_fingerprint')
                    != current_policy_fingerprint
                ):
                    reason_code = 'policy_scope_changed'
                current_decision_policy_authority = (
                    decision_policy_authority_by_version.get(
                        row.policy_version,
                        {
                            'schema_version': (
                                SIGNAL_DECIDER_POLICY_AUTHORITY_SCHEMA_VERSION
                            ),
                            'policy_version': row.policy_version,
                            'status': 'missing',
                            'activated_at': None,
                            'retired_at': None,
                            'rule_bundle_fingerprint': None,
                            'rule_bundle': None,
                        },
                    )
                    if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME
                    else None
                )
                if (
                    reason_code is None
                    and decision_agent_name == SIGNAL_DECIDER_AGENT_NAME
                    and (
                        (
                            row_validation.get('policy_context') or {}
                        ).get('authority')
                        != current_decision_policy_authority
                    )
                ):
                    reason_code = 'policy_scope_changed'
                    replacement_action = 'reject'
                    replacement_actionable = False
                if (
                    reason_code is None
                    and decision_agent_name == SIGNAL_DECIDER_AGENT_NAME
                    and settings.signal_decider_next_open_require_active_policy
                    and str(
                        (current_decision_policy_authority or {}).get('status')
                        or ''
                    ).strip().lower()
                    != 'active'
                ):
                    reason_code = 'policy_scope_changed'
                    replacement_action = 'reject'
                    replacement_actionable = False

                live_authority: dict[str, Any] | None = None
                monitor_only_watch = _row_is_monitor_only_intraday_watch(row)
                if latest is not None and row.planned_side == 'buy':
                    live_authority = _current_live_market_buy_authority(
                        snapshot=latest,
                        target_trade_date=resolved_target_date,
                        market_state=market_state,
                        snapshot_context=snapshot_context,
                        snapshot_load_error=snapshot_load_error,
                    )
                    authority_action = live_authority.get('action')
                    generation_binds_live_market_snapshot = bool(
                        generation_binds_live_market_snapshot
                        or not monitor_only_watch
                    )
                    if (
                        reason_code is None
                        and authority_action == 'reject'
                        and not monitor_only_watch
                    ):
                        reason_code = 'current_live_market_risk_off'
                        replacement_action = 'reject'
                        replacement_actionable = False
                    elif (
                        reason_code is None
                        and authority_action == 'block_new_buy'
                        and not monitor_only_watch
                    ):
                        reason_code = 'current_live_market_evidence_unavailable'
                        replacement_action = 'reject'
                        replacement_actionable = False

                if reason_code is not None:
                    issues.append(
                        {
                            'row_id': row_id,
                            'reason_code': reason_code,
                            'replacement_action': replacement_action,
                            'replacement_actionable': replacement_actionable,
                        }
                    )
                row_generation.append(
                    {
                        'row_id': row_id,
                        'row_revision_fingerprint': (
                            _execution_plan_row_authority_fingerprint(row)
                        ),
                        'decision_snapshot_id': int(row.decision_snapshot_id),
                        'latest_decision_snapshot_id': (
                            int(latest.id) if latest is not None else None
                        ),
                        'latest_decision_snapshot_fingerprint': (
                            _snapshot_cohort_fingerprint([latest])
                            if latest is not None
                            else None
                        ),
                        'current_policy_fingerprint': current_policy_fingerprint,
                        'current_decision_policy_authority': (
                            current_decision_policy_authority
                        ),
                        'agent_context_authority': {
                            'stored_status': (
                                stored_agent_context.get('status')
                                if isinstance(stored_agent_context, dict)
                                else None
                            ),
                            'stored_fingerprint': (
                                stored_agent_context.get('authority_fingerprint')
                                if isinstance(stored_agent_context, dict)
                                else None
                            ),
                            'current_status': current_agent_context.get('status'),
                            'current_fingerprint': current_agent_context.get(
                                'authority_fingerprint'
                            ),
                        },
                        'live_authority': (
                            {
                                'scope': 'monitor_only_intraday_watch',
                                'buy_submission_authority': (
                                    'delegated_to_exec_fence'
                                ),
                            }
                            if monitor_only_watch
                            else _stable_live_market_authority_generation_material(
                                live_authority
                            )
                        ),
                    }
                )

            generation_material = {
                'schema_version': 'dispatch_authority_generation_v2',
                'target_trade_date': resolved_target_date,
                'source_market_date': source_market_date,
                'row_bindings': normalized_bindings,
                'rows': row_generation,
                'market_state': _stable_market_state_generation_material(
                    market_state
                ),
                'live_market_snapshot_fingerprint': (
                    _live_market_snapshot_fingerprint(
                        snapshot_context,
                        load_error=snapshot_load_error,
                    )
                    if generation_binds_live_market_snapshot
                    else 'monitor_only_delegated_to_exec_fence'
                ),
                'decision_input_generation_validation_fingerprint': (
                    generation_validation.get('generation_fingerprint')
                ),
                'account_target_errors': account_target_errors,
                'issues': issues,
            }
            canonical = json.dumps(
                _to_json_safe(generation_material),
                ensure_ascii=True,
                sort_keys=True,
                separators=(',', ':'),
            )
            generation_fingerprint = hashlib.sha256(
                canonical.encode('utf-8')
            ).hexdigest()

        first_issue = issues[0] if issues else {}
        return {
            'status': 'invalid' if issues else 'valid',
            'generation_fingerprint': generation_fingerprint,
            'reason_code': first_issue.get('reason_code'),
            'replacement_action': first_issue.get('replacement_action'),
            'replacement_actionable': first_issue.get(
                'replacement_actionable'
            ),
            'issues': issues,
        }

    def apply_dispatch_authority_generation_fence(
        self,
        *,
        target_trade_date: str | date,
        expected_row_bindings: dict[int, dict[str, Any]],
    ) -> dict[str, Any]:
        """Durably fence exact rows after a dispatch-generation mismatch."""
        normalized_bindings = {
            int(row_id): copy.deepcopy(binding)
            for row_id, binding in expected_row_bindings.items()
            if isinstance(binding, dict)
        }
        now = _utcnow()
        blocked_count = 0
        staged_revocation_count = 0
        with session_scope() as session:
            generation = self.inspect_dispatch_authority_generation(
                target_trade_date=target_trade_date,
                expected_row_bindings=normalized_bindings,
                _session=session,
            )
            if generation.get('status') == 'valid':
                return {
                    **generation,
                    'blocked_count': 0,
                    'staged_revocation_count': 0,
                }

            issue_by_row_id = {
                int(issue['row_id']): issue
                for issue in generation.get('issues') or []
                if isinstance(issue, dict) and issue.get('row_id') is not None
            }
            rows = session.execute(
                select(SignalDeciderExecutionPlanItem)
                .where(
                    SignalDeciderExecutionPlanItem.id.in_(
                        sorted(normalized_bindings)
                    )
                )
                .order_by(SignalDeciderExecutionPlanItem.id.asc())
                .with_for_update()
            ).scalars().all()
            for row in rows:
                issue = issue_by_row_id.get(int(row.id))
                if issue is None:
                    continue
                reason_code = (
                    _normalize_optional_text(issue.get('reason_code'))
                    or 'current_live_market_evidence_unavailable'
                )
                reason = _dispatch_authority_issue_reason(reason_code)
                submission = (
                    row.submission_payload
                    if isinstance(row.submission_payload, dict)
                    else {}
                )
                exec_dispatch = (
                    submission.get('exec_dispatch')
                    if isinstance(submission.get('exec_dispatch'), dict)
                    else {}
                )
                item_links = exec_dispatch.get('item_links')
                has_exact_remote_acceptance = bool(
                    str(exec_dispatch.get('dispatch_status') or '').strip().lower()
                    == 'accepted'
                    and isinstance(item_links, list)
                    and item_links
                    and all(
                        isinstance(link, dict)
                        and _normalize_optional_text(link.get('core_item_key'))
                        and _normalize_optional_text(link.get('exec_plan_id'))
                        and _normalize_optional_text(link.get('exec_plan_item_id'))
                        for link in item_links
                    )
                )
                if _is_dispatch_terminal_status(row.execution_status) and (
                    has_exact_remote_acceptance
                ):
                    observation_material = '|'.join(
                        (
                            reason_code,
                            str(generation.get('generation_fingerprint') or ''),
                            str(row.id),
                            str(row.decision_snapshot_id),
                        )
                    )
                    self._stage_terminal_revocation(
                        row=row,
                        replacement_snapshot=None,
                        replacement_observation_id=(
                            'observation:dispatch_authority_generation:'
                            f'{hashlib.sha256(observation_material.encode("utf-8")).hexdigest()[:20]}'
                        ),
                        replacement_action=(
                            _normalize_optional_text(
                                issue.get('replacement_action')
                            )
                            or 'reject'
                        ),
                        reason=reason,
                        now=now,
                    )
                    staged_revocation_count += 1
                    continue
                self._set_blocked_row(row=row, reason=reason, now=now)
                blocked_count += 1
            session.flush()
        return {
            **generation,
            'blocked_count': blocked_count,
            'staged_revocation_count': staged_revocation_count,
        }

    async def _get_market_state_async(self) -> MarketState:
        if self._uses_default_market_state_getter:
            return await async_get_market_state()
        result = self.market_state_getter()
        if inspect.isawaitable(result):
            return await result
        return result

    def _build_agent_context_completeness_context(
        self,
        *,
        source_market_date: date,
        candidate_symbols: Sequence[str] | None = None,
        scope_state: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        normalized_symbols = sorted(
            {
                str(symbol or '').strip().upper()
                for symbol in (candidate_symbols or [])
                if str(symbol or '').strip()
            }
        )
        required_agents = [
            SHORT_TERM_DECIDER_AGENT_NAME,
            SIGNAL_DECIDER_AGENT_NAME,
        ]
        try:
            if scope_state is None:
                scope_state = self._load_latest_decider_scope_state(
                    source_market_date=source_market_date
                )
            if 'source_run' in scope_state:
                source_run = scope_state.get('source_run')
            else:
                # Preserve compatibility for callers/tests that provide a legacy
                # preloaded scope shape without its source-run snapshot.
                source_run = agent_context_feedback_run_state_service.find_latest_run(
                    market_date=source_market_date,
                    requested_symbols=None,
                    requested_roles=required_agents,
                    request_modes=[DAILY_RETRY_CYCLE_MODE],
                )
        except Exception as exc:  # noqa: BLE001
            return {
                'schema_version': 'agent_context_completeness_v1',
                'source_market_date': source_market_date.isoformat(),
                'candidate_symbols': normalized_symbols,
                'candidate_set_basis': (
                    'latest_signal_decider_snapshots'
                    if normalized_symbols
                    else 'source_decision_run'
                ),
                'status': 'unavailable',
                'has_incomplete_agent_context': None,
                'reason': 'agent_context_completeness_lookup_failed',
                'error_type': type(exc).__name__,
            }

        return self._build_agent_context_completeness_from_state(
            source_market_date=source_market_date,
            candidate_symbols=normalized_symbols,
            source_run=source_run if isinstance(source_run, dict) else None,
            scope_state=scope_state,
        )

    def _build_agent_context_completeness_from_state(
        self,
        *,
        source_market_date: date,
        candidate_symbols: Sequence[str] | None,
        source_run: dict[str, Any] | None,
        scope_state: dict[str, Any],
    ) -> dict[str, Any]:
        normalized_symbols = sorted(
            {
                str(symbol or '').strip().upper()
                for symbol in (candidate_symbols or [])
                if str(symbol or '').strip()
            }
        )
        required_agents = [
            SHORT_TERM_DECIDER_AGENT_NAME,
            SIGNAL_DECIDER_AGENT_NAME,
        ]

        state_role_scopes = scope_state.get('source_role_symbol_scopes')
        source_role_scopes = (
            {
                _normalize_agent_name(agent_name): list(symbols)
                for agent_name, symbols in state_role_scopes.items()
                if isinstance(symbols, list)
            }
            if isinstance(state_role_scopes, dict)
            else self._decider_role_symbol_scopes(source_run)
        )
        source_scope_keys = {
            (symbol, agent_name)
            for agent_name, symbols in source_role_scopes.items()
            for symbol in symbols
        }
        source_cohort_symbols = sorted({symbol for symbol, _ in source_scope_keys})

        selected_by_key = scope_state['selected_by_key']
        authoritative_run_id_by_key = scope_state['authoritative_run_id_by_key']
        failures_by_key = scope_state['failures_by_key']
        raw_evidenced_scope_keys = scope_state.get('evidenced_scope_keys')
        evidenced_scope_keys = (
            set(raw_evidenced_scope_keys)
            if raw_evidenced_scope_keys is not None
            else {
                key
                for key, snapshot in selected_by_key.items()
                if snapshot is not None
            }
        )
        blocked_source_scope_keys = set(
            scope_state.get('blocked_source_scope_keys') or ()
        )
        weekly_policy_rebind_blocked_scope_keys = set(
            scope_state.get('weekly_policy_rebind_blocked_scope_keys') or ()
        )

        def assess_scope(
            scope_keys: set[tuple[str, str]],
            *,
            invalid_scope_keys: set[tuple[str, str]] | None = None,
        ) -> dict[str, Any]:
            invalid_keys = invalid_scope_keys or set()
            completed_keys = {
                key
                for key in scope_keys
                if (
                    key not in invalid_keys
                    and key in evidenced_scope_keys
                    and selected_by_key.get(key) is not None
                )
            }
            failed_rows: list[dict[str, Any]] = []
            failed_keys: set[tuple[str, str]] = set()
            for key in scope_keys - completed_keys - invalid_keys:
                failure = failures_by_key.get(key)
                authoritative_run_id = authoritative_run_id_by_key.get(key)
                if not isinstance(failure, dict) or not authoritative_run_id:
                    continue
                if str(failure.get('run_id') or '').strip() != authoritative_run_id:
                    continue
                failed_keys.add(key)
                failed_rows.append(failure)
            pending_keys = scope_keys - completed_keys - failed_keys - invalid_keys
            return {
                'completed_scope_keys': completed_keys,
                'failed_scope_keys': failed_keys,
                'pending_scope_keys': pending_keys,
                'blocked_source_scope_keys': (
                    scope_keys & blocked_source_scope_keys
                ),
                'weekly_policy_rebind_blocked_scope_keys': (
                    scope_keys & weekly_policy_rebind_blocked_scope_keys
                ),
                'invalid_scope_keys': invalid_keys,
                'failed_rows': failed_rows,
                'failure_group_map': build_failure_groups(failed_rows),
            }

        cohort_assessment = assess_scope(set(source_scope_keys))
        source_parent_runs = [
            run
            for run in (scope_state.get('source_parent_runs') or [])
            if isinstance(run, dict)
        ]
        source_parent_status_by_id = {
            str(run.get('run_id') or '').strip(): str(
                run.get('status') or ''
            ).strip().lower()
            for run in source_parent_runs
            if str(run.get('run_id') or '').strip()
        }
        source_parent_run_id_by_key = scope_state.get(
            'source_parent_run_id_by_key'
        )
        if not isinstance(source_parent_run_id_by_key, dict):
            source_parent_run_id_by_key = {
                key: str(source_run.get('run_id') or '').strip()
                for key in source_scope_keys
            } if isinstance(source_run, dict) else {}

        def classify_assessment(assessment: dict[str, Any]) -> tuple[str, str | None]:
            if source_run is None:
                return 'unknown', 'source_decision_cohort_missing'
            if not source_role_scopes:
                return 'unknown', 'source_decision_cohort_scope_missing'
            if assessment['invalid_scope_keys']:
                return 'incomplete', 'candidate_symbols_outside_source_cohort'
            if assessment['weekly_policy_rebind_blocked_scope_keys']:
                return 'incomplete', 'weekly_policy_rebind_cohort_incomplete'
            blocked_keys = assessment['blocked_source_scope_keys']
            if blocked_keys:
                blocked_statuses = {
                    source_parent_status_by_id.get(
                        source_parent_run_id_by_key.get(key),
                        '',
                    )
                    for key in blocked_keys
                }
                if 'running' in blocked_statuses:
                    return 'incomplete', 'source_decision_cohort_running'
                return 'incomplete', 'source_decision_cohort_not_terminal'
            if assessment['failed_scope_keys'] or assessment['pending_scope_keys']:
                return 'incomplete', 'agent_context_terminal_scope_incomplete'
            return 'complete', None

        cohort_status, cohort_reason = classify_assessment(cohort_assessment)

        ordered_run_snapshots = [
            run
            for run in (scope_state.get('run_snapshots') or [])
            if isinstance(run, dict)
        ]

        def serialize_run(run: dict[str, Any] | None) -> dict[str, Any] | None:
            if not isinstance(run, dict):
                return None
            return {
                'run_id': run.get('run_id'),
                'status': run.get('status'),
                'symbols_total': run.get('symbols_total'),
                'completed_count': run.get('completed_count'),
                'failed_count': run.get('failed_count'),
                'started_at': run.get('started_at').isoformat()
                if hasattr(run.get('started_at'), 'isoformat')
                else run.get('started_at'),
                'completed_at': run.get('completed_at').isoformat()
                if hasattr(run.get('completed_at'), 'isoformat')
                else run.get('completed_at'),
            }

        def latest_run_for_scope(
            scope_keys: set[tuple[str, str]],
        ) -> dict[str, Any] | None:
            parent_ids = {
                source_parent_run_id_by_key.get(key)
                for key in scope_keys
                if source_parent_run_id_by_key.get(key)
            }
            for run in [*ordered_run_snapshots, *reversed(source_parent_runs)]:
                if str(run.get('run_id') or '').strip() in parent_ids:
                    return serialize_run(run)
            return serialize_run(source_run)

        def build_payload(
            symbols: Sequence[str],
            *,
            include_full_cohort_details: bool,
            decision_agent_name: str | None = None,
        ) -> dict[str, Any]:
            payload_symbols = sorted(set(symbols))
            payload_scope_keys = (
                {
                    (symbol, agent_name)
                    for symbol, agent_name in selected_by_key
                    if symbol in payload_symbols
                    and agent_name in required_agents
                    and (
                        decision_agent_name is None
                        or agent_name == decision_agent_name
                    )
                }
                if payload_symbols
                else set(source_scope_keys)
            )
            payload_out_of_cohort = sorted(
                payload_scope_keys - source_scope_keys
            )
            assessment = assess_scope(
                payload_scope_keys,
                invalid_scope_keys=set(payload_out_of_cohort),
            )
            latest_run_payload = latest_run_for_scope(payload_scope_keys)
            status, reason = classify_assessment(assessment)
            failed_rows = assessment['failed_rows']
            grouped_failures = assessment['failure_group_map']
            by_failure_kind = Counter(
                str(row.get('failure_kind') or 'dispatch_failed')
                for row in failed_rows
            )
            payload_symbol_set = set(payload_symbols)
            payload_source_role_scopes = (
                source_role_scopes
                if include_full_cohort_details
                else {
                    agent_name: [
                        symbol
                        for symbol in role_symbols
                        if symbol in payload_symbol_set
                    ]
                    for agent_name, role_symbols in source_role_scopes.items()
                    if (
                        decision_agent_name is None
                        or agent_name == decision_agent_name
                    )
                }
            )
            return {
                'schema_version': 'agent_context_completeness_v1',
                'source_market_date': source_market_date.isoformat(),
                'candidate_symbols': payload_symbols,
                'decision_agent_name': decision_agent_name,
                'candidate_set_basis': (
                    'latest_signal_decider_snapshots'
                    if payload_symbols
                    else 'source_decision_run'
                ),
                'status': status,
                'has_incomplete_agent_context': (
                    None
                    if status in {'unknown', 'unavailable'}
                    else status != 'complete'
                ),
                'reason': reason,
                'cohort_status': cohort_status,
                'cohort_reason': cohort_reason,
                'candidate_set_definitive': cohort_status == 'complete',
                'authority_fingerprint': self._agent_context_authority_fingerprint(
                    source_run=source_run,
                    scope_state=scope_state,
                    candidate_symbols=payload_symbols,
                    candidate_scope_keys=payload_scope_keys,
                ),
                'source_role_symbol_scopes': payload_source_role_scopes,
                'source_cohort_symbols': (
                    source_cohort_symbols
                    if include_full_cohort_details
                    else [
                        symbol
                        for symbol in source_cohort_symbols
                        if symbol in payload_symbol_set
                    ]
                ),
                'source_cohort_symbol_count': len(source_cohort_symbols),
                'evaluation_scope_count': len(payload_scope_keys),
                'completed_scope_count': len(assessment['completed_scope_keys']),
                'pending_scope_count': len(assessment['pending_scope_keys']),
                'out_of_cohort_scopes': [
                    {'symbol': symbol, 'agent_name': agent_name}
                    for symbol, agent_name in payload_out_of_cohort
                ],
                'latest_run': latest_run_payload,
                'failure_count': len(assessment['failed_scope_keys']),
                'failure_group_count': len(grouped_failures),
                'by_failure_kind': dict(sorted(by_failure_kind.items())),
                'failure_groups': list(grouped_failures.values())[:20],
                'cohort_completed_scope_count': len(
                    cohort_assessment['completed_scope_keys']
                ),
                'cohort_pending_scope_count': len(
                    cohort_assessment['pending_scope_keys']
                ),
                'cohort_failure_count': len(
                    cohort_assessment['failed_scope_keys']
                ),
                'cohort_failure_groups': list(
                    cohort_assessment['failure_group_map'].values()
                )[:20]
                if include_full_cohort_details
                else [],
            }

        result = build_payload(
            normalized_symbols,
            include_full_cohort_details=True,
        )
        result['_candidate_contexts_by_symbol'] = {
            symbol: build_payload(
                [symbol],
                include_full_cohort_details=False,
            )
            for symbol in normalized_symbols
        }
        result['_candidate_contexts_by_key'] = {
            (symbol, decision_agent_name): build_payload(
                [symbol],
                include_full_cohort_details=False,
                decision_agent_name=decision_agent_name,
            )
            for symbol, decision_agent_name in selected_by_key
            if symbol in normalized_symbols
            and decision_agent_name in required_agents
        }
        return result

    def list_plan_items(
        self,
        *,
        target_trade_date: str | date | None = None,
        account_reference: str | None = None,
        refresh: bool = False,
        _live_market_snapshot_loop: asyncio.AbstractEventLoop | None = None,
    ) -> dict[str, Any]:
        resolved_target_date = self._resolve_target_trade_date(target_trade_date)
        source_market_date = _previous_trading_day(resolved_target_date)
        if refresh:
            self.refresh_plan_items(
                target_trade_date=resolved_target_date,
                trigger='route_refresh',
                _live_market_snapshot_loop=_live_market_snapshot_loop,
            )
        rows = self._load_plan_rows(
            target_trade_date=resolved_target_date,
            account_reference=account_reference,
            include_payloads=True,
        )
        agent_context_completeness = self._build_agent_context_completeness_context(
            source_market_date=source_market_date,
            candidate_symbols=[row.symbol for row in rows],
        )
        runtime = self.runtime_status()
        return {
            'request': {
                'target_trade_date': resolved_target_date.isoformat(),
                'account_reference': account_reference,
                'refresh': refresh,
            },
            'runtime': runtime,
            'summary': self._build_summary(
                rows=rows,
                target_trade_date=resolved_target_date,
                runtime=runtime,
                source_market_date=source_market_date,
                agent_context_completeness=agent_context_completeness,
            ),
            'items': [self._serialize_row(row) for row in rows],
        }

    def list_plan_overview(
        self,
        *,
        target_trade_date: str | date | None = None,
    ) -> dict[str, Any]:
        resolved_target_date = self._resolve_target_trade_date(target_trade_date)
        model = SignalDeciderExecutionPlanItem
        price_fields = ('raw_action', 'trigger_price', 'chase_limit_price', 'target_price', 'stop_loss_price',
                        'entry_score_10', 'model_confidence_score_10', 'entry_selection')
        # Project display fields and bounded selection evidence, never full decision blobs.
        stmt = select(
            model,
            *(model.traceability_payload[field].label(field) for field in price_fields),
            model.traceability_payload['tactical_action'].label('tactical_action'),
        ).options(
            defer(model.traceability_payload),
            defer(model.validation_payload),
            defer(model.submission_payload),
        ).where(
            model.execution_window == EXECUTION_WINDOW_NEXT_OPEN,
            model.target_trade_date == resolved_target_date,
        ).order_by(model.decision_agent_name, model.symbol, model.id)
        with session_scope() as session:
            selected = session.execute(stmt).all()
            rows = [selected_row[0] for selected_row in selected]
            summary = self._build_summary(
                rows=rows,
                target_trade_date=resolved_target_date,
                runtime=self.runtime_status(),
            )
            items = []
            for selected_row in selected:
                row = selected_row[0]
                display = {field: selected_row._mapping[field] for field in price_fields}
                display['raw_action'] = display['raw_action'] or selected_row._mapping['tactical_action']
                items.append({
                    'symbol': row.symbol,
                    'decision_agent_name': row.decision_agent_name,
                    'eligibility_status': row.eligibility_status,
                    'execution_status': row.execution_status,
                    **display,
                })
        return {
            'summary': {key: summary[key] for key in (
                'target_trade_date', 'source_market_date', 'items_total',
                'planned_count', 'blocked_count', 'awaiting_trigger_count',
            )},
            'items': items,
        }

    def refresh_plan_if_due(
        self,
        *,
        target_trade_date: str | date | None = None,
        _live_market_snapshot_loop: asyncio.AbstractEventLoop | None = None,
    ) -> dict[str, Any]:
        return self.refresh_plan_items(
            target_trade_date=target_trade_date,
            trigger='preopen_scheduler',
            _compact_response=True,
            _live_market_snapshot_loop=_live_market_snapshot_loop,
        )

    def refresh_plan_items(
        self,
        *,
        target_trade_date: str | date | None = None,
        trigger: str = 'manual',
        force: bool = False,
        completion_parent_proof: Mapping[str, Any] | None = None,
        _compact_response: bool = False,
        _live_market_snapshot_loop: asyncio.AbstractEventLoop | None = None,
    ) -> dict[str, Any]:
        for attempt in range(PLAN_REFRESH_REVISION_RETRY_ATTEMPTS):
            try:
                return self._refresh_plan_items_once(
                    target_trade_date=target_trade_date,
                    trigger=trigger,
                    force=force,
                    completion_parent_proof=completion_parent_proof,
                    _compact_response=_compact_response,
                    _live_market_snapshot_loop=_live_market_snapshot_loop,
                )
            except _PlanRefreshRevisionConflict as exc:
                if attempt + 1 >= PLAN_REFRESH_REVISION_RETRY_ATTEMPTS:
                    raise RuntimeError(
                        'next-open plan refresh could not bind stable decision inputs; '
                        f'last_conflict={exc}'
                    ) from exc
                logger.warning(
                    'Retrying next-open plan refresh after decision inputs changed: '
                    'target_trade_date=%s attempt=%s/%s conflict=%s',
                    target_trade_date,
                    attempt + 1,
                    PLAN_REFRESH_REVISION_RETRY_ATTEMPTS,
                    exc,
                )
                time.sleep(
                    PLAN_REFRESH_REVISION_RETRY_DELAY_SECONDS * (2**attempt)
                )
        raise AssertionError('unreachable next-open plan refresh retry state')

    def _refresh_plan_items_once(
        self,
        *,
        target_trade_date: str | date | None = None,
        trigger: str = 'manual',
        force: bool = False,
        completion_parent_proof: Mapping[str, Any] | None = None,
        _compact_response: bool = False,
        _live_market_snapshot_loop: asyncio.AbstractEventLoop | None = None,
    ) -> dict[str, Any]:
        resolved_target_date = self._resolve_target_trade_date(target_trade_date)
        source_market_date = _previous_trading_day(resolved_target_date)
        runtime = self.runtime_status()
        completion_scope_authority = (
            _normalize_strict_decider_completion_authority(
                completion_parent_proof
            )
            if completion_parent_proof is not None
            else None
        )
        if (
            completion_parent_proof is not None
            and completion_scope_authority is None
        ):
            return {
                'status': 'blocked',
                'reason': 'invalid_parent_completion_scope_proof',
                'request': {
                    'target_trade_date': resolved_target_date.isoformat(),
                    'trigger': trigger,
                },
                'runtime': runtime,
                'completion_manifest': None,
                'items': [],
            }
        selection_market_state = self.market_state_getter()
        allow_post_open_intraday_watch = (
            _current_live_market_authority_applies(
                market_state=selection_market_state,
                target_trade_date=resolved_target_date,
            )
        )
        snapshot_generation_state = (
            self._load_latest_snapshot_generation_state(
                source_market_date=source_market_date,
                target_trade_date=resolved_target_date,
                allow_post_open_intraday_watch=(
                    allow_post_open_intraday_watch
                ),
                completion_scope_authority=completion_scope_authority,
            )
        )
        snapshots = snapshot_generation_state['snapshots']
        expired_snapshot_by_key = (
            snapshot_generation_state.get('expired_snapshot_by_key') or {}
        )
        generation_validation = snapshot_generation_state[
            'generation_validation'
        ]
        weekly_policy_rebind: dict[str, Any] | None = None
        if (
            trigger == 'preopen_scheduler'
            and self.weekly_policy_rebind_coordinator is not None
            and _generation_requires_policy_rebind(generation_validation)
        ):
            try:
                weekly_policy_rebind = (
                    self.weekly_policy_rebind_coordinator(
                        target_trade_date=resolved_target_date
                    )
                )
            except Exception as exc:  # noqa: BLE001
                logger.exception(
                    'Weekly policy rebind backstop failed before next-open '
                    'refresh: target_trade_date=%s error=%s',
                    resolved_target_date,
                    exc,
                )
                weekly_policy_rebind = {
                    'status': 'blocked',
                    'reason': 'weekly_policy_rebind_backstop_failed',
                    'error_type': type(exc).__name__,
                }
            if str(
                (weekly_policy_rebind or {}).get('status') or ''
            ).lower() in {'completed', 'noop'}:
                snapshot_generation_state = (
                    self._load_latest_snapshot_generation_state(
                        source_market_date=source_market_date,
                        target_trade_date=resolved_target_date,
                        allow_post_open_intraday_watch=(
                            allow_post_open_intraday_watch
                        ),
                        completion_scope_authority=(
                            completion_scope_authority
                        ),
                    )
                )
                snapshots = snapshot_generation_state['snapshots']
                expired_snapshot_by_key = (
                    snapshot_generation_state.get(
                        'expired_snapshot_by_key'
                    )
                    or {}
                )
                generation_validation = snapshot_generation_state[
                    'generation_validation'
                ]
        account_targets, account_target_errors = self._parse_account_targets()
        account_targets_setting_configured = bool(
            settings.signal_decider_next_open_account_targets.strip()
        )
        plan_policy_fingerprint = _next_open_policy_fingerprint(account_targets)
        signal_policy_versions = _actionable_signal_policy_versions(snapshots)
        policy_cache = {
            policy_version: (
                signal_decider_loop_service.get_policy_prompt_context(
                    policy_version=policy_version
                )
            )
            for policy_version in signal_policy_versions
        }
        enrichment_preflight = (
            {
                'market_date': source_market_date.isoformat(),
                'status': 'force_bypassed',
                'allowed': True,
                'failed_categories': [],
                'category_row_counts': {},
            }
            if force
            else self.inspect_source_market_enrichment_preflight(
                source_market_date=source_market_date,
                trigger=trigger,
            )
        )
        enrichment_preflight_blocked = not force and not enrichment_preflight.get('allowed')
        agent_context_completeness = self._build_agent_context_completeness_context(
            source_market_date=source_market_date,
            candidate_symbols=[
                snapshot.symbol
                for snapshot in snapshot_generation_state['raw_snapshots']
            ],
            scope_state=snapshot_generation_state['scope_state'],
        )
        base_agent_context_authority = str(
            agent_context_completeness.get('authority_fingerprint') or ''
        ).strip()
        agent_context_completeness = self._attach_snapshot_generation_validation(
            agent_context_completeness=agent_context_completeness,
            generation_validation=generation_validation,
        )
        actionable_snapshot_scopes = {
            (snapshot.symbol, _snapshot_agent_name(snapshot))
            for snapshot in snapshots
            if _is_actionable_snapshot(snapshot)
        }
        latest_snapshot_scopes = {
            (snapshot.symbol, _snapshot_agent_name(snapshot))
            for snapshot in snapshots
        }
        invalid_snapshot_ids = {
            int(snapshot_id)
            for snapshot_id in generation_validation.get(
                'invalid_snapshot_ids'
            )
            or []
        }
        invalid_snapshot_scopes = {
            (snapshot.symbol, _snapshot_agent_name(snapshot))
            for snapshot in snapshot_generation_state['raw_snapshots']
            if int(snapshot.id) in invalid_snapshot_ids
        }
        actionable_short_term_symbols = [
            snapshot.symbol for snapshot in snapshots if _is_actionable_short_term_snapshot(snapshot)
        ]
        actionable_signal_symbols = [
            snapshot.symbol
            for snapshot in snapshots
            if _snapshot_agent_name(snapshot) == SIGNAL_DECIDER_AGENT_NAME
            and _is_actionable_snapshot(snapshot)
        ]
        signal_candidate_enrichment_by_symbol = (
            self._inspect_candidate_pykrx_enrichment(
                source_market_date=source_market_date,
                symbols=actionable_signal_symbols,
                categories=(
                    enrichment_preflight.get('required_categories')
                    or list(REQUIRED_EXEC_DECIDER_PYKRX_ENRICHMENT_CATEGORIES)
                ),
            )
            if not force and actionable_signal_symbols
            else {}
        )
        short_term_candidate_enrichment_by_symbol = (
            self._repair_and_inspect_candidate_pykrx_enrichment(
                source_market_date=source_market_date,
                symbols=actionable_short_term_symbols,
                categories=(
                    enrichment_preflight.get('required_categories')
                    or list(REQUIRED_EXEC_DECIDER_PYKRX_ENRICHMENT_CATEGORIES)
                ),
            )
            if not force and actionable_short_term_symbols
            else {}
        )
        candidate_enrichment_by_symbol = {
            **signal_candidate_enrichment_by_symbol,
            **short_term_candidate_enrichment_by_symbol,
        }
        # Load matured outcomes once per batch, before locking or sampling live authority.
        signal_edges = {}
        if (settings.signal_rebound_enabled and _exec_agent_sizing_dispatch_enabled()
                and any(_is_signal_trigger_entry_snapshot(s) for s in snapshots)):
            try:
                signal_edges = load_signal_edges(as_of=_utcnow(), target_trade_date=resolved_target_date)
            except Exception as exc:
                logger.warning('Signal WAIT evidence unavailable (%s)', type(exc).__name__)

        # Source validation and enrichment repair can take longer than the live
        # snapshot freshness window. Refresh and sample live authority only
        # after that expensive pre-lock work, then bind the same generation
        # again under the authority lock below.
        initial_market_state = self.market_state_getter()
        initial_live_market_authority_applies = (
            _current_live_market_authority_applies(
                market_state=initial_market_state,
                target_trade_date=resolved_target_date,
            )
        )
        live_market_snapshot_context: dict[str, Any] | None = None
        live_market_snapshot_load_error = False
        live_market_snapshot_refresh_error = False
        if (
            initial_live_market_authority_applies
            and self.live_market_snapshot_refresher is not None
        ):
            try:
                _run_live_market_snapshot_refresher_on_loop(
                    self.live_market_snapshot_refresher,
                    event_loop=_live_market_snapshot_loop,
                    trigger=f'next_open_plan:{trigger}',
                )
            except Exception as exc:
                live_market_snapshot_refresh_error = True
                live_market_snapshot_load_error = True
                logger.exception(
                    'Live market snapshot refresh failed before next-open plan '
                    'authority binding: target_trade_date=%s trigger=%s error=%s',
                    resolved_target_date,
                    trigger,
                    exc,
                )
        if (
            initial_live_market_authority_applies
            and not live_market_snapshot_refresh_error
        ):
            (
                live_market_snapshot_context,
                live_market_snapshot_load_error,
            ) = _load_live_market_snapshot_context()
        initial_live_market_snapshot_fingerprint = (
            _live_market_snapshot_fingerprint(
                live_market_snapshot_context,
                load_error=live_market_snapshot_load_error,
            )
        )
        price_cache: dict[str, int | None] = {}
        desired_keys: set[tuple[str, str, str]] = set()
        completion_manifest: dict[str, Any] | None = None
        now = _utcnow()

        with session_scope() as session:
            _set_plan_refresh_transaction_timeouts(session)
            _acquire_plan_refresh_advisory_lock(
                session,
                target_trade_date=resolved_target_date,
            )
            # A source SHARE lock would block the decider's own lease UPDATE.
            # Recheck after preflight, under the date lock, before taking that fence.
            if (
                trigger == 'preopen_scheduler'
                and _compact_response
                and not force
                and completion_parent_proof is None
                and initial_market_state.state == 'PREOPEN'
                and initial_market_state.market == 'KRX'
                and initial_market_state.is_trading_day
                and initial_market_state.server_time[:10] == resolved_target_date.isoformat()
                and _can_defer_preopen_refresh(
                    session, source_market_date=source_market_date, target_trade_date=resolved_target_date,
                    scope_state=snapshot_generation_state['scope_state'],
                )
                and self.market_state_getter().state == 'PREOPEN'
            ):
                return {
                    'triggered': False,
                    'status': 'deferred',
                    'reason': 'source_decision_cohort_running',
                    'completion_manifest': None,
                    'items': [],
                }
            _lock_dispatch_authority_source_tables(session)
            if not force:
                # Repairs must finish before these source-table locks are held,
                # but their earlier reads cannot authorize a plan: a full-market
                # replacement may have committed between that read and this lock.
                # Re-read every PyKRX authority input from the locked generation.
                enrichment_preflight = (
                    self.inspect_source_market_enrichment_preflight(
                        source_market_date=source_market_date,
                        trigger=trigger,
                    )
                )
                enrichment_preflight_blocked = not enrichment_preflight.get(
                    'allowed'
                )
                locked_required_categories = (
                    enrichment_preflight.get('required_categories')
                    or list(
                        REQUIRED_EXEC_DECIDER_PYKRX_ENRICHMENT_CATEGORIES
                    )
                )
                locked_signal_candidate_enrichment = (
                    self._inspect_candidate_pykrx_enrichment(
                        source_market_date=source_market_date,
                        symbols=actionable_signal_symbols,
                        categories=locked_required_categories,
                    )
                    if actionable_signal_symbols
                    else {}
                )
                locked_short_term_candidate_enrichment = (
                    self._inspect_candidate_pykrx_enrichment(
                        source_market_date=source_market_date,
                        symbols=actionable_short_term_symbols,
                        categories=locked_required_categories,
                    )
                    if actionable_short_term_symbols
                    else {}
                )
                candidate_enrichment_by_symbol = {
                    **locked_signal_candidate_enrichment,
                    **locked_short_term_candidate_enrichment,
                }
            policy_authority_by_version = (
                _load_signal_decider_policy_authority(
                    session,
                    policy_versions=signal_policy_versions,
                )
            )
            for policy_version in signal_policy_versions:
                cached_context = copy.deepcopy(
                    policy_cache.get(policy_version) or {}
                )
                policy_authority = policy_authority_by_version.get(
                    policy_version,
                    {
                        'schema_version': (
                            SIGNAL_DECIDER_POLICY_AUTHORITY_SCHEMA_VERSION
                        ),
                        'policy_version': policy_version,
                        'status': 'missing',
                        'activated_at': None,
                        'retired_at': None,
                        'rule_bundle_fingerprint': None,
                        'rule_bundle': None,
                    },
                )
                locked_status = str(
                    policy_authority.get('status') or ''
                ).strip().lower()
                cached_context['current_version'] = policy_version
                cached_context['status'] = locked_status
                cached_context['rule_bundle'] = copy.deepcopy(
                    policy_authority.get('rule_bundle') or {}
                )
                cached_context['policy_authority'] = policy_authority
                policy_cache[policy_version] = cached_context
            # Re-sample the clock and live evidence only after the authority
            # lock is held. A PREOPEN -> OPEN transition between the initial
            # planning read and this transaction must not preserve stale BUY
            # authority.
            current_market_state = self.market_state_getter()
            live_market_authority_applies = (
                _current_live_market_authority_applies(
                    market_state=current_market_state,
                    target_trade_date=resolved_target_date,
                )
            )
            if live_market_authority_applies:
                session.execute(
                    select(CurrentMarketSnapshotCache.id)
                    .where(CurrentMarketSnapshotCache.cache_key == 'dashboard')
                    .with_for_update(read=True)
                ).scalar_one_or_none()
                if live_market_snapshot_refresh_error:
                    # The refresh failure itself is authoritative. Do not
                    # silently recover buy authority from an older cache row.
                    live_market_snapshot_context = None
                    live_market_snapshot_load_error = True
                else:
                    (
                        live_market_snapshot_context,
                        live_market_snapshot_load_error,
                    ) = _load_live_market_snapshot_context()
                if (
                    initial_live_market_authority_applies
                    and not live_market_snapshot_refresh_error
                    and _live_market_snapshot_fingerprint(
                        live_market_snapshot_context,
                        load_error=live_market_snapshot_load_error,
                    )
                    != initial_live_market_snapshot_fingerprint
                ):
                    raise _PlanRefreshRevisionConflict(
                        'live_market_snapshot_authority_changed'
                    )
            else:
                live_market_snapshot_context = None
                live_market_snapshot_load_error = False
            locked_existing_rows = session.execute(
                select(SignalDeciderExecutionPlanItem)
                .where(
                    SignalDeciderExecutionPlanItem.execution_window
                    == EXECUTION_WINDOW_NEXT_OPEN,
                    SignalDeciderExecutionPlanItem.target_trade_date
                    == resolved_target_date,
                )
                .order_by(SignalDeciderExecutionPlanItem.id.asc())
                .with_for_update()
            ).scalars().all()
            current_scope_state = self._load_latest_decider_scope_state(
                source_market_date=source_market_date,
                target_trade_date=resolved_target_date,
                allow_post_open_intraday_watch=live_market_authority_applies,
                completion_scope_authority=completion_scope_authority,
                _session=session,
            )
            current_raw_snapshots = sorted(
                (
                    snapshot
                    for snapshot in current_scope_state['selected_by_key'].values()
                    if snapshot is not None
                ),
                key=lambda snapshot: (
                    snapshot.symbol,
                    _snapshot_agent_name(snapshot),
                    snapshot.id,
                ),
            )
            if _snapshot_scope_selection_fingerprint(
                current_scope_state
            ) != snapshot_generation_state[
                'raw_snapshot_cohort_fingerprint'
            ]:
                raise _PlanRefreshRevisionConflict(
                    'selected_snapshot_scope_changed'
                )
            locked_generation_validation = (
                agent_feedback_orchestrator
                .revalidate_persisted_decider_snapshots(
                    market_date=source_market_date,
                    snapshots=current_raw_snapshots,
                    full_source_revalidation_actionable_only=True,
                    policy_context_as_of_date=resolved_target_date,
                )
            )
            if (
                _snapshot_generation_authority_fingerprint(
                    locked_generation_validation
                )
                != _snapshot_generation_authority_fingerprint(
                    generation_validation
                )
            ):
                changes = _snapshot_generation_authority_changes(
                    generation_validation,
                    locked_generation_validation,
                )
                raise _PlanRefreshRevisionConflict(
                    'snapshot_generation_authority_changed '
                    f'changes={json.dumps(changes, sort_keys=True, default=str)}'
                )
            generation_validation = locked_generation_validation
            valid_snapshot_ids = {
                int(snapshot_id)
                for snapshot_id in generation_validation.get(
                    'valid_snapshot_ids'
                )
                or []
            }
            current_snapshots = [
                snapshot
                for snapshot in current_raw_snapshots
                if int(snapshot.id) in valid_snapshot_ids
            ]
            if _snapshot_cohort_fingerprint(
                current_snapshots
            ) != _snapshot_cohort_fingerprint(snapshots):
                raise _PlanRefreshRevisionConflict(
                    'valid_snapshot_cohort_changed'
                )
            initial_agent_context_authority = str(
                agent_context_completeness.get('authority_fingerprint') or ''
            ).strip()
            if base_agent_context_authority:
                current_agent_context = (
                    self._build_agent_context_completeness_from_state(
                        source_market_date=source_market_date,
                        candidate_symbols=[
                            snapshot.symbol for snapshot in current_raw_snapshots
                        ],
                        source_run=current_scope_state.get('source_run'),
                        scope_state=current_scope_state,
                    )
                )
                current_agent_context = (
                    self._attach_snapshot_generation_validation(
                        agent_context_completeness=current_agent_context,
                        generation_validation=generation_validation,
                    )
                )
                current_agent_context_authority = str(
                    current_agent_context.get('authority_fingerprint') or ''
                ).strip()
                if (
                    current_agent_context_authority
                    != initial_agent_context_authority
                    or str(current_agent_context.get('status') or '').strip().lower()
                    != str(
                        agent_context_completeness.get('status') or ''
                    ).strip().lower()
                ):
                    raise _PlanRefreshRevisionConflict(
                        'agent_context_authority_changed'
                    )
            current_account_targets, current_account_target_errors = (
                self._parse_account_targets()
            )
            if (
                current_account_target_errors != account_target_errors
                or bool(settings.signal_decider_next_open_account_targets.strip())
                != account_targets_setting_configured
                or _next_open_policy_fingerprint(current_account_targets)
                != plan_policy_fingerprint
            ):
                raise _PlanRefreshRevisionConflict(
                    'account_target_policy_changed'
                )
            attached_existing = {
                (
                    row.account_reference,
                    row.symbol,
                    _normalize_agent_name(row.decision_agent_name),
                ): row
                for row in locked_existing_rows
            }
            for snapshot in snapshots:
                decision_agent_name = _snapshot_agent_name(snapshot)
                policy_context = (
                    policy_cache.get(snapshot.policy_version) or {}
                    if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME
                    else None
                )
                candidate_agent_context = _candidate_agent_context(
                    agent_context_completeness,
                    symbol=snapshot.symbol,
                    decision_agent_name=decision_agent_name,
                )
                current_live_market_authority = _current_live_market_buy_authority(
                    snapshot=snapshot,
                    target_trade_date=resolved_target_date,
                    market_state=current_market_state,
                    snapshot_context=live_market_snapshot_context,
                    snapshot_load_error=live_market_snapshot_load_error,
                )
                latest_action = (
                    _effective_signal_action(snapshot)
                    if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME
                    else _effective_short_term_tactical_action(snapshot)
                )
                actionable = _is_actionable_snapshot(snapshot)
                visible_signal_trigger_contract = (
                    decision_agent_name == SIGNAL_DECIDER_AGENT_NAME
                    and _is_signal_trigger_entry_snapshot(snapshot)
                )
                if not actionable and not visible_signal_trigger_contract:
                    self._block_missing_symbol_rows(
                        rows=attached_existing,
                        symbol=snapshot.symbol,
                        decision_agent_name=decision_agent_name,
                        reason=_reason(
                            'latest_snapshot_not_actionable',
                            f'Latest {source_market_date.isoformat()} {decision_agent_name} action is {latest_action}.',
                        ),
                        now=now,
                        replacement_snapshot=snapshot,
                        replacement_action=latest_action,
                    )
                    continue

                account_target_blocking_reasons: list[dict[str, str]] = []
                if not account_targets:
                    if decision_agent_name != SHORT_TERM_DECIDER_AGENT_NAME:
                        continue
                    account_targets_for_row = [
                        NextOpenAccountTarget(
                            label=UNSPECIFIED_ROUTE_ACCOUNT_LABEL,
                            account_reference=UNSPECIFIED_ROUTE_ACCOUNT_REFERENCE,
                            budget_krw=UNSPECIFIED_ROUTE_ACCOUNT_BUDGET_KRW,
                        )
                    ]
                    if account_target_errors:
                        account_target_blocking_reasons.append(
                            _reason(
                                'account_targets_invalid',
                                'SIGNAL_DECIDER_NEXT_OPEN_ACCOUNT_TARGETS is invalid; fix configured account '
                                f'targets before dispatching short-term candidates: {"; ".join(account_target_errors)}',
                            )
                        )
                    elif account_targets_setting_configured:
                        account_target_blocking_reasons.append(
                            _reason(
                                'account_targets_empty',
                                'SIGNAL_DECIDER_NEXT_OPEN_ACCOUNT_TARGETS is configured but contains no valid account targets.',
                            )
                        )
                else:
                    account_targets_for_row = account_targets

                for target in account_targets_for_row:
                    desired_keys.add((target.account_reference, snapshot.symbol, decision_agent_name))
                    row = attached_existing.get((target.account_reference, snapshot.symbol, decision_agent_name))
                    if row is None:
                        row = SignalDeciderExecutionPlanItem(
                            execution_window=EXECUTION_WINDOW_NEXT_OPEN,
                            decision_agent_name=decision_agent_name,
                            decision_snapshot_id=snapshot.id,
                            broker_name='kis',
                            target_trade_date=resolved_target_date,
                            source_market_date=source_market_date,
                            account_reference=target.account_reference,
                            account_label=target.label,
                            symbol=snapshot.symbol,
                            policy_version=snapshot.policy_version,
                            planned_side='buy',
                            planned_order_type='market' if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME else 'limit',
                            planned_time_in_force='day',
                            allocation_budget_krw=target.budget_krw,
                            traceability_payload={},
                        )
                        session.add(row)
                        attached_existing[(target.account_reference, snapshot.symbol, decision_agent_name)] = row

                    if row.execution_status in EXECUTION_REVOCATION_LOCKED_STATUSES:
                        continue
                    if row.execution_status == EXECUTION_STATUS_REVOKED:
                        if not self._recover_acknowledged_market_evidence_revocation(
                            row=row,
                            snapshot=snapshot,
                            target=target,
                            current_live_market_authority=current_live_market_authority,
                            current_agent_context=candidate_agent_context,
                            current_policy_context=policy_context or {},
                            now=now,
                        ):
                            continue
                    if _is_dispatch_terminal_status(row.execution_status):
                        planned_side = _normalize_optional_text(row.planned_side)
                        if (
                            planned_side == 'buy'
                            and current_live_market_authority.get('applies') is True
                        ):
                            row.validation_payload = {
                                **(
                                    copy.deepcopy(row.validation_payload)
                                    if isinstance(row.validation_payload, dict)
                                    else {}
                                ),
                                'current_live_market_authority': copy.deepcopy(
                                    current_live_market_authority
                                ),
                            }
                        if int(row.decision_snapshot_id) != int(snapshot.id):
                            self._stage_terminal_revocation(
                                row=row,
                                replacement_snapshot=snapshot,
                                replacement_action=latest_action,
                                reason=_reason(
                                    'latest_snapshot_replaced',
                                    (
                                        f'Latest {source_market_date.isoformat()} {decision_agent_name} '
                                        f'decision snapshot changed from {row.decision_snapshot_id} to {snapshot.id}.'
                                    ),
                                ),
                                now=now,
                            )
                            continue
                        policy_fingerprint = _next_open_policy_fingerprint([target])
                        if (
                            _row_validation_payload(row).get('preopen_policy_fingerprint')
                            != policy_fingerprint
                        ):
                            self._stage_terminal_revocation(
                                row=row,
                                replacement_snapshot=snapshot,
                                replacement_observation_id=(
                                    'observation:policy_scope_changed:'
                                    f'{hashlib.sha256(policy_fingerprint.encode("utf-8")).hexdigest()[:20]}'
                                ),
                                replacement_action=latest_action,
                                reason=_reason(
                                    'policy_scope_changed',
                                    'Current execution policy or account-route budget no longer matches '
                                    'the delegated plan authority.',
                                ),
                                now=now,
                            )
                            continue
                        current_policy_authority = (
                            (policy_context or {}).get('policy_authority')
                            if isinstance(
                                (policy_context or {}).get('policy_authority'),
                                dict,
                            )
                            else None
                        )
                        stored_policy_authority = (
                            (
                                _row_validation_payload(row).get(
                                    'policy_context'
                                )
                                or {}
                            ).get('authority')
                        )
                        if (
                            decision_agent_name == SIGNAL_DECIDER_AGENT_NAME
                            and stored_policy_authority
                            != current_policy_authority
                        ):
                            authority_fingerprint = (
                                _canonical_payload_fingerprint(
                                    current_policy_authority
                                )
                            )
                            self._stage_terminal_revocation(
                                row=row,
                                replacement_snapshot=None,
                                replacement_observation_id=(
                                    'observation:policy_scope_changed:'
                                    f'{authority_fingerprint[-20:]}'
                                ),
                                replacement_action='reject',
                                reason=_dispatch_authority_issue_reason(
                                    'policy_scope_changed'
                                ),
                                now=now,
                            )
                            continue
                        if (
                            decision_agent_name == SIGNAL_DECIDER_AGENT_NAME
                            and settings.signal_decider_next_open_require_active_policy
                            and str(
                                (policy_context or {}).get('status') or ''
                            ).strip().lower()
                            != 'active'
                        ):
                            policy_authority = (
                                (policy_context or {}).get('policy_authority')
                                if isinstance(
                                    (policy_context or {}).get(
                                        'policy_authority'
                                    ),
                                    dict,
                                )
                                else {}
                            )
                            observation_material = '|'.join(
                                (
                                    'policy_scope_changed',
                                    snapshot.policy_version,
                                    str(
                                        (policy_context or {}).get('status')
                                        or 'unknown'
                                    ),
                                    str(policy_authority.get('retired_at') or ''),
                                )
                            )
                            self._stage_terminal_revocation(
                                row=row,
                                replacement_snapshot=None,
                                replacement_observation_id=(
                                    'observation:policy_scope_changed:'
                                    f'{hashlib.sha256(observation_material.encode("utf-8")).hexdigest()[:20]}'
                                ),
                                replacement_action='reject',
                                reason=_dispatch_authority_issue_reason(
                                    'policy_scope_changed'
                                ),
                                now=now,
                            )
                            continue
                        stored_agent_context = _row_validation_payload(row).get(
                            'agent_context_completeness'
                        )
                        if not _agent_context_authority_matches(
                            stored=(
                                stored_agent_context
                                if isinstance(stored_agent_context, dict)
                                else None
                            ),
                            current=candidate_agent_context,
                        ):
                            current_parent = candidate_agent_context.get(
                                'latest_run'
                            )
                            observation_material = '|'.join(
                                (
                                    'agent_context_authority_changed',
                                    resolved_target_date.isoformat(),
                                    row.account_reference,
                                    row.symbol,
                                    str(
                                        candidate_agent_context.get(
                                            'authority_fingerprint'
                                        )
                                        or ''
                                    ),
                                    str(
                                        candidate_agent_context.get('status')
                                        or ''
                                    ),
                                    str(
                                        current_parent.get('run_id')
                                        if isinstance(current_parent, dict)
                                        else ''
                                    ),
                                )
                            )
                            self._stage_terminal_revocation(
                                row=row,
                                replacement_snapshot=None,
                                replacement_observation_id=(
                                    'observation:agent_context_authority_changed:'
                                    f'{hashlib.sha256(observation_material.encode("utf-8")).hexdigest()[:20]}'
                                ),
                                replacement_action='reject',
                                reason=_dispatch_authority_issue_reason(
                                    'agent_context_authority_changed'
                                ),
                                now=now,
                            )
                            continue
                        authority_action = current_live_market_authority.get('action')
                        monitor_only_watch = bool(
                            _row_has_intraday_watch_intent(row)
                        )
                        if (
                            planned_side == 'buy'
                            and authority_action in {'reject', 'block_new_buy'}
                            and not monitor_only_watch
                        ):
                            revocation_reason_code = (
                                'current_live_market_risk_off'
                                if authority_action == 'reject'
                                else 'current_live_market_evidence_unavailable'
                            )
                            observation_material = '|'.join(
                                (
                                    revocation_reason_code,
                                    resolved_target_date.isoformat(),
                                    row.account_reference,
                                    row.symbol,
                                    str(current_live_market_authority.get('market') or ''),
                                    str(current_live_market_authority.get('observed_at') or ''),
                                    str(current_live_market_authority.get('reason_code') or ''),
                                )
                            )
                            self._stage_terminal_revocation(
                                row=row,
                                replacement_snapshot=snapshot,
                                replacement_observation_id=(
                                    f'observation:{revocation_reason_code}:'
                                    f'{hashlib.sha256(observation_material.encode("utf-8")).hexdigest()[:20]}'
                                ),
                                replacement_action=latest_action,
                                reason=_reason(
                                    revocation_reason_code,
                                    (
                                        'Fresh authoritative live market breadth is severely weak; '
                                        'unfilled delegated BUY authority must be revoked.'
                                        if authority_action == 'reject'
                                        else 'The open-session live market breadth proof is unavailable, stale, '
                                        'or ambiguous; unfilled delegated BUY authority must be revoked.'
                                    ),
                                ),
                                now=now,
                            )
                            continue
                        continue
                    validation, computed = self._build_validation_payload(
                        snapshot=snapshot,
                        target=target,
                        policy_context=policy_context,
                        price_cache=price_cache,
                        enrichment_preflight=enrichment_preflight,
                        candidate_enrichment=candidate_enrichment_by_symbol.get(snapshot.symbol),
                        agent_context_completeness=candidate_agent_context,
                        signal_edge=signal_edges.get(snapshot.id),
                        entry_session=resolved_target_date,
                    )
                    validation['decision_authority'] = (
                        _decision_authority_context(
                            snapshot=snapshot,
                            target_trade_date=resolved_target_date,
                            late_intraday_watch=(
                                current_scope_state.get(
                                    'late_intraday_watch_by_key'
                                )
                                or {}
                            ).get(
                                (snapshot.symbol, decision_agent_name)
                            ),
                        )
                    )
                    if current_live_market_authority.get('applies') is True:
                        validation['current_live_market_authority'] = copy.deepcopy(
                            current_live_market_authority
                        )
                        authority_action = current_live_market_authority.get('action')
                        monitor_only_watch = bool(
                            validation.get('handoff_intent')
                            == 'intraday_watch_buy'
                        )
                        if authority_action == 'reject' and not monitor_only_watch:
                            validation['blocking_reasons'] = [
                                *(validation.get('blocking_reasons') or []),
                                _reason(
                                    'current_live_market_risk_off',
                                    'Fresh authoritative live market breadth is severely weak; '
                                    'new BUY authority is blocked.',
                                ),
                            ]
                        elif authority_action != 'allow' and not monitor_only_watch:
                            validation['blocking_reasons'] = [
                                *(validation.get('blocking_reasons') or []),
                                _reason(
                                    'current_live_market_evidence_unavailable',
                                    'The open-session live market breadth proof is unavailable, stale, '
                                    'or ambiguous; new BUY authority fails closed.',
                                ),
                            ]
                        elif authority_action != 'allow':
                            validation['warnings'] = [
                                *(validation.get('warnings') or []),
                                _live_market_watch_warning(),
                            ]
                    if account_target_blocking_reasons:
                        validation['blocking_reasons'] = [
                            *(validation.get('blocking_reasons') or []),
                            *account_target_blocking_reasons,
                        ]
                    if enrichment_preflight_blocked:
                        self._apply_enrichment_preflight_to_validation(
                            validation=validation,
                            decision_agent_name=decision_agent_name,
                            source_market_date=source_market_date,
                            preflight=enrichment_preflight,
                        )
                    self._apply_plan_row(
                        row=row,
                        snapshot=snapshot,
                        target_trade_date=resolved_target_date,
                        source_market_date=source_market_date,
                        target=target,
                        validation_payload=validation,
                        computed=computed,
                        now=now,
                    )

            for key, row in attached_existing.items():
                if key in desired_keys or row is None:
                    continue
                if (
                    (row.symbol, _normalize_agent_name(row.decision_agent_name))
                    in latest_snapshot_scopes
                    and (
                        row.symbol,
                        _normalize_agent_name(row.decision_agent_name),
                    )
                    not in actionable_snapshot_scopes
                ):
                    continue
                row_scope = (
                    row.symbol,
                    _normalize_agent_name(row.decision_agent_name),
                )
                removal_code = (
                    'decision_snapshot_after_target_open'
                    if row_scope in expired_snapshot_by_key
                    else 'decision_input_generation_changed'
                    if row_scope in invalid_snapshot_scopes
                    else 'account_route_removed'
                    if row_scope in actionable_snapshot_scopes
                    else 'candidate_removed'
                )
                if removal_code == 'decision_snapshot_after_target_open':
                    removal_message = (
                        'The latest decision snapshot was observed at or after '
                        'the target session opened; next-open BUY authority is expired.'
                    )
                elif removal_code == 'decision_input_generation_changed':
                    removal_message = _dispatch_authority_issue_reason(
                        removal_code
                    )['message']
                elif removal_code == 'account_route_removed':
                    removal_message = (
                        f'Configured account route no longer permits {row.decision_agent_name} '
                        f'for {row.symbol}.'
                    )
                else:
                    removal_message = (
                        f'No latest decision candidate remains for {row.decision_agent_name} '
                        f'on this account and symbol.'
                    )
                removal_reason = _reason(
                    removal_code,
                    removal_message,
                )
                if _is_dispatch_terminal_status(row.execution_status):
                    observation_material = '|'.join(
                        (
                            removal_code,
                            source_market_date.isoformat(),
                            resolved_target_date.isoformat(),
                            row.account_reference,
                            row.symbol,
                            _normalize_agent_name(row.decision_agent_name),
                        )
                    )
                    observation_id = (
                        f'observation:{removal_code}:'
                        f'{hashlib.sha256(observation_material.encode("utf-8")).hexdigest()[:20]}'
                    )
                    self._stage_terminal_revocation(
                        row=row,
                        replacement_snapshot=None,
                        replacement_observation_id=observation_id,
                        replacement_action='reject',
                        reason=removal_reason,
                        now=now,
                    )
                    continue
                if (
                    row.execution_status in EXECUTION_REVOCATION_LOCKED_STATUSES
                    or row.execution_status == EXECUTION_STATUS_REVOKED
                ):
                    continue
                self._set_blocked_row(
                    row=row,
                    reason=removal_reason,
                    now=now,
                )

            session.flush()
            completion_manifest = self._build_completion_manifest(
                scope_state=current_scope_state,
                generation_validation=generation_validation,
                agent_context_completeness=agent_context_completeness,
                rows=[
                    row
                    for row in attached_existing.values()
                    if row is not None
                ],
            )

        signal_decider_execution_outcome_service.sync_for_target_trade_date(
            target_trade_date=resolved_target_date,
        )
        rows, response_items = self._load_plan_refresh_response(
            target_trade_date=resolved_target_date,
            compact_response=_compact_response,
            completion_scope_authority=completion_scope_authority,
        )
        completion_status = (
            'completed'
            if isinstance(completion_manifest, Mapping)
            and completion_manifest.get('incomplete_decision_count') == 0
            else 'partial'
        )
        return {
            'status': completion_status,
            'request': {
                'target_trade_date': resolved_target_date.isoformat(),
                'trigger': trigger,
            },
            'runtime': runtime,
            'summary': self._build_summary(
                rows=rows,
                target_trade_date=resolved_target_date,
                runtime=runtime,
                source_market_date=source_market_date,
                enrichment_preflight=enrichment_preflight,
                agent_context_completeness=agent_context_completeness,
                reason='pykrx_enrichment_preflight_blocked' if enrichment_preflight_blocked else None,
            ),
            'enrichment_preflight': enrichment_preflight,
            'weekly_policy_rebind': weekly_policy_rebind,
            'completion_manifest': completion_manifest,
            'items': response_items,
        }

    async def run_market_open_execution_if_due(
        self,
        *,
        target_trade_date: str | date | None = None,
        dry_run: bool | None = None,
        force: bool = False,
        trigger: str = 'manual',
    ) -> dict[str, Any]:
        market_state = await self._get_market_state_async()
        effective_dry_run = settings.signal_decider_next_open_dry_run if dry_run is None else dry_run
        runtime = self.runtime_status()
        if not force and not effective_dry_run and _calendar_requires_operator_override(market_state):
            default_date = date.fromisoformat(market_state.server_time[:10])
            resolved_target_date = await async_normalize_next_open_target_trade_date(
                target_trade_date,
                default=default_date,
                allow_fallback=True,
            )
            return {
                'request': {
                    'target_trade_date': resolved_target_date.isoformat(),
                    'dry_run': effective_dry_run,
                    'force': force,
                    'trigger': trigger,
                },
                'runtime': {
                    **runtime,
                    'market_state': market_state.state,
                    'server_time': market_state.server_time,
                    'calendar_source': getattr(market_state, 'calendar_source', None),
                    'calendar_source_status': getattr(market_state, 'calendar_source_status', None),
                    'calendar_source_error': getattr(market_state, 'calendar_source_error', None),
                },
                'summary': {
                    'triggered': False,
                    'reason': 'calendar_unavailable',
                    'selected_count': 0,
                    'submitted_count': 0,
                    'dry_run_count': 0,
                    'failed_count': 0,
                    'idempotent_replay_count': 0,
                    'calendar_source': getattr(market_state, 'calendar_source', None),
                    'calendar_source_status': getattr(market_state, 'calendar_source_status', None),
                },
                'items': [],
            }
        resolved_target_date = await self._resolve_target_trade_date_async(
            target_trade_date,
            market_state=market_state,
        )
        if not force:
            today = date.fromisoformat(market_state.server_time[:10])
            if market_state.state != 'OPEN':
                return {
                    'request': {
                        'target_trade_date': resolved_target_date.isoformat(),
                        'dry_run': effective_dry_run,
                        'force': force,
                        'trigger': trigger,
                    },
                    'runtime': {
                        **runtime,
                        'market_state': market_state.state,
                        'server_time': market_state.server_time,
                        'calendar_source': getattr(market_state, 'calendar_source', None),
                        'calendar_source_status': getattr(market_state, 'calendar_source_status', None),
                    },
                    'summary': {
                        'triggered': False,
                        'reason': 'market_not_open',
                        'selected_count': 0,
                        'submitted_count': 0,
                        'dry_run_count': 0,
                        'failed_count': 0,
                        'idempotent_replay_count': 0,
                    },
                    'items': [],
                }
            if resolved_target_date != today:
                return {
                    'request': {
                        'target_trade_date': resolved_target_date.isoformat(),
                        'dry_run': effective_dry_run,
                        'force': force,
                        'trigger': trigger,
                    },
                    'runtime': {
                        **runtime,
                        'market_state': market_state.state,
                        'server_time': market_state.server_time,
                        'calendar_source': getattr(market_state, 'calendar_source', None),
                        'calendar_source_status': getattr(market_state, 'calendar_source_status', None),
                    },
                    'summary': {
                        'triggered': False,
                        'reason': 'target_trade_date_not_today',
                        'selected_count': 0,
                        'submitted_count': 0,
                        'dry_run_count': 0,
                        'failed_count': 0,
                        'idempotent_replay_count': 0,
                    },
                    'items': [],
                }
            if not settings.signal_decider_next_open_enabled and not effective_dry_run:
                return {
                    'request': {
                        'target_trade_date': resolved_target_date.isoformat(),
                        'dry_run': effective_dry_run,
                        'force': force,
                        'trigger': trigger,
                    },
                    'runtime': {
                        **runtime,
                        'market_state': market_state.state,
                        'server_time': market_state.server_time,
                        'calendar_source': getattr(market_state, 'calendar_source', None),
                        'calendar_source_status': getattr(market_state, 'calendar_source_status', None),
                    },
                    'summary': {
                        'triggered': False,
                        'reason': 'execution_disabled',
                        'selected_count': 0,
                        'submitted_count': 0,
                        'dry_run_count': 0,
                        'failed_count': 0,
                        'idempotent_replay_count': 0,
                    },
                    'items': [],
                }

        refresh_result = await asyncio.to_thread(
            self.refresh_plan_items,
            target_trade_date=resolved_target_date,
            trigger=f'{trigger}_prepare',
            force=force,
            _live_market_snapshot_loop=asyncio.get_running_loop(),
        )
        enrichment_preflight = refresh_result.get('enrichment_preflight') if isinstance(refresh_result, dict) else None
        if (
            not force
            and isinstance(enrichment_preflight, dict)
            and not enrichment_preflight.get('allowed')
        ):
            return {
                'request': {
                    'target_trade_date': resolved_target_date.isoformat(),
                    'dry_run': effective_dry_run,
                    'force': force,
                    'trigger': trigger,
                },
                'runtime': {
                    **runtime,
                    'market_state': market_state.state,
                    'server_time': market_state.server_time,
                    'calendar_source': getattr(market_state, 'calendar_source', None),
                    'calendar_source_status': getattr(market_state, 'calendar_source_status', None),
                },
                'summary': {
                    'triggered': False,
                    'reason': 'pykrx_enrichment_preflight_blocked',
                    'selected_count': 0,
                    'submitted_count': 0,
                    'dry_run_count': 0,
                    'failed_count': 0,
                    'idempotent_replay_count': 0,
                    'enrichment_preflight_status': enrichment_preflight.get('status'),
                    'enrichment_failed_categories': enrichment_preflight.get('failed_categories') or [],
                    'refresh_summary': refresh_result.get('summary') if isinstance(refresh_result, dict) else None,
                },
                'enrichment_preflight': enrichment_preflight,
                'items': refresh_result.get('items') if isinstance(refresh_result, dict) else [],
            }
        candidate_rows = self._load_plan_rows(
            target_trade_date=resolved_target_date,
            account_reference=None,
        )
        candidate_rows = [
            row
            for row in candidate_rows
            if _normalize_agent_name(row.decision_agent_name) == SIGNAL_DECIDER_AGENT_NAME
        ]
        core_local_execution_reason = (
            'exec_dispatch_owns_submission'
            if _exec_agent_sizing_dispatch_enabled()
            else 'core_local_execution_disabled'
        )
        # Core has no execution-time executable quote/cost recheck. It may
        # prepare plans for Exec, but it must never submit a next-open buy
        # through the legacy local order path in any integration mode.
        candidate_rows = []
        if effective_dry_run:
            selected = [
                row.id
                for row in candidate_rows
                if row.eligibility_status == ELIGIBILITY_ELIGIBLE and row.execution_status == EXECUTION_STATUS_PLANNED
            ]
        else:
            selected = [
                row.id
                for row in candidate_rows
                if row.eligibility_status == ELIGIBILITY_ELIGIBLE
                and row.execution_status in {EXECUTION_STATUS_PLANNED, EXECUTION_STATUS_DRY_RUN}
            ]

        results: list[dict[str, Any]] = []
        submitted_count = 0
        dry_run_count = 0
        failed_count = 0
        idempotent_replay_count = 0

        for row_id in selected:
            if effective_dry_run:
                result = self._mark_dry_run(row_id=row_id, trigger=trigger)
                results.append(result)
                dry_run_count += 1
                continue

            result = await self._submit_plan_row(row_id=row_id, trigger=trigger)
            results.append(result)
            execution_status = _normalize_optional_text(result.get('execution_status'))
            if execution_status == EXECUTION_STATUS_SUBMITTED:
                submitted_count += 1
            elif execution_status == EXECUTION_STATUS_SUBMIT_FAILED:
                failed_count += 1
            if bool(result.get('idempotent_replay')):
                idempotent_replay_count += 1

        return {
            'request': {
                'target_trade_date': resolved_target_date.isoformat(),
                'dry_run': effective_dry_run,
                'force': force,
                'trigger': trigger,
            },
            'runtime': {
                **runtime,
                'market_state': market_state.state,
                'server_time': market_state.server_time,
                'calendar_source': getattr(market_state, 'calendar_source', None),
                'calendar_source_status': getattr(market_state, 'calendar_source_status', None),
            },
            'summary': {
                'triggered': False,
                'reason': core_local_execution_reason,
                'selected_count': len(selected),
                'submitted_count': submitted_count,
                'dry_run_count': dry_run_count,
                'failed_count': failed_count,
                'idempotent_replay_count': idempotent_replay_count,
            },
            'items': results,
        }

    def _resolve_target_trade_date(
        self,
        target_trade_date: str | date | None,
        *,
        market_state: MarketState | None = None,
        allow_fallback: bool = True,
    ) -> date:
        state = market_state or self.market_state_getter()
        default_date = date.fromisoformat(state.server_time[:10])
        return normalize_next_open_target_trade_date(
            target_trade_date,
            default=default_date,
            allow_fallback=allow_fallback,
        )

    async def _resolve_target_trade_date_async(
        self,
        target_trade_date: str | date | None,
        *,
        market_state: MarketState | None = None,
        allow_fallback: bool = True,
    ) -> date:
        state = market_state or await self._get_market_state_async()
        default_date = date.fromisoformat(state.server_time[:10])
        return await async_normalize_next_open_target_trade_date(
            target_trade_date,
            default=default_date,
            allow_fallback=allow_fallback,
        )

    def inspect_source_market_enrichment_preflight(
        self,
        *,
        source_market_date: date,
        trigger: str,
    ) -> dict[str, Any]:
        preflight = inspect_pykrx_enrichment_preflight(market_date=source_market_date)
        log_payload = {
            'source_market_date': source_market_date.isoformat(),
            'trigger': trigger,
            'status': preflight.get('status'),
            'allowed': bool(preflight.get('allowed')),
            'category_row_counts': preflight.get('category_row_counts') or {},
            'failed_categories': preflight.get('failed_categories') or [],
            'zero_coverage_categories': preflight.get('zero_coverage_categories') or [],
        }
        if preflight.get('allowed'):
            logger.info(
                'Next-open PyKRX enrichment preflight allowed downstream use',
                extra={'pykrx_enrichment_preflight': log_payload},
            )
        else:
            logger.warning(
                'Next-open PyKRX enrichment preflight blocked downstream use',
                extra={'pykrx_enrichment_preflight': log_payload},
            )
        return preflight

    def _block_existing_plan_rows_for_enrichment_preflight(
        self,
        *,
        target_trade_date: date,
        source_market_date: date,
        preflight: dict[str, Any],
        decision_agent_names: Sequence[str] | None = None,
    ) -> None:
        now = _utcnow()
        normalized_agent_names = (
            {_normalize_agent_name(name) for name in decision_agent_names}
            if decision_agent_names is not None
            else None
        )
        reason = _reason(
            'pykrx_enrichment_preflight_blocked',
            (
                'PyKRX enrichment coverage is not ready for source_market_date '
                f'{source_market_date.isoformat()}; failed categories: '
                f'{", ".join(preflight.get("failed_categories") or []) or "unknown"}.'
            ),
        )
        with session_scope() as session:
            rows = session.execute(
                select(SignalDeciderExecutionPlanItem)
                .where(
                    SignalDeciderExecutionPlanItem.execution_window == EXECUTION_WINDOW_NEXT_OPEN,
                    SignalDeciderExecutionPlanItem.target_trade_date == target_trade_date,
                    SignalDeciderExecutionPlanItem.source_market_date == source_market_date,
                )
                .order_by(SignalDeciderExecutionPlanItem.id.asc())
                .with_for_update()
            ).scalars().all()
            for row in rows:
                if (
                    normalized_agent_names is not None
                    and _normalize_agent_name(row.decision_agent_name) not in normalized_agent_names
                ):
                    continue
                if (
                    _is_dispatch_terminal_status(row.execution_status)
                    or row.execution_status in EXECUTION_REVOCATION_LOCKED_STATUSES
                    or row.execution_status == EXECUTION_STATUS_REVOKED
                ):
                    continue
                existing = row.validation_payload if isinstance(row.validation_payload, dict) else {}
                existing_reasons = [
                    item
                    for item in (existing.get('blocking_reasons') or [])
                    if isinstance(item, dict) and item.get('code') != reason['code']
                ]
                row.eligibility_status = ELIGIBILITY_BLOCKED
                row.execution_status = EXECUTION_STATUS_PLANNED
                row.last_evaluated_at = now
                row.validation_payload = {
                    **existing,
                    'blocking_reasons': [*existing_reasons, reason],
                    'warnings': existing.get('warnings') or [],
                    'pykrx_enrichment_preflight': preflight,
                }
            session.flush()

    def block_existing_plan_rows_for_enrichment_preflight(
        self,
        *,
        target_trade_date: date,
        source_market_date: date,
        preflight: dict[str, Any],
        decision_agent_names: Sequence[str] | None = None,
    ) -> None:
        self._block_existing_plan_rows_for_enrichment_preflight(
            target_trade_date=target_trade_date,
            source_market_date=source_market_date,
            preflight=preflight,
            decision_agent_names=decision_agent_names,
        )

    def _inspect_candidate_pykrx_enrichment(
        self,
        *,
        source_market_date: date,
        symbols: Sequence[str],
        categories: Sequence[str],
    ) -> dict[str, dict[str, Any]]:
        ordered_symbols = list(dict.fromkeys(symbol for symbol in symbols if symbol))
        ordered_categories = list(dict.fromkeys(category for category in categories if category))
        if not ordered_symbols or not ordered_categories:
            return {}
        rows = load_daily_pykrx_enrichment_rows(
            market_date=source_market_date,
            categories=ordered_categories,
            symbols=ordered_symbols,
            limit=None,
        )
        present_by_symbol: dict[str, set[str]] = {symbol: set() for symbol in ordered_symbols}
        markets_by_symbol: dict[str, set[str]] = {symbol: set() for symbol in ordered_symbols}
        for row in rows:
            if not is_decision_usable_pykrx_enrichment_row(row):
                continue
            symbol = _normalize_optional_text(row.get('symbol'))
            category = _normalize_optional_text(row.get('category'))
            if symbol in present_by_symbol and category in ordered_categories:
                present_by_symbol[symbol].add(category)
                market = _normalize_optional_text(row.get('market'))
                if market:
                    markets_by_symbol[symbol].add(market.upper())
        result: dict[str, dict[str, Any]] = {}
        for symbol in ordered_symbols:
            present_categories = sorted(present_by_symbol.get(symbol) or set())
            missing_categories = [
                category for category in ordered_categories if category not in set(present_categories)
            ]
            candidate_markets = sorted(markets_by_symbol.get(symbol) or set())
            market = candidate_markets[0] if len(candidate_markets) == 1 else None
            reason = (
                'ambiguous_decision_market'
                if len(candidate_markets) > 1
                else 'unsupported_decision_market'
                if market and market not in {'KOSPI', 'KOSDAQ'}
                else 'missing_required_categories'
                if missing_categories
                else None
            )
            result[symbol] = {
                'market_date': source_market_date.isoformat(),
                'market': market,
                'required_categories': ordered_categories,
                'present_categories': present_categories,
                'missing_categories': missing_categories,
                'allowed': reason is None,
                'reason': reason,
                'source': 'candidate_symbol_pykrx_enrichment',
            }
        return result

    def _repair_and_inspect_candidate_pykrx_enrichment(
        self,
        *,
        source_market_date: date,
        symbols: Sequence[str],
        categories: Sequence[str],
    ) -> dict[str, dict[str, Any]]:
        initial = self._inspect_candidate_pykrx_enrichment(
            source_market_date=source_market_date,
            symbols=symbols,
            categories=categories,
        )
        missing_categories = sorted(
            {
                category
                for item in initial.values()
                for category in (item.get('missing_categories') or [])
                if category in {'investor_flow_symbol', 'short_selling'}
            }
        )
        missing_symbols = sorted(
            {
                symbol
                for symbol, item in initial.items()
                if any(category in missing_categories for category in (item.get('missing_categories') or []))
            }
        )
        if missing_symbols and missing_categories:
            from app.eod.pykrx_enrichment import pykrx_enrichment_service

            pykrx_enrichment_service.collect_for_market_date(
                market_date=source_market_date,
                markets=['KOSPI', 'KOSDAQ', 'KONEX'],
                symbols=missing_symbols,
                categories=missing_categories,
                allow_kis_candidate_fallback=True,
                point_in_time_recovery=True,
            )
        return self._inspect_candidate_pykrx_enrichment(
            source_market_date=source_market_date,
            symbols=symbols,
            categories=categories,
        )

    def _apply_enrichment_preflight_to_validation(
        self,
        *,
        validation: dict[str, Any],
        decision_agent_name: str,
        source_market_date: date,
        preflight: dict[str, Any],
    ) -> None:
        reason = _reason(
            'pykrx_enrichment_preflight_blocked',
            (
                'PyKRX enrichment coverage is not ready for source_market_date '
                f'{source_market_date.isoformat()}; failed categories: '
                f'{", ".join(preflight.get("failed_categories") or []) or "unknown"}.'
            ),
        )
        existing_block_codes = {
            item.get('code')
            for item in validation.get('blocking_reasons') or []
            if isinstance(item, dict)
        }
        existing_warning_codes = {
            item.get('code')
            for item in validation.get('warnings') or []
            if isinstance(item, dict)
        }
        if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME:
            if reason['code'] not in existing_block_codes:
                validation['blocking_reasons'] = [
                    *(validation.get('blocking_reasons') or []),
                    reason,
                ]
        elif reason['code'] not in existing_warning_codes:
            validation['warnings'] = [
                *(validation.get('warnings') or []),
                {
                    **reason,
                    'message': (
                        f"{reason['message']} Candidate remains visible for conditional "
                        'exec monitoring; candidate-level trigger/chase/risk validation still applies.'
                    ),
                },
            ]
        validation['pykrx_enrichment_preflight'] = preflight

    def _parse_account_targets(self) -> tuple[list[NextOpenAccountTarget], list[str]]:
        raw_value = settings.signal_decider_next_open_account_targets.strip()
        if not raw_value:
            return [], []
        items: list[NextOpenAccountTarget] = []
        errors: list[str] = []
        seen_accounts: set[str] = set()
        for entry in raw_value.split(','):
            normalized_entry = entry.strip()
            if not normalized_entry:
                continue
            label = None
            payload = normalized_entry
            if '=' in normalized_entry:
                label, payload = normalized_entry.split('=', 1)
                label = label.strip() or None
            if '@' not in payload:
                errors.append(
                    f'Invalid SIGNAL_DECIDER_NEXT_OPEN_ACCOUNT_TARGETS entry "{normalized_entry}". '
                    'Expected Label=KIS:12345678-01@1500000.'
                )
                continue
            account_reference_raw, budget_raw = payload.rsplit('@', 1)
            account_reference = account_reference_raw.strip()
            budget = _to_decimal(budget_raw.strip())
            try:
                parse_kis_account_reference(account_reference)
            except ValueError as exc:
                errors.append(str(exc))
                continue
            if budget is None or budget <= Decimal('0'):
                errors.append(f'Budget must be positive for next-open account target {account_reference}.')
                continue
            if account_reference in seen_accounts:
                errors.append(f'Duplicate next-open account target configured for {account_reference}.')
                continue
            seen_accounts.add(account_reference)
            items.append(
                NextOpenAccountTarget(
                    label=label or account_reference,
                    account_reference=account_reference,
                    budget_krw=budget,
                )
            )
        return items, errors

    @staticmethod
    def _decider_role_symbol_scopes(
        run_snapshot: dict[str, Any] | None,
    ) -> dict[str, list[str]]:
        if not isinstance(run_snapshot, dict):
            return {}
        request_payload = (
            run_snapshot.get('request_payload')
            if isinstance(run_snapshot.get('request_payload'), dict)
            else {}
        )
        relevant_agents = {
            SIGNAL_DECIDER_AGENT_NAME,
            SHORT_TERM_DECIDER_AGENT_NAME,
        }
        role_scopes: dict[str, list[str]] = {}
        raw_role_scopes = request_payload.get('role_symbol_scopes')
        if isinstance(raw_role_scopes, dict):
            for raw_role, raw_symbols in raw_role_scopes.items():
                agent_name = _normalize_agent_name(raw_role)
                if agent_name not in relevant_agents or not isinstance(raw_symbols, list):
                    continue
                role_scopes[agent_name] = sorted(
                    {
                        str(symbol or '').strip().upper()
                        for symbol in raw_symbols
                        if str(symbol or '').strip()
                    }
                )
        if role_scopes:
            return role_scopes

        requested_symbols = (
            agent_context_feedback_run_state_service.resolve_run_requested_symbols(
                run_snapshot=run_snapshot
            )
        )
        raw_roles = request_payload.get('roles')
        if requested_symbols is None or not isinstance(raw_roles, list):
            return {}
        for raw_role in raw_roles:
            agent_name = _normalize_agent_name(raw_role)
            if agent_name in relevant_agents:
                role_scopes[agent_name] = list(requested_symbols)
        return role_scopes

    def _agent_context_authority_fingerprint(
        self,
        *,
        source_run: dict[str, Any] | None,
        scope_state: dict[str, Any],
        candidate_symbols: Sequence[str],
        candidate_scope_keys: set[tuple[str, str]] | None = None,
    ) -> str:
        state_role_scopes = scope_state.get('source_role_symbol_scopes')
        source_role_scopes = (
            state_role_scopes
            if isinstance(state_role_scopes, dict)
            else self._decider_role_symbol_scopes(source_run)
        )
        source_scope_keys = {
            (symbol, agent_name)
            for agent_name, symbols in source_role_scopes.items()
            for symbol in symbols
        }
        normalized_candidate_scope_keys = (
            {
                (
                    str(symbol).strip().upper(),
                    _normalize_agent_name(agent_name),
                )
                for symbol, agent_name in candidate_scope_keys
                if str(symbol).strip()
            }
            if candidate_scope_keys is not None
            else {
                (str(symbol).strip().upper(), agent_name)
                for symbol in candidate_symbols
                if str(symbol).strip()
                for agent_name in (
                    SHORT_TERM_DECIDER_AGENT_NAME,
                    SIGNAL_DECIDER_AGENT_NAME,
                )
            }
        )
        fingerprint_scope_keys = (
            normalized_candidate_scope_keys or source_scope_keys
        )
        source_parent_run_id_by_key = scope_state.get(
            'source_parent_run_id_by_key'
        )
        if not isinstance(source_parent_run_id_by_key, dict):
            source_parent_run_id_by_key = {}
        relevant_parent_ids = {
            str(source_parent_run_id_by_key.get(key) or '').strip()
            for key in fingerprint_scope_keys
            if str(source_parent_run_id_by_key.get(key) or '').strip()
        }
        runs_by_id = {
            str(run.get('run_id') or '').strip(): run
            for run in [
                *(scope_state.get('run_snapshots') or []),
                *(scope_state.get('source_parent_runs') or []),
            ]
            if isinstance(run, dict) and str(run.get('run_id') or '').strip()
        }
        effective_source_run = source_run
        if len(relevant_parent_ids) == 1:
            effective_source_run = runs_by_id.get(
                next(iter(relevant_parent_ids)),
                source_run,
            )
        mixed_parent_material = (
            [
                {
                    'run_id': parent_run_id,
                    'child_run_lineage': (
                        (runs_by_id.get(parent_run_id, {}).get(
                            'request_payload'
                        ) or {}).get('child_run_lineage')
                        if isinstance(
                            runs_by_id.get(parent_run_id, {}).get(
                                'request_payload'
                            ),
                            dict,
                        )
                        else None
                    ),
                }
                for parent_run_id in sorted(relevant_parent_ids)
            ]
            if len(relevant_parent_ids) > 1
            else None
        )
        selected_by_key = scope_state.get('selected_by_key') or {}
        authority_by_key = scope_state.get('authoritative_run_id_by_key') or {}
        failures_by_key = scope_state.get('failures_by_key') or {}
        evidenced_scope_keys = set(scope_state.get('evidenced_scope_keys') or ())
        reused_scope_keys = set(scope_state.get('reused_scope_keys') or ())
        scope_rows: list[dict[str, Any]] = []
        for symbol, agent_name in sorted(fingerprint_scope_keys):
            snapshot = selected_by_key.get((symbol, agent_name))
            failure = failures_by_key.get((symbol, agent_name))
            authoritative_run_id = authority_by_key.get(
                (symbol, agent_name)
            )
            if (
                not isinstance(failure, dict)
                or str(failure.get('run_id') or '').strip()
                != str(authoritative_run_id or '').strip()
            ):
                failure = None
            scope_rows.append(
                {
                    'symbol': symbol,
                    'agent_name': agent_name,
                    'authoritative_run_id': authoritative_run_id,
                    'snapshot_id': getattr(snapshot, 'id', None),
                    'snapshot_run_id': getattr(snapshot, 'decision_run_id', None),
                    'evidenced': (symbol, agent_name) in evidenced_scope_keys,
                    'reused': (symbol, agent_name) in reused_scope_keys,
                    'failure_run_id': (
                        failure.get('run_id') if isinstance(failure, dict) else None
                    ),
                    'failure_kind': (
                        failure.get('failure_kind')
                        if isinstance(failure, dict)
                        else None
                    ),
                    'failure_received_at': (
                        failure.get('received_at')
                        if isinstance(failure, dict)
                        else None
                    ),
                }
            )
        material = {
            'source_run_id': (
                [item['run_id'] for item in mixed_parent_material]
                if mixed_parent_material is not None
                else effective_source_run.get('run_id')
                if effective_source_run
                else None
            ),
            'source_lineage': (
                mixed_parent_material
                if mixed_parent_material is not None
                else (effective_source_run.get('request_payload') or {}).get(
                    'child_run_lineage'
                )
                if effective_source_run
                and isinstance(
                    effective_source_run.get('request_payload'), dict
                )
                else None
            ),
            'source_role_symbol_scopes': {
                agent_name: [
                    symbol
                    for symbol in symbols
                    if not candidate_scope_keys
                    or (symbol, agent_name) in candidate_scope_keys
                ]
                for agent_name, symbols in source_role_scopes.items()
            },
            'candidate_symbols': sorted(
                {str(symbol).strip().upper() for symbol in candidate_symbols if str(symbol).strip()}
            ),
            'scope_rows': scope_rows,
        }
        canonical = json.dumps(
            _to_json_safe(material),
            default=str,
            ensure_ascii=True,
            sort_keys=True,
            separators=(',', ':'),
        )
        return hashlib.sha256(canonical.encode('utf-8')).hexdigest()

    def _load_latest_decider_scope_state(
        self,
        *,
        source_market_date: date,
        target_trade_date: date | None = None,
        allow_post_open_intraday_watch: bool = False,
        completion_scope_authority: Mapping[str, Any] | None = None,
        _session: Any | None = None,
    ) -> dict[str, Any]:
        if _session is None:
            with session_scope(
                statement_timeout_ms=settings.signal_decider_db_statement_timeout_ms,
                lock_timeout_ms=settings.signal_decider_db_lock_timeout_ms,
            ) as session:
                state = self._load_latest_decider_scope_state_in_session(
                    source_market_date=source_market_date,
                    target_trade_date=target_trade_date,
                    allow_post_open_intraday_watch=(
                        allow_post_open_intraday_watch
                    ),
                    session=session,
                )
                if completion_scope_authority is not None:
                    state = self._bind_scope_state_to_completion_authority(
                        scope_state=state,
                        completion_scope_authority=(
                            completion_scope_authority
                        ),
                    )
                detached_snapshot_ids: set[int] = set()
                for snapshot in state['selected_by_key'].values():
                    if snapshot is None or int(snapshot.id) in detached_snapshot_ids:
                        continue
                    session.expunge(snapshot)
                    detached_snapshot_ids.add(int(snapshot.id))
                return state

        state = self._load_latest_decider_scope_state_in_session(
            source_market_date=source_market_date,
            target_trade_date=target_trade_date,
            allow_post_open_intraday_watch=allow_post_open_intraday_watch,
            session=_session,
        )
        if completion_scope_authority is not None:
            state = self._bind_scope_state_to_completion_authority(
                scope_state=state,
                completion_scope_authority=completion_scope_authority,
            )
        return state

    @staticmethod
    def _bind_scope_state_to_completion_authority(
        *,
        scope_state: dict[str, Any],
        completion_scope_authority: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Constrain latest-state selection to one proven parent cohort."""

        authority = dict(completion_scope_authority)
        symbols = list(authority['symbols'])
        identities_by_key = dict(authority['identities_by_key'])
        expected_keys = set(identities_by_key)
        source_run = scope_state.get('source_run')
        observed_parent_run_id = (
            str(source_run.get('run_id') or '').strip()
            if isinstance(source_run, Mapping)
            else ''
        )
        parent_matches = (
            observed_parent_run_id == authority['parent_run_id']
        )
        raw_selected_by_key = scope_state.get('selected_by_key')
        raw_selected_by_key = (
            raw_selected_by_key
            if isinstance(raw_selected_by_key, Mapping)
            else {}
        )
        selected_by_key: dict[tuple[str, str], Any] = {}
        for key, identity in identities_by_key.items():
            snapshot = raw_selected_by_key.get(key)
            snapshot_matches = bool(
                parent_matches
                and snapshot is not None
                and int(getattr(snapshot, 'id', 0) or 0)
                == identity['decision_snapshot_id']
                and str(
                    getattr(snapshot, 'decision_run_id', None) or ''
                ).strip()
                == identity['decision_run_id']
                and str(getattr(snapshot, 'symbol', '') or '')
                .strip()
                .upper()
                == key[0]
                and _snapshot_agent_name(snapshot) == key[1]
            )
            selected_by_key[key] = snapshot if snapshot_matches else None

        def scoped_mapping(field: str) -> dict[Any, Any]:
            raw = scope_state.get(field)
            if not isinstance(raw, Mapping):
                return {}
            return {
                key: value
                for key, value in raw.items()
                if key in expected_keys
            }

        def scoped_set(field: str) -> set[Any]:
            raw = scope_state.get(field)
            if not isinstance(raw, (set, frozenset, list, tuple)):
                return set()
            return {key for key in raw if key in expected_keys}

        return {
            **scope_state,
            'selected_by_key': selected_by_key,
            'expired_snapshot_by_key': scoped_mapping(
                'expired_snapshot_by_key'
            ),
            'late_intraday_watch_by_key': scoped_mapping(
                'late_intraday_watch_by_key'
            ),
            'late_intraday_context_by_key': scoped_mapping(
                'late_intraday_context_by_key'
            ),
            'authoritative_run_id_by_key': {
                key: identity['decision_run_id']
                for key, identity in identities_by_key.items()
            },
            'evidenced_scope_keys': scoped_set('evidenced_scope_keys'),
            'reused_scope_keys': scoped_set('reused_scope_keys'),
            'failures_by_key': scoped_mapping('failures_by_key'),
            'source_run': source_run if parent_matches else None,
            'source_parent_run_id_by_key': scoped_mapping(
                'source_parent_run_id_by_key'
            ),
            'source_role_symbol_scopes': {
                role: sorted(
                    symbol
                    for symbol, identity_role in expected_keys
                    if identity_role == role
                )
                for role in DECISION_SUPPORT_AGENT_NAMES
            },
            'blocked_source_scope_keys': scoped_set(
                'blocked_source_scope_keys'
            ),
            'weekly_policy_rebind_blocked_scope_keys': scoped_set(
                'weekly_policy_rebind_blocked_scope_keys'
            ),
            'completion_scope_authority': {
                'parent_run_id': authority['parent_run_id'],
                'symbols': symbols,
                'decision_identities': list(
                    authority['decision_identities']
                ),
                'proof_digest': authority['proof_digest'],
                'parent_matches': parent_matches,
            },
        }

    def resolve_completion_decision_identities(
        self,
        *,
        source_market_date: str | date,
        parent_run_id: str,
        symbols: Sequence[str],
    ) -> dict[str, Any]:
        """Return exact persisted decision identities for a terminal parent."""

        resolved_market_date = (
            source_market_date
            if isinstance(source_market_date, date)
            else date.fromisoformat(str(source_market_date))
        )
        normalized_parent_run_id = str(parent_run_id or '').strip()
        normalized_symbols = sorted(
            {
                str(symbol or '').strip().upper()
                for symbol in symbols
                if str(symbol or '').strip()
            }
        )
        if not (
            normalized_parent_run_id
            and normalized_symbols
            and all(
                is_canonical_krx_short_code(symbol)
                for symbol in normalized_symbols
            )
        ):
            return {
                'status': 'blocked',
                'reason': 'invalid_completion_identity_request',
                'decision_identities': [],
            }
        state = self._load_latest_decider_scope_state(
            source_market_date=resolved_market_date,
        )
        source_run = state.get('source_run')
        observed_parent_run_id = (
            str(source_run.get('run_id') or '').strip()
            if isinstance(source_run, Mapping)
            else ''
        )
        if observed_parent_run_id != normalized_parent_run_id:
            return {
                'status': 'blocked',
                'reason': 'completion_parent_run_mismatch',
                'parent_run_id': normalized_parent_run_id,
                'observed_parent_run_id': observed_parent_run_id or None,
                'decision_identities': [],
            }
        selected_by_key = state.get('selected_by_key')
        selected_by_key = (
            selected_by_key
            if isinstance(selected_by_key, Mapping)
            else {}
        )
        identities: list[dict[str, Any]] = []
        for symbol in normalized_symbols:
            for role in DECISION_SUPPORT_AGENT_NAMES:
                snapshot = selected_by_key.get((symbol, role))
                snapshot_id = getattr(snapshot, 'id', None)
                decision_run_id = str(
                    getattr(snapshot, 'decision_run_id', None) or ''
                ).strip()
                if not (
                    snapshot is not None
                    and type(snapshot_id) is int
                    and snapshot_id > 0
                    and decision_run_id
                    and _snapshot_agent_name(snapshot) == role
                ):
                    continue
                identities.append(
                    {
                        'symbol': symbol,
                        'decision_agent_name': role,
                        'decision_snapshot_id': snapshot_id,
                        'decision_run_id': decision_run_id,
                    }
                )
        identities.sort(
            key=lambda item: (
                item['symbol'],
                item['decision_agent_name'],
            )
        )
        return {
            'status': 'completed',
            'parent_run_id': normalized_parent_run_id,
            'symbols': normalized_symbols,
            'decision_identities': identities,
        }

    def _load_latest_decider_scope_state_in_session(
        self,
        *,
        source_market_date: date,
        target_trade_date: date | None,
        allow_post_open_intraday_watch: bool,
        session: Any,
    ) -> dict[str, Any]:
        snapshot_rows = session.execute(
            select(
                SignalDeciderDecisionSnapshot.id,
                SignalDeciderDecisionSnapshot.feedback_id,
                SignalDeciderDecisionSnapshot.content_fingerprint,
                SignalDeciderDecisionSnapshot.market_date,
                SignalDeciderDecisionSnapshot.symbol,
                SignalDeciderDecisionSnapshot.agent_name,
                SignalDeciderDecisionSnapshot.decision_run_id,
                SignalDeciderDecisionSnapshot.feedback_received_at,
                SignalDeciderDecisionSnapshot.created_at,
                SignalDeciderDecisionSnapshot.updated_at,
                SignalDeciderDecisionSnapshot.decision_action,
                SignalDeciderDecisionSnapshot.next_day_open_action,
                SignalDeciderDecisionSnapshot.entry_price_basis,
                SignalDeciderDecisionSnapshot.target_price,
                SignalDeciderDecisionSnapshot.stop_loss_price,
                SignalDeciderDecisionSnapshot.response_payload,
                SignalDeciderDecisionSnapshot.response_payload[
                    'tactical_action'
                ]
                .as_string()
                .label('projected_tactical_action'),
                SignalDeciderDecisionSnapshot.request_payload[
                    'symbol_day_context'
                ]['market']
                .as_string()
                .label('symbol_day_market_claim'),
                SignalDeciderDecisionSnapshot.request_payload[
                    'symbol_day_context'
                ]['company']['market']
                .as_string()
                .label('company_market_claim'),
            )
            .where(
                SignalDeciderDecisionSnapshot.agent_name.in_(
                    [SIGNAL_DECIDER_AGENT_NAME, SHORT_TERM_DECIDER_AGENT_NAME]
                ),
                SignalDeciderDecisionSnapshot.market_date == source_market_date,
            )
            .order_by(
                SignalDeciderDecisionSnapshot.created_at.desc(),
                SignalDeciderDecisionSnapshot.id.desc(),
            )
        ).all()
        snapshots = [
            _DecisionSnapshotAuthorityProjection(*row)
            for row in snapshot_rows
        ]
        run_snapshots = _load_projected_decider_feedback_runs(
            session=session,
            market_date=source_market_date,
        )
        failure_rows = session.execute(
            select(
                AgentContextFeedbackFailure.symbol,
                AgentContextFeedbackFailure.agent_name,
                AgentContextFeedbackFailure.run_id,
                AgentContextFeedbackFailure.failure_kind,
                AgentContextFeedbackFailure.retryable,
                AgentContextFeedbackFailure.summary_payload,
                AgentContextFeedbackFailure.context_payload,
                AgentContextFeedbackFailure.received_at,
                AgentContextFeedbackFailure.id,
            )
            .where(
                AgentContextFeedbackFailure.market_date == source_market_date,
                AgentContextFeedbackFailure.agent_name.in_(
                    [SIGNAL_DECIDER_AGENT_NAME, SHORT_TERM_DECIDER_AGENT_NAME]
                ),
            )
            .order_by(
                AgentContextFeedbackFailure.received_at.desc(),
                AgentContextFeedbackFailure.id.desc(),
            )
        ).all()

        required_agents = sorted(
            [SHORT_TERM_DECIDER_AGENT_NAME, SIGNAL_DECIDER_AGENT_NAME]
        )

        def request_payload(run: dict[str, Any]) -> dict[str, Any]:
            payload = run.get('request_payload')
            return payload if isinstance(payload, dict) else {}

        def normalized_run_status(run: dict[str, Any]) -> str:
            return str(run.get('status') or '').strip().lower()

        def weekly_policy_binding(
            run: dict[str, Any],
        ) -> dict[str, Any] | None:
            authority = request_payload(run).get('scope_authority')
            if not isinstance(authority, dict):
                return None
            binding = authority.get('policy_binding')
            if not isinstance(binding, dict) or str(
                binding.get('schema_version') or ''
            ).strip() != WEEKLY_POLICY_REBIND_SCHEMA_VERSION:
                return None
            return binding

        def weekly_policy_parent_is_complete(
            run: dict[str, Any],
        ) -> bool:
            if weekly_policy_binding(run) is None:
                return True
            scopes = self._decider_role_symbol_scopes(run)
            exact_scope_total = sum(
                len(scopes.get(agent_name, []))
                for agent_name in required_agents
            )
            try:
                symbols_total = int(run.get('symbols_total') or 0)
                completed_count = int(run.get('completed_count') or 0)
                failed_count = int(run.get('failed_count') or 0)
            except (TypeError, ValueError):
                return False
            return bool(
                normalized_run_status(run) == 'completed'
                and run.get('completed_at') is not None
                and set(scopes) == set(required_agents)
                and exact_scope_total > 0
                and symbols_total == exact_scope_total
                and completed_count == exact_scope_total
                and failed_count == 0
            )

        def is_usable_run(run: dict[str, Any]) -> bool:
            return bool(
                normalized_run_status(run) != 'abandoned'
                and weekly_policy_parent_is_complete(run)
                and not agent_context_feedback_run_state_service._is_stale_running_row(
                    run
                )
            )

        def failed_scope_keys_for_run(
            run: dict[str, Any],
        ) -> set[tuple[str, str]]:
            run_scopes = self._decider_role_symbol_scopes(run)
            all_scope_keys = {
                (symbol, agent_name)
                for agent_name, symbols in run_scopes.items()
                for symbol in symbols
            }
            summary_payload = run.get('summary_payload')
            containers = (
                [summary_payload]
                if isinstance(summary_payload, dict)
                else []
            )
            progress_summary = (
                summary_payload.get('progress_summary')
                if isinstance(summary_payload, dict)
                else None
            )
            if isinstance(progress_summary, dict):
                containers.append(progress_summary)
            failed_keys: set[tuple[str, str]] = set()
            has_exact_failure_scope = False
            for container in containers:
                raw_by_role = container.get('failed_symbols_by_role')
                if not isinstance(raw_by_role, dict):
                    continue
                has_exact_failure_scope = True
                for raw_role, raw_symbols in raw_by_role.items():
                    agent_name = _normalize_agent_name(raw_role)
                    if not isinstance(raw_symbols, list):
                        continue
                    failed_keys.update(
                        (str(symbol or '').strip().upper(), agent_name)
                        for symbol in raw_symbols
                        if str(symbol or '').strip()
                    )
            try:
                failed_count = max(0, int(run.get('failed_count') or 0))
            except (TypeError, ValueError):
                failed_count = 0
            if normalized_run_status(run) == 'failed':
                return all_scope_keys
            if failed_count > len(failed_keys) and not has_exact_failure_scope:
                # Legacy run rows only persisted aggregate failure counts.  A
                # direct snapshot from such a mixed/failed run cannot prove
                # which scope survived, so fail the whole run closed.
                return all_scope_keys
            if failed_count > len(failed_keys):
                return all_scope_keys
            return failed_keys & all_scope_keys

        source_parent_runs: list[dict[str, Any]] = []
        for run in run_snapshots:
            payload = request_payload(run)
            if str(payload.get('mode') or '').strip() != DAILY_RETRY_CYCLE_MODE:
                continue
            raw_roles = payload.get('roles')
            if not isinstance(raw_roles, list):
                continue
            normalized_roles = sorted(
                {
                    _normalize_agent_name(role)
                    for role in raw_roles
                    if str(role or '').strip()
                }
            )
            if set(required_agents).intersection(normalized_roles):
                source_parent_runs.append(run)

        def scope_authority_state(
            run: dict[str, Any],
        ) -> str:
            payload = request_payload(run)
            if 'scope_authority' not in payload:
                return 'absent'
            authority = payload.get('scope_authority')
            if not isinstance(authority, dict) or not (
                str(authority.get('schema_version') or '').strip()
                == FEEDBACK_SCOPE_AUTHORITY_SCHEMA_VERSION
                and str(authority.get('kind') or '').strip()
                == FEEDBACK_SCOPE_AUTHORITY_COMPLETED_SUMMARY_INTERSECTION
                and str(
                    authority.get('source_summary_run_id') or ''
                ).strip()
                and str(
                    authority.get('source_feedback_scope_mode') or ''
                ).strip()
                in {
                    FEEDBACK_SCOPE_MODE_BROAD_FEEDBACK_UNIVERSE,
                    FEEDBACK_SCOPE_MODE_DECIDER_SCOPE_FAST_PATH,
                }
                and str(
                    authority.get('decision_feedback_scope_mode') or ''
                ).strip()
                == str(payload.get('feedback_scope_mode') or '').strip()
                and str(authority.get('knowledge_cutoff_at') or '').strip()
                == str(
                    payload.get('admission_knowledge_cutoff_at')
                    or payload.get('knowledge_cutoff_at')
                    or ''
                ).strip()
                and str(authority.get('fs_div') or '').strip().upper()
                == str(payload.get('fs_div') or '').strip().upper()
            ):
                return 'invalid'
            completed_symbols = authority.get('completed_symbols')
            requested_symbols = payload.get('requested_symbols')
            if not all(
                isinstance(symbols, list) and symbols
                for symbols in (
                    completed_symbols,
                    requested_symbols,
                )
            ):
                return 'invalid'

            def normalized_symbols(raw_symbols: list[Any]) -> list[str]:
                return sorted(
                    {
                        str(symbol or '').strip().upper()
                        for symbol in raw_symbols
                        if str(symbol or '').strip()
                    }
                )

            normalized_completed = normalized_symbols(
                completed_symbols
            )
            normalized_requested = normalized_symbols(requested_symbols)
            admitted_symbol_count = authority.get(
                'admitted_symbol_count'
            )
            admitted_symbols_sha256 = str(
                authority.get('admitted_symbols_sha256') or ''
            ).strip()
            if not (
                len(normalized_completed) == len(completed_symbols)
                and len(normalized_requested) == len(requested_symbols)
                and normalized_completed == normalized_requested
                and type(admitted_symbol_count) is int
                and admitted_symbol_count >= len(normalized_completed)
                and len(admitted_symbols_sha256) == 64
                and all(
                    character in '0123456789abcdef'
                    for character in admitted_symbols_sha256.lower()
                )
            ):
                return 'invalid'
            role_scopes = self._decider_role_symbol_scopes(run)
            if not (
                set(required_agents).issubset(role_scopes)
                and all(
                    set(role_scopes[agent_name]).issubset(
                        normalized_completed
                    )
                    for agent_name in required_agents
                )
            ):
                return 'invalid'
            policy_binding = authority.get('policy_binding')
            if policy_binding is not None:
                decider_role_symbol_scopes = authority.get(
                    'decider_role_symbol_scopes'
                )
                raw_idempotency_key = str(
                    policy_binding.get('idempotency_key') or ''
                ).strip() if isinstance(policy_binding, dict) else ''
                if not (
                    isinstance(policy_binding, dict)
                    and str(
                        policy_binding.get('schema_version') or ''
                    ).strip()
                    == WEEKLY_POLICY_REBIND_SCHEMA_VERSION
                    and str(
                        policy_binding.get('source_market_date') or ''
                    ).strip()
                    == source_market_date.isoformat()
                    and (
                        target_trade_date is None
                        or str(
                            policy_binding.get('target_trade_date') or ''
                        ).strip()
                        == target_trade_date.isoformat()
                    )
                    and str(
                        policy_binding.get('policy_context_as_of_date') or ''
                    ).strip()
                    == str(
                        policy_binding.get('target_trade_date') or ''
                    ).strip()
                    and str(
                        policy_binding.get('artifact_version') or ''
                    ).strip()
                    and len(
                        str(policy_binding.get('content_sha256') or '')
                    )
                    == 64
                    and raw_idempotency_key
                    and raw_idempotency_key
                    == str(payload.get('idempotency_key') or '').strip()
                    and isinstance(decider_role_symbol_scopes, dict)
                    and decider_role_symbol_scopes
                    == {
                        role: list(symbols)
                        for role, symbols in role_scopes.items()
                    }
                ):
                    return 'invalid'
            return 'valid'

        def weekly_policy_bound_scope_keys(
            run: dict[str, Any],
        ) -> set[tuple[str, str]]:
            """Return the immutable cohort declared by a weekly rebind.

            A later ordinary targeted retry may replace the selected parent for
            one key, but it cannot shrink the all-or-nothing cohort established
            by the weekly policy authority. ``scope_authority_state`` already
            proves this payload is canonical and exactly matches the persisted
            run role scopes before these keys are trusted.
            """

            if (
                weekly_policy_binding(run) is None
                or scope_authority_state(run) != 'valid'
            ):
                return set()
            authority = request_payload(run).get('scope_authority')
            if not isinstance(authority, dict):
                return set()
            raw_scopes = authority.get('decider_role_symbol_scopes')
            if not isinstance(raw_scopes, dict):
                return set()
            return {
                (
                    str(symbol).strip().upper(),
                    _normalize_agent_name(raw_role),
                )
                for raw_role, raw_symbols in raw_scopes.items()
                if _normalize_agent_name(raw_role) in required_agents
                and isinstance(raw_symbols, list)
                for symbol in raw_symbols
                if str(symbol or '').strip()
            }

        # An ordinary requested-symbol retry is a patch over the most recent
        # authoritative cohort. A request bounded by a versioned, exact
        # completed-summary intersection is itself a cohort replacement.
        # Build a per-scope parent map from that latest authority plus each
        # newer targeted parent, oldest patch first so the newest patch wins.
        latest_broad_parent_index = next(
            (
                index
                for index, run in enumerate(source_parent_runs)
                if (
                    scope_authority_state(run) == 'valid'
                    or (
                        scope_authority_state(run) == 'absent'
                        and str(
                            request_payload(run).get('scope') or ''
                        ).strip()
                        != AGENT_FEEDBACK_SCOPE_REQUESTED
                    )
                )
                and set(required_agents).issubset(
                    {
                        _normalize_agent_name(role)
                        for role in request_payload(run).get('roles') or []
                        if str(role or '').strip()
                    }
                )
            ),
            None,
        )
        latest_invalid_authority_index = next(
            (
                index
                for index, run in enumerate(source_parent_runs)
                if scope_authority_state(run) == 'invalid'
            ),
            None,
        )
        invalid_authority_blocks_fallback = bool(
            latest_invalid_authority_index is not None
            and (
                latest_broad_parent_index is None
                or latest_invalid_authority_index
                < latest_broad_parent_index
            )
        )
        if invalid_authority_blocks_fallback:
            active_source_parents = []
        elif latest_broad_parent_index is None:
            active_source_parents = list(reversed(source_parent_runs))
        else:
            active_source_parents = [
                source_parent_runs[latest_broad_parent_index],
                *reversed(source_parent_runs[:latest_broad_parent_index]),
            ]
        source_parent_by_key: dict[
            tuple[str, str], dict[str, Any]
        ] = {}
        for parent in active_source_parents:
            for agent_name, symbols in self._decider_role_symbol_scopes(
                parent
            ).items():
                for symbol in symbols:
                    source_parent_by_key[(symbol, agent_name)] = parent

        source_run = None
        if not invalid_authority_blocks_fallback and source_parent_runs:
            source_run = source_parent_runs[0]

        source_role_scopes: dict[str, list[str]] = {
            agent_name: sorted(
                symbol
                for symbol, scoped_agent_name in source_parent_by_key
                if scoped_agent_name == agent_name
            )
            for agent_name in required_agents
            if any(
                scoped_agent_name == agent_name
                for _, scoped_agent_name in source_parent_by_key
            )
        }
        source_scope_keys = {
            (symbol, agent_name)
            for agent_name, symbols in source_role_scopes.items()
            for symbol in symbols
        }

        def has_strict_child_lineage(run: dict[str, Any]) -> bool:
            run_id = str(run.get('run_id') or '').strip()
            lineage = request_payload(run).get('child_run_lineage')
            return bool(
                run_id
                and isinstance(lineage, dict)
                and str(lineage.get('schema_version') or '').strip()
                == AGENT_FEEDBACK_CHILD_RUN_LINEAGE_SCHEMA_VERSION
                and str(lineage.get('parent_run_id') or '').strip() == run_id
                and str(lineage.get('child_link_field') or '').strip()
                == 'parent_run_id'
            )

        strict_source_lineage = bool(
            source_run is not None and has_strict_child_lineage(source_run)
        )

        snapshots_by_run_key: dict[
            tuple[str, tuple[str, str]],
            SignalDeciderDecisionSnapshot,
        ] = {}
        for snapshot in snapshots:
            run_id = str(snapshot.decision_run_id or '').strip()
            if not run_id:
                continue
            key = (snapshot.symbol.upper(), _snapshot_agent_name(snapshot))
            snapshots_by_run_key.setdefault((run_id, key), snapshot)
        snapshots_by_key: dict[
            tuple[str, str],
            list[SignalDeciderDecisionSnapshot],
        ] = {}
        for snapshot in snapshots:
            key = (snapshot.symbol.upper(), _snapshot_agent_name(snapshot))
            snapshots_by_key.setdefault(key, []).append(snapshot)

        run_by_id = {
            str(run.get('run_id') or '').strip(): run
            for run in run_snapshots
            if str(run.get('run_id') or '').strip()
        }

        def comparable_datetime(value: Any) -> datetime | None:
            if not isinstance(value, datetime):
                return None
            if value.tzinfo is None or value.utcoffset() is None:
                return value.replace(tzinfo=timezone.utc)
            return value.astimezone(timezone.utc)

        def reused_scope_keys_for_run(
            run: dict[str, Any],
        ) -> set[tuple[str, str]]:
            summary_payload = run.get('summary_payload')
            if not isinstance(summary_payload, dict):
                return set()
            containers = [summary_payload]
            progress_summary = summary_payload.get('progress_summary')
            if isinstance(progress_summary, dict):
                containers.append(progress_summary)
            reused: set[tuple[str, str]] = set()
            for container in containers:
                raw_by_role = container.get('reused_symbols_by_role')
                if not isinstance(raw_by_role, dict):
                    continue
                for raw_role, raw_symbols in raw_by_role.items():
                    agent_name = _normalize_agent_name(raw_role)
                    if (
                        agent_name not in required_agents
                        or not isinstance(raw_symbols, list)
                    ):
                        continue
                    reused.update(
                        (str(symbol or '').strip().upper(), agent_name)
                        for symbol in raw_symbols
                        if str(symbol or '').strip()
                    )
            return reused

        def reused_feedback_evidence_for_run(
            run: dict[str, Any],
        ) -> dict[tuple[str, str], dict[str, Any]]:
            summary_payload = run.get('summary_payload')
            if not isinstance(summary_payload, dict):
                return {}
            containers = [summary_payload]
            progress_summary = summary_payload.get('progress_summary')
            if isinstance(progress_summary, dict):
                containers.append(progress_summary)
            evidence_by_key: dict[tuple[str, str], dict[str, Any]] = {}
            for container in containers:
                raw_by_role = container.get(
                    'reused_feedback_evidence_by_role'
                )
                if not isinstance(raw_by_role, dict):
                    continue
                for raw_role, raw_by_symbol in raw_by_role.items():
                    agent_name = _normalize_agent_name(raw_role)
                    if (
                        agent_name not in required_agents
                        or not isinstance(raw_by_symbol, dict)
                    ):
                        continue
                    for raw_symbol, raw_evidence in raw_by_symbol.items():
                        symbol = str(raw_symbol or '').strip().upper()
                        if (
                            not symbol
                            or not isinstance(raw_evidence, dict)
                            or str(
                                raw_evidence.get('schema_version') or ''
                            ).strip()
                            != AGENT_FEEDBACK_REUSE_EVIDENCE_SCHEMA_VERSION
                        ):
                            continue
                        feedback_run_id = str(
                            raw_evidence.get('feedback_run_id') or ''
                        ).strip()
                        feedback_received_at = str(
                            raw_evidence.get('feedback_received_at') or ''
                        ).strip()
                        if not feedback_run_id or not feedback_received_at:
                            continue
                        evidence_by_key.setdefault(
                            (symbol, agent_name),
                            {
                                'schema_version': (
                                    AGENT_FEEDBACK_REUSE_EVIDENCE_SCHEMA_VERSION
                                ),
                                'feedback_id': raw_evidence.get('feedback_id'),
                                'feedback_run_id': feedback_run_id,
                                'feedback_received_at': feedback_received_at,
                                'decision_snapshot_id': raw_evidence.get(
                                    'decision_snapshot_id'
                                ),
                                'decision_snapshot_fingerprint': (
                                    raw_evidence.get(
                                        'decision_snapshot_fingerprint'
                                    )
                                ),
                                'decision_snapshot_observed_at': (
                                    raw_evidence.get(
                                        'decision_snapshot_observed_at'
                                    )
                                ),
                            },
                        )
            return evidence_by_key

        def parse_evidence_datetime(value: Any) -> datetime | None:
            try:
                parsed = datetime.fromisoformat(
                    str(value or '').strip().replace('Z', '+00:00')
                )
            except (TypeError, ValueError):
                return None
            return comparable_datetime(parsed)

        def latest_prior_parent_for_key(
            *,
            current_parent: dict[str, Any],
            key: tuple[str, str],
        ) -> dict[str, Any] | None:
            current_parent_id = str(current_parent.get('run_id') or '').strip()
            current_parent_row_id = int(current_parent.get('id') or 0)
            current_started_at = comparable_datetime(
                current_parent.get('started_at')
            )
            if not current_parent_id or current_started_at is None:
                return None
            for candidate in source_parent_runs:
                candidate_id = str(candidate.get('run_id') or '').strip()
                if not candidate_id or candidate_id == current_parent_id:
                    continue
                candidate_started_at = comparable_datetime(
                    candidate.get('started_at')
                )
                candidate_row_id = int(candidate.get('id') or 0)
                if candidate_started_at is None or (
                    candidate_started_at > current_started_at
                ) or (
                    candidate_started_at == current_started_at
                    and candidate_row_id >= current_parent_row_id
                ):
                    continue
                candidate_scopes = self._decider_role_symbol_scopes(candidate)
                if key[0] in candidate_scopes.get(key[1], []):
                    return candidate
            return None

        def snapshot_observed_at(
            snapshot: SignalDeciderDecisionSnapshot,
        ) -> datetime | None:
            observed_at = comparable_datetime(snapshot.feedback_received_at)
            if observed_at is None:
                observed_at = comparable_datetime(snapshot.created_at)
            return observed_at

        def snapshot_from_reuse_evidence(
            *,
            key: tuple[str, str],
            evidence: dict[str, Any],
            not_after: datetime,
        ) -> SignalDeciderDecisionSnapshot | None:
            evidence_run_id = str(
                evidence.get('feedback_run_id') or ''
            ).strip()
            evidence_snapshot_observed_at = parse_evidence_datetime(
                evidence.get('decision_snapshot_observed_at')
            )
            raw_snapshot_id = evidence.get('decision_snapshot_id')
            raw_feedback_id = evidence.get('feedback_id')
            try:
                evidence_snapshot_id = (
                    int(raw_snapshot_id) if raw_snapshot_id is not None else None
                )
                evidence_feedback_id = (
                    int(raw_feedback_id) if raw_feedback_id is not None else None
                )
            except (TypeError, ValueError):
                return None
            evidence_snapshot_fingerprint = str(
                evidence.get('decision_snapshot_fingerprint') or ''
            ).strip()
            if (
                not evidence_run_id
                or (
                    evidence_snapshot_id is None
                    and not evidence_snapshot_fingerprint
                )
            ):
                return None
            for snapshot in snapshots_by_key.get(key, []):
                observed_at = snapshot_observed_at(snapshot)
                if observed_at is None or observed_at > not_after:
                    continue
                if str(snapshot.decision_run_id or '').strip() != evidence_run_id:
                    continue
                if (
                    evidence_snapshot_id is not None
                    and snapshot.id != evidence_snapshot_id
                ):
                    continue
                if (
                    evidence_snapshot_fingerprint
                    and str(snapshot.content_fingerprint or '').strip()
                    != evidence_snapshot_fingerprint
                ):
                    continue
                if (
                    evidence_snapshot_observed_at is not None
                    and observed_at != evidence_snapshot_observed_at
                ):
                    continue
                if (
                    evidence_feedback_id is not None
                    and snapshot.feedback_id != evidence_feedback_id
                ):
                    continue
                return snapshot
            return None

        def strict_parent_selected_snapshot(
            *,
            parent: dict[str, Any],
            reusing_parent: dict[str, Any],
            receipt: dict[str, Any],
            key: tuple[str, str],
            visited_parent_ids: frozenset[str] = frozenset(),
        ) -> SignalDeciderDecisionSnapshot | None:
            parent_run_id = str(parent.get('run_id') or '').strip()
            parent_started_at = comparable_datetime(parent.get('started_at'))
            if (
                not parent_run_id
                or parent_run_id in visited_parent_ids
                or parent_started_at is None
            ):
                return None
            lease_lost = normalized_run_status(parent) == 'abandoned'
            if lease_lost:
                # A lost lease never grants authority. Only an exact retry of
                # the same summary cohort can attest an already saved child.
                prior = request_payload(parent)
                current = request_payload(reusing_parent)
                input_mode = prior.get('point_in_time_recovery', False)
                resumed = comparable_datetime(reusing_parent.get('started_at'))
                if not (
                    parent.get('verified_lease_loss') is True
                    and has_strict_child_lineage(parent)
                    and scope_authority_state(reusing_parent) == 'valid'
                    and prior.get('source_summary_run_id')
                    and prior['source_summary_run_id'] == current.get('source_summary_run_id')
                    and prior.get('scope_authority') == current.get('scope_authority')
                    and prior.get('role_symbol_scopes') == current.get('role_symbol_scopes')
                    and type(input_mode) is bool
                    and current.get('point_in_time_recovery', False) is input_mode
                    and resumed is not None
                ):
                    return None
            elif normalized_run_status(parent) not in {
                'completed', 'completed_with_failures', 'partial', 'failed',
            }:
                return None
            next_visited = visited_parent_ids | {parent_run_id}
            for run in run_snapshots:
                run_id = str(run.get('run_id') or '').strip()
                if not run_id:
                    continue
                payload = request_payload(run)
                if (
                    run_id != parent_run_id
                    and str(payload.get('parent_run_id') or '').strip()
                    != parent_run_id
                ):
                    continue
                scopes = self._decider_role_symbol_scopes(run)
                if key[0] not in scopes.get(key[1], []):
                    continue
                if not is_usable_run(run):
                    return None
                if key in failed_scope_keys_for_run(run):
                    return None
                direct_snapshot = snapshots_by_run_key.get((run_id, key))
                if lease_lost:
                    if direct_snapshot is None:
                        return None
                    # A versioned child receipt cannot use the legacy created_at fallback.
                    if (
                        normalized_run_status(run) not in {'completed', 'completed_with_failures', 'partial'}
                        or payload.get('point_in_time_recovery', False) is not input_mode
                        or not lease_loss_child_receipt_matches(
                            parent=parent, child=run, observed_at=direct_snapshot.feedback_received_at,
                            received_at=receipt.get('feedback_received_at'), resumed_at=resumed,
                        )
                    ):
                        return None
                    return direct_snapshot
                if direct_snapshot is not None:
                    return direct_snapshot
                if key not in reused_scope_keys_for_run(run):
                    return None
                evidence = reused_feedback_evidence_for_run(run).get(key)
                if evidence is None:
                    return None
                reused = snapshot_from_reuse_evidence(
                    key=key,
                    evidence=evidence,
                    not_after=parent_started_at,
                )
                if reused is None:
                    return None
                prior_parent = latest_prior_parent_for_key(
                    current_parent=parent,
                    key=key,
                )
                if prior_parent is None:
                    return reused
                prior_selected = strict_parent_selected_snapshot(
                    parent=prior_parent,
                    reusing_parent=parent,
                    receipt=evidence,
                    key=key,
                    visited_parent_ids=next_visited,
                )
                if prior_selected is None or prior_selected.id != reused.id:
                    return None
                return reused
            return None

        def reused_snapshot(
            *,
            key: tuple[str, str],
            current_run_id: str,
            not_after: datetime | None = None,
            evidence: dict[str, Any] | None = None,
            strict_parent: dict[str, Any] | None = None,
        ) -> SignalDeciderDecisionSnapshot | None:
            current_run = run_by_id.get(current_run_id)
            current_started = not_after or comparable_datetime(
                current_run.get('started_at') if current_run else None
            )
            if current_started is None:
                return None
            if strict_parent is not None:
                if evidence is None:
                    return None
                selected = snapshot_from_reuse_evidence(
                    key=key,
                    evidence=evidence,
                    not_after=current_started,
                )
                if selected is None:
                    return None
                prior_parent = latest_prior_parent_for_key(
                    current_parent=strict_parent,
                    key=key,
                )
                if prior_parent is not None:
                    prior_selected = strict_parent_selected_snapshot(
                        parent=prior_parent,
                        reusing_parent=strict_parent,
                        receipt=evidence,
                        key=key,
                    )
                    if prior_selected is None or prior_selected.id != selected.id:
                        return None
                return selected
            for snapshot in snapshots_by_key.get(key, []):
                snapshot_run_id = str(snapshot.decision_run_id or '').strip()
                if snapshot_run_id == current_run_id:
                    continue
                observed_at = snapshot_observed_at(snapshot)
                if observed_at is None or observed_at > current_started:
                    continue
                return snapshot
            return None

        selected_by_key: dict[
            tuple[str, str],
            SignalDeciderDecisionSnapshot | None,
        ] = {}
        authoritative_run_id_by_key: dict[tuple[str, str], str] = {}
        explicitly_scoped_run_ids: set[str] = set()
        reused_scope_keys: set[tuple[str, str]] = set()

        def apply_run_scope(
            *,
            run: dict[str, Any],
            destination: dict[
                tuple[str, str],
                SignalDeciderDecisionSnapshot | None,
            ],
            authority_destination: dict[tuple[str, str], str],
            reused_destination: set[tuple[str, str]],
            allowed_keys: set[tuple[str, str]] | None = None,
            only_reused: bool = False,
            reuse_cutoff_at: datetime | None = None,
            require_exact_reuse_evidence: bool = False,
            strict_parent: dict[str, Any] | None = None,
        ) -> set[tuple[str, str]]:
            run_id = str(run.get('run_id') or '').strip()
            if not run_id:
                return set()
            run_reused_scope_keys = reused_scope_keys_for_run(run)
            run_reused_evidence = reused_feedback_evidence_for_run(run)
            run_failed_scope_keys = failed_scope_keys_for_run(run)
            applied_with_evidence: set[tuple[str, str]] = set()
            for agent_name, symbols in self._decider_role_symbol_scopes(run).items():
                for symbol in symbols:
                    key = (symbol, agent_name)
                    if (
                        key in destination
                        or (allowed_keys is not None and key not in allowed_keys)
                        or (only_reused and key not in run_reused_scope_keys)
                    ):
                        continue
                    if key in run_failed_scope_keys:
                        destination[key] = None
                        authority_destination[key] = run_id
                        reused_destination.discard(key)
                        continue
                    snapshot = snapshots_by_run_key.get((run_id, key))
                    reused = snapshot is None and key in run_reused_scope_keys
                    if reused:
                        reuse_evidence = run_reused_evidence.get(key)
                        snapshot = reused_snapshot(
                            key=key,
                            current_run_id=run_id,
                            not_after=reuse_cutoff_at,
                            evidence=reuse_evidence,
                            strict_parent=(
                                strict_parent
                                if require_exact_reuse_evidence
                                else None
                            ),
                        )
                    destination[key] = snapshot
                    authority_destination[key] = run_id
                    if snapshot is not None:
                        applied_with_evidence.add(key)
                    if reused and snapshot is not None:
                        reused_destination.add(key)
            return applied_with_evidence

        for run in run_snapshots:
            run_id = str(run.get('run_id') or '').strip()
            if not run_id:
                continue
            payload = request_payload(run)
            is_retry_parent = (
                str(payload.get('mode') or '').strip()
                == DAILY_RETRY_CYCLE_MODE
            )
            reuse_existing = bool(payload.get('reuse_existing', True))
            force_recompute = bool(payload.get('force_recompute', False))
            role_scopes = self._decider_role_symbol_scopes(run)
            if not role_scopes:
                continue
            explicitly_scoped_run_ids.add(run_id)
            if is_retry_parent and reuse_existing and not force_recompute:
                # A logical retry parent is not itself an actual model response.
                # Only exact persisted reuse attestations may bind an old result.
                apply_run_scope(
                    run=run,
                    destination=selected_by_key,
                    authority_destination=authoritative_run_id_by_key,
                    reused_destination=reused_scope_keys,
                    only_reused=True,
                )
                continue
            if not is_usable_run(run):
                continue
            apply_run_scope(
                run=run,
                destination=selected_by_key,
                authority_destination=authoritative_run_id_by_key,
                reused_destination=reused_scope_keys,
            )

        for snapshot in snapshots:
            key = (snapshot.symbol.upper(), _snapshot_agent_name(snapshot))
            if key in selected_by_key:
                continue
            run_id = str(snapshot.decision_run_id or '').strip()
            if run_id and run_id in explicitly_scoped_run_ids:
                continue
            selected_by_key[key] = snapshot
            if run_id:
                authoritative_run_id_by_key[key] = run_id

        source_parent_run_id_by_key = {
            key: str(parent.get('run_id') or '').strip()
            for key, parent in source_parent_by_key.items()
        }
        source_parent_by_id = {
            str(parent.get('run_id') or '').strip(): parent
            for parent in active_source_parents
            if str(parent.get('run_id') or '').strip()
        }
        weekly_policy_bound_scope_keys_by_parent = {
            parent_run_id: weekly_policy_bound_scope_keys(parent)
            for parent_run_id, parent in source_parent_by_id.items()
            if weekly_policy_binding(parent) is not None
        }
        terminal_parent_statuses = {
            'completed',
            'completed_with_failures',
            'partial',
            'failed',
        }
        weekly_policy_rebind_blocked_scope_keys = {
            key
            for parent_run_id, parent in source_parent_by_id.items()
            if not weekly_policy_parent_is_complete(parent)
            for key in weekly_policy_bound_scope_keys_by_parent.get(
                parent_run_id,
                set(),
            )
        }
        blocked_source_scope_keys = {
            key
            for key, parent in source_parent_by_key.items()
            if normalized_run_status(parent) not in terminal_parent_statuses
        } | weekly_policy_rebind_blocked_scope_keys
        evidenced_scope_keys: set[tuple[str, str]] = {
            key
            for key, snapshot in selected_by_key.items()
            if key not in source_scope_keys and snapshot is not None
        }

        for parent_run_id, parent in source_parent_by_id.items():
            parent_scope_keys = {
                key
                for key, scoped_parent_run_id in source_parent_run_id_by_key.items()
                if scoped_parent_run_id == parent_run_id
            }
            if not parent_scope_keys:
                continue
            parent_started = comparable_datetime(parent.get('started_at'))
            if has_strict_child_lineage(parent):
                strict_selected_by_key: dict[
                    tuple[str, str],
                    SignalDeciderDecisionSnapshot | None,
                ] = {}
                strict_authority_by_key: dict[tuple[str, str], str] = {}
                strict_reused_scope_keys: set[tuple[str, str]] = set()
                strict_evidenced_scope_keys: set[tuple[str, str]] = set()
                terminal_child_statuses = {
                    'completed',
                    'completed_with_failures',
                    'partial',
                    'failed',
                }
                for run in run_snapshots:
                    run_id = str(run.get('run_id') or '').strip()
                    if not run_id:
                        continue
                    payload = request_payload(run)
                    is_parent_or_child = bool(
                        run_id == parent_run_id
                        or str(payload.get('parent_run_id') or '').strip()
                        == parent_run_id
                    )
                    if not is_parent_or_child:
                        continue
                    nonterminal_child = (
                        run_id != parent_run_id
                        and normalized_run_status(run)
                        not in terminal_child_statuses
                    )
                    if nonterminal_child or not is_usable_run(run):
                        for agent_name, symbols in (
                            self._decider_role_symbol_scopes(run).items()
                        ):
                            for symbol in symbols:
                                key = (symbol, agent_name)
                                if (
                                    key not in parent_scope_keys
                                    or key in strict_selected_by_key
                                ):
                                    continue
                                strict_selected_by_key[key] = None
                                strict_authority_by_key[key] = run_id
                        continue
                    if run_id == parent_run_id:
                        strict_evidenced_scope_keys.update(
                            apply_run_scope(
                                run=run,
                                destination=strict_selected_by_key,
                                authority_destination=strict_authority_by_key,
                                reused_destination=strict_reused_scope_keys,
                                allowed_keys=parent_scope_keys,
                                only_reused=True,
                                reuse_cutoff_at=parent_started,
                                require_exact_reuse_evidence=True,
                                strict_parent=parent,
                            )
                        )
                        continue
                    strict_evidenced_scope_keys.update(
                        apply_run_scope(
                            run=run,
                            destination=strict_selected_by_key,
                            authority_destination=strict_authority_by_key,
                            reused_destination=strict_reused_scope_keys,
                            allowed_keys=parent_scope_keys,
                            reuse_cutoff_at=parent_started,
                            require_exact_reuse_evidence=True,
                            strict_parent=parent,
                        )
                    )
                for key in parent_scope_keys:
                    selected_by_key[key] = strict_selected_by_key.get(key)
                    authoritative_run_id_by_key[key] = (
                        strict_authority_by_key.get(key) or parent_run_id
                    )
                    reused_scope_keys.discard(key)
                    evidenced_scope_keys.discard(key)
                reused_scope_keys.update(strict_reused_scope_keys)
                evidenced_scope_keys.update(strict_evidenced_scope_keys)
                continue

            for key in parent_scope_keys:
                snapshot = selected_by_key.get(key)
                if snapshot is None:
                    continue
                authority_run_id = authoritative_run_id_by_key.get(key)
                authority_run = run_by_id.get(authority_run_id or '')
                authority_started = comparable_datetime(
                    authority_run.get('started_at') if authority_run else None
                )
                if key in reused_scope_keys and authority_run_id == parent_run_id:
                    evidenced_scope_keys.add(key)
                elif (
                    parent_started is not None
                    and authority_started is not None
                    and authority_started >= parent_started
                ):
                    evidenced_scope_keys.add(key)

        failures_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        failures_by_run_key: dict[
            tuple[str, tuple[str, str]], dict[str, Any]
        ] = {}
        for row in failure_rows:
            key = (str(row.symbol).upper(), _normalize_agent_name(row.agent_name))
            failure = {
                'symbol': str(row.symbol).upper(),
                'agent_name': _normalize_agent_name(row.agent_name),
                'run_id': str(row.run_id or '').strip() or None,
                'failure_kind': str(row.failure_kind or 'dispatch_failed'),
                'retryable': bool(row.retryable),
                'summary_payload': row.summary_payload,
                'context_payload': row.context_payload,
                'received_at': row.received_at,
            }
            failures_by_key.setdefault(key, failure)
            if failure['run_id']:
                failures_by_run_key.setdefault(
                    (str(failure['run_id']), key),
                    failure,
                )

        # A run can persist a valid response and then discover that the inputs
        # changed before finalization.  The later/equal failure is the terminal
        # fact for that exact run; retaining the earlier snapshot would make the
        # next-open cohort look complete even though the retry ledger does not.
        for key, authority_run_id in authoritative_run_id_by_key.items():
            failure = failures_by_run_key.get((authority_run_id, key))
            if failure is None:
                continue
            failures_by_key[key] = failure
            snapshot = selected_by_key.get(key)
            if snapshot is None:
                continue
            failure_received_at = comparable_datetime(failure.get('received_at'))
            snapshot_received_at = snapshot_observed_at(snapshot)
            snapshot_run_id = str(snapshot.decision_run_id or '').strip()
            failure_supersedes_snapshot = (
                snapshot_run_id != authority_run_id
                or failure_received_at is None
                or snapshot_received_at is None
                or failure_received_at >= snapshot_received_at
            )
            if not failure_supersedes_snapshot:
                continue
            selected_by_key[key] = None
            evidenced_scope_keys.discard(key)
            reused_scope_keys.discard(key)

        expired_snapshot_by_key: dict[
            tuple[str, str],
            dict[str, Any],
        ] = {}
        late_intraday_watch_by_key: dict[
            tuple[str, str],
            dict[str, Any],
        ] = {}
        late_intraday_context_by_key: dict[
            tuple[str, str],
            dict[str, Any],
        ] = {}
        if target_trade_date is not None:
            target_open_at = decision_snapshot_target_open_at_utc(
                target_trade_date
            )
            for key, snapshot in list(selected_by_key.items()):
                if snapshot is None:
                    continue
                observed_at = decision_snapshot_observed_at_utc(snapshot)
                if is_decision_snapshot_pre_target_open(
                    snapshot,
                    target_trade_date=target_trade_date,
                ):
                    continue
                timing_evidence = {
                    'snapshot_id': int(snapshot.id),
                    'observed_at': (
                        observed_at.isoformat()
                        if observed_at is not None
                        else None
                    ),
                    'target_open_at': target_open_at.isoformat(),
                }
                # Daily negative decisions retain completion evidence without entry authority.
                if (
                    observed_at is not None
                    and _is_krx_next_open_snapshot(snapshot)
                    and not any(
                        key in bound_scope
                        for bound_scope in weekly_policy_bound_scope_keys_by_parent.values()
                    )
                    and (
                        (
                            _snapshot_agent_name(snapshot) == SHORT_TERM_DECIDER_AGENT_NAME
                            and _effective_short_term_tactical_action(snapshot)
                            in {'reject', 'avoid_chase'}
                        )
                        or (
                            _snapshot_agent_name(snapshot) == SIGNAL_DECIDER_AGENT_NAME
                            and _effective_signal_action(snapshot) == 'reject'
                        )
                    )
                ):
                    continue
                if (
                    allow_post_open_intraday_watch
                    and _is_bounded_intraday_watch_snapshot(snapshot)
                ):
                    late_intraday_watch_by_key[key] = {
                        **timing_evidence,
                        'authority_scope': 'same_day_intraday_watch',
                        'trigger_gated': True,
                    }
                    continue
                expired_snapshot_by_key[key] = {
                    **timing_evidence,
                }
                # The canonical latest snapshot is terminal for its scope.  Do
                # not resurrect an older BUY merely because the latest result
                # was observed after the target session began.
                selected_by_key[key] = None
                evidenced_scope_keys.discard(key)
                reused_scope_keys.discard(key)

        # A weekly policy publication replaces the full bound cohort. Apply
        # this all-or-nothing check only after every terminal failure and
        # target-session timing rule has invalidated individual snapshots; a
        # later ordinary patch, failure, or expired snapshot must never expose
        # a successful subset of the weekly authority.
        for parent_run_id, parent in source_parent_by_id.items():
            if weekly_policy_binding(parent) is None:
                continue
            parent_scope_keys = weekly_policy_bound_scope_keys_by_parent.get(
                parent_run_id,
                set(),
            )
            complete_evidence = bool(
                weekly_policy_parent_is_complete(parent)
                and parent_scope_keys
                and all(
                    selected_by_key.get(key) is not None
                    and key in evidenced_scope_keys
                    for key in parent_scope_keys
                )
            )
            if complete_evidence:
                continue
            weekly_policy_rebind_blocked_scope_keys.update(
                parent_scope_keys
            )
            blocked_source_scope_keys.update(parent_scope_keys)
            for key in parent_scope_keys:
                selected_by_key[key] = None
                authoritative_run_id_by_key[key] = parent_run_id
                evidenced_scope_keys.discard(key)
                reused_scope_keys.discard(key)

        selected_projections_by_id = {
            int(snapshot.id): snapshot
            for snapshot in selected_by_key.values()
            if snapshot is not None
        }
        if selected_projections_by_id:
            selected_snapshot_ids = sorted(selected_projections_by_id)
            hydrated_snapshots = session.execute(
                select(SignalDeciderDecisionSnapshot)
                .where(
                    SignalDeciderDecisionSnapshot.id.in_(
                        selected_snapshot_ids
                    )
                )
                .order_by(SignalDeciderDecisionSnapshot.id.asc())
            ).scalars().all()
            hydrated_by_id = {
                int(snapshot.id): snapshot for snapshot in hydrated_snapshots
            }
            if (
                len(hydrated_snapshots) != len(selected_snapshot_ids)
                or set(hydrated_by_id) != set(selected_snapshot_ids)
            ):
                raise _PlanRefreshRevisionConflict(
                    'selected_decision_snapshot_changed_during_hydration'
                )
            for snapshot_id, projected in selected_projections_by_id.items():
                hydrated = hydrated_by_id[snapshot_id]
                if _decision_snapshot_authority_token(
                    hydrated
                ) != _decision_snapshot_authority_token(projected):
                    raise _PlanRefreshRevisionConflict(
                        'selected_decision_snapshot_changed_during_hydration'
                    )
            selected_by_key = {
                key: (
                    hydrated_by_id[int(snapshot.id)]
                    if snapshot is not None
                    else None
                )
                for key, snapshot in selected_by_key.items()
            }
        return {
            'selected_by_key': selected_by_key,
            'expired_snapshot_by_key': expired_snapshot_by_key,
            'late_intraday_watch_by_key': late_intraday_watch_by_key,
            'late_intraday_context_by_key': late_intraday_context_by_key,
            'authoritative_run_id_by_key': authoritative_run_id_by_key,
            'evidenced_scope_keys': evidenced_scope_keys,
            'reused_scope_keys': reused_scope_keys,
            'failures_by_key': failures_by_key,
            'run_snapshots': run_snapshots,
            'source_run': source_run,
            'source_parent_runs': active_source_parents,
            'source_parent_run_id_by_key': source_parent_run_id_by_key,
            'source_role_symbol_scopes': source_role_scopes,
            'blocked_source_scope_keys': blocked_source_scope_keys,
            'weekly_policy_rebind_blocked_scope_keys': (
                weekly_policy_rebind_blocked_scope_keys
            ),
            'strict_source_lineage': strict_source_lineage,
        }

    def _load_latest_snapshots(
        self,
        *,
        source_market_date: date,
        target_trade_date: date | None = None,
        allow_post_open_intraday_watch: bool = False,
        completion_scope_authority: Mapping[str, Any] | None = None,
        _session: Any | None = None,
    ) -> list[SignalDeciderDecisionSnapshot]:
        return self._load_latest_snapshot_generation_state(
            source_market_date=source_market_date,
            target_trade_date=target_trade_date,
            allow_post_open_intraday_watch=allow_post_open_intraday_watch,
            completion_scope_authority=completion_scope_authority,
            _session=_session,
        )['snapshots']

    def _load_latest_snapshot_generation_state(
        self,
        *,
        source_market_date: date,
        target_trade_date: date | None = None,
        allow_post_open_intraday_watch: bool = False,
        completion_scope_authority: Mapping[str, Any] | None = None,
        _session: Any | None = None,
    ) -> dict[str, Any]:
        scope_state = self._load_latest_decider_scope_state(
            source_market_date=source_market_date,
            target_trade_date=target_trade_date,
            allow_post_open_intraday_watch=allow_post_open_intraday_watch,
            completion_scope_authority=completion_scope_authority,
            _session=_session,
        )
        raw_snapshots = sorted(
            (
                snapshot
                for snapshot in scope_state['selected_by_key'].values()
                if snapshot is not None
            ),
            key=lambda snapshot: (snapshot.symbol, _snapshot_agent_name(snapshot), snapshot.id),
        )
        generation_validation = (
            agent_feedback_orchestrator.revalidate_persisted_decider_snapshots(
                market_date=source_market_date,
                snapshots=raw_snapshots,
                full_source_revalidation_actionable_only=True,
                policy_context_as_of_date=target_trade_date,
            )
        )
        valid_snapshot_ids = set(
            generation_validation.get('valid_snapshot_ids') or []
        )
        return {
            'scope_state': scope_state,
            'snapshots': [
                snapshot
                for snapshot in raw_snapshots
                if int(snapshot.id) in valid_snapshot_ids
            ],
            'raw_snapshots': raw_snapshots,
            'expired_snapshot_by_key': copy.deepcopy(
                scope_state.get('expired_snapshot_by_key') or {}
            ),
            'raw_snapshot_cohort_fingerprint': (
                _snapshot_scope_selection_fingerprint(scope_state)
            ),
            'generation_validation': generation_validation,
        }

    @staticmethod
    def _scope_snapshot_generation_validation(
        *,
        generation_validation: dict[str, Any],
        candidate_symbols: Sequence[str],
        decision_agent_name: str | None = None,
    ) -> dict[str, Any]:
        normalized_symbols = {
            str(symbol or '').strip().upper()
            for symbol in candidate_symbols
            if str(symbol or '').strip()
        }
        validations = [
            item
            for item in generation_validation.get('validations') or []
            if isinstance(item, dict)
        ]
        has_symbol_identity = any(
            str(item.get('symbol') or '').strip() for item in validations
        )
        if not normalized_symbols or not has_symbol_identity:
            return copy.deepcopy(generation_validation)
        scoped_validations = [
            copy.deepcopy(item)
            for item in validations
            if str(item.get('symbol') or '').strip().upper()
            in normalized_symbols
            and (
                decision_agent_name is None
                or _normalize_agent_name(item.get('agent_name'))
                == _normalize_agent_name(decision_agent_name)
            )
        ]
        valid_snapshot_ids = sorted(
            int(item['snapshot_id'])
            for item in scoped_validations
            if item.get('snapshot_id') is not None
            and item.get('status') in {'valid', 'legacy_unenforced'}
        )
        invalid_snapshot_ids = sorted(
            int(item['snapshot_id'])
            for item in scoped_validations
            if item.get('snapshot_id') is not None
            and item.get('status') not in {'valid', 'legacy_unenforced'}
        )
        scoped_material = {
            'schema_version': generation_validation.get('schema_version'),
            'market_date': generation_validation.get('market_date'),
            'candidate_symbols': sorted(normalized_symbols),
            'decision_agent_name': decision_agent_name,
            'valid_snapshot_ids': valid_snapshot_ids,
            'invalid_snapshot_ids': invalid_snapshot_ids,
            'validations': scoped_validations,
        }
        encoded = json.dumps(
            _to_json_safe(scoped_material),
            ensure_ascii=True,
            sort_keys=True,
            separators=(',', ':'),
        )
        return {
            **scoped_material,
            'generation_fingerprint': (
                'sha256:' + hashlib.sha256(encoded.encode('utf-8')).hexdigest()
            ),
        }

    @staticmethod
    def _attach_snapshot_generation_validation(
        *,
        agent_context_completeness: dict[str, Any],
        generation_validation: dict[str, Any],
    ) -> dict[str, Any]:
        payload = copy.deepcopy(agent_context_completeness)
        candidate_symbols = (
            payload.get('candidate_symbols')
            if isinstance(payload.get('candidate_symbols'), list)
            else []
        )
        decision_agent_name = _normalize_optional_text(
            payload.get('decision_agent_name')
        )
        scoped_validation = (
            SignalDeciderNextOpenExecutionService
            ._scope_snapshot_generation_validation(
                generation_validation=generation_validation,
                candidate_symbols=candidate_symbols,
                decision_agent_name=decision_agent_name,
            )
        )
        invalid_snapshot_ids = list(
            scoped_validation.get('invalid_snapshot_ids') or []
        )
        validation_summary = {
            'schema_version': scoped_validation.get('schema_version'),
            'generation_fingerprint': (
                _snapshot_generation_authority_fingerprint(
                    scoped_validation
                )
            ),
            'diagnostic_generation_fingerprint': scoped_validation.get(
                'generation_fingerprint'
            ),
            'invalid_snapshot_ids': invalid_snapshot_ids,
            'valid_snapshot_ids': list(
                scoped_validation.get('valid_snapshot_ids') or []
            ),
        }
        payload['decision_input_generation_validation'] = validation_summary
        authority_material = {
            'agent_context_authority_fingerprint': payload.get(
                'authority_fingerprint'
            ),
            'decision_input_generation_fingerprint': validation_summary.get(
                'generation_fingerprint'
            ),
        }
        canonical = json.dumps(
            _to_json_safe(authority_material),
            ensure_ascii=True,
            sort_keys=True,
            separators=(',', ':'),
        )
        payload['authority_fingerprint'] = (
            'agent-context-generation:'
            + hashlib.sha256(canonical.encode('utf-8')).hexdigest()
        )
        if invalid_snapshot_ids:
            payload['status'] = 'incomplete'
            payload['has_incomplete_agent_context'] = True
            payload['reason'] = 'decision_input_generation_invalid'
            payload['candidate_set_definitive'] = False
            payload['invalid_decision_input_generation_count'] = len(
                invalid_snapshot_ids
            )
        candidate_contexts = payload.get('_candidate_contexts_by_symbol')
        if isinstance(candidate_contexts, dict):
            payload['_candidate_contexts_by_symbol'] = {
                symbol: (
                    SignalDeciderNextOpenExecutionService
                    ._attach_snapshot_generation_validation(
                        agent_context_completeness=context,
                        generation_validation=generation_validation,
                    )
                    if isinstance(context, dict)
                    else context
                )
                for symbol, context in candidate_contexts.items()
            }
        elif len(candidate_symbols) > 1:
            payload['_candidate_contexts_by_symbol'] = {
                str(symbol).strip().upper(): (
                    SignalDeciderNextOpenExecutionService
                    ._attach_snapshot_generation_validation(
                        agent_context_completeness={
                            **copy.deepcopy(agent_context_completeness),
                            'candidate_symbols': [
                                str(symbol).strip().upper()
                            ],
                        },
                        generation_validation=generation_validation,
                    )
                )
                for symbol in candidate_symbols
                if str(symbol).strip()
            }
        candidate_contexts_by_key = payload.get('_candidate_contexts_by_key')
        if isinstance(candidate_contexts_by_key, dict):
            payload['_candidate_contexts_by_key'] = {
                key: (
                    SignalDeciderNextOpenExecutionService
                    ._attach_snapshot_generation_validation(
                        agent_context_completeness=context,
                        generation_validation=generation_validation,
                    )
                    if isinstance(context, dict)
                    else context
                )
                for key, context in candidate_contexts_by_key.items()
            }
        return payload

    def _load_plan_rows(
        self,
        *,
        target_trade_date: date,
        account_reference: str | None,
        include_payloads: bool = True,
        include_validation_payload: bool = False,
    ) -> list[SignalDeciderExecutionPlanItem]:
        with session_scope() as session:
            stmt = (
                select(SignalDeciderExecutionPlanItem)
                .where(
                    SignalDeciderExecutionPlanItem.execution_window == EXECUTION_WINDOW_NEXT_OPEN,
                    SignalDeciderExecutionPlanItem.target_trade_date == target_trade_date,
                )
                .order_by(
                    SignalDeciderExecutionPlanItem.eligibility_status.desc(),
                    SignalDeciderExecutionPlanItem.execution_status.asc(),
                    SignalDeciderExecutionPlanItem.account_reference.asc(),
                    SignalDeciderExecutionPlanItem.decision_agent_name.asc(),
                    SignalDeciderExecutionPlanItem.symbol.asc(),
                )
            )
            if not include_payloads:
                deferred_payloads = [
                    defer(SignalDeciderExecutionPlanItem.traceability_payload),
                    defer(SignalDeciderExecutionPlanItem.submission_payload),
                ]
                if not include_validation_payload:
                    deferred_payloads.append(defer(SignalDeciderExecutionPlanItem.validation_payload))
                stmt = stmt.options(*deferred_payloads)
            if account_reference:
                stmt = stmt.where(SignalDeciderExecutionPlanItem.account_reference == account_reference)
            rows = session.execute(stmt).scalars().all()
            for row in rows:
                session.expunge(row)
            return rows

    def _load_plan_refresh_response(
        self,
        *,
        target_trade_date: date,
        compact_response: bool,
        completion_scope_authority: Mapping[str, Any] | None = None,
    ) -> tuple[list[SignalDeciderExecutionPlanItem], list[dict[str, Any]]]:
        if compact_response:
            rows = self._load_plan_rows(
                target_trade_date=target_trade_date,
                account_reference=None,
                include_payloads=False,
                include_validation_payload=True,
            )
            if completion_scope_authority is not None:
                rows = self._filter_rows_to_completion_authority(
                    rows=rows,
                    completion_scope_authority=(
                        completion_scope_authority
                    ),
                )
            return rows, []
        rows = self._load_plan_rows(
            target_trade_date=target_trade_date,
            account_reference=None,
        )
        if completion_scope_authority is not None:
            rows = self._filter_rows_to_completion_authority(
                rows=rows,
                completion_scope_authority=completion_scope_authority,
            )
        return rows, [self._serialize_row(row) for row in rows]

    @staticmethod
    def _filter_rows_to_completion_authority(
        *,
        rows: Sequence[SignalDeciderExecutionPlanItem],
        completion_scope_authority: Mapping[str, Any],
    ) -> list[SignalDeciderExecutionPlanItem]:
        identities_by_key = completion_scope_authority.get(
            'identities_by_key'
        )
        if not isinstance(identities_by_key, Mapping):
            return []
        filtered: list[SignalDeciderExecutionPlanItem] = []
        for row in rows:
            key = (
                str(getattr(row, 'symbol', '') or '').strip().upper(),
                _normalize_agent_name(
                    getattr(row, 'decision_agent_name', None)
                ),
            )
            identity = identities_by_key.get(key)
            if not isinstance(identity, Mapping):
                continue
            if getattr(row, 'decision_snapshot_id', None) != identity.get(
                'decision_snapshot_id'
            ):
                continue
            filtered.append(row)
        return filtered

    def _build_completion_manifest(
        self,
        *,
        scope_state: dict[str, Any],
        generation_validation: dict[str, Any],
        agent_context_completeness: dict[str, Any],
        rows: Sequence[SignalDeciderExecutionPlanItem],
    ) -> dict[str, Any]:
        raw_role_symbol_scopes = scope_state.get('source_role_symbol_scopes')
        role_symbol_scopes = {
            agent_name: sorted(
                {
                    str(symbol or '').strip().upper()
                    for symbol in (
                        raw_role_symbol_scopes.get(agent_name) or []
                        if isinstance(raw_role_symbol_scopes, dict)
                        else []
                    )
                    if str(symbol or '').strip()
                }
            )
            for agent_name in DECISION_SUPPORT_AGENT_NAMES
        }
        source_run = scope_state.get('source_run')
        completion_scope_authority = scope_state.get(
            'completion_scope_authority'
        )
        parent_run_id = (
            _normalize_optional_text(
                completion_scope_authority.get('parent_run_id')
            )
            if isinstance(completion_scope_authority, Mapping)
            else _normalize_optional_text(source_run.get('run_id'))
            if isinstance(source_run, dict)
            else None
        )
        generation_summary = agent_context_completeness.get(
            'decision_input_generation_validation'
        )
        generation_fingerprint = (
            _normalize_optional_text(generation_summary.get('generation_fingerprint'))
            if isinstance(generation_summary, dict)
            else None
        )
        authority_fingerprint = _normalize_optional_text(
            agent_context_completeness.get('authority_fingerprint')
        )
        valid_snapshot_ids = {
            int(snapshot_id)
            for snapshot_id in generation_validation.get('valid_snapshot_ids') or []
        }
        selected_by_key = scope_state.get('selected_by_key')
        selected_by_key = selected_by_key if isinstance(selected_by_key, dict) else {}
        authoritative_run_id_by_key = scope_state.get(
            'authoritative_run_id_by_key'
        )
        authoritative_run_id_by_key = (
            authoritative_run_id_by_key
            if isinstance(authoritative_run_id_by_key, dict)
            else {}
        )

        rows_by_scope: dict[
            tuple[str, str],
            list[SignalDeciderExecutionPlanItem],
        ] = {}
        for row in rows:
            row_id = getattr(row, 'id', None)
            account_reference = _normalize_optional_text(
                getattr(row, 'account_reference', None)
            )
            symbol = _normalize_optional_text(getattr(row, 'symbol', None))
            if type(row_id) is not int or row_id <= 0 or not account_reference or not symbol:
                continue
            key = (
                symbol.upper(),
                _normalize_agent_name(getattr(row, 'decision_agent_name', None)),
            )
            rows_by_scope.setdefault(key, []).append(row)

        decision_partition: list[dict[str, Any]] = []
        for decision_agent_name in DECISION_SUPPORT_AGENT_NAMES:
            for symbol in role_symbol_scopes[decision_agent_name]:
                key = (symbol, decision_agent_name)
                snapshot = selected_by_key.get(key)
                snapshot_id = (
                    int(snapshot.id)
                    if snapshot is not None and type(getattr(snapshot, 'id', None)) is int
                    else None
                )
                decision_run_id = _normalize_optional_text(
                    getattr(snapshot, 'decision_run_id', None)
                    if snapshot is not None
                    else authoritative_run_id_by_key.get(key)
                )
                canonical_action = (
                    _effective_short_term_tactical_action(snapshot)
                    if snapshot is not None
                    and decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
                    else _effective_signal_action(snapshot)
                    if snapshot is not None
                    else None
                )
                candidate_context = _candidate_agent_context(
                    agent_context_completeness,
                    symbol=symbol,
                    decision_agent_name=decision_agent_name,
                )
                candidate_generation = candidate_context.get(
                    'decision_input_generation_validation'
                )
                decision_authority_fingerprint = _normalize_optional_text(
                    candidate_context.get('authority_fingerprint')
                )
                decision_generation_fingerprint = (
                    _normalize_optional_text(
                        candidate_generation.get('generation_fingerprint')
                    )
                    if isinstance(candidate_generation, dict)
                    else None
                )
                snapshot_is_valid = bool(
                    snapshot_id is not None
                    and snapshot_id in valid_snapshot_ids
                    and decision_authority_fingerprint
                    and decision_generation_fingerprint
                )

                included_items: list[dict[str, Any]] = []
                if snapshot_is_valid and _is_actionable_snapshot(snapshot):
                    matching_rows = [
                        row
                        for row in rows_by_scope.get(key, [])
                        if int(row.decision_snapshot_id) == snapshot_id
                    ]
                    for row in sorted(
                        matching_rows,
                        key=lambda item: (item.account_reference, int(item.id)),
                    ):
                        traceability = row.__dict__.get('traceability_payload')
                        traceability = (
                            traceability if isinstance(traceability, dict) else {}
                        )
                        validation = _row_validation_payload(row)
                        handoff = validation.get('handoff')
                        handoff = handoff if isinstance(handoff, dict) else {}
                        handoff_intent = _normalize_optional_text(
                            traceability.get('handoff_intent')
                            or validation.get('handoff_intent')
                            or handoff.get('handoff_intent')
                        )
                        handoff_active = bool(
                            traceability.get('handoff_active')
                            or handoff.get('exec_monitoring_active')
                            or (
                                decision_agent_name
                                == SHORT_TERM_DECIDER_AGENT_NAME
                                and row.eligibility_status
                                in {
                                    ELIGIBILITY_ELIGIBLE,
                                    ELIGIBILITY_MONITOR_CANDIDATE,
                                }
                                and handoff_intent
                                in {'tactical_buy', 'intraday_watch_buy'}
                            )
                        )
                        exec_monitoring_active = bool(
                            traceability.get('exec_monitoring_active')
                            or handoff.get('exec_monitoring_active')
                            or handoff_active
                        )
                        included_items.append(
                            {
                                'plan_item_id': int(row.id),
                                'account_reference': row.account_reference,
                                'eligibility_status': row.eligibility_status,
                                'handoff_active': handoff_active,
                                'exec_monitoring_active': exec_monitoring_active,
                                'row_authority_fingerprint': (
                                    _execution_plan_row_authority_fingerprint(row)
                                ),
                            }
                        )

                if included_items:
                    disposition = 'included'
                    exclusion = None
                elif snapshot_is_valid and not _is_actionable_snapshot(snapshot):
                    disposition = 'non_actionable'
                    exclusion = {
                        'kind': 'non_actionable',
                        'reason_code': 'latest_snapshot_not_actionable',
                    }
                else:
                    disposition = 'incomplete'
                    exclusion = None
                decision_partition.append(
                    {
                        'symbol': symbol,
                        'decision_agent_name': decision_agent_name,
                        'decision_run_id': decision_run_id,
                        'decision_snapshot_id': snapshot_id,
                        'canonical_action': canonical_action,
                        'authority_fingerprint': decision_authority_fingerprint,
                        'generation_fingerprint': decision_generation_fingerprint,
                        'disposition': disposition,
                        'included_items': included_items,
                        'exclusion': exclusion,
                    }
                )

        decision_partition.sort(
            key=lambda item: (item['symbol'], item['decision_agent_name'])
        )
        manifest = {
            'schema_version': NEXT_OPEN_COMPLETION_MANIFEST_SCHEMA_VERSION,
            'parent_run_id': parent_run_id,
            'authority_fingerprint': authority_fingerprint,
            'generation_fingerprint': generation_fingerprint,
            'role_symbol_scopes': role_symbol_scopes,
            'decision_partition': decision_partition,
            'decision_count': len(decision_partition),
            'included_decision_count': sum(
                item['disposition'] == 'included'
                for item in decision_partition
            ),
            'excluded_decision_count': sum(
                item['disposition'] == 'non_actionable'
                for item in decision_partition
            ),
            'incomplete_decision_count': sum(
                item['disposition'] == 'incomplete'
                for item in decision_partition
            ),
            'included_item_count': sum(
                len(item['included_items']) for item in decision_partition
            ),
        }
        canonical = json.dumps(
            _to_json_safe(manifest),
            ensure_ascii=True,
            sort_keys=True,
            separators=(',', ':'),
        )
        manifest['manifest_digest'] = hashlib.sha256(
            canonical.encode('utf-8')
        ).hexdigest()
        return manifest

    def _build_validation_payload(
        self,
        *,
        snapshot: SignalDeciderDecisionSnapshot,
        target: NextOpenAccountTarget,
        policy_context: dict[str, Any] | None,
        price_cache: dict[str, int | None],
        enrichment_preflight: dict[str, Any] | None = None,
        candidate_enrichment: dict[str, Any] | None = None,
        agent_context_completeness: dict[str, Any] | None = None,
        signal_edge: dict | None = None,
        entry_session: date | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        decision_agent_name = _snapshot_agent_name(snapshot)
        response_payload = _snapshot_response_payload(snapshot)
        pre_decider_enrichment_context = _snapshot_pre_decider_enrichment_context(snapshot)
        market_regime_context = _snapshot_market_regime_context(snapshot)
        raw_short_term_tactical_action = (
            _short_term_tactical_action(snapshot)
            if decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
            else None
        )
        short_term_tactical_action = (
            _effective_short_term_tactical_action(snapshot)
            if decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
            else None
        )
        raw_signal_action = (
            _normalize_action(
                snapshot.next_day_open_action or snapshot.decision_action
            )
            if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME
            else None
        )
        generic_action = (
            _short_term_generic_action(short_term_tactical_action)
            if short_term_tactical_action is not None
            else _effective_signal_action(snapshot)
        )
        trigger_entry_price_values = _trigger_entry_price_values(snapshot)
        signal_trigger_entry = _is_signal_trigger_entry_snapshot(snapshot)
        signal_trigger_levels = _signal_trigger_entry_levels(snapshot)
        handoff_intent = (
            _short_term_handoff_intent(short_term_tactical_action)
            if short_term_tactical_action is not None
            else 'intraday_watch_buy'
            if signal_trigger_entry
            else 'next_open_buy'
            if generic_action == 'buy'
            else None
        )
        blocking_reasons: list[dict[str, str]] = []
        warnings: list[dict[str, str]] = []
        min_confidence_threshold = _to_decimal(
            settings.signal_decider_next_open_min_confidence_score_10
        )
        min_expected_return_threshold = _to_decimal(
            settings.signal_decider_next_open_min_expected_return_pct
        )
        threshold_configuration_invalid = bool(
            min_confidence_threshold is None
            or min_confidence_threshold < Decimal('0')
            or min_confidence_threshold > Decimal('10')
            or min_expected_return_threshold is None
            or min_expected_return_threshold < Decimal('0')
        )
        if threshold_configuration_invalid:
            blocking_reasons.append(
                _reason(
                    'next_open_threshold_configuration_invalid',
                    'Next-open confidence or expected-return threshold is invalid; automated buy planning is disabled.',
                )
            )
        gate_checks = _snapshot_traceability_payload(snapshot).get('gate_checks') or {}
        missing_upstream_roles = _normalize_text_list(gate_checks.get('missing_upstream_roles'))
        if missing_upstream_roles:
            blocking_reasons.append(
                _reason(
                    'missing_upstream_roles',
                    f'Missing upstream roles: {", ".join(missing_upstream_roles)}.',
                )
            )
        agent_context_completeness_provided = isinstance(
            agent_context_completeness, dict
        )
        agent_context_completeness_payload = (
            agent_context_completeness
            if agent_context_completeness_provided
            else {}
        )
        agent_context_status = str(
            agent_context_completeness_payload.get('status') or ''
        ).strip().lower()
        if agent_context_completeness_provided and agent_context_status != 'complete':
            failure_count = int(agent_context_completeness_payload.get('failure_count') or 0)
            latest_run = (
                agent_context_completeness_payload.get('latest_run')
                if isinstance(agent_context_completeness_payload.get('latest_run'), dict)
                else {}
            )
            blocking_reasons.append(
                _reason(
                    (
                        'agent_context_incomplete_candidate_set'
                        if agent_context_status == 'incomplete'
                        else 'agent_context_candidate_set_unverified'
                    ),
                    (
                        'Candidate decision is not backed by complete agent context'
                        f" from run {latest_run.get('run_id') or 'unknown'}"
                        f" ({latest_run.get('status') or agent_context_status});"
                        f' authoritative failure count: {failure_count}.'
                    ),
                )
            )
        elif (
            agent_context_status == 'complete'
            and agent_context_completeness_payload.get('candidate_set_definitive') is False
        ):
            warnings.append(
                _reason(
                    'agent_context_source_cohort_incomplete',
                    'This candidate is complete, but failures elsewhere make the source candidate count non-definitive.',
                )
            )

        entry_selection = resolve_snapshot_entry_selection(snapshot)
        confidence_score = _to_decimal(entry_selection.get('entry_score_10'))
        selection_ready = entry_selection['status'] in {'matched', 'scored'}
        below_floor = (
            confidence_score is None or min_confidence_threshold is None
            or confidence_score < min_confidence_threshold
        )
        rebound = None
        if settings.signal_rebound_enabled and signal_trigger_entry and raw_signal_action == 'wait' and entry_session:
            rebound = signal_policy(snapshot, entry_selection, target_date=entry_session, edge=signal_edge)
            if not below_floor and entry_selection.get('trigger_direction') == 'at_or_below' and (
                _exec_agent_sizing_dispatch_enabled() and not rebound
            ):
                blocking_reasons.append(_reason('signal_rebound_unverified', 'Missing frozen signal watch inputs.'))
        if entry_selection['applied'] and not selection_ready:
            blocking_reasons.append(_reason(
                entry_selection.get('reason') or 'entry_pattern_unavailable',
                'The trigger-WAIT plan has no usable entry selection. See entry_selection.reason.',
            ))
        elif below_floor and (not rebound or rebound['reason'] != 'positive_net'):
            blocking_reasons.append(
                _reason(
                    'confidence_below_threshold',
                    'Entry selection score is below the next-open automation threshold.',
                )
            )
        data_quality_warnings = _normalize_text_list(snapshot.data_quality_warnings_payload)
        if settings.signal_decider_next_open_block_on_data_warnings and data_quality_warnings:
            if _has_trustworthy_decision_input_quality_envelope(snapshot):
                warnings.append(
                    _reason(
                        'data_quality_warnings_reported',
                        'Snapshot reported data quality warnings; deterministic structured quality gates remain authoritative.',
                    )
                )
            else:
                blocking_reasons.append(
                    _reason(
                        'data_quality_warnings_present',
                        'Legacy or unverified snapshot has data quality warnings that Exec cannot independently revalidate.',
                    )
                )
        close_price_mismatch = _structured_close_price_mismatch(snapshot)
        if close_price_mismatch is not None:
            conflict_summary = ', '.join(
                f"{item['source']}={item['close_price']}"
                for item in close_price_mismatch['conflicts']
            )
            close_price_mismatch_reason = {
                'code': 'structured_close_price_mismatch',
                'message': (
                    'Same-market-date structured close prices disagree: '
                    f"{close_price_mismatch['canonical_source']}="
                    f"{close_price_mismatch['canonical_close_price']}; "
                    f'{conflict_summary} '
                    f"({close_price_mismatch['market_date']})."
                ),
                'comparison_status': close_price_mismatch['comparison_status'],
                'material_difference_tolerance_bps': close_price_mismatch[
                    'material_difference_tolerance_bps'
                ],
                'canonical_price_evidence': close_price_mismatch['canonical_price_evidence'],
                'conflicts': close_price_mismatch['conflicts'],
            }
            if handoff_intent == 'intraday_watch_buy':
                warnings.append(
                    {
                        **close_price_mismatch_reason,
                        'code': (
                            'structured_close_price_mismatch_'
                            'delegated_to_exec_watch'
                        ),
                        'message': (
                            f"{close_price_mismatch_reason['message']} "
                            'The bounded watch remains active; live trigger and '
                            'chase prices remain authoritative before any order.'
                        ),
                    }
                )
            else:
                blocking_reasons.append(close_price_mismatch_reason)
        if _normalize_text_list(snapshot.specialist_disagreement_payload):
            warnings.append(
                _reason(
                    'specialist_disagreement_present',
                    'The decider reported disagreement among its specialists.',
                )
            )
        if candidate_enrichment is not None:
            missing_categories = (
                _normalize_text_list(candidate_enrichment.get('missing_categories'))
                if isinstance(candidate_enrichment, dict)
                else []
            )
            if missing_categories:
                blocking_reasons.append(
                    _reason(
                        'candidate_pykrx_enrichment_missing',
                        (
                            'Candidate is missing required symbol-level PyKRX enrichment categories: '
                            f'{", ".join(str(item) for item in missing_categories)}.'
                        ),
                    )
                )
            elif isinstance(candidate_enrichment, dict) and candidate_enrichment.get('allowed'):
                if _should_inspect_short_term_candidate_pykrx(enrichment_preflight):
                    warnings.append(
                        _reason(
                            'global_pykrx_enrichment_preflight_partial',
                            (
                                'Global PyKRX enrichment coverage is partial, but required symbol-level enrichment '
                                'is present for this candidate.'
                            ),
                        )
                    )
            else:
                blocking_reasons.append(
                    _reason(
                        'candidate_pykrx_enrichment_unavailable',
                        'Could not verify required symbol-level PyKRX enrichment for this candidate.',
                    )
                )
        if enrichment_preflight is not None and not enrichment_preflight.get('allowed'):
            failed_categories = enrichment_preflight.get('failed_categories') or []
            if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME:
                blocking_reasons.append(
                    _reason(
                        'pykrx_enrichment_preflight_blocked',
                        (
                            'PyKRX enrichment coverage is not ready for source_market_date '
                            f'{snapshot.market_date.isoformat()}; failed categories: '
                            f'{", ".join(failed_categories) or "unknown"}.'
                        ),
                    )
                )
            elif decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME and candidate_enrichment is None:
                blocking_reasons.append(
                    _reason(
                        'candidate_pykrx_enrichment_unavailable',
                        'Could not verify required symbol-level PyKRX enrichment for this short-term candidate.',
                    )
                )

        estimated_reference_price_basis = 'latest_source_market_close'
        estimated_reference_price = price_cache.get(snapshot.symbol)
        if snapshot.symbol not in price_cache:
            bars = load_daily_bars_for_symbol_range(
                snapshot.symbol,
                start_date=snapshot.market_date,
                end_date=snapshot.market_date,
                limit=1,
                prefer_recent_limit=False,
            )
            estimated_reference_price = bars[-1]['close_price'] if bars else None
            price_cache[snapshot.symbol] = estimated_reference_price
        if decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME and (
            estimated_reference_price is None or estimated_reference_price <= 0
        ):
            estimated_reference_price = _to_int(
                trigger_entry_price_values['trigger_price']
            ) or _to_int(trigger_entry_price_values['chase_limit_price'])
            price_cache[snapshot.symbol] = estimated_reference_price
            estimated_reference_price_basis = 'short_term_trigger_price'

        if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME:
            policy_context = policy_context or {}
            if settings.signal_decider_next_open_require_active_policy and policy_context.get('status') != 'active':
                blocking_reasons.append(
                    _reason(
                        'policy_not_active',
                        f'Policy {snapshot.policy_version} is {policy_context.get("status") or "unknown"}, not active.',
                    )
                )
            snapshot_request_payload = (
                snapshot.request_payload
                if isinstance(snapshot.request_payload, dict)
                else {}
            )
            snapshot_policy_context = snapshot_request_payload.get(
                'signal_decider_policy'
            )
            snapshot_rule_bundle = (
                snapshot_policy_context.get('rule_bundle')
                if isinstance(snapshot_policy_context, dict)
                else None
            )
            policy_authority = policy_context.get('policy_authority')
            current_rule_bundle_fingerprint = (
                policy_authority.get('rule_bundle_fingerprint')
                if isinstance(policy_authority, dict)
                else None
            )
            snapshot_rule_bundle_fingerprint = (
                _canonical_payload_fingerprint(snapshot_rule_bundle)
                if isinstance(snapshot_rule_bundle, dict)
                else None
            )
            if (
                current_rule_bundle_fingerprint is None
                or snapshot_rule_bundle_fingerprint
                != current_rule_bundle_fingerprint
            ):
                blocking_reasons.append(
                    _reason(
                        'policy_scope_changed',
                        'The decision snapshot is not bound to the current '
                        'authoritative policy rule bundle.',
                    )
                )
            if signal_trigger_entry and signal_trigger_levels is None:
                signal_trigger_price_reasons = (
                    _signal_trigger_entry_price_reasons(snapshot)
                )
                blocking_reasons.extend(signal_trigger_price_reasons)
                if not any(
                    reason.get('code') == 'invalid_signal_trigger_geometry'
                    for reason in signal_trigger_price_reasons
                ):
                    blocking_reasons.append(
                        _reason(
                            'invalid_signal_trigger_geometry',
                            'Signal trigger entry requires positive prices satisfying stop < trigger <= chase < target.',
                        )
                    )
            elif (
                str(snapshot.entry_price_basis or '').strip().lower()
                != 'next_open'
                and not signal_trigger_entry
            ):
                blocking_reasons.append(
                    _reason(
                        'unsupported_entry_price_basis',
                        f'Entry price basis {snapshot.entry_price_basis} is neither next_open nor trigger_limit.',
                    )
                )
            expected_return = _to_decimal(snapshot.expected_return_pct)
            if (
                expected_return is None
                or min_expected_return_threshold is None
                or expected_return < min_expected_return_threshold
            ):
                expected_return_reason = _reason(
                    'expected_return_below_threshold',
                    'Expected return is below the next-open automation threshold.',
                )
                if signal_trigger_entry:
                    warnings.append(
                        _reason(
                            'expected_return_check_delegated_to_exec_watch',
                            f"{expected_return_reason['message']} Trigger-time reward/risk and chase checks remain authoritative in Exec.",
                        )
                    )
                else:
                    blocking_reasons.append(expected_return_reason)
            if settings.signal_decider_next_open_require_target_and_stop and (
                (
                    signal_trigger_levels is None
                    and (
                        snapshot.target_price is None
                        or snapshot.stop_loss_price is None
                    )
                )
            ):
                blocking_reasons.append(
                    _reason(
                        'target_or_stop_missing',
                        'Automated next-open execution requires both target_price and stop_loss_price.',
                    )
                )
            if bool(gate_checks.get('decision_support_only')) or not bool(gate_checks.get('allow_execution_logic', False)):
                warnings.append(
                    _reason(
                        'external_execution_override',
                        'Signal-decider still emitted a decision-support-only contract; trading-core execution is an external opt-in.',
                    )
                )
        else:
            entry_quality_blocks, entry_quality_warnings, entry_quality_snapshot = _short_term_entry_quality_blocks(
                snapshot=snapshot,
                tactical_action=short_term_tactical_action,
            )
            entry_quality_blocks, entry_quality_warnings = _delegate_short_term_watch_entry_quality_blocks_to_warnings(
                tactical_action=short_term_tactical_action,
                handoff_intent=handoff_intent,
                blocks=entry_quality_blocks,
                warnings=entry_quality_warnings,
            )
            blocking_reasons.extend(entry_quality_blocks)
            warnings.extend(entry_quality_warnings)
            trigger_price = trigger_entry_price_values['trigger_price']
            chase_limit_price = trigger_entry_price_values['chase_limit_price']
            target_price = trigger_entry_price_values['target_price']
            stop_loss_price = trigger_entry_price_values['stop_loss_price']
            if trigger_price is None or trigger_price <= 0:
                blocking_reasons.append(
                    _reason(
                        'trigger_price_missing',
                        'Short-term dispatch requires an explicit positive trigger_price.',
                    )
                )
            if chase_limit_price is None or chase_limit_price <= 0:
                blocking_reasons.append(
                    _reason(
                        'chase_limit_price_missing',
                        'Short-term dispatch requires an explicit positive chase_limit_price.',
                    )
                )
            elif trigger_price is not None and chase_limit_price < trigger_price:
                blocking_reasons.append(
                    _reason(
                        'chase_limit_below_trigger',
                        'Short-term chase_limit_price must be greater than or equal to trigger_price.',
                    )
                )
            if target_price is None:
                blocking_reasons.append(
                    _reason(
                        'target_price_missing',
                        'Short-term dispatch requires target_price so exec can attach a guarded target monitor.',
                    )
                )
            if stop_loss_price is None:
                blocking_reasons.append(
                    _reason(
                        'stop_loss_price_missing',
                        'Short-term dispatch requires stop_loss_price so exec can attach a guarded stop monitor.',
                    )
                )
            if target_price is not None and stop_loss_price is not None and target_price <= stop_loss_price:
                blocking_reasons.append(
                    _reason(
                        'invalid_target_stop_ordering',
                        'Short-term target_price must be greater than stop_loss_price when both are present.',
                    )
                )
            if estimated_reference_price is not None and estimated_reference_price > 0 and chase_limit_price is not None:
                if Decimal(str(estimated_reference_price)) > chase_limit_price:
                    reason = _reason(
                        'reference_price_above_chase_limit',
                        'Latest available reference price is already above short-term chase_limit_price.',
                    )
                    if short_term_tactical_action == 'watch_for_trigger':
                        warnings.append(
                            _reason(
                                'reference_price_above_chase_limit_delegated_to_exec_watch',
                                f"{reason['message']} Keep monitoring; Exec must not buy above the chase limit.",
                            )
                        )
                    else:
                        blocking_reasons.append(reason)
                estimated_reference_price = max(int(estimated_reference_price), int(chase_limit_price))
                estimated_reference_price_basis = 'max(previous_close,chase_limit_price)'
            if bool(gate_checks.get('decision_support_only')) or not bool(gate_checks.get('allow_execution_logic', False)):
                warnings.append(
                    _reason(
                        'external_execution_override',
                        'Short-term decisions remain decision-support-only in core; exec dispatch is a guarded external opt-in.',
                    )
                )

        if signal_trigger_levels is not None:
            chase_limit_reference = int(
                signal_trigger_levels['chase_limit_price']
            )
            if (
                estimated_reference_price is not None
                and estimated_reference_price > chase_limit_reference
            ):
                warnings.append(
                    _reason(
                        'reference_price_above_chase_limit_delegated_to_exec_watch',
                        'Latest available reference price is above the signal chase_limit_price; keep monitoring, but Exec must not buy above the chase limit.',
                    )
                )
            estimated_reference_price = max(
                int(estimated_reference_price or 0),
                chase_limit_reference,
            )
            estimated_reference_price_basis = (
                'max(previous_close,chase_limit_price)'
            )

        if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME and _uses_exec_agent_sizing_for_dispatch(decision_agent_name):
            if estimated_reference_price is None or estimated_reference_price <= 0:
                warnings.append(
                    _reason(
                        'missing_reference_price',
                        'Could not resolve the prior close price for exec-agent sizing context.',
                    )
                )
            planned_quantity = None
            estimated_notional = None
            pricing_note = 'Sizing for signal-decider dispatch is delegated to exec-agent.'
        elif decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME:
            if estimated_reference_price is None or estimated_reference_price <= 0:
                warnings.append(
                    _reason(
                        'missing_reference_price',
                        'Could not resolve the prior close price used for optional sizing preview.',
                    )
                )
                planned_quantity = None
                estimated_notional = None
            else:
                if target.budget_krw > Decimal('0'):
                    planned_quantity = (target.budget_krw / Decimal(str(estimated_reference_price))).quantize(
                        Decimal('1'),
                        rounding=ROUND_DOWN,
                    )
                    if planned_quantity >= Decimal('1'):
                        estimated_notional = planned_quantity * Decimal(str(estimated_reference_price))
                    else:
                        planned_quantity = None
                        estimated_notional = None
                else:
                    planned_quantity = None
                    estimated_notional = None
            pricing_note = 'Sizing for short-term candidates is delegated to exec-agent.'
        else:
            if estimated_reference_price is None or estimated_reference_price <= 0:
                blocking_reasons.append(
                    _reason(
                        'missing_reference_price',
                        'Could not resolve the prior close price used for next-open quantity sizing.',
                    )
                )
                planned_quantity = None
                estimated_notional = None
            else:
                planned_quantity = (target.budget_krw / Decimal(str(estimated_reference_price))).quantize(
                    Decimal('1'),
                    rounding=ROUND_DOWN,
                )
                if planned_quantity < Decimal('1'):
                    blocking_reasons.append(
                        _reason(
                            'allocation_below_share_size',
                            'Configured account budget does not fund one share at the prior close.',
                        )
                    )
                    estimated_notional = None
                else:
                    estimated_notional = planned_quantity * Decimal(str(estimated_reference_price))
                if target.budget_krw <= Decimal('0'):
                    blocking_reasons.append(
                        _reason(
                            'allocation_below_share_size',
                            'Configured account budget does not fund one share at the prior close.',
                        )
                    )
            pricing_note = 'Configured budget rail is used for local quantity preview only.'

        decision_input_quality_context = _snapshot_decision_input_quality_context(
            snapshot,
            target=target,
            estimated_reference_price=estimated_reference_price,
            estimated_notional_krw=estimated_notional,
        )
        execution_feasibility_context = (
            decision_input_quality_context.get('execution_feasibility')
            if isinstance(decision_input_quality_context.get('execution_feasibility'), dict)
            else {}
        )
        performance_gate: dict[str, Any] = {'status': 'not_applicable'}
        if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME:
            dispatches_to_exec = _uses_exec_agent_sizing_for_dispatch(decision_agent_name)
            expected_slippage_bps, expected_slippage_basis = _next_open_performance_cost_evidence(
                dispatches_to_exec=dispatches_to_exec,
                execution_feasibility_context=execution_feasibility_context,
                pre_decider_enrichment_context=pre_decider_enrichment_context,
            )
            allow_pending_live_cost_confirmation = bool(
                dispatches_to_exec
                and _is_canonical_closed_market_cost_absence(
                    pre_decider_enrichment_context=pre_decider_enrichment_context,
                    execution_feasibility_context=execution_feasibility_context,
                )
            )
            uses_pattern_contract_economics = bool(
                dispatches_to_exec and signal_trigger_levels is not None
                and entry_selection.get('applied') is True
                and selection_ready
            )
            performance_gate = evaluate_next_open_performance_gate(
                request_payload=_snapshot_request_payload(snapshot),
                decision_action=generic_action,
                confidence_score_10=snapshot.confidence_score_10,
                entry_score_10=entry_selection.get('entry_score_10'),
                expected_return_pct=snapshot.expected_return_pct,
                allow_contract_derived_return=uses_pattern_contract_economics,
                reference_price=(
                    signal_trigger_levels['chase_limit_price']
                    if uses_pattern_contract_economics
                    else estimated_reference_price
                ),
                target_price=(
                    signal_trigger_levels['target_price']
                    if signal_trigger_levels is not None
                    else snapshot.target_price
                ),
                stop_loss_price=(
                    signal_trigger_levels['stop_loss_price']
                    if signal_trigger_levels is not None
                    else snapshot.stop_loss_price
                ),
                expected_slippage_bps=expected_slippage_bps,
                expected_slippage_basis=expected_slippage_basis,
                allow_pending_live_cost_confirmation=allow_pending_live_cost_confirmation,
                server_non_spread_round_trip_cost_bps=(
                    None
                    if dispatches_to_exec
                    else settings.signal_decider_next_open_non_spread_round_trip_cost_bps
                ),
                defer_non_spread_round_trip_cost_to_exec=dispatches_to_exec,
                base_min_confidence_score_10=settings.signal_decider_next_open_min_confidence_score_10,
                base_min_expected_return_pct=settings.signal_decider_next_open_min_expected_return_pct,
                base_min_reward_risk_ratio=settings.signal_decider_next_open_min_reward_risk_ratio,
            )
            performance_blocks = [
                reason
                for reason in performance_gate.get('blocking_reasons', [])
                if isinstance(reason, dict)
            ]
            if signal_trigger_entry and handoff_intent == 'intraday_watch_buy':
                if uses_individual_wait_score(entry_selection):
                    # Exec checks actual costs and net reward/risk at the ask. It cannot
                    # reconstruct Core calibration, missing inputs or adjusted thresholds.
                    deferred = []
                    for block in performance_blocks:
                        code = block.get('code')
                        if code == 'performance_adjusted_confidence_below_threshold' and below_floor:
                            # The net exception replaces only the standard 6 point gate.
                            adjusted = _to_decimal(block.get('adjusted_min_confidence_score_10'))
                            if not rebound or adjusted == min_confidence_threshold:
                                continue
                        if (
                            dispatches_to_exec and selection_ready
                            and code in {'reward_risk_ratio_below_threshold',
                                         'slippage_adjusted_reward_risk_ratio_below_threshold'}
                            and Decimal(str(settings.signal_decider_next_open_min_reward_risk_ratio))
                            <= _EXEC_LIVE_WATCH_MIN_NET_REWARD_RISK
                        ):
                            deferred.append(block)
                        else:
                            blocking_reasons.append(block)
                    performance_blocks = deferred
                warnings.extend(
                    _reason(
                        f"{reason.get('code') or 'performance_gate'}_delegated_to_exec_watch",
                        (
                            f"{reason.get('message') or 'Trigger-time economics require confirmation.'} "
                            'The bounded watch remains active; Exec must re-evaluate costs, reward/risk, and the chase cap before any order.'
                        ),
                    )
                    for reason in performance_blocks
                )
            else:
                blocking_reasons.extend(performance_blocks)
            warnings.extend(
                warning
                for warning in performance_gate.get('warnings', [])
                if isinstance(warning, dict)
            )

        quality_hard_blocks = (
            ((decision_input_quality_context.get('final_judgment') or {}).get('hard_blocks') or [])
            if isinstance(decision_input_quality_context, dict)
            else []
        )
        existing_block_codes = {str(reason.get('code')) for reason in blocking_reasons if isinstance(reason, dict)}
        for hard_block in quality_hard_blocks:
            if not isinstance(hard_block, dict):
                continue
            code = f"decision_input_quality_{hard_block.get('code') or 'hard_block'}"
            if code in existing_block_codes:
                continue
            if _should_relax_short_term_decision_input_hard_block(
                decision_agent_name=decision_agent_name,
                handoff_intent=handoff_intent,
                hard_block=hard_block,
                warnings=warnings,
            ):
                continue
            raw_reasons = hard_block.get('reasons') if isinstance(hard_block.get('reasons'), list) else []
            reason_text = '; '.join(str(reason) for reason in raw_reasons if str(reason).strip())
            blocking_reasons.append(
                _reason(
                    code,
                    reason_text
                    or f"Decision input quality hard block: {hard_block.get('category') or hard_block.get('code') or 'unspecified'}.",
                )
            )
            existing_block_codes.add(code)
        validation_payload = {
            **({'signal_rebound': rebound} if rebound else {}),
            'entry_selection': entry_selection,
            'blocking_reasons': blocking_reasons,
            'warnings': warnings,
            'decision_agent_name': decision_agent_name,
            'raw_action': short_term_tactical_action or generic_action,
            'tactical_action': short_term_tactical_action,
            'generic_action': generic_action,
            'handoff_intent': handoff_intent,
            'pricing_note': pricing_note,
            'policy_context': {
                'policy_version': snapshot.policy_version,
                'status': (policy_context or {}).get('status'),
                'activation_mode': (policy_context or {}).get('activation_mode'),
                'authority': copy.deepcopy(
                    (policy_context or {}).get('policy_authority')
                ),
            },
            'gate_checks': {
                'missing_upstream_roles': missing_upstream_roles,
                'decision_support_only': bool(gate_checks.get('decision_support_only')),
                'allow_execution_logic': bool(gate_checks.get('allow_execution_logic', False)),
            },
            'pricing': {
                'budget_krw': _decimal_to_text(target.budget_krw),
                'estimated_reference_price': estimated_reference_price,
                'estimated_reference_price_basis': estimated_reference_price_basis,
                'planned_quantity': _decimal_to_text(planned_quantity),
                'estimated_notional_krw': _decimal_to_text(estimated_notional),
            },
            'performance_gate': performance_gate,
            'agent_context_completeness': agent_context_completeness_payload,
            'pre_decider_enrichment_context': pre_decider_enrichment_context,
            'market_regime_context': market_regime_context,
            'decision_input_quality_context': decision_input_quality_context,
            'preopen_policy_fingerprint': _next_open_policy_fingerprint([target]),
            'handoff': {
                'decision_agent_name': decision_agent_name,
                'raw_action': raw_short_term_tactical_action or raw_signal_action,
                'tactical_action': short_term_tactical_action,
                'generic_action': generic_action,
                'handoff_intent': handoff_intent,
                'exec_monitoring_active': bool(
                    (
                        decision_agent_name
                        == SHORT_TERM_DECIDER_AGENT_NAME
                        or signal_trigger_entry
                    )
                    and handoff_intent is not None
                    and not blocking_reasons
                ),
                'approval_state': (
                    'pending_exec_agent'
                    if (
                        decision_agent_name
                        == SHORT_TERM_DECIDER_AGENT_NAME
                        or signal_trigger_entry
                    )
                    and handoff_intent is not None
                    and not blocking_reasons
                    else 'blocked'
                    if blocking_reasons
                    else None
                ),
            },
        }
        if enrichment_preflight is not None:
            validation_payload['pykrx_enrichment_preflight'] = enrichment_preflight
        if candidate_enrichment is not None:
            validation_payload['candidate_pykrx_enrichment'] = candidate_enrichment
        if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME:
            validation_payload['execution_cost_evidence_policy_version'] = (
                NEXT_OPEN_COST_EVIDENCE_POLICY_VERSION
            )
        if decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME:
            validation_payload['short_term'] = {
                'raw_action': raw_short_term_tactical_action,
                'tactical_action': short_term_tactical_action,
                'generic_action': generic_action,
                'handoff_intent': handoff_intent,
                'entry_execution_mode': _short_term_entry_execution_mode(short_term_tactical_action or 'wait'),
                'trigger_price': _to_int(
                    trigger_entry_price_values['trigger_price']
                ),
                'chase_limit_price': _to_int(
                    trigger_entry_price_values['chase_limit_price']
                ),
                'target_price': _to_int(
                    trigger_entry_price_values['target_price']
                ),
                'stop_loss_price': _to_int(
                    trigger_entry_price_values['stop_loss_price']
                ),
                'budget_krw': _decimal_to_text(target.budget_krw),
                'budget_note': pricing_note,
                'decision_snapshot_id': snapshot.id,
                'decision_run_id': snapshot.decision_run_id,
                'source_feedback_id': snapshot.feedback_id,
                'confidence_score_10': _to_json_safe(snapshot.confidence_score_10),
                'conviction_score_10': _to_json_safe(snapshot.conviction_score_10),
                'thesis_summary': snapshot.thesis_summary,
                'supporting_evidence': snapshot.supporting_evidence_payload,
                'decision_risks': snapshot.decision_risks_payload,
                'invalidation_conditions': snapshot.invalidation_conditions_payload,
                'data_quality_warnings': snapshot.data_quality_warnings_payload,
                'pre_decider_enrichment_context': pre_decider_enrichment_context,
                'market_regime_context': market_regime_context,
                'decision_input_quality_context': decision_input_quality_context,
                'response_payload_summary': _to_json_safe(response_payload),
                'response_summary': _snapshot_response_summary_payload(snapshot) or None,
                'expected_holding_period': _short_term_field_text(snapshot, 'expected_holding_period')
                or snapshot.suggested_holding_period,
            }
            validation_payload['short_term_entry_quality'] = entry_quality_snapshot
        return validation_payload, {
            'estimated_reference_price': estimated_reference_price,
            'planned_quantity': planned_quantity,
            'estimated_notional_krw': estimated_notional,
        }

    def _apply_plan_row(
        self,
        *,
        row: SignalDeciderExecutionPlanItem,
        snapshot: SignalDeciderDecisionSnapshot,
        target_trade_date: date,
        source_market_date: date,
        target: NextOpenAccountTarget,
        validation_payload: dict[str, Any],
        computed: dict[str, Any],
        now: datetime,
    ) -> None:
        blocking_reasons = validation_payload.get('blocking_reasons') or []
        decision_agent_name = _snapshot_agent_name(snapshot)
        response_payload = _snapshot_response_payload(snapshot)
        raw_short_term_tactical_action = (
            _short_term_tactical_action(snapshot)
            if decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
            else None
        )
        short_term_tactical_action = (
            _effective_short_term_tactical_action(snapshot)
            if decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
            else None
        )
        raw_signal_action = (
            _normalize_action(
                snapshot.next_day_open_action or snapshot.decision_action
            )
            if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME
            else None
        )
        generic_action = (
            _short_term_generic_action(short_term_tactical_action)
            if short_term_tactical_action is not None
            else _effective_signal_action(snapshot)
        )
        trigger_entry_price_values = _trigger_entry_price_values(snapshot)
        signal_trigger_entry = _is_signal_trigger_entry_snapshot(snapshot)
        signal_trigger_levels = _signal_trigger_entry_levels(snapshot)
        handoff_intent = (
            _short_term_handoff_intent(short_term_tactical_action)
            if short_term_tactical_action is not None
            else 'intraday_watch_buy'
            if signal_trigger_entry
            else 'next_open_buy'
            if generic_action == 'buy'
            else None
        )
        handoff_active = bool(
            (
                decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
                or signal_trigger_entry
            )
            and handoff_intent is not None
            and not blocking_reasons
        )
        validation_payload['raw_action'] = (
            raw_short_term_tactical_action or raw_signal_action
        )
        validation_payload['tactical_action'] = short_term_tactical_action
        validation_payload['generic_action'] = generic_action
        validation_payload['handoff_intent'] = handoff_intent
        validation_payload['handoff'] = {
            **(validation_payload.get('handoff') if isinstance(validation_payload.get('handoff'), dict) else {}),
            'decision_agent_name': decision_agent_name,
            'raw_action': raw_short_term_tactical_action or raw_signal_action,
            'tactical_action': short_term_tactical_action,
            'generic_action': generic_action,
            'handoff_intent': handoff_intent,
            'exec_monitoring_active': handoff_active,
            'approval_state': 'pending_exec_agent' if handoff_active else 'blocked' if blocking_reasons else None,
        }
        target_price = snapshot.target_price
        stop_loss_price = snapshot.stop_loss_price
        suggested_holding_period = snapshot.suggested_holding_period
        if signal_trigger_entry and signal_trigger_levels is not None:
            target_price = int(signal_trigger_levels['target_price'])
            stop_loss_price = int(signal_trigger_levels['stop_loss_price'])
        elif decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME:
            target_price = _to_int(trigger_entry_price_values['target_price'])
            stop_loss_price = _to_int(
                trigger_entry_price_values['stop_loss_price']
            )
            suggested_holding_period = _short_term_field_text(snapshot, 'expected_holding_period') or snapshot.suggested_holding_period
        if row.decision_snapshot_id == snapshot.id:
            _preserve_market_setup_order(_row_validation_payload(row), validation_payload)
        row.decision_snapshot_id = snapshot.id
        row.decision_agent_name = decision_agent_name
        row.broker_name = 'kis'
        row.target_trade_date = target_trade_date
        row.source_market_date = source_market_date
        row.account_reference = target.account_reference
        row.account_label = target.label
        row.symbol = snapshot.symbol
        row.policy_version = snapshot.policy_version
        row.planned_side = 'buy'
        row.planned_order_type = (
            'limit'
            if signal_trigger_entry
            or decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
            else 'market'
        )
        row.planned_time_in_force = 'day'
        row.allocation_budget_krw = target.budget_krw
        row.estimated_reference_price = computed.get('estimated_reference_price')
        row.planned_quantity = computed.get('planned_quantity')
        row.estimated_notional_krw = computed.get('estimated_notional_krw')
        row.client_order_id = self._build_client_order_id(
            target_trade_date=target_trade_date,
            symbol=snapshot.symbol,
            decision_agent_name=decision_agent_name,
        )
        row.validation_payload = validation_payload
        entry_selection = copy.deepcopy(validation_payload.get('entry_selection') or {})
        row.traceability_payload = {
            'entry_selection': entry_selection,
            'entry_score_10': entry_selection.get('entry_score_10'),
            'model_confidence_score_10': entry_selection.get('model_confidence_score_10'),
            'agent_name': decision_agent_name,
            'decision_agent_name': decision_agent_name,
            'decision_snapshot_id': snapshot.id,
            'source_feedback_id': snapshot.feedback_id,
            'feedback_id': snapshot.feedback_id,
            'decision_run_id': snapshot.decision_run_id,
            'policy_version': snapshot.policy_version,
            'symbol': snapshot.symbol,
            'target_trade_date': target_trade_date.isoformat(),
            'source_market_date': source_market_date.isoformat(),
            'account_reference': target.account_reference,
            'account_label': target.label,
            'allocation_budget_krw': _decimal_to_text(target.budget_krw),
            'allocation_mode': (
                'specified'
                if target.account_reference != UNSPECIFIED_ROUTE_ACCOUNT_REFERENCE
                else 'unspecified_route'
            ),
            'entry_price_basis': snapshot.entry_price_basis,
            'target_price': target_price,
            'stop_loss_price': stop_loss_price,
            'suggested_holding_period': suggested_holding_period,
            'expected_holding_period': _short_term_field_text(snapshot, 'expected_holding_period')
            or suggested_holding_period,
            'core_execution_classification': (
                'blocked'
                if blocking_reasons
                else EXECUTION_STATUS_DELEGATED_FOR_EXEC_AGENT_SIZING
                if _uses_exec_agent_sizing_for_dispatch(decision_agent_name)
                else 'core_fixed_quantity_next_open_candidate'
            ),
            'raw_action': raw_short_term_tactical_action or raw_signal_action,
            'tactical_action': short_term_tactical_action,
            'generic_action': generic_action,
            'handoff_intent': handoff_intent,
            'handoff_active': handoff_active,
            'exec_monitoring_active': handoff_active,
            'approval_state': 'pending_exec_agent' if handoff_active else 'blocked' if blocking_reasons else None,
            'entry_execution_mode': (
                _short_term_entry_execution_mode(short_term_tactical_action or 'wait')
                if decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
                else 'pending_trigger_limit'
                if signal_trigger_entry
                else 'next_open_market'
            ),
            'trigger_price': _to_int(
                trigger_entry_price_values['trigger_price']
            )
            if decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
            or signal_trigger_entry
            else None,
            'chase_limit_price': _to_int(
                trigger_entry_price_values['chase_limit_price']
            )
            if decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
            or signal_trigger_entry
            else None,
            'confidence_score_10': _to_json_safe(snapshot.confidence_score_10),
            'conviction_score_10': _to_json_safe(snapshot.conviction_score_10),
            'thesis_summary': snapshot.thesis_summary,
            'supporting_evidence': snapshot.supporting_evidence_payload,
            'decision_risks': snapshot.decision_risks_payload,
            'invalidation_conditions': snapshot.invalidation_conditions_payload,
            'data_quality_warnings': snapshot.data_quality_warnings_payload,
            'pre_decider_enrichment_context': validation_payload.get('pre_decider_enrichment_context') or {},
            'market_regime_context': validation_payload.get('market_regime_context') or {},
            'decision_input_quality_context': validation_payload.get('decision_input_quality_context') or {},
            'decision_authority': validation_payload.get(
                'decision_authority'
            )
            or {},
            'response_summary': _snapshot_response_summary_payload(snapshot) or None,
            'response_payload_summary': _to_json_safe(response_payload),
            'decision_traceability': _snapshot_traceability_payload(snapshot),
            'signal_traceability': _snapshot_traceability_payload(snapshot),
            'agent_context_completeness': validation_payload.get('agent_context_completeness') or {},
        }
        row.last_evaluated_at = now
        is_monitor_candidate = (
            (
                (
                    decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
                    and short_term_tactical_action == 'watch_for_trigger'
                )
                or signal_trigger_entry
            )
            and not blocking_reasons
        )
        row.eligibility_status = (
            ELIGIBILITY_BLOCKED
            if blocking_reasons
            else ELIGIBILITY_MONITOR_CANDIDATE
            if is_monitor_candidate
            else ELIGIBILITY_ELIGIBLE
        )
        if row.eligibility_status == ELIGIBILITY_ELIGIBLE and row.first_ready_at is None:
            row.first_ready_at = now
        if row.eligibility_status == ELIGIBILITY_BLOCKED and not _is_dispatch_terminal_status(row.execution_status):
            row.execution_status = EXECUTION_STATUS_PLANNED
        elif row.eligibility_status == ELIGIBILITY_MONITOR_CANDIDATE and not _is_dispatch_terminal_status(
            row.execution_status
        ):
            row.execution_status = EXECUTION_STATUS_AWAITING_TRIGGER
        elif row.eligibility_status == ELIGIBILITY_ELIGIBLE and row.execution_status not in {
            EXECUTION_STATUS_SUBMITTED,
            EXECUTION_STATUS_DELEGATED_FOR_EXEC_AGENT_SIZING,
            EXECUTION_STATUS_DRY_RUN,
            EXECUTION_STATUS_SUBMIT_FAILED,
        }:
            row.execution_status = EXECUTION_STATUS_PLANNED

    def _block_missing_symbol_rows(
        self,
        *,
        rows: dict[tuple[str, str, str], SignalDeciderExecutionPlanItem | None],
        symbol: str,
        decision_agent_name: str,
        reason: dict[str, str],
        now: datetime,
        replacement_snapshot: SignalDeciderDecisionSnapshot | None = None,
        replacement_action: str | None = None,
    ) -> None:
        for key, row in rows.items():
            if (
                row is None
                or key[1] != symbol
                or key[2] != decision_agent_name
            ):
                continue
            if _is_dispatch_terminal_status(row.execution_status):
                if replacement_snapshot is not None and replacement_action is not None:
                    self._stage_terminal_revocation(
                        row=row,
                        replacement_snapshot=replacement_snapshot,
                        replacement_action=replacement_action,
                        reason=reason,
                        now=now,
                    )
                continue
            self._set_blocked_row(row=row, reason=reason, now=now)

    def _stage_terminal_revocation(
        self,
        *,
        row: SignalDeciderExecutionPlanItem,
        replacement_snapshot: SignalDeciderDecisionSnapshot | None,
        replacement_observation_id: str | None = None,
        replacement_action: str,
        reason: dict[str, str],
        now: datetime,
    ) -> None:
        existing_submission = (
            copy.deepcopy(row.submission_payload)
            if isinstance(row.submission_payload, dict)
            else {}
        )
        existing_revocation = (
            existing_submission.get('revocation')
            if isinstance(existing_submission.get('revocation'), dict)
            else {}
        )
        replacement_revision_id = (
            str(replacement_observation_id)
            if replacement_observation_id
            else str(replacement_snapshot.id)
            if replacement_snapshot is not None
            else ''
        )
        if not replacement_revision_id:
            raise ValueError('terminal revocation requires a stable replacement revision identity')
        if row.execution_status == EXECUTION_STATUS_REVOCATION_PENDING:
            # The pending payload is a remote idempotency contract. A later
            # planner generation must not rewrite its replacement identity or
            # action before Exec acknowledges the original revocation.
            return

        prior_row_authority_fingerprint = _execution_plan_row_authority_fingerprint(
            row
        )
        exec_dispatch = (
            existing_submission.get('exec_dispatch')
            if isinstance(existing_submission.get('exec_dispatch'), dict)
            else {}
        )
        prior_evidence = {
            'decision_snapshot_id': str(row.decision_snapshot_id),
            'decision_agent_name': row.decision_agent_name,
            'symbol': row.symbol,
            'eligibility_status': row.eligibility_status,
            'execution_status': row.execution_status,
            'validation_payload': copy.deepcopy(row.validation_payload),
            'traceability_payload': copy.deepcopy(row.traceability_payload),
            'dispatch_evidence': {
                'plan_id': exec_dispatch.get('plan_id'),
                'execution_plan_id': exec_dispatch.get('execution_plan_id'),
                'plan_fingerprint': exec_dispatch.get('plan_fingerprint'),
                'dispatch_status': exec_dispatch.get('dispatch_status'),
                'destination_binding': copy.deepcopy(
                    exec_dispatch.get('destination_binding')
                ),
                'item_links': copy.deepcopy(exec_dispatch.get('item_links') or []),
                'last_success_at': exec_dispatch.get('last_success_at'),
                'contract_proof': copy.deepcopy(
                    exec_dispatch.get('contract_proof')
                ),
                'last_request_summary': copy.deepcopy(
                    exec_dispatch.get('last_request_summary')
                ),
                'last_response_summary': copy.deepcopy(
                    exec_dispatch.get('last_response_summary')
                ),
            },
            'row_authority_fingerprint': prior_row_authority_fingerprint,
            'archived_at': now.isoformat(),
        }
        history = [
            copy.deepcopy(item)
            for item in (existing_submission.get('revision_history') or [])
            if isinstance(item, dict)
        ]
        if not any(
            str(item.get('decision_snapshot_id') or '') == str(row.decision_snapshot_id)
            and (item.get('dispatch_evidence') or {}).get('plan_id') == exec_dispatch.get('plan_id')
            for item in history
        ):
            history.append(prior_evidence)
        history = history[-EXECUTION_REVISION_HISTORY_LIMIT:]
        revocation = {
            'schema_version': 'core_execution_revocation_state_v1',
            'status': 'pending',
            'reason_code': reason['code'],
            'reason': copy.deepcopy(reason),
            'requested_at': now.isoformat(),
            'prior_decision_snapshot_id': str(row.decision_snapshot_id),
            'replacement_decision_snapshot_id': replacement_revision_id,
            'replacement_observation_id': replacement_observation_id,
            'replacement_action': replacement_action,
            'replacement_actionable': bool(
                replacement_snapshot is not None
                and _is_actionable_snapshot(replacement_snapshot)
            ),
            'plan_id': exec_dispatch.get('plan_id'),
            'destination_binding': copy.deepcopy(
                exec_dispatch.get('destination_binding')
            ),
            'item_links': copy.deepcopy(exec_dispatch.get('item_links') or []),
            'prior_row_authority_fingerprint': prior_row_authority_fingerprint,
        }
        row.eligibility_status = ELIGIBILITY_BLOCKED
        row.execution_status = EXECUTION_STATUS_REVOCATION_PENDING
        row.last_evaluated_at = now
        row.validation_payload = {
            **(
                copy.deepcopy(row.validation_payload)
                if isinstance(row.validation_payload, dict)
                else {}
            ),
            'blocking_reasons': [reason],
        }
        revocation['revoked_row_authority_fingerprint'] = (
            _execution_plan_row_authority_fingerprint(row)
        )
        row.submission_payload = {
            **existing_submission,
            'revision_history': history,
            'revocation': revocation,
        }

    def stage_exec_contract_quarantine_retirement(
        self,
        *,
        row: SignalDeciderExecutionPlanItem,
        item_links: Sequence[dict[str, Any]],
        quarantine_observed_at: str | None,
        trigger: str,
        now: datetime,
    ) -> None:
        """Stage exact retirement of an accepted Exec plan quarantined pre-fill."""
        if row.execution_status in {
            EXECUTION_STATUS_REVOCATION_PENDING,
            EXECUTION_STATUS_REVOCATION_MANUAL_REVIEW,
            EXECUTION_STATUS_REVOKED,
        }:
            return
        submission = (
            row.submission_payload
            if isinstance(row.submission_payload, dict)
            else {}
        )
        exec_dispatch = (
            submission.get('exec_dispatch')
            if isinstance(submission.get('exec_dispatch'), dict)
            else {}
        )
        accepted_links = exec_dispatch.get('item_links')
        accepted_bindings = {
            (
                _normalize_optional_text(link.get('core_item_key')),
                _normalize_optional_text(link.get('exec_plan_id')),
                _normalize_optional_text(link.get('exec_plan_item_id')),
            )
            for link in accepted_links or []
            if isinstance(link, dict)
        }
        quarantined_bindings = {
            (
                _normalize_optional_text(link.get('core_item_key')),
                _normalize_optional_text(link.get('exec_plan_id')),
                _normalize_optional_text(link.get('exec_plan_item_id')),
            )
            for link in item_links
            if isinstance(link, dict)
        }
        if (
            exec_dispatch.get('dispatch_status') != 'accepted'
            or not accepted_bindings
            or not quarantined_bindings
            or None in {value for binding in accepted_bindings for value in binding}
            or not quarantined_bindings.issubset(accepted_bindings)
        ):
            return
        observation_material = json.dumps(
            {
                'plan_id': exec_dispatch.get('plan_id'),
                'bindings': sorted(quarantined_bindings),
                'quarantine_observed_at': quarantine_observed_at,
            },
            ensure_ascii=True,
            sort_keys=True,
            separators=(',', ':'),
        )
        self._stage_terminal_revocation(
            row=row,
            replacement_snapshot=None,
            replacement_observation_id=(
                'observation:exec_contract_quarantined:'
                f'{hashlib.sha256(observation_material.encode("utf-8")).hexdigest()[:20]}'
            ),
            replacement_action='reject',
            reason=_reason(
                'exec_contract_quarantined',
                'Exec quarantined the exact accepted BUY contract before any attributed fill; '
                'the old remote authority must be revoked before a new generation can be considered.',
            ),
            now=now,
        )
        staged_submission = (
            copy.deepcopy(row.submission_payload)
            if isinstance(row.submission_payload, dict)
            else {}
        )
        revocation = (
            copy.deepcopy(staged_submission.get('revocation'))
            if isinstance(staged_submission.get('revocation'), dict)
            else {}
        )
        if row.execution_status != EXECUTION_STATUS_REVOCATION_PENDING:
            return
        revocation['quarantine_observed_at'] = quarantine_observed_at
        revocation['quarantine_trigger'] = trigger
        staged_submission['revocation'] = revocation
        row.submission_payload = staged_submission

    def _recover_acknowledged_market_evidence_revocation(
        self,
        *,
        row: SignalDeciderExecutionPlanItem,
        snapshot: SignalDeciderDecisionSnapshot,
        target: NextOpenAccountTarget,
        current_live_market_authority: dict[str, Any],
        current_agent_context: dict[str, Any],
        current_policy_context: dict[str, Any],
        now: datetime,
    ) -> bool:
        """Retire an ACKed transient BUY authority only after exact revalidation."""
        submission = (
            copy.deepcopy(row.submission_payload)
            if isinstance(row.submission_payload, dict)
            else {}
        )
        # Only the detached copy is changed. Publish it once all evidence has matched.
        revocation = submission.get('revocation')
        exec_dispatch = submission.get('exec_dispatch')
        if not isinstance(revocation, dict) or not isinstance(exec_dispatch, dict):
            return False
        expected_policy_fingerprint = _next_open_policy_fingerprint([target])
        revoked_row_authority_fingerprint = _normalize_optional_text(
            revocation.get('revoked_row_authority_fingerprint')
        )
        prior_row_authority_fingerprint = _normalize_optional_text(
            revocation.get('prior_row_authority_fingerprint')
        )
        replacement_revision_id = _normalize_optional_text(
            revocation.get('replacement_decision_snapshot_id')
        )
        expected_links = revocation.get('item_links')
        dispatch_links = exec_dispatch.get('item_links')
        revision_history = [
            copy.deepcopy(item)
            for item in (submission.get('revision_history') or [])
            if isinstance(item, dict)
        ]
        archived_revision = next(
            (
                item
                for item in reversed(revision_history)
                if str(item.get('decision_snapshot_id') or '')
                == str(row.decision_snapshot_id)
                and isinstance(item.get('dispatch_evidence'), dict)
                and item['dispatch_evidence'].get('plan_id')
                == revocation.get('plan_id')
                and item.get('row_authority_fingerprint')
                == prior_row_authority_fingerprint
            ),
            None,
        )
        revocation_history = [
            item
            for item in (submission.get('revocation_history') or [])
            if isinstance(item, dict)
        ]
        acknowledged_record = revocation_history[-1] if revocation_history else {}
        acknowledged_request = (
            acknowledged_record.get('request')
            if isinstance(acknowledged_record.get('request'), dict)
            else {}
        )
        acknowledged_response = (
            acknowledged_record.get('response')
            if isinstance(acknowledged_record.get('response'), dict)
            else {}
        )
        response_contract_ack = (
            acknowledged_response.get('contract_ack')
            if isinstance(acknowledged_response.get('contract_ack'), dict)
            else {}
        )

        expected_item_bindings = {
            str(link.get('core_item_key')): str(link.get('exec_plan_item_id'))
            for link in expected_links or []
            if isinstance(link, dict)
            and link.get('core_item_key')
            and link.get('exec_plan_item_id')
        }
        requested_item_bindings = {
            str(item.get('core_item_key')): str(item.get('execution_plan_item_id'))
            for item in acknowledged_request.get('items') or []
            if isinstance(item, dict)
            and item.get('core_item_key')
            and item.get('execution_plan_item_id')
        }
        response_items = {
            str(item.get('core_item_key')): item
            for item in acknowledged_response.get('item_acks') or []
            if isinstance(item, dict) and item.get('core_item_key')
        }
        response_item_bindings = {
            key: str(item.get('execution_plan_item_id'))
            for key, item in response_items.items()
            if item.get('execution_plan_item_id')
        }
        revoked_buy_keys = {
            str(link.get('core_item_key'))
            for link in expected_links or []
            if isinstance(link, dict)
            and str(link.get('side') or '').strip().lower() == 'buy'
        }
        reason_code = str(revocation.get('reason_code') or '').strip()
        quarantine_observed_at = _parse_aware_datetime(
            revocation.get('quarantine_observed_at')
        )
        live_market_observed_at = _parse_aware_datetime(
            current_live_market_authority.get('observed_at')
        )
        row_validation = _row_validation_payload(row)
        stored_policy_context = (
            row_validation.get('policy_context')
            if isinstance(row_validation.get('policy_context'), dict)
            else {}
        )
        stored_agent_context = (
            row_validation.get('agent_context_completeness')
            if isinstance(
                row_validation.get('agent_context_completeness'),
                dict,
            )
            else None
        )
        decision_agent_name = _snapshot_agent_name(snapshot)
        policy_contract_matches = bool(
            (
                decision_agent_name == SIGNAL_DECIDER_AGENT_NAME
                and stored_policy_context.get('policy_version')
                == row.policy_version
                and current_policy_context.get('current_version')
                == row.policy_version
                and current_policy_context.get('status') == 'active'
                and stored_policy_context.get('authority')
                == current_policy_context.get('policy_authority')
            )
            or (
                decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
                and stored_policy_context.get('policy_version')
                == row.policy_version
                and stored_policy_context.get('status') is None
                and stored_policy_context.get('authority') is None
                and not current_policy_context
            )
        )
        market_evidence_recovered = bool(
            reason_code == 'current_live_market_evidence_unavailable'
            and current_live_market_authority.get('schema_version')
            == CURRENT_LIVE_MARKET_AUTHORITY_SCHEMA_VERSION
            and current_live_market_authority.get('applies') is True
            and current_live_market_authority.get('authoritative') is True
            and current_live_market_authority.get('status') == 'available'
            and current_live_market_authority.get('action') == 'allow'
            and current_live_market_authority.get('market_date')
            == row.target_trade_date.isoformat()
        )
        agent_context_recovered = bool(
            reason_code == 'agent_context_authority_changed'
            and str(current_agent_context.get('status') or '').strip().lower()
            == 'complete'
            and str(
                current_agent_context.get('authority_fingerprint') or ''
            ).strip()
            and _is_actionable_snapshot(snapshot)
            and (
                current_live_market_authority.get('applies') is not True
                or (
                    current_live_market_authority.get('authoritative') is True
                    and current_live_market_authority.get('status') == 'available'
                    and current_live_market_authority.get('action') == 'allow'
                )
            )
        )
        contract_quarantine_recovered = bool(
            reason_code == 'exec_contract_quarantined'
            and _is_actionable_snapshot(snapshot)
            and row.policy_version == snapshot.policy_version
            and _agent_context_authority_matches(
                stored=stored_agent_context,
                current=current_agent_context,
            )
            and policy_contract_matches
            and quarantine_observed_at is not None
            and quarantine_observed_at.astimezone(KST).date()
            == row.target_trade_date
            and live_market_observed_at is not None
            and live_market_observed_at.astimezone(KST).date()
            == row.target_trade_date
            and live_market_observed_at > quarantine_observed_at
            and live_market_observed_at <= now
            and current_live_market_authority.get('schema_version')
            == CURRENT_LIVE_MARKET_AUTHORITY_SCHEMA_VERSION
            and current_live_market_authority.get('applies') is True
            and current_live_market_authority.get('authoritative') is True
            and current_live_market_authority.get('status') == 'available'
            and (
                current_live_market_authority.get('action') == 'allow'
                or (
                    # Restore only a trigger watch. Exec still enforces the market fence.
                    current_live_market_authority.get('action') == 'reject'
                    and now.astimezone(KST).date() == row.target_trade_date
                    and _row_has_intraday_watch_intent(row)
                    and _is_bounded_intraday_watch_snapshot(snapshot)
                    and (
                        decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
                        or _is_direct_exec_wait_snapshot(snapshot)
                    )
                )
            )
            and current_live_market_authority.get('market_date')
            == row.target_trade_date.isoformat()
        )
        monitor_only_watch_recovery = bool(
            reason_code == 'current_live_market_evidence_unavailable'
            and revocation.get('replacement_action') == 'watch_for_trigger'
            and revocation.get('replacement_actionable') is True
            and _row_validation_payload(row).get('handoff_intent')
            == 'intraday_watch_buy'
        )
        preopen_monitor_only_watch_recovery = bool(
            reason_code == 'current_live_market_evidence_unavailable'
            and decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
            and _row_has_intraday_watch_intent(row)
            and _effective_short_term_tactical_action(snapshot)
            == 'watch_for_trigger'
            and _is_actionable_snapshot(snapshot)
            and policy_contract_matches
            and _agent_context_authority_matches(
                stored=stored_agent_context,
                current=current_agent_context,
            )
            and isinstance(row_validation.get('decision_authority'), dict)
            and row_validation['decision_authority'].get('trigger_gated')
            is True
            and row_validation['decision_authority'].get(
                'market_order_authority'
            )
            is False
            and current_live_market_authority.get('schema_version')
            == CURRENT_LIVE_MARKET_AUTHORITY_SCHEMA_VERSION
            and current_live_market_authority.get('applies') is False
            and current_live_market_authority.get('action')
            == 'not_applicable'
            and current_live_market_authority.get('reason_code')
            == 'market_session_not_open'
            and current_live_market_authority.get('session_state')
            == 'PREOPEN'
            and current_live_market_authority.get('is_trading_day') is True
            and current_live_market_authority.get('market_date')
            == row.target_trade_date.isoformat()
        )
        compacted_preopen_archive = False
        if preopen_monitor_only_watch_recovery:
            compacted_archive = next(
                (
                    item
                    for item in reversed(revision_history)
                    if str(item.get('decision_snapshot_id') or '')
                    == str(row.decision_snapshot_id)
                    and item.get('row_authority_fingerprint') in (None, prior_row_authority_fingerprint)
                    and isinstance(item.get('dispatch_evidence'), dict)
                    and item['dispatch_evidence'].get('plan_id')
                    == revocation.get('plan_id')
                    and item['dispatch_evidence'].get('dispatch_status')
                    == 'accepted'
                    and item['dispatch_evidence'].get('destination_binding')
                    == revocation.get('destination_binding')
                    and item['dispatch_evidence'].get('item_links')
                    == expected_links
                ),
                None,
            )
            if compacted_archive is not None:
                archived_revision = compacted_archive
                compacted_preopen_archive = True
        sync_payload = row_validation.get('exec_terminal_state_sync')
        terminal_state_sync = sync_payload if isinstance(sync_payload, dict) else {}
        acknowledged_revocation = (
            terminal_state_sync.get('acknowledged_revocation')
            if isinstance(
                terminal_state_sync.get('acknowledged_revocation'),
                dict,
            )
            else {}
        )
        synced_core_state = (
            terminal_state_sync.get('core_state_after')
            if isinstance(terminal_state_sync.get('core_state_after'), dict)
            else {}
        )
        compacted_preopen_revoked_readback = bool(
            compacted_preopen_archive
            and _revoked_dispatch_links_match_staged_links(
                dispatch_links,
                expected_links,
            )
            and terminal_state_sync.get('schema_version')
            == 'exec_terminal_state_sync_v1'
            and terminal_state_sync.get('acknowledged_revocation_stable')
            is True
            and terminal_state_sync.get('derived_status') == 'cancelled'
            and terminal_state_sync.get('terminal_status') == 'revoked'
            and acknowledged_revocation.get('plan_id')
            == revocation.get('plan_id')
            and acknowledged_revocation.get('reason_code') == reason_code
            and acknowledged_revocation.get('item_count')
            == len(expected_links or [])
            and synced_core_state.get('execution_status') == 'revoked'
            and synced_core_state.get('eligibility_status') == 'blocked'
        )
        verified_terminal_readback = False
        preimage = terminal_state_sync.get('authority_preimage')
        terminal_observed_at = _parse_aware_datetime(terminal_state_sync.get('observed_at'))
        traceability = row.traceability_payload if isinstance(row.traceability_payload, dict) else {}
        raw_ack_history = submission.get('revocation_history')
        reconciliation = submission.get('dispatch_reconciliation')
        if reconciliation is not None and (
            not isinstance(reconciliation, dict) or reconciliation.get('status') != 'reconciled'
        ):
            return False
        acknowledged_at = _parse_aware_datetime(revocation.get('acknowledged_at'))
        market_watch_recovered = bool(
            market_evidence_recovered
            and prior_row_authority_fingerprint == exec_dispatch.get('dispatch_revision_fingerprint')
            and _row_has_intraday_watch_intent(row)
            and _is_actionable_snapshot(snapshot)
            and (decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME or _is_direct_exec_wait_snapshot(snapshot))
            and row.policy_version == snapshot.policy_version
            and policy_contract_matches
            and _agent_context_authority_matches(stored=stored_agent_context, current=current_agent_context)
            and acknowledged_at is not None and terminal_observed_at is not None
            and live_market_observed_at is not None
            and acknowledged_at.astimezone(KST).date() == row.target_trade_date
            and acknowledged_at <= terminal_observed_at
            and acknowledged_at < live_market_observed_at <= now
            and _latest_revoked_watch_is_flat(exec_dispatch, terminal_state_sync)
        )
        if (
            (contract_quarantine_recovered or market_watch_recovered)
            and _is_bounded_intraday_watch_snapshot(snapshot)
            and _snapshot_agent_name(snapshot) == _normalize_agent_name(row.decision_agent_name)
            and now.astimezone(KST).date() == row.target_trade_date
            and terminal_observed_at is not None and terminal_observed_at <= now
            and terminal_observed_at.astimezone(KST).date() == row.target_trade_date
            and terminal_state_sync == traceability.get('exec_terminal_state_sync')
            and terminal_state_sync.get('schema_version') == 'exec_terminal_state_sync_v1'
            and terminal_state_sync.get('acknowledged_revocation_stable') is True
            and terminal_state_sync.get('derived_status') == 'cancelled'
            and terminal_state_sync.get('terminal_status') == 'revoked'
            and acknowledged_revocation == {
                'plan_id': revocation.get('plan_id'), 'reason_code': reason_code,
                'item_count': len(expected_links or []),
            }
            and synced_core_state == {'execution_status': 'revoked', 'eligibility_status': 'blocked'}
            and traceability.get('handoff_active') is False
            and traceability.get('exec_monitoring_active') is False
            and traceability.get('exec_agent_approved') is False
            and traceability.get('approval_state') == 'rejected'
            and traceability.get('exec_agent_reason_code') == reason_code
            and revoked_row_authority_fingerprint is not None
            and (
                _validated_terminal_authority_preimage_fingerprint(row, preimage, now=now)
                == revoked_row_authority_fingerprint
                or (
                    market_watch_recovered
                    and 'authority_preimage' not in terminal_state_sync
                    and _legacy_market_watch_matches(row, revocation, exec_dispatch)
                )
            )
            and _revoked_dispatch_links_match_staged_links(dispatch_links, expected_links)
            and isinstance(raw_ack_history, list) and raw_ack_history
            and isinstance(raw_ack_history[-1], dict)
            and raw_ack_history[-1] == acknowledged_record
            and acknowledged_record.get('acknowledged_at') == revocation.get('acknowledged_at')
        ):
            from app.orders.exec_integration import _row_has_accepted_exec_dispatch

            proof = exec_dispatch.get('contract_proof') if isinstance(exec_dispatch.get('contract_proof'), dict) else {}
            mutable_link_fields = {'remote_status', 'remote_status_source', 'current_state'}
            fixed_link_material_matches = {
                str(link['core_item_key']): {key: value for key, value in link.items() if key not in mutable_link_fields}
                for link in dispatch_links
            } == {
                str(link['core_item_key']): {key: value for key, value in link.items() if key not in mutable_link_fields}
                for link in expected_links
            }
            terminal_links_bound = all(
                link.get('remote_status_source') == 'exec_item_state'
                and isinstance(link.get('current_state'), dict)
                and link['current_state'].get('status') == 'revoked'
                and link['current_state'].get('terminal') is True
                and link['current_state'].get('core_item_key') == link.get('core_item_key')
                and link['current_state'].get('execution_plan_id') == link.get('exec_plan_id')
                and link['current_state'].get('execution_plan_item_id') == link.get('exec_plan_item_id')
                for link in dispatch_links
            )
            try:
                canonical_request = serialize_execution_revocation_payload({
                    'schema_version': EXECUTION_REVOCATION_SCHEMA_VERSION,
                    'contract_version': EXECUTION_HANDOFF_CONTRACT_VERSION,
                    'required_capability': EXECUTION_REVOCATION_CAPABILITY,
                    'plan_id': revocation.get('plan_id'), 'requested_at': revocation.get('requested_at'),
                    'reason_code': reason_code, 'replacement_action': revocation.get('replacement_action'),
                    'replacement_decision_snapshot_id': replacement_revision_id,
                    'items': [{'core_item_key': link.get('core_item_key'),
                               'execution_plan_item_id': link.get('exec_plan_item_id'),
                               'decision_snapshot_id': revocation.get('prior_decision_snapshot_id')}
                              for link in expected_links],
                })
                full_status, full_items = validate_execution_revocation_ack(
                    acknowledged_response, plan_id=str(revocation.get('plan_id') or ''),
                    submitted_core_item_keys=list(expected_item_bindings), expected_reason_code=reason_code,
                    submitted_items=expected_links,
                )
            except ValueError:
                canonical_request, full_status, full_items = None, None, {}
            contradictory_archive = any(
                isinstance(item.get('dispatch_evidence'), dict)
                and item['dispatch_evidence'].get('plan_id') == revocation.get('plan_id')
                and (
                    str(item.get('decision_snapshot_id') or '') != str(row.decision_snapshot_id)
                    or item.get('row_authority_fingerprint') not in (None, prior_row_authority_fingerprint)
                    or item['dispatch_evidence'].get('destination_binding') != revocation.get('destination_binding')
                    or (
                        market_watch_recovered
                        and (
                            item['dispatch_evidence'].get('dispatch_status') != 'accepted'
                            or item['dispatch_evidence'].get('item_links') != expected_links
                            or item['dispatch_evidence'].get('contract_proof', proof) != proof
                        )
                    )
                )
                for item in revision_history
            )
            verified_terminal_readback = bool(
                _row_has_accepted_exec_dispatch(row)
                and proof.get('destination_binding') == revocation.get('destination_binding')
                == exec_dispatch.get('destination_binding')
                and (
                    exec_dispatch.get('dispatch_material_fingerprint') is None
                    or exec_dispatch.get('dispatch_material_fingerprint') == proof.get('dispatch_material_fingerprint')
                )
                and fixed_link_material_matches and terminal_links_bound
                and canonical_request == acknowledged_request
                and full_status == 'revoked' and full_items
                and all(item['status'] == 'revoked' for item in full_items.values())
                and not contradictory_archive
            )
            if verified_terminal_readback and archived_revision is None:
                archived_revision = {
                    'decision_snapshot_id': str(row.decision_snapshot_id),
                    'decision_agent_name': row.decision_agent_name, 'symbol': row.symbol,
                    'reconstructed_at': now.isoformat(),
                    'evidence_basis': 'verified_terminal_readback_and_frozen_revocation',
                    'frozen_prior_row_authority_fingerprint': prior_row_authority_fingerprint,
                    'frozen_revoked_row_authority_fingerprint': revoked_row_authority_fingerprint,
                    **({'authority_preimage': copy.deepcopy(preimage)} if preimage is not None else {}),
                    'dispatch_evidence': {
                        'plan_id': revocation.get('plan_id'), 'dispatch_status': 'accepted',
                        'dispatch_revision_fingerprint': exec_dispatch.get('dispatch_revision_fingerprint'),
                        'destination_binding': copy.deepcopy(revocation.get('destination_binding')),
                        'item_links': copy.deepcopy(expected_links),
                        'contract_proof': copy.deepcopy(proof),
                    },
                    'acknowledged_revocation': copy.deepcopy(acknowledged_record),
                }
                revision_history.append(archived_revision)
        if (
            market_evidence_recovered
            and _row_has_intraday_watch_intent(row)
            and not verified_terminal_readback
        ):
            # The ACK alone cannot rule out a newer conflicting observation.
            return False
        prior_dispatch_revision_fingerprint = _normalize_optional_text(
            revocation.get('prior_dispatch_revision_fingerprint')
        )
        replacement_dispatch_revision_fingerprint = _normalize_optional_text(
            revocation.get('replacement_dispatch_revision_fingerprint')
        )
        prior_authority_generation_fingerprint = _normalize_optional_text(
            revocation.get('prior_authority_generation_fingerprint')
        )
        replacement_authority_generation_fingerprint = _normalize_optional_text(
            revocation.get('replacement_authority_generation_fingerprint')
        )
        blocking_reasons = row_validation.get('blocking_reasons')
        reconstructed_validation_candidates: list[dict[str, Any]] = []
        if (
            isinstance(blocking_reasons, list)
            and len(blocking_reasons) == 1
            and isinstance(blocking_reasons[0], dict)
            and blocking_reasons[0].get('code') == 'latest_snapshot_replaced'
        ):
            with_empty_reasons = copy.deepcopy(row_validation)
            with_empty_reasons['blocking_reasons'] = []
            reconstructed_validation_candidates.append(with_empty_reasons)
            without_reasons = copy.deepcopy(row_validation)
            without_reasons.pop('blocking_reasons', None)
            reconstructed_validation_candidates.append(without_reasons)
        reconstructed_dispatch_fingerprints = {
            fingerprint
            for validation_candidate in reconstructed_validation_candidates
            for fingerprint in {
                _execution_plan_row_authority_fingerprint_for_validation(
                    row,
                    validation_candidate,
                    stabilize_monitor_live_authority=True,
                ),
                _legacy_execution_plan_row_authority_fingerprint(
                    row,
                    validation_candidate,
                ),
            }
        }
        monitor_generation_drift_recovered = bool(
            reason_code == 'latest_snapshot_replaced'
            and _row_has_intraday_watch_intent(row)
            and revocation.get('replacement_action') == 'wait'
            and revocation.get('replacement_actionable') is False
            and replacement_revision_id
            and replacement_revision_id.startswith(
                'observation:dispatch_authority_generation:'
            )
            and prior_dispatch_revision_fingerprint
            and prior_dispatch_revision_fingerprint
            == replacement_dispatch_revision_fingerprint
            and exec_dispatch.get('dispatch_revision_fingerprint')
            == prior_dispatch_revision_fingerprint
            and prior_dispatch_revision_fingerprint
            in reconstructed_dispatch_fingerprints
            and prior_authority_generation_fingerprint
            and replacement_authority_generation_fingerprint
            and prior_authority_generation_fingerprint
            != replacement_authority_generation_fingerprint
            and _agent_context_authority_matches(
                stored=stored_agent_context,
                current=current_agent_context,
            )
            and policy_contract_matches
            and current_live_market_authority.get('schema_version')
            == CURRENT_LIVE_MARKET_AUTHORITY_SCHEMA_VERSION
            and current_live_market_authority.get('applies') is True
            and current_live_market_authority.get('action')
            in {'allow', 'reject', 'block_new_buy'}
            and current_live_market_authority.get('market_date')
            == row.target_trade_date.isoformat()
        )
        if monitor_generation_drift_recovered and archived_revision is None:
            archived_revision = next(
                (
                    item
                    for item in reversed(revision_history)
                    if str(item.get('decision_snapshot_id') or '')
                    == str(row.decision_snapshot_id)
                    and isinstance(item.get('dispatch_evidence'), dict)
                    and item['dispatch_evidence'].get('plan_id')
                    == revocation.get('plan_id')
                    and item['dispatch_evidence'].get(
                        'dispatch_revision_fingerprint'
                    )
                    == prior_dispatch_revision_fingerprint
                ),
                None,
            )
        current_dispatch_status = str(
            exec_dispatch.get('dispatch_status') or ''
        ).strip().lower()
        archived_dispatch_status = str(
            (
                archived_revision.get('dispatch_evidence')
                if isinstance(archived_revision, dict)
                and isinstance(archived_revision.get('dispatch_evidence'), dict)
                else {}
            ).get('dispatch_status')
            or ''
        ).strip().lower()
        monitor_generation_write_ahead_recovered = bool(
            monitor_generation_drift_recovered
            and current_dispatch_status == 'pending_remote_ack'
            and archived_dispatch_status == 'accepted'
        )
        dispatch_links_match_revocation = bool(
            dispatch_links == expected_links
            or (
                monitor_generation_write_ahead_recovered
                and _dispatch_write_ahead_links_match_accepted_links(
                    dispatch_links,
                    expected_links,
                )
            )
            or compacted_preopen_revoked_readback
            or verified_terminal_readback
        )

        if (
            revocation.get('schema_version') != 'core_execution_revocation_state_v1'
            or revocation.get('status') != 'acknowledged'
            or revocation.get('ack_status') != 'revoked'
            or not (
                market_evidence_recovered
                or agent_context_recovered
                or contract_quarantine_recovered
                or monitor_generation_drift_recovered
                or preopen_monitor_only_watch_recovery
            )
            or (
                not monitor_only_watch_recovery
                and not monitor_generation_drift_recovered
                and revocation.get('replacement_action') != 'reject'
            )
            or (
                not monitor_only_watch_recovery
                and not monitor_generation_drift_recovered
                and revocation.get('replacement_actionable') is not False
            )
            or not replacement_revision_id
            or not (
                replacement_revision_id.startswith(
                    f'observation:{reason_code}:'
                )
                or monitor_generation_drift_recovered
            )
            or str(revocation.get('prior_decision_snapshot_id') or '')
            != str(row.decision_snapshot_id)
            or int(row.decision_snapshot_id) != int(snapshot.id)
            or row.execution_window != EXECUTION_WINDOW_NEXT_OPEN
            or _normalize_optional_text(row.planned_side) != 'buy'
            or row.account_reference != target.account_reference
            or _row_validation_payload(row).get('preopen_policy_fingerprint')
            != expected_policy_fingerprint
            or (
                not monitor_generation_drift_recovered
                and (
                    not revoked_row_authority_fingerprint
                    or (
                        _execution_plan_row_authority_fingerprint(row)
                        != revoked_row_authority_fingerprint
                        and not compacted_preopen_revoked_readback
                        and not verified_terminal_readback
                    )
                    or not prior_row_authority_fingerprint
                )
            )
            or archived_revision is None
            or (
                current_dispatch_status != 'accepted'
                and not monitor_generation_write_ahead_recovered
            )
            or exec_dispatch.get('plan_id') != revocation.get('plan_id')
            or exec_dispatch.get('destination_binding')
            != revocation.get('destination_binding')
            or not isinstance(expected_links, list)
            or not expected_links
            or not dispatch_links_match_revocation
            or acknowledged_request.get('plan_id') != revocation.get('plan_id')
            or str(
                acknowledged_request.get('replacement_decision_snapshot_id') or ''
            )
            != replacement_revision_id
            or expected_item_bindings != requested_item_bindings
            or expected_item_bindings != response_item_bindings
            or not revoked_buy_keys
            or any(
                str(response_items.get(key, {}).get('status') or '').strip().lower()
                != 'revoked'
                for key in revoked_buy_keys
            )
            or str(response_contract_ack.get('status') or '').strip().lower()
            != 'revoked'
        ):
            return False

        recovery_material = json.dumps(
            {
                'row_id': row.id,
                'plan_id': revocation.get('plan_id'),
                'replacement_revision_id': replacement_revision_id,
                'reason_code': reason_code,
                'revoked_row_authority_fingerprint': (
                    revoked_row_authority_fingerprint
                    or prior_dispatch_revision_fingerprint
                ),
                'live_market_authority': current_live_market_authority,
                'agent_context_authority_fingerprint': (
                    current_agent_context.get('authority_fingerprint')
                ),
            },
            ensure_ascii=True,
            sort_keys=True,
            separators=(',', ':'),
        )
        recovery_generation = hashlib.sha256(
            recovery_material.encode('utf-8')
        ).hexdigest()
        archived_dispatch_evidence = archived_revision.get('dispatch_evidence')
        if isinstance(archived_dispatch_evidence, dict):
            archived_dispatch_evidence.update(
                {
                    'retired_at': now.isoformat(),
                    'retirement_reason': (
                        'monitor_only_generation_drift_recovered'
                        if monitor_generation_drift_recovered
                        else 'preopen_monitor_authority_revalidated'
                        if preopen_monitor_only_watch_recovery
                        else 'exec_contract_quarantine_recovered'
                        if contract_quarantine_recovered
                        else 'transient_buy_authority_recovered'
                    ),
                    'recovery_generation': recovery_generation,
                }
            )
        revocation['recovery'] = {
            'schema_version': 'core_execution_authority_recovery_v1',
            'status': 'authority_revalidated',
            'recovered_at': now.isoformat(),
            'recovery_generation': recovery_generation,
            'row_authority_fingerprint': (
                revoked_row_authority_fingerprint
                or prior_dispatch_revision_fingerprint
            ),
            'live_market_observed_at': current_live_market_authority.get(
                'observed_at'
            ),
            'quarantine_observed_at': revocation.get(
                'quarantine_observed_at'
            ),
        }
        retired_quantity = submission.pop('core_quantity_sizing', None)
        if isinstance(retired_quantity, dict) and isinstance(retired_quantity.get('policy'), dict):
            archived_revision['retired_core_quantity_policy'] = copy.deepcopy(retired_quantity['policy'])
        submission['revision_history'] = revision_history[
            -EXECUTION_REVISION_HISTORY_LIMIT:
        ]
        submission['revocation'] = revocation
        submission.pop('exec_dispatch', None)
        submission.pop('latest', None)
        row.submission_payload = submission
        row.execution_status = EXECUTION_STATUS_PLANNED
        row.submitted_at = None
        return True

    def _set_blocked_row(
        self,
        *,
        row: SignalDeciderExecutionPlanItem,
        reason: dict[str, str],
        now: datetime,
    ) -> None:
        existing = row.validation_payload if isinstance(row.validation_payload, dict) else {}
        row.eligibility_status = ELIGIBILITY_BLOCKED
        if (
            not _is_dispatch_terminal_status(row.execution_status)
            and row.execution_status not in EXECUTION_REVOCATION_LOCKED_STATUSES
            and row.execution_status != EXECUTION_STATUS_REVOKED
        ):
            row.execution_status = EXECUTION_STATUS_PLANNED
        row.last_evaluated_at = now
        row.validation_payload = {
            **existing,
            'blocking_reasons': [reason],
            'warnings': existing.get('warnings') or [],
        }

    def _stage_delegated_buy_revocations(
        self,
        *,
        target_trade_date: date,
        account_reference: str | None,
        row_ids: Sequence[int] | None = None,
        reason_code: str,
        reason_message: str,
        observation_scope: str,
        observation_state: str,
    ) -> dict[str, int]:
        now = _utcnow()
        staged_count = 0
        pending_count = 0
        with session_scope() as session:
            stmt = (
                select(SignalDeciderExecutionPlanItem)
                .where(
                    SignalDeciderExecutionPlanItem.execution_window == EXECUTION_WINDOW_NEXT_OPEN,
                    SignalDeciderExecutionPlanItem.target_trade_date == target_trade_date,
                )
                .order_by(SignalDeciderExecutionPlanItem.id.asc())
                .with_for_update()
            )
            if account_reference:
                stmt = stmt.where(
                    SignalDeciderExecutionPlanItem.account_reference == account_reference
                )
            if row_ids is not None:
                normalized_row_ids = sorted({int(row_id) for row_id in row_ids})
                if not normalized_row_ids:
                    return {
                        'staged_count': 0,
                        'pending_count': 0,
                    }
                stmt = stmt.where(
                    SignalDeciderExecutionPlanItem.id.in_(normalized_row_ids)
                )
            rows = session.execute(stmt).scalars().all()
            for row in rows:
                if row.execution_status == EXECUTION_STATUS_REVOCATION_PENDING:
                    pending_count += 1
                    continue
                submission = row.submission_payload if isinstance(row.submission_payload, dict) else {}
                reconciliation = (
                    submission.get('dispatch_reconciliation')
                    if isinstance(submission.get('dispatch_reconciliation'), dict)
                    else {}
                )
                ambiguous_remote_acceptance = bool(
                    row.execution_status == EXECUTION_STATUS_REVOCATION_MANUAL_REVIEW
                    and str(reconciliation.get('reason_code') or '').strip().lower()
                    in {
                        'ambiguous_remote_acceptance',
                        'ambiguous_remote_acceptance_after_core_revision',
                    }
                )
                if (
                    not (
                        _is_dispatch_terminal_status(row.execution_status)
                        or ambiguous_remote_acceptance
                    )
                    or str(_normalize_optional_text(row.planned_side) or '').lower() != 'buy'
                ):
                    continue
                exec_dispatch = (
                    submission.get('exec_dispatch')
                    if isinstance(submission.get('exec_dispatch'), dict)
                    else {}
                )
                item_links = exec_dispatch.get('item_links')
                exact_remote_links = bool(
                    isinstance(item_links, list)
                    and item_links
                    and any(
                        isinstance(link, dict)
                        and str(link.get('side') or '').strip().lower() == 'buy'
                        for link in item_links
                    )
                    and all(
                        isinstance(link, dict)
                        and _normalize_optional_text(link.get('core_item_key'))
                        and _normalize_optional_text(link.get('exec_plan_id'))
                        and _normalize_optional_text(link.get('exec_plan_item_id'))
                        for link in item_links
                    )
                )
                if (
                    not exact_remote_links
                    or (
                        str(exec_dispatch.get('dispatch_status') or '').strip().lower()
                        != 'accepted'
                        and not ambiguous_remote_acceptance
                    )
                ):
                    continue
                observation_material = '|'.join(
                    (
                        reason_code,
                        target_trade_date.isoformat(),
                        row.account_reference,
                        row.symbol,
                        _normalize_agent_name(row.decision_agent_name),
                        observation_state,
                    )
                )
                observation_id = (
                    f'observation:{observation_scope}:'
                    f'{hashlib.sha256(observation_material.encode("utf-8")).hexdigest()[:20]}'
                )
                self._stage_terminal_revocation(
                    row=row,
                    replacement_snapshot=None,
                    replacement_observation_id=observation_id,
                    replacement_action='reject',
                    reason=_reason(
                        reason_code,
                        reason_message,
                    ),
                    now=now,
                )
                staged_count += 1
                pending_count += 1
            session.flush()
        return {
            'staged_count': staged_count,
            'pending_count': pending_count,
        }

    def stage_execution_control_revocations(
        self,
        *,
        target_trade_date: date,
        account_reference: str | None = None,
    ) -> dict[str, int]:
        """Freeze delegated BUY authority after an explicit execution-control change."""
        control_state = '|'.join(
            (
                str(settings.signal_decider_exec_integration_mode or '').strip().lower(),
                str(bool(settings.signal_decider_next_open_enabled)).lower(),
            )
        )
        return self._stage_delegated_buy_revocations(
            target_trade_date=target_trade_date,
            account_reference=account_reference,
            reason_code='execution_control_disabled',
            reason_message=(
                'Explicit execution integration settings no longer permit this delegated BUY authority.'
            ),
            observation_scope='execution_control_disabled',
            observation_state=control_state,
        )

    def stage_market_evidence_unavailable_revocations(
        self,
        *,
        target_trade_date: date,
        account_reference: str | None = None,
        row_ids: Sequence[int] | None = None,
        failure_source: str,
    ) -> dict[str, int]:
        """Freeze delegated BUY authority when the critical live-decision chain fails."""
        reason = _market_evidence_revocation_reason()
        return self._stage_delegated_buy_revocations(
            target_trade_date=target_trade_date,
            account_reference=account_reference,
            row_ids=row_ids,
            reason_code=reason['code'],
            reason_message=reason['message'],
            observation_scope=reason['code'],
            observation_state=failure_source,
        )

    def apply_exec_revocation_ack(
        self,
        *,
        row_id: int,
        request_payload: dict[str, Any],
        response_payload: dict[str, Any],
        ack_status: str,
    ) -> dict[str, Any]:
        """Persist an exact Exec revocation ACK before allowing a replacement plan."""
        now = _utcnow()
        with session_scope() as session:
            row = session.scalar(
                select(SignalDeciderExecutionPlanItem)
                .where(SignalDeciderExecutionPlanItem.id == row_id)
                .with_for_update()
            )
            if row is None:
                raise ValueError('revocation row no longer exists')
            submission = (
                copy.deepcopy(row.submission_payload)
                if isinstance(row.submission_payload, dict)
                else {}
            )
            revocation = (
                copy.deepcopy(submission.get('revocation'))
                if isinstance(submission.get('revocation'), dict)
                else {}
            )
            revocation_history = [
                copy.deepcopy(item)
                for item in (submission.get('revocation_history') or [])
                if isinstance(item, dict)
            ]
            if row.execution_status == EXECUTION_STATUS_REVOCATION_MANUAL_REVIEW:
                prior_ack = revocation_history[-1] if revocation_history else {}
                prior_response = prior_ack.get('response')
                exec_dispatch = submission.get('exec_dispatch') or {}
                if not isinstance(exec_dispatch, dict):
                    raise ValueError('repaired-contract revocation requires the original dispatch')
                staged_links = revocation.get('item_links') or []
                accepted_links = exec_dispatch.get('item_links') or []
                binding_fields = ('core_item_key', 'exec_plan_id', 'exec_plan_item_id', 'side', 'intent')
                if (
                    not isinstance(staged_links, list)
                    or not staged_links
                    or not isinstance(accepted_links, list)
                    or not all(
                        isinstance(link, dict)
                        and all(isinstance(link.get(key), str) and link[key].strip() for key in binding_fields)
                        for link in [*staged_links, *accepted_links]
                    )
                ):
                    raise ValueError('repaired-contract revocation requires the original item bindings')
                staged_bindings = {tuple(link.get(key) for key in binding_fields) for link in staged_links}
                accepted_bindings = {tuple(link.get(key) for key in binding_fields) for link in accepted_links}
                original_request = serialize_execution_revocation_payload({
                    'schema_version': EXECUTION_REVOCATION_SCHEMA_VERSION,
                    'contract_version': EXECUTION_HANDOFF_CONTRACT_VERSION,
                    'required_capability': EXECUTION_REVOCATION_CAPABILITY,
                    'plan_id': revocation.get('plan_id'),
                    'requested_at': revocation.get('requested_at'),
                    'reason_code': revocation.get('reason_code'),
                    'replacement_action': revocation.get('replacement_action'),
                    'replacement_decision_snapshot_id': revocation.get('replacement_decision_snapshot_id'),
                    'items': [
                        {'core_item_key': link.get('core_item_key'),
                         'execution_plan_item_id': link.get('exec_plan_item_id'),
                         'decision_snapshot_id': revocation.get('prior_decision_snapshot_id')}
                        for link in staged_links
                    ],
                })
                buy_links = [link for link in staged_links if link.get('side') == 'buy']
                quarantine_proven = bool(buy_links) and all(
                    isinstance(link.get('current_state'), dict)
                    and link['current_state'].get('status') == 'contract_quarantined'
                    and isinstance(link['current_state'].get('decision'), dict)
                    and link['current_state']['decision'].get('reason_code') == 'persisted_v4_contract_not_proven'
                    for link in buy_links
                )
                traceability = row.traceability_payload if isinstance(row.traceability_payload, dict) else {}
                if not (
                    ack_status == 'revoked'
                    and str(traceability.get('raw_action') or '').strip().lower() in {'wait', 'watch_for_trigger'}
                    and row.planned_side == 'buy'
                    and revocation.get('reason_code') == 'exec_contract_quarantined'
                    and revocation.get('status') == 'manual_review_required'
                    and revocation.get('ack_status') == 'manual_review_required'
                    and revocation.get('replacement_action') == 'reject'
                    and revocation.get('replacement_actionable') is False
                    and str(revocation.get('replacement_decision_snapshot_id') or '').startswith(
                        'observation:exec_contract_quarantined:'
                    )
                    and str(revocation.get('prior_decision_snapshot_id') or '')
                    == str(row.decision_snapshot_id)
                    and revocation.get('revoked_row_authority_fingerprint')
                    == _execution_plan_row_authority_fingerprint(row)
                    and exec_dispatch.get('dispatch_status') == 'accepted'
                    and exec_dispatch.get('plan_id') == revocation.get('plan_id')
                    and isinstance(revocation.get('destination_binding'), dict)
                    and bool(revocation['destination_binding'])
                    and revocation['destination_binding'] == exec_dispatch.get('destination_binding')
                    and len(staged_bindings) == len(staged_links) == len(accepted_links)
                    and staged_bindings == accepted_bindings
                    and _parse_aware_datetime(revocation.get('quarantine_observed_at')) is not None
                    and quarantine_proven
                    and original_request == request_payload
                    and (
                        not revocation_history
                        or (
                            prior_ack.get('request') == request_payload
                            and isinstance(prior_response, dict)
                            and prior_response.get('reason_code') == 'persisted_v4_contract_not_proven'
                        )
                    )
                ):
                    raise ValueError('row is not awaiting an exact repaired-contract revocation ACK')
                verified_status, verified_items = validate_execution_revocation_ack(
                    response_payload,
                    plan_id=str(revocation.get('plan_id') or ''),
                    submitted_core_item_keys=[
                        str(item.get('core_item_key') or '')
                        for item in request_payload.get('items') or []
                    ],
                    expected_reason_code='exec_contract_quarantined',
                    submitted_items=revocation.get('item_links') or [],
                )
                if verified_status != 'revoked' or any(
                    item['status'] != 'revoked' for item in verified_items.values()
                ):
                    raise ValueError('repaired-contract revocation requires every item revoked')
            elif row.execution_status != EXECUTION_STATUS_REVOCATION_PENDING:
                raise ValueError('row is not awaiting an Exec revocation ACK')
            if (
                request_payload.get('plan_id') != revocation.get('plan_id')
                or str(request_payload.get('replacement_decision_snapshot_id') or '')
                != str(revocation.get('replacement_decision_snapshot_id') or '')
            ):
                raise ValueError('revocation ACK does not bind the pending Core revision')

            expected_items = {
                str(link.get('core_item_key')): str(link.get('exec_plan_item_id'))
                for link in (revocation.get('item_links') or [])
                if link.get('core_item_key') and link.get('exec_plan_item_id')
            }
            requested_items = {
                str(item.get('core_item_key')): str(item.get('execution_plan_item_id'))
                for item in (request_payload.get('items') or [])
                if isinstance(item, dict)
            }
            response_items = {
                str(item.get('core_item_key')): str(item.get('execution_plan_item_id'))
                for item in (response_payload.get('item_acks') or [])
                if isinstance(item, dict)
            }
            if not expected_items or requested_items != expected_items or response_items != expected_items:
                raise ValueError('revocation ACK item identities do not match pending Exec items')
            if ack_status not in {'revoked', 'manual_review_required'}:
                raise ValueError('revocation ACK status is not terminal')

            revocation_record = {
                'acknowledged_at': now.isoformat(),
                'request': copy.deepcopy(request_payload),
                'response': copy.deepcopy(response_payload),
            }
            revocation_history.append(revocation_record)
            submission['revocation_history'] = revocation_history[-EXECUTION_REVISION_HISTORY_LIMIT:]
            submission['revocation'] = {
                **revocation,
                'status': (
                    'acknowledged'
                    if ack_status == 'revoked'
                    else 'manual_review_required'
                ),
                'acknowledged_at': now.isoformat(),
                'ack_status': ack_status,
            }

            if ack_status == 'manual_review_required':
                row.execution_status = EXECUTION_STATUS_REVOCATION_MANUAL_REVIEW
            elif revocation.get('replacement_actionable'):
                submission.pop('exec_dispatch', None)
                submission.pop('latest', None)
                row.execution_status = EXECUTION_STATUS_PLANNED
                row.submitted_at = None
            else:
                row.execution_status = EXECUTION_STATUS_REVOKED
            row.eligibility_status = ELIGIBILITY_BLOCKED
            row.last_evaluated_at = now
            row.submission_payload = submission
            session.flush()
            return self._serialize_row(row)

    def _build_client_order_id(self, *, target_trade_date: date, symbol: str, decision_agent_name: str) -> str:
        if decision_agent_name == SIGNAL_DECIDER_AGENT_NAME:
            return f'SDNO-{target_trade_date.strftime("%Y%m%d")}-{symbol}'
        if decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME:
            return f'STDE-{target_trade_date.strftime("%Y%m%d")}-{symbol}'
        return f'DEC-{target_trade_date.strftime("%Y%m%d")}-{symbol}'

    def _build_summary(
        self,
        *,
        rows: Sequence[SignalDeciderExecutionPlanItem],
        target_trade_date: date,
        runtime: dict[str, Any],
        source_market_date: date | None = None,
        enrichment_preflight: dict[str, Any] | None = None,
        agent_context_completeness: dict[str, Any] | None = None,
        reason: str | None = None,
    ) -> dict[str, Any]:
        source_market_date = source_market_date or _previous_trading_day(target_trade_date)
        agent_context_payload = _public_agent_context(
            agent_context_completeness
        )
        symbols: set[str] = set()
        eligible_symbols: set[str] = set()
        monitor_candidate_symbols: set[str] = set()
        blocked_symbols: set[str] = set()
        for row in rows:
            symbol = str(row.symbol).strip().upper()
            if not symbol:
                continue
            symbols.add(symbol)
            if row.eligibility_status == ELIGIBILITY_ELIGIBLE:
                eligible_symbols.add(symbol)
            elif row.eligibility_status == ELIGIBILITY_MONITOR_CANDIDATE:
                monitor_candidate_symbols.add(symbol)
            elif row.eligibility_status == ELIGIBILITY_BLOCKED:
                blocked_symbols.add(symbol)
        counts = {
            'items_total': len(rows),
            'symbol_count': len(symbols),
            'eligible_count': sum(1 for row in rows if row.eligibility_status == ELIGIBILITY_ELIGIBLE),
            'eligible_symbol_count': len(eligible_symbols),
            'blocked_count': sum(1 for row in rows if row.eligibility_status == ELIGIBILITY_BLOCKED),
            'blocked_symbol_count': len(blocked_symbols),
            'monitor_candidate_count': sum(
                1 for row in rows if row.eligibility_status == ELIGIBILITY_MONITOR_CANDIDATE
            ),
            'monitor_candidate_symbol_count': len(monitor_candidate_symbols),
            'planned_count': sum(
                1
                for row in rows
                if row.execution_status == EXECUTION_STATUS_PLANNED
                and row.eligibility_status == ELIGIBILITY_ELIGIBLE
            ),
            'awaiting_trigger_count': sum(
                1 for row in rows if row.execution_status == EXECUTION_STATUS_AWAITING_TRIGGER
            ),
            'dry_run_count': sum(1 for row in rows if row.execution_status == EXECUTION_STATUS_DRY_RUN),
            'submitted_count': sum(1 for row in rows if row.execution_status == EXECUTION_STATUS_SUBMITTED),
            'delegated_for_exec_agent_sizing_count': sum(
                1 for row in rows if row.execution_status == EXECUTION_STATUS_DELEGATED_FOR_EXEC_AGENT_SIZING
            ),
            'submit_failed_count': sum(1 for row in rows if row.execution_status == EXECUTION_STATUS_SUBMIT_FAILED),
            'watch_expired_count': sum(
                1
                for row in rows
                if row.execution_status == EXECUTION_STATUS_WATCH_EXPIRED
            ),
            'decision_agent_counts': dict(
                sorted(
                    Counter(_normalize_agent_name(row.decision_agent_name) for row in rows).items()
                )
            ),
            'short_term_candidates_total': sum(
                1 for row in rows if _normalize_agent_name(row.decision_agent_name) == SHORT_TERM_DECIDER_AGENT_NAME
            ),
            'short_term_watch_active_count': sum(
                1
                for row in rows
                if _normalize_agent_name(row.decision_agent_name) == SHORT_TERM_DECIDER_AGENT_NAME
                and row.eligibility_status in {ELIGIBILITY_ELIGIBLE, ELIGIBILITY_MONITOR_CANDIDATE}
            ),
            'short_term_blocked_or_degraded_count': sum(
                1
                for row in rows
                if _normalize_agent_name(row.decision_agent_name) == SHORT_TERM_DECIDER_AGENT_NAME
                and (
                    row.eligibility_status == ELIGIBILITY_BLOCKED
                    or bool(_row_validation_payload(row).get('warnings'))
                )
            ),
            'signal_decider_global_preflight_blocked_count': sum(
                1
                for row in rows
                if _normalize_agent_name(row.decision_agent_name) == SIGNAL_DECIDER_AGENT_NAME
                and any(
                    isinstance(reason, dict) and reason.get('code') == 'pykrx_enrichment_preflight_blocked'
                    for reason in (_row_validation_payload(row).get('blocking_reasons') or [])
                )
            ),
        }
        counts['buy_eligible_count'] = counts['eligible_count']
        counts['ready_count'] = counts['eligible_count'] + counts['monitor_candidate_count']
        return {
            'target_trade_date': target_trade_date.isoformat(),
            'source_market_date': source_market_date.isoformat(),
            **counts,
            **({'reason': reason} if reason else {}),
            'execution_enabled': runtime['execution_enabled'],
            'dry_run': runtime['dry_run'],
            'account_targets_configured': runtime['account_targets_configured'],
            'account_targets_valid': runtime['account_targets_valid'],
            'account_target_errors': runtime['account_target_errors'],
            'enrichment_preflight_allowed': (
                bool(enrichment_preflight.get('allowed')) if enrichment_preflight is not None else None
            ),
            'enrichment_preflight_status': (
                enrichment_preflight.get('status') if enrichment_preflight is not None else None
            ),
            'enrichment_failed_categories': (
                enrichment_preflight.get('failed_categories') if enrichment_preflight is not None else []
            ),
            'agent_context_completeness_status': agent_context_payload.get('status'),
            'agent_context_incomplete': agent_context_payload.get('has_incomplete_agent_context'),
            'agent_context_failure_count': agent_context_payload.get('failure_count'),
            'agent_context_failure_groups': agent_context_payload.get('failure_groups') or [],
            'agent_context_completeness': agent_context_payload,
        }

    def _serialize_row(self, row: SignalDeciderExecutionPlanItem) -> dict[str, Any]:
        traceability_payload = row.__dict__.get('traceability_payload')
        validation_payload = row.__dict__.get('validation_payload')
        submission_payload = row.__dict__.get('submission_payload')
        traceability = traceability_payload if isinstance(traceability_payload, dict) else {}
        validation = validation_payload if isinstance(validation_payload, dict) else {}
        blocker_reason = _first_blocking_reason(validation)
        decision_agent_name = _normalize_agent_name(row.decision_agent_name)
        raw_action = traceability.get('raw_action') or traceability.get('tactical_action')
        generic_action = traceability.get('generic_action')
        if generic_action is None:
            if raw_action == 'scalp_buy_candidate':
                generic_action = 'buy'
            elif raw_action == 'watch_for_trigger':
                generic_action = 'monitor_candidate'
            elif decision_agent_name == SIGNAL_DECIDER_AGENT_NAME and row.planned_side == 'buy':
                generic_action = 'buy'
        handoff_intent = traceability.get('handoff_intent')
        if handoff_intent is None:
            if raw_action == 'scalp_buy_candidate':
                handoff_intent = 'tactical_buy'
            elif raw_action == 'watch_for_trigger':
                handoff_intent = 'intraday_watch_buy'
            elif decision_agent_name == SIGNAL_DECIDER_AGENT_NAME and row.planned_side == 'buy':
                handoff_intent = 'next_open_buy'
        handoff_active = bool(traceability.get('handoff_active')) or bool(
            decision_agent_name == SHORT_TERM_DECIDER_AGENT_NAME
            and row.eligibility_status in {ELIGIBILITY_ELIGIBLE, ELIGIBILITY_MONITOR_CANDIDATE}
            and handoff_intent in {'tactical_buy', 'intraday_watch_buy'}
        )
        exec_monitoring_active = bool(traceability.get('exec_monitoring_active')) or handoff_active
        approval_state = (
            traceability.get('approval_state')
            or ('pending_exec_agent' if handoff_active else 'blocked' if blocker_reason else None)
        )
        quantity_state = submission_payload.get('core_quantity_sizing') if isinstance(submission_payload, dict) else None
        quantity_state = quantity_state if isinstance(quantity_state, dict) else {}
        quantity_policy = quantity_state.get('policy')
        quantity_policy = quantity_policy if isinstance(quantity_policy, dict) else {}
        core_quantity = quantity_policy.get('target_quantity')
        core_sized = quantity_policy.get('type') == 'core_sized' and type(core_quantity) is int and core_quantity >= 0
        request = (
            load_order_request(
                account_reference=row.account_reference,
                client_order_id=row.client_order_id,
            )
            if row.client_order_id
            else None
        )
        order = (
            load_broker_order(
                account_reference=row.account_reference,
                client_order_id=row.client_order_id,
            )
            if row.client_order_id
            else None
        )
        dispatch = _json_object_payload(_json_object_payload(submission_payload).get('exec_dispatch'))
        blocked_unsent = (
            row.eligibility_status == ELIGIBILITY_BLOCKED and row.execution_status == EXECUTION_STATUS_PLANNED
            and not row.submitted_at and not row.order_request_id and not row.broker_order_row_id
            and request is None and order is None
            and dispatch.get('dispatch_status') not in {'accepted', 'pending_remote_ack'}
        )
        planned_quantity = _to_decimal(row.planned_quantity)
        estimated_notional = _to_decimal(row.estimated_notional_krw)
        if blocked_unsent:
            if core_sized:
                planned_quantity = estimated_notional = None
            # Keep the original submission for audit without presenting it as current authority.
            handoff_active = exec_monitoring_active = core_sized = False
            approval_state = 'blocked'
        core_notional = None
        if core_sized:
            approval_state = f"core_quantity_{quantity_state.get('status') or 'prepared'}"
            price = _to_decimal((quantity_policy.get('sizing_inputs') or {}).get('sizing_price'))
            if price is not None and price > 0:
                core_notional = Decimal(core_quantity) * price
            elif core_quantity == 0:
                core_notional = Decimal(0)
        return {
            'plan_item_id': row.id,
            'execution_window': row.execution_window,
            'agent_name': row.decision_agent_name,
            'decision_agent_name': row.decision_agent_name,
            'target_trade_date': row.target_trade_date.isoformat(),
            'source_market_date': row.source_market_date.isoformat(),
            'account_reference': row.account_reference,
            'account_label': row.account_label,
            'symbol': row.symbol,
            'policy_version': row.policy_version,
            'decision_snapshot_id': row.decision_snapshot_id,
            'decision_run_id': traceability.get('decision_run_id'),
            'source_feedback_id': traceability.get('source_feedback_id') or traceability.get('feedback_id'),
            'entry_score_10': traceability.get('entry_score_10'),
            'model_confidence_score_10': traceability.get('model_confidence_score_10', traceability.get('confidence_score_10')),
            'entry_selection': traceability.get('entry_selection') or validation.get('entry_selection') or {},
            'raw_action': raw_action,
            'tactical_action': traceability.get('tactical_action'),
            'generic_action': generic_action,
            'handoff_intent': handoff_intent,
            'handoff_active': handoff_active,
            'exec_monitoring_active': exec_monitoring_active,
            'exec_agent_approved': traceability.get('exec_agent_approved'),
            'approval_state': approval_state,
            'trigger_price': traceability.get('trigger_price'),
            'chase_limit_price': traceability.get('chase_limit_price'),
            'target_price': traceability.get('target_price'),
            'stop_loss_price': traceability.get('stop_loss_price'),
            'expected_holding_period': traceability.get('expected_holding_period')
            or traceability.get('suggested_holding_period'),
            'entry_execution_mode': traceability.get('entry_execution_mode'),
            'blocker_reason': blocker_reason,
            'data_quality_warnings': traceability.get('data_quality_warnings') or [],
            'planned_side': row.planned_side,
            'planned_order_type': row.planned_order_type,
            'planned_time_in_force': row.planned_time_in_force,
            'allocation_budget_krw': _decimal_to_text(_to_decimal(row.allocation_budget_krw)),
            'estimated_reference_price': row.estimated_reference_price,
            'planned_quantity': _decimal_to_text(Decimal(core_quantity) if core_sized else planned_quantity),
            'estimated_notional_krw': _decimal_to_text(core_notional if core_sized else estimated_notional),
            **({'quantity_basis': 'cumulative_buy_allowance', 'core_allocation_budget_krw': _decimal_to_text(core_notional)} if core_sized else {}),
            'eligibility_status': row.eligibility_status,
            'execution_status': row.execution_status,
            'client_order_id': row.client_order_id,
            'order_request_id': row.order_request_id,
            'broker_order_row_id': row.broker_order_row_id,
            'agent_context_completeness': validation.get('agent_context_completeness')
            or traceability.get('agent_context_completeness')
            or {},
            'validation': validation,
            'traceability': traceability,
            'submission': submission_payload,
            'first_ready_at': row.first_ready_at.isoformat() if row.first_ready_at else None,
            'last_evaluated_at': row.last_evaluated_at.isoformat() if row.last_evaluated_at else None,
            'submitted_at': row.submitted_at.isoformat() if row.submitted_at else None,
            'linked_order_request': request,
            'linked_broker_order': order,
        }

    def _mark_dry_run(self, *, row_id: int, trigger: str) -> dict[str, Any]:
        now = _utcnow()
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            if row is None:
                raise ValueError(f'plan item {row_id} was not found')
            row.execution_status = EXECUTION_STATUS_DRY_RUN
            row.submission_payload = {
                'mode': 'dry_run',
                'trigger': trigger,
                'simulated_at': now.isoformat(),
                'client_order_id': row.client_order_id,
            }
            session.flush()
        signal_decider_execution_outcome_service.sync_entry_plan_item(entry_plan_item_id=row_id)
        row = self._load_plan_row(row_id=row_id)
        serialized = self._serialize_row(row)
        serialized['idempotent_replay'] = False
        return serialized

    async def _submit_plan_row(self, *, row_id: int, trigger: str) -> dict[str, Any]:
        row = self._load_plan_row(row_id=row_id)
        quantity = _to_decimal(row.planned_quantity)
        if row is None or quantity is None:
            raise ValueError(f'plan item {row_id} is missing or does not have a planned quantity')
        scope = parse_kis_account_reference(row.account_reference)
        traceability = row.traceability_payload if isinstance(row.traceability_payload, dict) else {}
        strategy_context_payload = {
            'signal_decider_next_open': {
                'plan_item_id': row.id,
                'execution_window': row.execution_window,
                'target_trade_date': row.target_trade_date.isoformat(),
                'source_market_date': row.source_market_date.isoformat(),
                'decision_snapshot_id': row.decision_snapshot_id,
                'policy_version': row.policy_version,
                'account_reference': row.account_reference,
                'account_label': row.account_label,
                'allocation_budget_krw': _decimal_to_text(_to_decimal(row.allocation_budget_krw)),
                'estimated_reference_price': row.estimated_reference_price,
                'target_price': traceability.get('target_price'),
                'stop_loss_price': traceability.get('stop_loss_price'),
                'suggested_holding_period': traceability.get('suggested_holding_period'),
                'agent_context_completeness': traceability.get('agent_context_completeness') or {},
                'trigger': trigger,
            }
        }
        try:
            result = await self.order_service.submit_buy_order(
                client_order_id=row.client_order_id,
                account_reference=row.account_reference,
                account_number=scope.account_number,
                account_product_code=scope.account_product_code,
                symbol=row.symbol,
                quantity=quantity,
                price=None,
                order_type='market',
                time_in_force='day',
                exchange_id='KRX',
                source=ORDER_SOURCE,
                strategy_context_payload=strategy_context_payload,
            )
            request = result.get('request') or {}
            order = result.get('order') or {}
            request_status = _normalize_optional_text(request.get('submission_status')) or EXECUTION_STATUS_SUBMITTED
            execution_status = EXECUTION_STATUS_SUBMITTED if request_status in {'submitted', 'submitting'} else EXECUTION_STATUS_SUBMIT_FAILED
            self._patch_submission_result(
                row_id=row_id,
                execution_status=execution_status,
                request=request,
                order=order,
                payload={
                    'mode': 'live',
                    'trigger': trigger,
                    'executed_at': _utcnow().isoformat(),
                    'idempotent_replay': bool(result.get('idempotent_replay')),
                    'request_status': request.get('submission_status'),
                    'order_status': order.get('current_status'),
                },
                submitted=execution_status == EXECUTION_STATUS_SUBMITTED,
            )
            refreshed = self._load_plan_row(row_id=row_id)
            serialized = self._serialize_row(refreshed)
            serialized['idempotent_replay'] = bool(result.get('idempotent_replay'))
            return serialized
        except TradingOrderPendingSubmissionError as exc:
            self._patch_submission_result(
                row_id=row_id,
                execution_status=EXECUTION_STATUS_SUBMITTED,
                request=(exc.payload or {}).get('request') or {},
                order=(exc.payload or {}).get('order') or {},
                payload={
                    'mode': 'live',
                    'trigger': trigger,
                    'executed_at': _utcnow().isoformat(),
                    'pending_confirmation': True,
                    'error': str(exc),
                },
                submitted=True,
            )
        except (TradingOrderRejectedError, TradingOrderUpstreamError, TradingOrderValidationError) as exc:
            self._patch_submission_result(
                row_id=row_id,
                execution_status=EXECUTION_STATUS_SUBMIT_FAILED,
                request=(exc.payload or {}).get('request') or {},
                order=(exc.payload or {}).get('order') or {},
                payload={
                    'mode': 'live',
                    'trigger': trigger,
                    'executed_at': _utcnow().isoformat(),
                    'error': str(exc),
                    'error_detail': exc.payload,
                },
                submitted=False,
            )
        refreshed = self._load_plan_row(row_id=row_id)
        serialized = self._serialize_row(refreshed)
        serialized['idempotent_replay'] = False
        return serialized

    def _patch_submission_result(
        self,
        *,
        row_id: int,
        execution_status: str,
        request: dict[str, Any],
        order: dict[str, Any],
        payload: dict[str, Any],
        submitted: bool,
    ) -> None:
        now = _utcnow()
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            if row is None:
                raise ValueError(f'plan item {row_id} was not found')
            row.execution_status = execution_status
            row.order_request_id = request.get('id') or row.order_request_id
            row.broker_order_row_id = order.get('id') or row.broker_order_row_id
            row.submission_payload = payload
            if submitted:
                row.submitted_at = row.submitted_at or now
            session.flush()
        signal_decider_execution_outcome_service.sync_entry_plan_item(entry_plan_item_id=row_id)

    def _load_plan_row(self, *, row_id: int) -> SignalDeciderExecutionPlanItem:
        with session_scope() as session:
            row = session.get(SignalDeciderExecutionPlanItem, row_id)
            if row is None:
                raise ValueError(f'plan item {row_id} was not found')
            session.expunge(row)
            return row


signal_decider_next_open_execution_service = SignalDeciderNextOpenExecutionService(
    live_market_snapshot_refresher=(
        market_snapshot_service.refresh_market_snapshot_if_due
    ),
    weekly_policy_rebind_coordinator=(
        weekly_policy_rebind_preparation_service.coordinate_for_target
    ),
)
