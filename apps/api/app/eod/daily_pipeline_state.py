from __future__ import annotations

import logging
import functools
from datetime import date, datetime, timedelta, timezone
from typing import Any, Mapping, Sequence

from sqlalchemy import or_, select, text
from sqlalchemy.orm.attributes import flag_modified

from app.agent_context.lease_loss_evidence import (
    terminal_feedback_completed_run_evidence_error,
    terminal_feedback_lease_loss_evidence_error,
)
from app.agent_context.run_modes import (
    FEEDBACK_SCOPE_MODE_BROAD_FEEDBACK_UNIVERSE,
    FEEDBACK_SCOPE_MODE_DECIDER_SCOPE_FAST_PATH,
)
from app.core.settings import settings
from app.db import session_scope
from app.db_models import (
    AgentContextFeedbackRun,
    DailyPipelineRun,
    DailyPipelineStageRun,
    DailyPriceBar,
    EODCollectionRun,
    Symbol,
)
from app.eod.live_progress import daily_pipeline_live_progress
from app.eod.daily_pipeline_outcomes import (
    daily_pipeline_outcome_is_satisfied,
    daily_pipeline_prefix_outcome_is_satisfied,
    daily_pipeline_warning_metadata,
    normalize_daily_pipeline_stage_status,
    terminal_continuation_expired_decision_skip_evidence_is_valid,
    terminal_continuation_feedback_lease_loss_run_id,
    terminal_continuation_lease_loss_resume_lineage_is_valid,
    terminal_continuation_marker_is_valid,
    terminal_continuation_resume_is_unconsumed,
)
from app.eod.summary_cutoff_contract import (
    CUTOFF_REPAIR_STAGE_IDS,
    completed_summary_scope_matches_parent,
    is_resumable_summary_cutoff_contract_repair,
    normalize_symbol_codes,
    resolved_cutoff_repair_stage_ids,
    summary_cutoff_proof_from_stage,
)
from app.eod.run_stage_support import (
    AUTO_PITR_INTRADAY_WATCH_RECOVERY_STAGE_ORDER,
    SAME_DAY_INTRADAY_WATCH_REARM_ATTEMPT_LIMIT,
    SAME_DAY_INTRADAY_WATCH_REARM_METADATA_KEY,
    is_canonical_same_day_signal_rearm_proof,
    is_recoverable_same_day_intraday_watch_expiration,
    pending_same_day_intraday_watch_rearm_marker,
)
from app.repositories.eod_run_repository import (
    daily_price_bar_has_current_eod_run_provenance,
    eod_collection_admission_advisory_lock_keys,
    eod_collection_advisory_lock_keys,
    eod_collection_advisory_lock_is_held,
)


_expired_decision_skip_evidence_is_valid = (
    terminal_continuation_expired_decision_skip_evidence_is_valid
)


ACTIVE_DAILY_PIPELINE_STATUSES = {'running'}
DAILY_PIPELINE_STATE_WRITE_TIMEOUT_MS = 15_000
DAILY_PIPELINE_HEARTBEAT_WRITE_TIMEOUT_MS = 2_000
DAILY_PIPELINE_HEARTBEAT_LOCK_TIMEOUT_MS = 1_000
PROVIDER_FENCED_AUTO_ENTRYPOINT = (
    'PYKRX_BACKFILL_SERVICE.run_daily_pipeline_if_due'
)
PROVIDER_FENCED_RECOVERY_ENTRYPOINT = 'daily_pipeline_stage_service.run'
PROVIDER_FENCED_PRIMARY_TRIGGERS = frozenset(
    {
        'auto_close',
        'auto_close_scheduler',
        'manual_daily_api',
        'internal_ops_cli',
    }
)
STARTUP_RECOVERABLE_EOD_STATUSES = {
    'running',
    'completed',
    'completed_with_errors',
}
TERMINAL_DAILY_PIPELINE_STATUSES = {
    'completed',
    'partial',
    'failed',
    'interrupted',
    'abandoned',
    'blocked',
    'waiting',
    'skipped',
}
SLOW_DAILY_PIPELINE_STAGE_THRESHOLD_MS = 5 * 60 * 1000
TERMINAL_CONTINUATION_EXPECTED_LINEAGE_RUN_COUNT = 6
TERMINAL_CONTINUATION_STAGE_ORDER = (
    'agent_feedback_summaries',
    'signal_decider',
    'next_open_execution_plan',
)
LEGACY_TERMINAL_CONTINUATION_STAGE_ORDER = (
    *TERMINAL_CONTINUATION_STAGE_ORDER,
    'signal_decider_evaluations',
)


logger = logging.getLogger(__name__)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _iso(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    return value


def _as_utc_datetime(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _parse_utc_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return _as_utc_datetime(value)
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(
            value.strip().replace('Z', '+00:00')
        )
    except ValueError:
        return None
    return _as_utc_datetime(parsed)


def _normalize_market_date(value: str | date) -> date:
    if isinstance(value, date):
        return value
    normalized = str(value or '').strip()
    if not normalized:
        raise ValueError('market_date is required for daily pipeline run state')
    return date.fromisoformat(normalized[:10])


def _as_int(value: Any, default: int = 0) -> int:
    try:
        return int(value if value is not None else default)
    except (TypeError, ValueError):
        return default


def _resolved_terminal_continuation_stage_order(
    resolved_stages: object,
) -> tuple[str, ...] | None:
    """Resolve the current suffix while retaining persisted legacy claims."""

    if not isinstance(resolved_stages, (list, tuple)):
        return None
    normalized = tuple(
        str(stage_id or '').strip() for stage_id in resolved_stages
    )
    if not normalized or any(not stage_id for stage_id in normalized):
        return None
    for stage_order in (
        LEGACY_TERMINAL_CONTINUATION_STAGE_ORDER,
        TERMINAL_CONTINUATION_STAGE_ORDER,
    ):
        if normalized[-len(stage_order) :] == stage_order:
            return stage_order
    return None


def _project_terminal_continuation_metadata_to_current_contract(
    metadata: Mapping[str, Any],
) -> tuple[dict[str, Any], list[str], bool] | None:
    """Retire the legacy evaluation tail without erasing its audit evidence.

    Version-1 continuation rows can still carry the former four-stage suffix.
    Once that row is claimed, only the decision/plan suffix is executable.  The
    immutable ``terminal_continuation_evidence`` keeps the original evaluation
    row readable; active run metadata must not advertise it as retry debt.
    """

    raw_resolved_stages = metadata.get('resolved_stages')
    persisted_suffix = _resolved_terminal_continuation_stage_order(
        raw_resolved_stages
    )
    if persisted_suffix is None or not isinstance(
        raw_resolved_stages,
        (list, tuple),
    ):
        return None
    resolved_stages = [
        str(stage_id or '').strip() for stage_id in raw_resolved_stages
    ]
    if (
        any(not stage_id for stage_id in resolved_stages)
        or len(resolved_stages) != len(set(resolved_stages))
    ):
        return None

    legacy_projection = (
        persisted_suffix == LEGACY_TERMINAL_CONTINUATION_STAGE_ORDER
    )
    active_resolved_stages = (
        resolved_stages[:-1] if legacy_projection else resolved_stages
    )
    projected_metadata = dict(metadata)
    projected_metadata['resolved_stages'] = list(active_resolved_stages)

    raw_requested_stages = projected_metadata.get('requested_stages')
    if isinstance(raw_requested_stages, (list, tuple)):
        requested_stages = [
            str(stage_id or '').strip() for stage_id in raw_requested_stages
        ]
        if legacy_projection and requested_stages[-1:] == [
            'signal_decider_evaluations'
        ]:
            requested_stages = requested_stages[:-1]
        projected_metadata['requested_stages'] = requested_stages

    raw_stage_statuses = projected_metadata.get('stage_statuses')
    if isinstance(raw_stage_statuses, Mapping):
        active_stage_statuses = dict(raw_stage_statuses)
        if legacy_projection:
            active_stage_statuses.pop('signal_decider_evaluations', None)
        projected_metadata['stage_statuses'] = active_stage_statuses

    return (
        projected_metadata,
        active_resolved_stages,
        legacy_projection,
    )


def _intraday_summary_cutoff_proof(
    metadata: Mapping[str, Any],
) -> dict[str, Any] | None:
    """Normalize the immutable cutoff carried by an admitted PITR suffix."""

    raw_cutoff = metadata.get('feedback_knowledge_cutoff')
    if not isinstance(raw_cutoff, Mapping):
        return None
    cutoff_at = _parse_utc_datetime(raw_cutoff.get('knowledge_cutoff_at'))
    source_run_id = str(raw_cutoff.get('source_run_id') or '').strip()
    scope_mode = str(raw_cutoff.get('feedback_scope_mode') or '').strip()
    fs_div = str(metadata.get('fs_div') or '').strip().upper()
    raw_symbols = raw_cutoff.get('requested_symbols')
    symbols = (
        normalize_symbol_codes(raw_symbols)
        if isinstance(raw_symbols, list)
        else []
    )
    if not (
        raw_cutoff.get('ready') is True
        and cutoff_at is not None
        and source_run_id
        and scope_mode
        in {
            FEEDBACK_SCOPE_MODE_BROAD_FEEDBACK_UNIVERSE,
            FEEDBACK_SCOPE_MODE_DECIDER_SCOPE_FAST_PATH,
        }
        and fs_div in {'CFS', 'OFS'}
        and symbols
        and symbols == raw_symbols
    ):
        return None
    return {
        'source_run_id': source_run_id,
        'feedback_scope_mode': scope_mode,
        'requested_symbols': None,
        'expected_completed_symbols': symbols,
        'knowledge_cutoff_at': cutoff_at.isoformat(),
        'fs_div': fs_div,
    }


def _terminal_continuation_execution_context_error(
    metadata: Mapping[str, Any],
    *,
    reused_eod_collection_run_id: int,
) -> str | None:
    """Return the first unsafe persisted input instead of normalizing it."""

    if (
        str(metadata.get('entrypoint') or '').strip()
        != 'daily_pipeline_stage_service.run'
    ):
        return 'entrypoint'
    if (
        _as_int(metadata.get('reused_eod_collection_run_id'))
        != reused_eod_collection_run_id
    ):
        return 'reused_eod_collection_run_id'

    raw_symbols = metadata.get('symbols')
    if (
        not isinstance(raw_symbols, list)
        or not raw_symbols
        or not all(
            isinstance(symbol, str) and symbol.strip()
            for symbol in raw_symbols
        )
    ):
        return 'symbols'
    raw_markets = metadata.get('markets')
    if (
        not isinstance(raw_markets, list)
        or not raw_markets
        or not all(
            isinstance(market, str) and market.strip()
            for market in raw_markets
        )
    ):
        return 'markets'
    if str(metadata.get('fs_div') or '').strip().upper() not in {
        'CFS',
        'OFS',
    }:
        return 'fs_div'

    for field in (
        'force',
        'bypass_prerequisite_gate',
        'reuse_existing_feedback',
        'point_in_time_recovery',
    ):
        if not isinstance(metadata.get(field), bool):
            return field

    integer_constraints = {
        'symbol_limit': (1, True),
        'symbol_offset': (0, False),
        'capture_limit': (1, False),
        'retry_cycles': (1, True),
        'feedback_max_cycles': (1, False),
        'feedback_outer_batch_size': (1, False),
    }
    for field, (minimum, optional) in integer_constraints.items():
        raw_value = metadata.get(field)
        if raw_value is None:
            if optional or field not in metadata:
                continue
            return field
        if isinstance(raw_value, bool):
            return field
        try:
            parsed_value = int(raw_value)
        except (TypeError, ValueError):
            return field
        if parsed_value < minimum:
            return field
    return None


def _summary_cutoff_contract_repair_execution_context_error(
    metadata: Mapping[str, Any],
    *,
    reused_eod_collection_run_id: int,
) -> str | None:
    """Return the first unsafe persisted repair input before reclaiming it."""

    if (
        str(metadata.get('entrypoint') or '').strip()
        != 'daily_pipeline_stage_service.run'
    ):
        return 'entrypoint'
    persisted_eod_run_id = metadata.get('reused_eod_collection_run_id')
    if not (
        type(persisted_eod_run_id) is int
        and persisted_eod_run_id == reused_eod_collection_run_id
    ):
        return 'reused_eod_collection_run_id'
    if str(metadata.get('resume_from_stage') or '').strip() != (
        CUTOFF_REPAIR_STAGE_IDS[0]
    ):
        return 'resume_from_stage'

    raw_symbols = metadata.get('symbols')
    if raw_symbols is not None and (
        not isinstance(raw_symbols, list)
        or not raw_symbols
        or list(raw_symbols) != normalize_symbol_codes(raw_symbols)
    ):
        return 'symbols'

    raw_markets = metadata.get('markets')
    if not isinstance(raw_markets, list) or not raw_markets:
        return 'markets'
    normalized_markets = [
        str(market or '').strip().upper() for market in raw_markets
    ]
    if (
        any(not market for market in normalized_markets)
        or normalized_markets != list(raw_markets)
        or len(normalized_markets) != len(set(normalized_markets))
    ):
        return 'markets'

    for field in (
        'force',
        'bypass_prerequisite_gate',
        'reuse_existing_feedback',
        'point_in_time_recovery',
    ):
        if not isinstance(metadata.get(field), bool):
            return field

    if metadata.get('fs_div') not in {
        'CFS',
        'OFS',
    }:
        return 'fs_div'

    integer_constraints = {
        'symbol_limit': (1, True),
        'symbol_offset': (0, False),
        'capture_limit': (1, False),
        'retry_cycles': (1, True),
        'feedback_max_cycles': (1, False),
        'feedback_outer_batch_size': (1, False),
    }
    for field, (minimum, optional) in integer_constraints.items():
        if field not in metadata:
            return field
        raw_value = metadata[field]
        if raw_value is None:
            if optional:
                continue
            return field
        if type(raw_value) is not int or raw_value < minimum:
            return field
    return None


def _resolve_terminal_summary_knowledge_cutoff(
    *,
    market_date: date,
    source_run_id: str,
    feedback_scope_mode: str,
    requested_symbols: Sequence[str] | None,
    fs_div: str,
    source_run_session: Any,
) -> dict[str, Any]:
    """Lock and resolve summary proof before spending the one-shot claim."""

    from app.agent_context.retry_service import (
        resolve_latest_completed_summary_knowledge_cutoff,
    )
    return resolve_latest_completed_summary_knowledge_cutoff(
        market_date=market_date,
        feedback_scope_mode=feedback_scope_mode,
        fs_div=fs_div,
        source_run_id=source_run_id,
        requested_symbols=requested_symbols,
        source_run_session=source_run_session,
    )


PREOPEN_SUMMARY_CONTINUATION_KEY = 'preopen_summary_continuation'
_PREOPEN_PARENT_CONTRACT_ERROR = (
    'required feedback reuse parent does not match the requested cutoff, '
    'policy context, fs_div, or exact scope contract'
)


def _preopen_continuation_target_session(market_date: date, now: datetime) -> date:
    from app.market.clock import get_market_state
    from app.market.session import next_krx_trading_date

    target = next_krx_trading_date(market_date, allow_fallback=False)
    market = get_market_state(now=now)
    if not (
        target is not None
        and market.state == 'OPEN'
        and market.is_open is True
        and market.current_calendar_date == target.isoformat()
    ):
        raise ValueError('preopen continuation requires its exact target OPEN session')
    return target


def _preopen_summary_continuation_evidence(
    *, session: Any, market_date: date, now: datetime,
    source_pipeline_run_id: int, summary_proof: Mapping[str, Any],
    metadata: Mapping[str, Any], trigger: str,
) -> dict[str, Any]:
    """Validate persisted authority under the native date admission transaction.

    No caller-supplied boolean can create authority. This internal opt-in is
    intentionally absent from scheduler and HTTP request interfaces.
    """
    from app.agent_context.roles import SUMMARIZER_AGENT_NAMES
    from app.agent_context.run_modes import DAILY_RETRY_CYCLE_MODE
    from app.agent_context.signal_decider_snapshot_validity import (
        KRX_TIME_ZONE,
        decision_snapshot_target_open_at_utc,
    )
    from app.eod.market_membership import market_membership_sha256

    def require(condition: Any, reason: str) -> None:
        if not condition:
            raise ValueError('preopen continuation: ' + reason)

    def aware(value: Any) -> datetime | None:
        try:
            parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
        except (TypeError, ValueError):
            return None
        return parsed.astimezone(timezone.utc) if parsed.utcoffset() is not None else None

    suffix = ['signal_decider', 'next_open_execution_plan']
    require(type(source_pipeline_run_id) is int and source_pipeline_run_id > 0,
            'positive source pipeline ID required')
    require(eod_collection_advisory_lock_is_held(
        market='KRX', trade_date=market_date, source='daily_price_bars'),
        'actual owned EOD fence required')
    require(trigger == 'auto_eod_followup_resume'
            and metadata.get('entrypoint') == PROVIDER_FENCED_RECOVERY_ENTRYPOINT
            and metadata.get('requested_stages') == suffix
            and metadata.get('resolved_stages') == suffix
            and metadata.get('resume_from_stage') == suffix[0]
            and metadata.get('point_in_time_recovery') is True
            and metadata.get('force') is False
            and metadata.get('reuse_existing_feedback') is True
            and metadata.get('bypass_prerequisite_gate') is False
            and metadata.get('allow_expired_analysis_replay') is False,
            'exact unforced automatic PITR suffix required')
    target = _preopen_continuation_target_session(market_date, now)
    target_open = decision_snapshot_target_open_at_utc(target)
    source = session.execute(select(DailyPipelineRun).where(
        DailyPipelineRun.id == source_pipeline_run_id).with_for_update()).scalar_one_or_none()
    require(source is not None, 'native source run missing')
    old = dict(source.run_metadata or {})
    require(source.market_date == market_date
            and source.trigger == trigger and source.status == 'failed'
            and source.current_stage == 'agent_feedback_summaries'
            and source.error_message == _PREOPEN_PARENT_CONTRACT_ERROR
            and old.get('entrypoint') == PROVIDER_FENCED_RECOVERY_ENTRYPOINT
            and old.get('requested_stages') == list(TERMINAL_CONTINUATION_STAGE_ORDER)
            and old.get('resolved_stages') == list(TERMINAL_CONTINUATION_STAGE_ORDER)
            and old.get('resume_from_stage') == 'agent_feedback_summaries'
            and old.get('previous_session_preopen_recovery_admitted') is True
            and old.get('inherited_feedback_prerequisite_admission') is True,
            'source lacks the original native PREOPEN admission/failure')
    source_started, source_completed = aware(source.started_at), aware(source.completed_at)
    require(source_started is not None and source_completed is not None
            and source_started.astimezone(KRX_TIME_ZONE).date() == target
            and source_started < source_completed < target_open,
            'source did not fail during target PREOPEN')
    for field in ('force', 'reuse_existing_feedback', 'point_in_time_recovery',
                  'bypass_prerequisite_gate', 'allow_expired_analysis_replay',
                  'fs_div', 'reused_eod_collection_run_id', 'symbols'):
        require(field in old and old[field] == metadata.get(field)
                and (type(metadata.get(field)) is not bool or old[field] is metadata[field]),
                'source contract mismatch: ' + field)
    stages = list(session.scalars(select(DailyPipelineStageRun).where(
        DailyPipelineStageRun.pipeline_run_id == source.id).with_for_update()))
    require(len(stages) == 1 and stages[0].stage_id == 'agent_feedback_summaries'
            and stages[0].status == 'failed'
            and stages[0].error_message == source.error_message
            and not stages[0].processed and not stages[0].succeeded
            and not stages[0].failed and not stages[0].source_run_ids,
            'source already produced work or has unknown stage history')
    eod_id = old.get('reused_eod_collection_run_id')
    require(type(eod_id) is int and eod_id > 0, 'source EOD identity missing')
    eod = session.execute(select(EODCollectionRun).where(
        EODCollectionRun.id == eod_id).with_for_update()).scalar_one_or_none()
    require(eod is not None and eod.market == 'KRX' and eod.source == 'pykrx'
            and eod.trade_date == market_date and eod.status == 'completed'
            and eod.symbols_total > 0 and not eod.symbols_failed
            and eod.symbols_total == eod.symbols_succeeded
            and aware(eod.completed_at) is not None
            and aware(eod.completed_at) <= source_started,
            'source EOD proof is incomplete')
    parent_id = old.get('inherited_feedback_source_run_id')
    summary_id = summary_proof.get('source_run_id')
    require(isinstance(parent_id, str) and parent_id
            and isinstance(summary_id, str) and summary_id and parent_id != summary_id,
            'exact original parent and completed retry required')
    feedback = list(session.scalars(select(AgentContextFeedbackRun).where(
        AgentContextFeedbackRun.run_id.in_([parent_id, summary_id]))
        .order_by(AgentContextFeedbackRun.id).with_for_update()))
    by_id = {row.run_id: row for row in feedback}
    require(parent_id in by_id and summary_id in by_id, 'feedback lineage missing')
    parent, summary = by_id[parent_id], by_id[summary_id]
    request, retry = dict(parent.request_payload or {}), dict(summary.request_payload or {})
    require(parent.market_date == summary.market_date == market_date
            and parent.id < summary.id and summary.status == 'completed'
            and not summary.failed_count
            and (summary.summary_payload or {}).get('resumed_from_run_id') == parent_id
            and retry.get('resumed_from_run_id') == parent_id,
            'completed retry is not the original parent continuation')
    parent_started, parent_completed = aware(parent.started_at), aware(parent.completed_at)
    require(parent_started is not None and parent_completed is not None
            and parent_started <= parent_completed <= source_started,
            'original feedback parent did not exist before native admission')
    summary_started, summary_completed = aware(summary.started_at), aware(summary.completed_at)
    require(summary_started is not None and summary_completed is not None
            and source_completed <= summary_started < target_open
            and summary_started <= summary_completed <= now,
            'summary started late, is incomplete, or has future timestamps')
    required_fields = (
        'market_date', 'policy_context_as_of_date', 'requested_symbols', 'symbols',
        'roles', 'role_symbol_scopes', 'admission_scope_by_role',
        'prepared_decider_role_symbol_scopes', 'fs_div', 'knowledge_cutoff_at',
        'admission_knowledge_cutoff_at', 'requested_knowledge_cutoff_at',
        'point_in_time_recovery', 'reuse_existing', 'force_recompute',
        'feedback_scope_mode', 'mode',
    )
    require(all(k in request and k in retry and request[k] == retry[k]
                for k in required_fields), 'frozen summary request changed')
    require(all(isinstance(request.get(field), list) for field in
                ('requested_symbols', 'symbols', 'roles'))
            and all(isinstance(role, str) for role in request['roles']),
            'summary membership or role proof missing')
    requested = normalize_symbol_codes(request.get('requested_symbols'))
    selected = sorted(normalize_symbol_codes(request.get('symbols')))
    cutoff = aware(request.get('knowledge_cutoff_at'))
    require(requested and requested == request['requested_symbols'] == metadata.get('symbols')
            and selected and len(selected) == len(request['symbols'])
            and set(selected).issubset(requested)
            and request['market_date'] == request['policy_context_as_of_date'] == market_date.isoformat()
            and request['point_in_time_recovery'] is False
            and request['reuse_existing'] is True and request['force_recompute'] is False
            and request['mode'] == DAILY_RETRY_CYCLE_MODE
            and request['feedback_scope_mode'] == FEEDBACK_SCOPE_MODE_DECIDER_SCOPE_FAST_PATH
            and request['fs_div'] == metadata.get('fs_div')
            and set(request['roles']) == set(SUMMARIZER_AGENT_NAMES)
            and isinstance(request['role_symbol_scopes'], dict)
            and set(request['role_symbol_scopes']) == set(SUMMARIZER_AGENT_NAMES)
            and all(isinstance(scope, list) and sorted(scope) == selected
                    for scope in request['role_symbol_scopes'].values())
            and request['admission_scope_by_role'] == {r: requested for r in SUMMARIZER_AGENT_NAMES}
            and summary.completed_count == len(selected) * len(SUMMARIZER_AGENT_NAMES)
            and cutoff is not None and cutoff < source_started
            and aware(old.get('inherited_feedback_knowledge_cutoff_at')) == cutoff
            and aware(summary_proof.get('knowledge_cutoff_at')) == cutoff
            and summary_proof.get('requested_symbols') == requested
            and summary_proof.get('expected_completed_symbols') == selected
            and summary_proof.get('feedback_scope_mode') == request['feedback_scope_mode']
            and summary_proof.get('fs_div') == request['fs_div'],
            'summary scope, policy, cutoff, or completion proof mismatch')
    persisted = set(session.scalars(select(Symbol.symbol).join(
        DailyPriceBar, DailyPriceBar.symbol_id == Symbol.id).where(
            Symbol.symbol.in_(requested), DailyPriceBar.trade_date == market_date,
            DailyPriceBar.close_price > 0,
            daily_price_bar_has_current_eod_run_provenance(eod_id),
        )))
    require(persisted == set(requested), 'source EOD does not cover the frozen membership')
    # Runtime batches and exact failed-key repairs belong to the pinned
    # summary, rather than superseding it. Validate their frozen context,
    # then let the native latest-child/own-receipt rules prove all role keys.
    from app.agent_context.retry_service import (
        CHILD_RUN_LINEAGE_SCHEMA_VERSION,
        agent_feedback_retry_service,
    )
    require(all(payload.get('child_run_lineage') == {
        'schema_version': CHILD_RUN_LINEAGE_SCHEMA_VERSION,
        'parent_run_id': run_id, 'child_link_field': 'parent_run_id',
    } for payload, run_id in ((request, parent_id), (retry, summary_id))),
        'native parent child-lineage contract missing')

    def owned_summary_child(row: AgentContextFeedbackRun) -> bool:
        payload = row.request_payload or {}
        child_roles = payload.get('roles')
        scopes = payload.get('role_symbol_scopes')
        if not (
            isinstance(child_roles, list) and child_roles
            and all(isinstance(role, str) for role in child_roles)
            and len(child_roles) == len(set(child_roles))
            and set(child_roles).issubset(SUMMARIZER_AGENT_NAMES)
            and isinstance(scopes, dict) and set(scopes) == set(child_roles)
            and all(isinstance(scope, list) and scope
                    and all(isinstance(symbol, str) for symbol in scope)
                    and len(scope) == len(set(scope))
                    and set(scope).issubset(selected) for scope in scopes.values())
        ):
            return False
        child_symbols = sorted(set().union(*(set(scope) for scope in scopes.values())))
        child_started = aware(row.started_at)
        child_completed = aware(row.completed_at)
        represented = [payload]
        echoed_request = (row.summary_payload or {}).get('request')
        if isinstance(echoed_request, dict):
            represented.append(echoed_request)
        return bool(child_started is not None and child_completed is not None
            and row.status in {'completed', 'completed_with_failures', 'partial', 'failed', 'abandoned'}
            and summary_started <= child_started <= child_completed <= summary_completed
            and all(p.get('parent_run_id') == summary_id
                and p.get('request_run_id') == row.run_id
                and p.get('mode') == 'role_sequential_runtime_buffered'
                and p.get('market_date') == market_date.isoformat()
                and p.get('policy_context_as_of_date') == request['policy_context_as_of_date']
                and p.get('fs_div') == request['fs_div']
                and p.get('point_in_time_recovery') is request['point_in_time_recovery']
                and p.get('feedback_scope_mode') == request['feedback_scope_mode']
                and aware(p.get('knowledge_cutoff_at')) == cutoff
                and p.get('roles') == child_roles and p.get('role_symbol_scopes') == scopes
                and isinstance(p.get('symbols'), list) and sorted(p['symbols']) == child_symbols
                and isinstance(p.get('requested_symbols'), list)
                and sorted(p['requested_symbols']) == child_symbols
                for p in represented))

    newer = list(session.scalars(select(AgentContextFeedbackRun).where(
        AgentContextFeedbackRun.market_date == market_date,
        AgentContextFeedbackRun.id > summary.id).with_for_update()))
    require(all(owned_summary_child(row) for row in newer),
            'newer feedback cohort supersedes this summary')
    receipts = agent_feedback_retry_service._load_same_day_terminal_symbols(
        market_date=market_date, roles=SUMMARIZER_AGENT_NAMES, symbols=selected,
        required_parent_run_id=summary_id, knowledge_cutoff_at=cutoff,
        source_run_session=session,
    )
    require(all(receipts.completed_by_role.get(role, set()) == set(selected)
                and not receipts.failed_by_role.get(role, set())
                for role in SUMMARIZER_AGENT_NAMES),
            'latest native summary child receipts are incomplete')
    resolved = _resolve_terminal_summary_knowledge_cutoff(
        market_date=market_date, source_run_id=summary_id,
        feedback_scope_mode=request['feedback_scope_mode'], requested_symbols=requested,
        fs_div=request['fs_div'], source_run_session=session,
    )
    require(resolved.get('ready') is True
            and resolved.get('source_run_id') == summary_id
            and aware(resolved.get('knowledge_cutoff_at')) == cutoff
            and resolved.get('requested_symbols') == selected
            and isinstance(resolved.get('completed_scope_proof'), dict),
            'native completed summary receipt proof unavailable')
    return {
        'schema_version': 'preopen_summary_continuation_v1',
        'source_pipeline_run_id': source.id, 'source_eod_collection_run_id': eod_id,
        'source_feedback_run_id': parent_id, 'summary_feedback_run_id': summary_id,
        'market_date': market_date.isoformat(), 'target_trade_date': target.isoformat(),
        'knowledge_cutoff_at': cutoff.isoformat(), 'claimed_at': now.isoformat(),
        'fs_div': request['fs_div'], 'policy_context_as_of_date': request['policy_context_as_of_date'],
        'source_admitted_at': source_started.isoformat(),
        'summary_started_at': summary_started.isoformat(),
        'summary_completed_at': summary_completed.isoformat(),
        'requested_symbol_count': len(requested),
        'requested_membership_sha256': market_membership_sha256(requested),
        'completed_symbol_count': len(selected),
        'completed_membership_sha256': market_membership_sha256(selected),
    }


def _build_counts(
    *,
    processed: Any = None,
    total: Any = None,
    succeeded: Any = None,
    failed: Any = None,
    remaining: Any = None,
) -> dict[str, int]:
    total_value = max(_as_int(total), 0)
    succeeded_value = max(_as_int(succeeded), 0)
    failed_value = max(_as_int(failed), 0)
    processed_value = max(
        _as_int(processed, succeeded_value + failed_value),
        succeeded_value + failed_value,
        0,
    )
    total_value = max(total_value, processed_value)
    maximum_remaining = max(total_value - processed_value, 0)
    remaining_value = min(
        max(
            _as_int(remaining, maximum_remaining),
            0,
        ),
        maximum_remaining,
    )
    return {
        'processed': processed_value,
        'total': total_value,
        'succeeded': succeeded_value,
        'failed': failed_value,
        'remaining': remaining_value,
    }


def _stage_row_outcome(stage_row: object) -> dict[str, Any]:
    stage_id = str(getattr(stage_row, 'stage_id', '') or '').strip()
    raw_status = str(
        getattr(stage_row, 'status', '') or ''
    ).strip().lower()
    details = (
        dict(getattr(stage_row, 'details', {}))
        if isinstance(getattr(stage_row, 'details', {}), Mapping)
        else {}
    )
    outcome = {
        'stage': stage_id,
        'stage_id': stage_id,
        'market_date': _iso(getattr(stage_row, 'market_date', None)),
        'status': raw_status,
        'processed': _as_int(getattr(stage_row, 'processed', 0)),
        'total': _as_int(getattr(stage_row, 'total', 0)),
        'succeeded': _as_int(getattr(stage_row, 'succeeded', 0)),
        'failed': _as_int(getattr(stage_row, 'failed', 0)),
        'remaining': _as_int(getattr(stage_row, 'remaining', 0)),
        'completed_at': getattr(stage_row, 'completed_at', None),
        'error_message': getattr(stage_row, 'error_message', None),
        'details': details,
    }
    normalized_status = normalize_daily_pipeline_stage_status(
        stage_id=stage_id,
        status=raw_status,
        outcome=outcome,
    )
    if normalized_status != raw_status:
        outcome['status'] = normalized_status
        outcome['source_status'] = raw_status
        details.setdefault('status_canonicalized_from', raw_status)
        details.setdefault(
            'status_canonicalization_reason',
            'terminal_optional_context_unavailable',
        )
    return outcome


def _build_stage_duration_details(
    *,
    started_at: datetime | None,
    completed_at: datetime | None,
) -> dict[str, Any]:
    if started_at is None or completed_at is None:
        return {}
    elapsed_ms = max(0, int(round((completed_at - started_at).total_seconds() * 1000)))
    return {
        'duration_ms': elapsed_ms,
        'duration_seconds': round(elapsed_ms / 1000, 3),
        'slow_stage': elapsed_ms >= SLOW_DAILY_PIPELINE_STAGE_THRESHOLD_MS,
        'slow_stage_threshold_ms': SLOW_DAILY_PIPELINE_STAGE_THRESHOLD_MS,
    }


def _log_stage_transition(event: str, stage: Mapping[str, Any]) -> None:
    """One INFO line per stage start/finish so the daily flow can be followed in the process log.

    The same facts live in ``daily_pipeline_stage_runs``; this makes them greppable next to the
    provider and runner warnings. Never raises: logging must not change pipeline behavior.
    """

    try:
        details = stage.get('details') or {}
        logger.log(
            logging.WARNING if stage.get('status') in {'failed', 'blocked'} else logging.INFO,
            'daily_pipeline stage %s run=%s market_date=%s stage=%s status=%s processed=%s/%s '
            'succeeded=%s failed=%s duration_s=%s error=%s',
            event,
            stage.get('pipeline_run_id'),
            stage.get('market_date'),
            stage.get('stage_id'),
            stage.get('status'),
            stage.get('processed'),
            stage.get('total'),
            stage.get('succeeded'),
            stage.get('failed'),
            details.get('duration_seconds'),
            (stage.get('error_message') or '')[:300] or None,
        )
    except Exception:  # noqa: BLE001
        pass


def _log_run_finish(run: Mapping[str, Any]) -> None:
    try:
        stages = run.get('stages') or {}
        counts: dict[str, int] = {}
        for stage in stages.values():
            counts[str(stage.get('status'))] = counts.get(str(stage.get('status')), 0) + 1
        logger.log(
            logging.WARNING if run.get('status') in {'failed', 'interrupted'} else logging.INFO,
            'daily_pipeline run finished run=%s market_date=%s trigger=%s status=%s stages=%s error=%s',
            run.get('id'),
            run.get('market_date'),
            run.get('trigger'),
            run.get('status'),
            counts,
            (run.get('error_message') or '')[:300] or None,
        )
    except Exception:  # noqa: BLE001
        pass
def _publish_live_run(method):
    """Mirror a run row into the DB-free live progress feed after commit."""

    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        result = method(self, *args, **kwargs)
        daily_pipeline_live_progress.publish_run(result)
        return result

    return wrapper


def _publish_live_stage(method):
    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        result = method(self, *args, **kwargs)
        daily_pipeline_live_progress.publish_stage(result)
        return result

    return wrapper


def _publish_live_heartbeat(method):
    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        result = method(self, *args, **kwargs)
        daily_pipeline_live_progress.publish_heartbeat(
            pipeline_run_id=kwargs.get('pipeline_run_id'),
            stage_id=str(kwargs.get('stage_id') or ''),
            alive=bool(result),
        )
        return result

    return wrapper


def _publish_live_interruptions(method):
    @functools.wraps(method)
    def wrapper(self, *args, **kwargs):
        result = method(self, *args, **kwargs)
        if isinstance(result, Mapping):
            for run_id in result.get('run_ids') or []:
                daily_pipeline_live_progress.publish_run(
                    {
                        'id': run_id,
                        'status': 'interrupted',
                        'error_message': kwargs.get('reason'),
                    }
                )
        return result

    return wrapper


class DailyPipelineRunStateService:
    @staticmethod
    def _serialize_run(row: DailyPipelineRun, stage_rows: Sequence[DailyPipelineStageRun] | None = None) -> dict[str, Any]:
        payload = {
            'id': row.id,
            'market_date': _iso(row.market_date),
            'trigger': row.trigger,
            'status': row.status,
            'current_stage': row.current_stage,
            'started_at': _iso(row.started_at),
            'updated_at': _iso(row.updated_at),
            'completed_at': _iso(row.completed_at),
            'error_message': row.error_message,
            'run_metadata': row.run_metadata or {},
        }
        if stage_rows is not None:
            payload['stages'] = {
                stage.stage_id: DailyPipelineRunStateService._serialize_stage(stage)
                for stage in stage_rows
            }
        return payload

    @staticmethod
    def _serialize_stage(row: DailyPipelineStageRun) -> dict[str, Any]:
        return {
            'id': row.id,
            'pipeline_run_id': row.pipeline_run_id,
            'market_date': _iso(row.market_date),
            'stage_id': row.stage_id,
            'status': row.status,
            'processed': row.processed,
            'total': row.total,
            'succeeded': row.succeeded,
            'failed': row.failed,
            'remaining': row.remaining,
            'current_step': row.current_step,
            'current_activity': row.current_activity,
            'current_symbol': row.current_symbol,
            'current_period': row.current_period,
            'started_at': _iso(row.started_at),
            'updated_at': _iso(row.updated_at),
            'completed_at': _iso(row.completed_at),
            'error_message': row.error_message,
            'source_run_ids': row.source_run_ids or {},
            'details': row.details or {},
        }

    @staticmethod
    def _interrupt_running_child_stages(
        *,
        parent_row: DailyPipelineRun,
        stage_rows: Sequence[DailyPipelineStageRun],
        now: datetime,
        preserve_updated_at: bool,
    ) -> int:
        repaired_count = 0
        parent_terminal_at = parent_row.completed_at or now
        reason = (
            parent_row.error_message
            or 'Interrupted running stage because its parent pipeline run is terminal.'
        )
        for stage_row in stage_rows:
            if stage_row.status not in ACTIVE_DAILY_PIPELINE_STATUSES:
                continue
            historical_updated_at = stage_row.updated_at
            details = dict(stage_row.details or {})
            details['terminal_parent_reconciliation'] = {
                'schema_version': 'terminal_parent_running_stage_reconciliation_v1',
                'reason': 'parent_terminal_while_stage_running',
                'parent_run_id': int(parent_row.id),
                'parent_status': str(parent_row.status),
                'previous_stage_status': str(stage_row.status),
                'parent_terminal_at': _iso(parent_terminal_at),
                'reconciled_at': now.isoformat(),
                'historical_updated_at_preserved': bool(
                    preserve_updated_at
                ),
            }
            stage_row.status = 'interrupted'
            stage_row.remaining = max(
                _as_int(stage_row.total) - _as_int(stage_row.processed),
                0,
            )
            stage_row.current_step = 'parent_terminal_reconciled'
            stage_row.current_activity = reason
            stage_row.error_message = reason
            stage_row.completed_at = stage_row.completed_at or parent_terminal_at
            stage_row.details = details
            if preserve_updated_at:
                stage_row.updated_at = historical_updated_at
                if hasattr(stage_row, '_sa_instance_state'):
                    flag_modified(stage_row, 'updated_at')
            else:
                stage_row.updated_at = now
            repaired_count += 1
        return repaired_count

    @_publish_live_run
    def start_run(
        self,
        *,
        market_date: str | date,
        trigger: str,
        requested_stages: Sequence[str],
        resolved_stages: Sequence[str],
        run_metadata: Mapping[str, Any] | None = None,
        provider_admission_fence_owned: bool = False,
        preopen_continuation_source_pipeline_run_id: int | None = None,
        preopen_continuation_summary_proof: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        now = _utcnow()
        normalized_market_date = _normalize_market_date(market_date)
        admission_keys = eod_collection_admission_advisory_lock_keys(
            market='KRX',
            source='daily_price_bars',
        )
        if admission_keys is None:
            raise RuntimeError(
                'daily price-bar admission lock is unavailable'
            )
        admission_source_key, admission_trade_key = admission_keys
        metadata = {
            'requested_stages': list(requested_stages),
            'resolved_stages': list(resolved_stages),
            **dict(run_metadata or {}),
        }
        if PREOPEN_SUMMARY_CONTINUATION_KEY in metadata:
            raise ValueError('preopen continuation evidence is native-only')
        if preopen_continuation_summary_proof is not None and preopen_continuation_source_pipeline_run_id is None:
            raise ValueError('preopen continuation proof requires an explicit source ID')
        with session_scope() as session:
            # Serialize admission for every entry point. HTTP clients can time
            # out while the worker thread continues, so limiting this guard to
            # monitor-triggered runs still permits duplicate manual/API runs.
            # The global shared fence is acquired first so a broad missing-bar
            # repair can exclude creation of a future/no-bar active run while
            # it holds the exclusive form of the same fence.
            session.execute(
                text(
                    'WITH admission AS MATERIALIZED ('
                    'SELECT pg_advisory_xact_lock_shared('
                    f'{admission_source_key}, {admission_trade_key})'
                    ') SELECT pg_advisory_xact_lock('
                    ':source_key, :trade_key) FROM admission'
                ),
                {
                    'source_key': 20_001,
                    'trade_key': int(normalized_market_date.strftime('%Y%m%d')),
                },
            )
            if preopen_continuation_source_pipeline_run_id is not None:
                if not (
                    type(preopen_continuation_source_pipeline_run_id) is int
                    and preopen_continuation_source_pipeline_run_id > 0
                    and provider_admission_fence_owned is True
                    and isinstance(preopen_continuation_summary_proof, Mapping)
                    and eod_collection_advisory_lock_is_held(
                        market='KRX', trade_date=normalized_market_date,
                        source='daily_price_bars',
                    )
                ):
                    raise ValueError('preopen continuation requires actual owned EOD fence and summary proof')
                from app.agent_context.retry_service import (
                    _feedback_retry_admission_lock_key,
                )
                # EOD -> pipeline-date -> feedback admission -> row locks.
                # The native retry claim holds only the latter two; it never
                # waits for an EOD/pipeline fence inside its transaction.
                # Acquire before any feedback rows, so a writer cannot insert
                # a superseding cohort between validation and this claim.
                session.execute(
                    text('SELECT pg_advisory_xact_lock(:lock_key)'),
                    {'lock_key': _feedback_retry_admission_lock_key(
                        market_date=normalized_market_date,
                        roles=(), symbols=None,
                    )},
                )
                # Deduplicate before checking newer feedback: an already claimed
                # child may itself have produced that feedback. Returning it
                # never grants another execution or changes its history.
                previous_claims = [
                    row for row in session.scalars(
                        select(DailyPipelineRun).where(
                            DailyPipelineRun.market_date == normalized_market_date
                        ).with_for_update()
                    )
                    if isinstance((row.run_metadata or {}).get(PREOPEN_SUMMARY_CONTINUATION_KEY), dict)
                    and row.run_metadata[PREOPEN_SUMMARY_CONTINUATION_KEY].get(
                        'source_pipeline_run_id'
                    ) == preopen_continuation_source_pipeline_run_id
                ]
                if len(previous_claims) > 1:
                    raise ValueError('preopen continuation has ambiguous prior claims')
                if previous_claims:
                    prior = previous_claims[0]
                    audit = prior.run_metadata[PREOPEN_SUMMARY_CONTINUATION_KEY]
                    if not (
                        audit.get('schema_version') == 'preopen_summary_continuation_v1'
                        and audit.get('summary_feedback_run_id')
                        == preopen_continuation_summary_proof.get('source_run_id')
                        and audit.get('knowledge_cutoff_at')
                        == _iso(_parse_utc_datetime(
                            preopen_continuation_summary_proof.get('knowledge_cutoff_at')
                        ))
                    ):
                        raise ValueError('preopen continuation prior claim proof mismatch')
                    stage_rows = list(session.scalars(select(DailyPipelineStageRun).where(
                        DailyPipelineStageRun.pipeline_run_id == prior.id
                    )))
                    payload = self._serialize_run(prior, stage_rows)
                    payload.update(
                        deduplicated=True,
                        deduplication_reason='preopen_continuation_already_claimed',
                    )
                    return payload
                evidence = _preopen_summary_continuation_evidence(
                    session=session, market_date=normalized_market_date, now=now,
                    source_pipeline_run_id=preopen_continuation_source_pipeline_run_id,
                    summary_proof=preopen_continuation_summary_proof,
                    metadata=metadata, trigger=trigger,
                )
                metadata[PREOPEN_SUMMARY_CONTINUATION_KEY] = evidence
                metadata['same_day_intraday_watch_continuation_admitted'] = True
                metadata['previous_session_preopen_recovery_admitted'] = False
            active_rows = list(
                session.execute(
                    select(DailyPipelineRun)
                    .where(
                        DailyPipelineRun.market_date == normalized_market_date,
                        DailyPipelineRun.status.in_(ACTIVE_DAILY_PIPELINE_STATUSES),
                    )
                    .order_by(DailyPipelineRun.started_at.desc(), DailyPipelineRun.id.desc())
                    .with_for_update()
                ).scalars()
            )
            stale_after_minutes = max(1, int(settings.eod_auto_pykrx_stale_run_minutes or 30))
            stale_cutoff = now - timedelta(minutes=stale_after_minutes)
            can_reconcile_all_active = bool(
                active_rows
                and provider_admission_fence_owned
                and all(
                    self._is_stale_auto_run_owned_by_provider_fence(
                        row,
                        stale_cutoff=stale_cutoff,
                    )
                    for row in active_rows
                )
            )
            if can_reconcile_all_active:
                reason = (
                    'Interrupted stale automatic daily pipeline after the '
                    'new provider worker acquired the same-date advisory fence.'
                )
                for active_row in active_rows:
                    last_activity_at = _as_utc_datetime(
                        active_row.updated_at or active_row.started_at
                    )
                    reconciliation_metadata = dict(
                        active_row.run_metadata or {}
                    )
                    reconciliation_metadata.update(
                        {
                            'interrupted_reason': (
                                'stale_auto_run_reconciled_under_provider_fence'
                            ),
                            'interrupted_at': now.isoformat(),
                            'last_activity_at': _iso(last_activity_at),
                            'stale_after_minutes': stale_after_minutes,
                            'resumable': True,
                        }
                    )
                    active_row.status = 'interrupted'
                    active_row.error_message = reason
                    active_row.completed_at = now
                    active_row.updated_at = now
                    active_row.run_metadata = reconciliation_metadata
                    running_stage_rows = list(
                        session.execute(
                            select(DailyPipelineStageRun)
                            .where(
                                DailyPipelineStageRun.pipeline_run_id
                                == active_row.id,
                                DailyPipelineStageRun.status.in_(
                                    ACTIVE_DAILY_PIPELINE_STATUSES
                                ),
                            )
                            .with_for_update()
                        ).scalars()
                    )
                    for stage_row in running_stage_rows:
                        details = dict(stage_row.details or {})
                        details.update(
                            {
                                'interrupted_reason': (
                                    'stale_auto_run_reconciled_under_provider_fence'
                                ),
                                'interrupted_at': now.isoformat(),
                                'last_activity_at': _iso(last_activity_at),
                                'stale_after_minutes': stale_after_minutes,
                                'resumable': True,
                            }
                        )
                        stage_row.status = 'interrupted'
                        stage_row.error_message = reason
                        stage_row.current_step = 'provider_fence_reconciled'
                        stage_row.current_activity = reason
                        stage_row.completed_at = now
                        stage_row.updated_at = now
                        stage_row.details = details
                active_rows = []
            # Timestamp age is alert evidence, not proof that the owning worker
            # is dead. Startup reconciliation verifies the provider advisory
            # lock before interrupting an orphan. Admission therefore fences
            # every same-date active run, including non-overlapping suffixes.
            existing_active = active_rows[0] if active_rows else None
            if existing_active is not None:
                last_activity_at = _as_utc_datetime(
                    existing_active.updated_at or existing_active.started_at
                )
                stale_activity_detected = bool(
                    last_activity_at is not None
                    and last_activity_at <= stale_cutoff
                )
                stage_rows = list(
                    session.execute(
                        select(DailyPipelineStageRun)
                        .where(DailyPipelineStageRun.pipeline_run_id == existing_active.id)
                        .order_by(DailyPipelineStageRun.id.asc())
                    ).scalars()
                )
                payload = self._serialize_run(existing_active, stage_rows)
                payload['deduplicated'] = True
                payload['deduplication_reason'] = (
                    'stale_run_requires_explicit_reconciliation'
                    if stale_activity_detected
                    else 'overlapping_run_already_active'
                )
                payload['stale_activity_detected'] = stale_activity_detected
                if stale_activity_detected:
                    payload['stale_after_minutes'] = stale_after_minutes
                    payload['last_activity_at'] = _iso(last_activity_at)
                return payload

            if str(trigger or '').strip() == 'monitor_stale_continuation':
                existing = session.execute(
                    select(DailyPipelineRun)
                    .where(
                        DailyPipelineRun.market_date == normalized_market_date,
                        DailyPipelineRun.trigger == 'monitor_stale_continuation',
                        DailyPipelineRun.status.in_((*ACTIVE_DAILY_PIPELINE_STATUSES, 'completed')),
                    )
                    .order_by(DailyPipelineRun.started_at.desc(), DailyPipelineRun.id.desc())
                    .limit(1)
                ).scalar_one_or_none()
                if existing is not None:
                    stage_rows = list(
                        session.execute(
                            select(DailyPipelineStageRun)
                            .where(DailyPipelineStageRun.pipeline_run_id == existing.id)
                            .order_by(DailyPipelineStageRun.id.asc())
                        ).scalars()
                    )
                    payload = self._serialize_run(existing, stage_rows)
                    payload['deduplicated'] = True
                    payload['deduplication_reason'] = (
                        'recovery_already_completed'
                        if existing.status == 'completed'
                        else 'recovery_already_active'
                    )
                    return payload
            row = DailyPipelineRun(
                market_date=normalized_market_date,
                trigger=str(trigger or 'manual'),
                status='running',
                current_stage=None,
                started_at=now,
                completed_at=None,
                error_message=None,
                run_metadata=metadata,
            )
            session.add(row)
            session.flush()
            return self._serialize_run(row, [])

    @staticmethod
    def _is_stale_auto_run_owned_by_provider_fence(
        row: DailyPipelineRun,
        *,
        stale_cutoff: datetime,
    ) -> bool:
        last_activity_at = _as_utc_datetime(row.updated_at or row.started_at)
        metadata = dict(row.run_metadata or {})
        trigger = str(row.trigger or '').strip()
        entrypoint = str(metadata.get('entrypoint') or '').strip()
        primary_auto_lineage = bool(
            trigger in PROVIDER_FENCED_PRIMARY_TRIGGERS
            and entrypoint == PROVIDER_FENCED_AUTO_ENTRYPOINT
            and str(metadata.get('mode') or '').strip() == 'daily_auto'
        )
        try:
            reused_eod_collection_run_id = int(
                metadata.get('reused_eod_collection_run_id') or 0
            )
        except (TypeError, ValueError):
            reused_eod_collection_run_id = 0
        followup_auto_lineage = bool(
            trigger == 'auto_eod_followup_resume'
            and entrypoint == PROVIDER_FENCED_RECOVERY_ENTRYPOINT
            and reused_eod_collection_run_id > 0
        )
        return bool(
            last_activity_at is not None
            and last_activity_at <= stale_cutoff
            and (primary_auto_lineage or followup_auto_lineage)
        )

    def start_stage(
        self,
        *,
        pipeline_run_id: int,
        stage_id: str,
        market_date: str | date,
        current_step: str | None = None,
        current_activity: str | None = None,
        processed: Any = 0,
        total: Any = 0,
        succeeded: Any = 0,
        failed: Any = 0,
        current_symbol: str | None = None,
        current_period: str | None = None,
        source_run_ids: Mapping[str, Any] | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        stage = self.update_stage(
            pipeline_run_id=pipeline_run_id,
            stage_id=stage_id,
            market_date=market_date,
            status='running',
            current_step=current_step,
            current_activity=current_activity,
            processed=processed,
            total=total,
            succeeded=succeeded,
            failed=failed,
            current_symbol=current_symbol,
            current_period=current_period,
            source_run_ids=source_run_ids,
            details=details,
            mark_started=True,
        )
        _log_stage_transition('start', stage)
        return stage

    @_publish_live_stage
    def update_stage(
        self,
        *,
        pipeline_run_id: int,
        stage_id: str,
        market_date: str | date,
        status: str = 'running',
        current_step: str | None = None,
        current_activity: str | None = None,
        processed: Any = None,
        total: Any = None,
        succeeded: Any = None,
        failed: Any = None,
        remaining: Any = None,
        current_symbol: str | None = None,
        current_period: str | None = None,
        error_message: str | None = None,
        source_run_ids: Mapping[str, Any] | None = None,
        details: Mapping[str, Any] | None = None,
        completed_at: datetime | None = None,
        mark_started: bool = False,
        recompute_remaining: bool = False,
    ) -> dict[str, Any]:
        now = _utcnow()
        normalized_market_date = _normalize_market_date(market_date)
        raw_status = str(status or 'running').strip().lower()
        normalized_details = dict(details or {})
        normalized_status = normalize_daily_pipeline_stage_status(
            stage_id=stage_id,
            status=raw_status,
            outcome={
                'stage': stage_id,
                'status': raw_status,
                'processed': processed,
                'total': total,
                'succeeded': succeeded,
                'failed': failed,
                'remaining': remaining,
                'details': normalized_details,
            },
        )
        if normalized_status != raw_status:
            normalized_details.setdefault(
                'status_canonicalized_from',
                raw_status,
            )
            normalized_details.setdefault(
                'status_canonicalization_reason',
                'terminal_optional_context_unavailable',
            )
        terminal = normalized_status in TERMINAL_DAILY_PIPELINE_STATUSES
        with session_scope(
            statement_timeout_ms=DAILY_PIPELINE_STATE_WRITE_TIMEOUT_MS
        ) as session:
            run_row = session.execute(
                select(DailyPipelineRun)
                .where(DailyPipelineRun.id == int(pipeline_run_id))
                .with_for_update()
            ).scalar_one_or_none()
            if run_row is None:
                raise ValueError(f'daily pipeline run not found: {pipeline_run_id}')
            if run_row.status not in ACTIVE_DAILY_PIPELINE_STATUSES:
                raise ValueError(
                    f'daily pipeline run is not active: {pipeline_run_id} ({run_row.status})'
                )
            row = session.execute(
                select(DailyPipelineStageRun).where(
                    DailyPipelineStageRun.pipeline_run_id == int(pipeline_run_id),
                    DailyPipelineStageRun.stage_id == stage_id,
                )
            ).scalar_one_or_none()
            if row is None:
                row = DailyPipelineStageRun(
                    pipeline_run_id=int(pipeline_run_id),
                    market_date=normalized_market_date,
                    stage_id=stage_id,
                    started_at=now,
                )
                session.add(row)
            elif mark_started and row.started_at is None:
                row.started_at = now
            resolved_remaining = remaining
            if remaining is None and not recompute_remaining and not terminal:
                resolved_remaining = row.remaining
            counts = _build_counts(
                processed=row.processed if processed is None else processed,
                total=row.total if total is None else total,
                succeeded=row.succeeded if succeeded is None else succeeded,
                failed=row.failed if failed is None else failed,
                remaining=resolved_remaining,
            )
            if normalized_status == 'completed':
                counts['processed'] = counts['total']
                counts['remaining'] = 0

            if (
                terminal
                and normalized_details.get('terminal_count_authority')
                == 'result'
            ):
                previous_counts = {
                    'processed': max(_as_int(row.processed), 0),
                    'total': max(_as_int(row.total), 0),
                    'succeeded': max(_as_int(row.succeeded), 0),
                    'failed': max(_as_int(row.failed), 0),
                    'remaining': max(_as_int(row.remaining), 0),
                }
                count_fields = (
                    'processed',
                    'total',
                    'succeeded',
                    'failed',
                    'remaining',
                )
                mismatch_fields = [
                    field
                    for field in count_fields
                    if previous_counts[field] != counts[field]
                ]
                if mismatch_fields:
                    normalized_details['terminal_count_reconciliation'] = {
                        'schema_version': (
                            'daily_pipeline_terminal_count_reconciliation_v1'
                        ),
                        'authority': 'result',
                        'mismatch_fields': mismatch_fields,
                        'previous': previous_counts,
                        'result': dict(counts),
                    }

            row.status = normalized_status
            row.processed = counts['processed']
            row.total = counts['total']
            row.succeeded = counts['succeeded']
            row.failed = counts['failed']
            row.remaining = counts['remaining']
            row.current_step = current_step
            row.current_activity = current_activity
            row.current_symbol = current_symbol
            row.current_period = current_period
            row.error_message = error_message
            if source_run_ids is not None:
                row.source_run_ids = dict(source_run_ids)
            row.completed_at = completed_at or (now if terminal else None)
            if details is not None or normalized_status != raw_status:
                row.details = normalized_details
            if terminal:
                merged_details = dict(row.details or {})
                merged_details.update(
                    _build_stage_duration_details(
                        started_at=row.started_at,
                        completed_at=row.completed_at,
                    )
                )
                row.details = merged_details
            row.updated_at = now

            run_row.status = 'running' if normalized_status == 'running' else run_row.status
            run_row.current_stage = stage_id
            run_row.updated_at = now
            session.flush()
            return self._serialize_stage(row)

    @_publish_live_heartbeat
    def heartbeat_stage(
        self,
        *,
        pipeline_run_id: int,
        stage_id: str,
        market_date: str | date,
    ) -> bool:
        """Refresh only ownership timestamps in a short isolated transaction."""

        now = _utcnow()
        normalized_market_date = _normalize_market_date(market_date)
        with session_scope(
            statement_timeout_ms=DAILY_PIPELINE_HEARTBEAT_WRITE_TIMEOUT_MS,
            lock_timeout_ms=DAILY_PIPELINE_HEARTBEAT_LOCK_TIMEOUT_MS,
            isolated_connection=True,
        ) as session:
            run_row = session.execute(
                select(DailyPipelineRun)
                .where(
                    DailyPipelineRun.id == int(pipeline_run_id),
                    DailyPipelineRun.market_date == normalized_market_date,
                    DailyPipelineRun.status.in_(
                        ACTIVE_DAILY_PIPELINE_STATUSES
                    ),
                    DailyPipelineRun.current_stage == stage_id,
                )
                .with_for_update()
            ).scalar_one_or_none()
            if run_row is None:
                return False
            stage_row = session.execute(
                select(DailyPipelineStageRun)
                .where(
                    DailyPipelineStageRun.pipeline_run_id
                    == int(pipeline_run_id),
                    DailyPipelineStageRun.market_date
                    == normalized_market_date,
                    DailyPipelineStageRun.stage_id == stage_id,
                    DailyPipelineStageRun.status.in_(
                        ACTIVE_DAILY_PIPELINE_STATUSES
                    ),
                )
                .with_for_update()
            ).scalar_one_or_none()
            if stage_row is None:
                return False
            run_row.updated_at = now
            stage_row.updated_at = now
            return True

    def finish_stage(
        self,
        *,
        pipeline_run_id: int,
        stage_id: str,
        market_date: str | date,
        status: str,
        processed: Any = None,
        total: Any = None,
        succeeded: Any = None,
        failed: Any = None,
        current_step: str | None = None,
        current_activity: str | None = None,
        error_message: str | None = None,
        source_run_ids: Mapping[str, Any] | None = None,
        details: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        stage = self.update_stage(
            pipeline_run_id=pipeline_run_id,
            stage_id=stage_id,
            market_date=market_date,
            status=status,
            processed=processed,
            total=total,
            succeeded=succeeded,
            failed=failed,
            remaining=None,
            current_step=current_step,
            current_activity=current_activity,
            error_message=error_message,
            source_run_ids=source_run_ids,
            details=details,
            completed_at=_utcnow(),
            recompute_remaining=True,
        )
        _log_stage_transition('finish', stage)
        return stage

    @_publish_live_run
    def finish_run(
        self,
        *,
        pipeline_run_id: int,
        status: str,
        error_message: str | None = None,
        run_metadata: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        now = _utcnow()
        with session_scope(
            statement_timeout_ms=DAILY_PIPELINE_STATE_WRITE_TIMEOUT_MS
        ) as session:
            row = session.execute(
                select(DailyPipelineRun)
                .where(DailyPipelineRun.id == int(pipeline_run_id))
                .with_for_update()
            ).scalar_one_or_none()
            if row is None:
                raise ValueError(f'daily pipeline run not found: {pipeline_run_id}')
            requested_status = str(status or 'completed')
            if row.status not in ACTIVE_DAILY_PIPELINE_STATUSES:
                if row.status == requested_status:
                    stage_rows = list(
                        session.execute(
                            select(DailyPipelineStageRun)
                            .where(
                                DailyPipelineStageRun.pipeline_run_id
                                == int(pipeline_run_id)
                            )
                            .order_by(DailyPipelineStageRun.id.asc())
                            .with_for_update()
                        ).scalars()
                    )
                    repaired_count = 0
                    if requested_status in TERMINAL_DAILY_PIPELINE_STATUSES:
                        repaired_count = self._interrupt_running_child_stages(
                            parent_row=row,
                            stage_rows=stage_rows,
                            now=now,
                            preserve_updated_at=True,
                        )
                    if repaired_count:
                        session.flush()
                    return self._serialize_run(row, stage_rows)
                raise ValueError(
                    f'daily pipeline run is not active: {pipeline_run_id} ({row.status})'
                )
            metadata = dict(row.run_metadata or {})
            if run_metadata:
                metadata.update(dict(run_metadata))
            row.status = requested_status
            row.error_message = error_message
            row.completed_at = now
            row.updated_at = now
            row.run_metadata = metadata
            stage_rows = list(
                session.execute(
                    select(DailyPipelineStageRun)
                    .where(DailyPipelineStageRun.pipeline_run_id == int(pipeline_run_id))
                    .order_by(DailyPipelineStageRun.id.asc())
                    .with_for_update()
                ).scalars()
            )
            if requested_status in TERMINAL_DAILY_PIPELINE_STATUSES:
                self._interrupt_running_child_stages(
                    parent_row=row,
                    stage_rows=stage_rows,
                    now=now,
                    preserve_updated_at=False,
                )
            session.flush()
            run_payload = self._serialize_run(row, stage_rows)
        _log_run_finish(run_payload)
        return run_payload

    def reconcile_terminal_parent_running_stages(
        self,
        *,
        expected_orphans: Mapping[int, tuple[str, str]],
        expected_orphan_count: int,
        apply: bool = False,
        preserve_historical_updated_at: bool = True,
    ) -> dict[str, Any]:
        """Repair one reviewed terminal-parent/running-child incident set.

        The global orphan set must match the supplied manifest exactly. This
        keeps the internal operation fail-closed if production state changes
        between review and execution.
        """

        normalized_expected = {
            int(parent_id): (
                str(parent_status).strip().lower(),
                str(stage_id).strip(),
            )
            for parent_id, (parent_status, stage_id) in expected_orphans.items()
        }
        normalized_expected_count = int(expected_orphan_count)
        if not normalized_expected:
            raise ValueError('expected terminal-child repair manifest is empty')
        if normalized_expected_count != len(normalized_expected):
            raise ValueError(
                'expected orphan count must equal the exact parent manifest size'
            )
        if any(
            parent_status not in TERMINAL_DAILY_PIPELINE_STATUSES
            or not stage_id
            for parent_status, stage_id in normalized_expected.values()
        ):
            raise ValueError('expected terminal-child repair manifest is invalid')

        now = _utcnow()
        expected_parent_ids = tuple(sorted(normalized_expected))

        def _orphan_statement():
            return (
                select(DailyPipelineRun, DailyPipelineStageRun)
                .join(
                    DailyPipelineStageRun,
                    DailyPipelineStageRun.pipeline_run_id
                    == DailyPipelineRun.id,
                )
                .where(
                    DailyPipelineRun.status.in_(
                        TERMINAL_DAILY_PIPELINE_STATUSES
                    ),
                    DailyPipelineStageRun.status.in_(
                        ACTIVE_DAILY_PIPELINE_STATUSES
                    ),
                )
                .order_by(
                    DailyPipelineRun.id.asc(),
                    DailyPipelineStageRun.id.asc(),
                )
                .with_for_update()
            )

        with session_scope(
            statement_timeout_ms=DAILY_PIPELINE_STATE_WRITE_TIMEOUT_MS,
            lock_timeout_ms=DAILY_PIPELINE_HEARTBEAT_LOCK_TIMEOUT_MS,
            isolated_connection=True,
        ) as session:
            parent_rows = list(
                session.execute(
                    select(DailyPipelineRun)
                    .where(DailyPipelineRun.id.in_(expected_parent_ids))
                    .order_by(DailyPipelineRun.id.asc())
                    .with_for_update()
                ).scalars()
            )
            orphan_rows = list(session.execute(_orphan_statement()).all())
            scoped_stage_rows = list(
                session.execute(
                    select(DailyPipelineStageRun)
                    .where(
                        DailyPipelineStageRun.pipeline_run_id.in_(
                            expected_parent_ids
                        )
                    )
                    .order_by(DailyPipelineStageRun.id.asc())
                    .with_for_update()
                ).scalars()
            )

            actual_parent_ids = sorted(int(row.id) for row in parent_rows)
            actual_manifest = sorted(
                (
                    int(parent_row.id),
                    str(parent_row.status),
                    str(stage_row.stage_id),
                )
                for parent_row, stage_row in orphan_rows
            )
            expected_manifest = sorted(
                (
                    parent_id,
                    parent_status,
                    stage_id,
                )
                for parent_id, (parent_status, stage_id) in normalized_expected.items()
            )
            parent_statuses_match = all(
                normalized_expected.get(int(row.id), ('', ''))[0]
                == str(row.status)
                for row in parent_rows
            )
            parent_completed_at_present = all(
                row.completed_at is not None for row in parent_rows
            )
            invariants = {
                'parent_ids_match': actual_parent_ids
                == list(expected_parent_ids),
                'parent_statuses_match': parent_statuses_match,
                'parent_completed_at_present': parent_completed_at_present,
                'orphan_count_matches': len(orphan_rows)
                == normalized_expected_count,
                'orphan_manifest_matches': actual_manifest
                == expected_manifest,
            }

            audited_stage_rows: list[
                tuple[DailyPipelineStageRun, Mapping[str, Any]]
            ] = []
            for stage_row in scoped_stage_rows:
                audit = (
                    (stage_row.details or {}).get(
                        'terminal_parent_reconciliation'
                    )
                    or {}
                )
                if (
                    stage_row.status == 'interrupted'
                    and isinstance(audit, Mapping)
                    and str(audit.get('schema_version') or '')
                    == 'terminal_parent_running_stage_reconciliation_v1'
                ):
                    audited_stage_rows.append((stage_row, audit))
            audited_manifest = sorted(
                (
                    int(stage_row.pipeline_run_id),
                    str(audit.get('parent_status') or ''),
                    str(stage_row.stage_id),
                )
                for stage_row, audit in audited_stage_rows
            )
            already_applied_invariants = {
                'parent_ids_match': invariants['parent_ids_match'],
                'parent_statuses_match': invariants[
                    'parent_statuses_match'
                ],
                'parent_completed_at_present': invariants[
                    'parent_completed_at_present'
                ],
                'no_pending_orphans': not orphan_rows,
                'repair_marker_count_matches': len(audited_stage_rows)
                == normalized_expected_count,
                'repair_marker_manifest_matches': audited_manifest
                == expected_manifest,
            }
            if all(already_applied_invariants.values()):
                return {
                    'status': 'already_applied',
                    'dry_run': not apply,
                    'expected_parent_ids': list(expected_parent_ids),
                    'expected_orphan_count': normalized_expected_count,
                    'actual_orphan_count': 0,
                    'invariants': already_applied_invariants,
                    'repaired_stage_run_ids': sorted(
                        int(stage_row.id)
                        for stage_row, _audit in audited_stage_rows
                    ),
                }

            if not all(invariants.values()):
                return {
                    'status': 'blocked',
                    'reason': 'terminal_child_repair_manifest_mismatch',
                    'dry_run': not apply,
                    'expected_parent_ids': list(expected_parent_ids),
                    'actual_parent_ids': actual_parent_ids,
                    'expected_orphan_count': normalized_expected_count,
                    'actual_orphan_count': len(orphan_rows),
                    'expected_manifest': expected_manifest,
                    'actual_manifest': actual_manifest,
                    'invariants': invariants,
                    'repaired_stage_run_ids': [],
                }

            if not apply:
                return {
                    'status': 'ready',
                    'dry_run': True,
                    'expected_parent_ids': list(expected_parent_ids),
                    'expected_orphan_count': normalized_expected_count,
                    'actual_orphan_count': len(orphan_rows),
                    'expected_manifest': expected_manifest,
                    'actual_manifest': actual_manifest,
                    'invariants': invariants,
                    'repaired_stage_run_ids': [],
                }

            repaired_stage_run_ids: list[int] = []
            for parent_row, stage_row in orphan_rows:
                repaired_stage_run_ids.append(int(stage_row.id))
                self._interrupt_running_child_stages(
                    parent_row=parent_row,
                    stage_rows=[stage_row],
                    now=now,
                    preserve_updated_at=preserve_historical_updated_at,
                )
            session.flush()
            remaining_orphans = list(
                session.execute(_orphan_statement()).all()
            )
            if remaining_orphans:
                session.rollback()
                return {
                    'status': 'blocked',
                    'reason': 'terminal_child_repair_postcondition_failed',
                    'dry_run': False,
                    'expected_parent_ids': list(expected_parent_ids),
                    'expected_orphan_count': normalized_expected_count,
                    'actual_orphan_count': len(remaining_orphans),
                    'invariants': invariants,
                    'repaired_stage_run_ids': [],
                }
            return {
                'status': 'completed',
                'dry_run': False,
                'expected_parent_ids': list(expected_parent_ids),
                'expected_orphan_count': normalized_expected_count,
                'actual_orphan_count': 0,
                'invariants': invariants,
                'repaired_stage_run_ids': sorted(repaired_stage_run_ids),
            }

    def get_run(self, *, pipeline_run_id: int) -> dict[str, Any] | None:
        """Read one linked run without a newer context hiding its authority."""

        with session_scope() as session:
            row = session.get(DailyPipelineRun, pipeline_run_id)
            if row is None:
                return None
            stages = list(session.execute(
                select(DailyPipelineStageRun)
                .where(DailyPipelineStageRun.pipeline_run_id == row.id)
                .order_by(DailyPipelineStageRun.id.asc())
            ).scalars())
            return self._serialize_run(row, stages)

    def get_latest_run(
        self,
        *,
        market_date: str | date | None,
    ) -> dict[str, Any] | None:
        with session_scope() as session:
            statement = select(DailyPipelineRun)
            if market_date is not None:
                statement = statement.where(
                    DailyPipelineRun.market_date == _normalize_market_date(market_date)
                )
            row = session.execute(
                statement
                .order_by(
                    DailyPipelineRun.market_date.desc(),
                    DailyPipelineRun.started_at.desc(),
                    DailyPipelineRun.id.desc(),
                )
                .limit(1)
            ).scalar_one_or_none()
            if row is None:
                return None
            stage_rows = list(
                session.execute(
                    select(DailyPipelineStageRun)
                    .where(DailyPipelineStageRun.pipeline_run_id == row.id)
                    .order_by(DailyPipelineStageRun.id.asc())
                ).scalars()
            )
            return self._serialize_run(row, stage_rows)

    def get_latest_run_for_context(
        self,
        *,
        market_date: str | date,
        triggers: Sequence[str] = (),
        entrypoints: Sequence[str] = (),
        search_limit: int = 100,
    ) -> dict[str, Any] | None:
        """Return the newest run produced by one of the requested entry points.

        A market date can also have manual or operations runs.  Those must not
        hide a failed automatic EOD continuation, so context matching happens
        before the associated stage rows are loaded.
        """

        normalized_market_date = _normalize_market_date(market_date)
        normalized_triggers = {str(item).strip() for item in triggers if str(item).strip()}
        normalized_entrypoints = {
            str(item).strip() for item in entrypoints if str(item).strip()
        }
        if not normalized_triggers and not normalized_entrypoints:
            raise ValueError('At least one trigger or entrypoint is required.')

        with session_scope() as session:
            context_filters = []
            if normalized_triggers:
                context_filters.append(
                    DailyPipelineRun.trigger.in_(sorted(normalized_triggers))
                )
            if normalized_entrypoints:
                context_filters.append(
                    DailyPipelineRun.run_metadata['entrypoint'].as_string().in_(
                        sorted(normalized_entrypoints)
                    )
                )
            rows = list(
                session.execute(
                    select(DailyPipelineRun)
                    .where(DailyPipelineRun.market_date == normalized_market_date)
                    .where(or_(*context_filters))
                    .order_by(DailyPipelineRun.started_at.desc(), DailyPipelineRun.id.desc())
                    .limit(max(1, int(search_limit)))
                ).scalars()
            )
            row = next(
                (
                    item
                    for item in rows
                    if item.trigger in normalized_triggers
                    or str((item.run_metadata or {}).get('entrypoint') or '').strip()
                    in normalized_entrypoints
                ),
                None,
            )
            if row is None:
                return None
            stage_rows = list(
                session.execute(
                    select(DailyPipelineStageRun)
                    .where(DailyPipelineStageRun.pipeline_run_id == row.id)
                    .order_by(DailyPipelineStageRun.id.asc())
                ).scalars()
            )
            return self._serialize_run(row, stage_rows)

    def count_runs(
        self,
        *,
        market_date: str | date,
        trigger: str,
        reused_eod_collection_run_id: int | None = None,
    ) -> int:
        normalized_market_date = _normalize_market_date(market_date)
        normalized_trigger = str(trigger or '').strip()
        if not normalized_trigger:
            raise ValueError('trigger is required when counting daily pipeline runs')
        filters = [
            DailyPipelineRun.market_date == normalized_market_date,
            DailyPipelineRun.trigger == normalized_trigger,
        ]
        if reused_eod_collection_run_id is not None:
            normalized_eod_run_id = int(reused_eod_collection_run_id)
            if normalized_eod_run_id <= 0:
                raise ValueError(
                    'reused_eod_collection_run_id must be greater than zero'
                )
            # Recovery budgets belong to one exact provider-run lineage.
            # Rows without this explicit link are intentionally excluded;
            # inferring legacy ownership by date could exhaust a newer run.
            filters.append(
                DailyPipelineRun.run_metadata[
                    'reused_eod_collection_run_id'
                ].as_integer()
                == normalized_eod_run_id
            )
        with session_scope() as session:
            run_ids = session.execute(
                select(DailyPipelineRun.id).where(*filters)
            ).scalars()
            return sum(1 for _ in run_ids)

    def list_prior_followup_runs_for_lineage(
        self,
        *,
        market_date: str | date,
        reused_eod_collection_run_id: int,
        before_pipeline_run_id: int,
        limit: int = 8,
        order_by_id_desc: bool = False,
    ) -> list[dict[str, Any]]:
        """Load a bounded prior recovery chain for one exact EOD lineage."""

        normalized_market_date = _normalize_market_date(market_date)
        normalized_eod_run_id = int(reused_eod_collection_run_id)
        normalized_before_run_id = int(before_pipeline_run_id)
        if normalized_eod_run_id <= 0 or normalized_before_run_id <= 0:
            raise ValueError('lineage and pipeline run ids must be positive')

        with session_scope() as session:
            ordering = (
                (DailyPipelineRun.id.desc(),)
                if order_by_id_desc
                else (
                    DailyPipelineRun.started_at.desc(),
                    DailyPipelineRun.id.desc(),
                )
            )
            rows = list(
                session.execute(
                    select(DailyPipelineRun)
                    .where(
                        DailyPipelineRun.market_date
                        == normalized_market_date,
                        DailyPipelineRun.trigger
                        == 'auto_eod_followup_resume',
                        DailyPipelineRun.id < normalized_before_run_id,
                        DailyPipelineRun.run_metadata[
                            'reused_eod_collection_run_id'
                        ].as_integer()
                        == normalized_eod_run_id,
                    )
                    .order_by(*ordering)
                    .limit(max(1, min(int(limit), 8)))
                ).scalars()
            )
            serialized: list[dict[str, Any]] = []
            for row in rows:
                stage_rows = list(
                    session.execute(
                        select(DailyPipelineStageRun)
                        .where(
                            DailyPipelineStageRun.pipeline_run_id
                            == row.id
                        )
                        .order_by(DailyPipelineStageRun.id.asc())
                    ).scalars()
                )
                serialized.append(self._serialize_run(row, stage_rows))
            return serialized

    def claim_summary_cutoff_contract_repair_resume(
        self,
        *,
        pipeline_run_id: int,
        market_date: str | date,
        reused_eod_collection_run_id: int,
    ) -> dict[str, Any]:
        """Reclaim the marked sixth repair only while it has zero work."""

        normalized_pipeline_run_id = int(pipeline_run_id)
        normalized_eod_run_id = int(reused_eod_collection_run_id)
        normalized_market_date = _normalize_market_date(market_date)

        def reject(reason: str, **extra: Any) -> dict[str, Any]:
            return {
                'claimed': False,
                'pipeline_run_id': normalized_pipeline_run_id,
                'reason': reason,
                **extra,
            }

        if normalized_pipeline_run_id <= 0 or normalized_eod_run_id <= 0:
            return reject('cutoff_contract_repair_identity_invalid')

        now = _utcnow()
        with session_scope(
            statement_timeout_ms=DAILY_PIPELINE_STATE_WRITE_TIMEOUT_MS
        ) as session:
            session.execute(
                text('SELECT pg_advisory_xact_lock(:source_key, :trade_key)'),
                {
                    'source_key': 20_001,
                    'trade_key': int(
                        normalized_market_date.strftime('%Y%m%d')
                    ),
                },
            )
            run_row = session.execute(
                select(DailyPipelineRun)
                .where(DailyPipelineRun.id == normalized_pipeline_run_id)
                .with_for_update()
            ).scalar_one_or_none()
            if run_row is None:
                return reject('pipeline_run_not_found')
            if (
                run_row.market_date != normalized_market_date
                or str(run_row.trigger or '').strip()
                != 'auto_eod_followup_resume'
            ):
                return reject('cutoff_contract_repair_context_mismatch')

            metadata = (
                dict(run_row.run_metadata)
                if isinstance(run_row.run_metadata, Mapping)
                else {}
            )
            try:
                persisted_eod_run_id = int(
                    metadata.get('reused_eod_collection_run_id') or 0
                )
            except (TypeError, ValueError):
                persisted_eod_run_id = 0
            if persisted_eod_run_id != normalized_eod_run_id:
                return reject('eod_lineage_mismatch')

            eod_run = session.get(
                EODCollectionRun,
                normalized_eod_run_id,
                with_for_update=True,
            )
            if not (
                eod_run is not None
                and str(eod_run.market or '').strip().upper() == 'KRX'
                and str(eod_run.source or '').strip().lower() == 'pykrx'
                and eod_run.trade_date == normalized_market_date
            ):
                return reject('eod_lineage_context_mismatch')

            execution_context_error = (
                _summary_cutoff_contract_repair_execution_context_error(
                    metadata,
                    reused_eod_collection_run_id=normalized_eod_run_id,
                )
            )
            if execution_context_error is not None:
                return reject(
                    'cutoff_contract_repair_execution_context_invalid',
                    field=execution_context_error,
                )

            eod_metadata = (
                eod_run.run_metadata
                if isinstance(eod_run.run_metadata, Mapping)
                else {}
            )
            eod_stage_progress = (
                eod_metadata.get('stage_progress')
                if isinstance(eod_metadata.get('stage_progress'), Mapping)
                else {}
            )
            current_summary_proof = summary_cutoff_proof_from_stage(
                eod_stage_progress.get('agent_feedback_summaries')
            )
            persisted_repair_proof = metadata.get(
                'summary_cutoff_contract_repair_proof'
            )
            if not (
                current_summary_proof is not None
                and isinstance(persisted_repair_proof, Mapping)
                and dict(persisted_repair_proof)
                == current_summary_proof
            ):
                return reject('eod_summary_cutoff_proof_mismatch')

            lineage_rows = list(
                session.execute(
                    select(DailyPipelineRun)
                    .where(
                        DailyPipelineRun.market_date
                        == normalized_market_date,
                        DailyPipelineRun.trigger
                        == 'auto_eod_followup_resume',
                        DailyPipelineRun.run_metadata[
                            'reused_eod_collection_run_id'
                        ].as_integer()
                        == normalized_eod_run_id,
                    )
                    .order_by(
                        DailyPipelineRun.started_at.asc(),
                        DailyPipelineRun.id.asc(),
                    )
                    .with_for_update()
                ).scalars()
            )
            lineage_run_ids = [int(row.id) for row in lineage_rows]
            if not (
                len(lineage_run_ids)
                == TERMINAL_CONTINUATION_EXPECTED_LINEAGE_RUN_COUNT
                and lineage_run_ids[-1:] == [normalized_pipeline_run_id]
            ):
                return reject(
                    'cutoff_contract_repair_lineage_mismatch',
                    observed_run_count=len(lineage_run_ids),
                )

            active_rows = list(
                session.execute(
                    select(DailyPipelineRun)
                    .where(
                        DailyPipelineRun.market_date
                        == normalized_market_date,
                        DailyPipelineRun.status.in_(
                            ACTIVE_DAILY_PIPELINE_STATUSES
                        ),
                        DailyPipelineRun.id != normalized_pipeline_run_id,
                    )
                    .with_for_update()
                ).scalars()
            )
            if active_rows:
                return reject('overlapping_run_already_active')

            status = str(run_row.status or '').strip().lower()
            if status == 'running':
                last_activity_at = _as_utc_datetime(
                    run_row.updated_at or run_row.started_at
                )
                stale_after = timedelta(
                    minutes=max(
                        1,
                        int(
                            settings.eod_auto_pykrx_stale_run_minutes or 30
                        ),
                    )
                )
                if (
                    last_activity_at is None
                    or now - last_activity_at < stale_after
                ):
                    return reject(
                        'cutoff_contract_repair_still_active',
                        status=status,
                    )

            stage_rows = list(
                session.execute(
                    select(DailyPipelineStageRun)
                    .where(
                        DailyPipelineStageRun.pipeline_run_id
                        == normalized_pipeline_run_id
                    )
                    .order_by(DailyPipelineStageRun.id.asc())
                    .with_for_update()
                ).scalars()
            )
            serialized_stages = {
                str(stage.stage_id or '').strip(): self._serialize_stage(
                    stage
                )
                for stage in stage_rows
                if str(stage.stage_id or '').strip()
            }
            if not is_resumable_summary_cutoff_contract_repair(
                {
                    'id': run_row.id,
                    'trigger': run_row.trigger,
                    'status': run_row.status,
                    'current_stage': run_row.current_stage,
                    'run_metadata': metadata,
                    'stages': serialized_stages,
                }
            ):
                return reject(
                    'cutoff_contract_repair_progress_invalid',
                    status=status,
                )
            persisted_repair_stage_ids = (
                resolved_cutoff_repair_stage_ids(
                    metadata.get('resolved_stages')
                )
            )
            if persisted_repair_stage_ids is None:
                return reject(
                    'cutoff_contract_repair_stage_contract_invalid',
                    status=status,
                )

            repair_proof = dict(
                metadata['summary_cutoff_contract_repair_proof']
            )
            repair_source_run_id = str(
                repair_proof.get('source_run_id') or ''
            ).strip()
            repair_scope_mode = str(
                repair_proof.get('feedback_scope_mode') or ''
            ).strip()
            cutoff_resolution = _resolve_terminal_summary_knowledge_cutoff(
                market_date=normalized_market_date,
                source_run_id=repair_source_run_id,
                feedback_scope_mode=repair_scope_mode,
                requested_symbols=repair_proof.get('requested_symbols'),
                fs_div=str(metadata.get('fs_div') or ''),
                source_run_session=session,
            )
            compact_cutoff_resolution = {
                'ready': cutoff_resolution.get('ready') is True,
                'reason': cutoff_resolution.get('reason'),
                'knowledge_cutoff_at': cutoff_resolution.get(
                    'knowledge_cutoff_at'
                ),
                'source_run_id': cutoff_resolution.get('source_run_id'),
                'feedback_scope_mode': cutoff_resolution.get(
                    'feedback_scope_mode'
                ),
                'requested_symbols': cutoff_resolution.get(
                    'requested_symbols'
                ),
                'completed_scope_proof': cutoff_resolution.get(
                    'completed_scope_proof'
                ),
            }
            if not compact_cutoff_resolution['ready']:
                return reject(
                    'summary_knowledge_cutoff_unavailable',
                    status=status,
                    knowledge_cutoff_resolution={
                        key: value
                        for key, value in compact_cutoff_resolution.items()
                        if key != 'knowledge_cutoff_at'
                    },
                )
            resolved_proof_symbols = compact_cutoff_resolution[
                'requested_symbols'
            ]
            resolved_cutoff_at = compact_cutoff_resolution[
                'knowledge_cutoff_at'
            ]
            if not (
                compact_cutoff_resolution['source_run_id']
                == repair_source_run_id
                and isinstance(resolved_cutoff_at, datetime)
                and resolved_cutoff_at.tzinfo is not None
                and resolved_cutoff_at.utcoffset() is not None
                and compact_cutoff_resolution['feedback_scope_mode']
                == repair_scope_mode
                and isinstance(resolved_proof_symbols, list)
                and resolved_proof_symbols
                and resolved_proof_symbols
                == normalize_symbol_codes(resolved_proof_symbols)
            ):
                return reject(
                    'summary_knowledge_cutoff_proof_mismatch',
                    status=status,
                )
            parent_symbols = metadata.get('symbols')
            if not completed_summary_scope_matches_parent(
                feedback_scope_mode=repair_scope_mode,
                completed_symbols=resolved_proof_symbols,
                completed_scope_proof=compact_cutoff_resolution.get(
                    'completed_scope_proof'
                ),
                parent_symbols=parent_symbols,
            ):
                return reject(
                    'summary_symbol_scope_mismatch',
                    status=status,
                )
            metadata.update(
                {
                    'summary_cutoff_contract_repair_resume_count': 1,
                    'summary_cutoff_contract_repair_resumed_at': (
                        now.isoformat()
                    ),
                    'summary_cutoff_contract_repair_resumed_from_status': (
                        status
                    ),
                    'requested_stages': list(CUTOFF_REPAIR_STAGE_IDS),
                    'resolved_stages': list(CUTOFF_REPAIR_STAGE_IDS),
                    'stage_statuses': {
                        stage_id: 'pending'
                        for stage_id in CUTOFF_REPAIR_STAGE_IDS
                    },
                    'resumable': True,
                }
            )
            for stage_row in stage_rows:
                stage_row.status = 'pending'
                stage_row.processed = 0
                stage_row.total = 0
                stage_row.succeeded = 0
                stage_row.failed = 0
                stage_row.remaining = 0
                stage_row.current_step = 'cutoff_contract_repair_pending'
                stage_row.current_activity = (
                    'Pending exact summary cutoff contract repair'
                )
                stage_row.current_symbol = None
                stage_row.current_period = None
                stage_row.started_at = now
                stage_row.completed_at = None
                stage_row.error_message = None
                stage_row.source_run_ids = {}
                stage_row.details = {}
                stage_row.updated_at = now

            run_row.status = 'running'
            run_row.current_stage = CUTOFF_REPAIR_STAGE_IDS[0]
            run_row.completed_at = None
            run_row.error_message = None
            run_row.updated_at = now
            run_row.run_metadata = metadata
            session.flush()
            return {
                'claimed': True,
                'resumed': True,
                'reason': 'cutoff_contract_repair_reclaimed',
                'pipeline_run_id': normalized_pipeline_run_id,
                'summary_cutoff_proof': repair_proof,
                'pipeline_run': self._serialize_run(
                    run_row,
                    stage_rows,
                ),
                'knowledge_cutoff_resolution': compact_cutoff_resolution,
            }

    def claim_same_day_intraday_watch_rearm_resume(
        self,
        *,
        pipeline_run_id: int,
        market_date: str | date,
        reused_eod_collection_run_id: int,
        target_trade_date: str | date,
        expected_summary_cutoff_proof: Mapping[str, Any],
    ) -> dict[str, Any]:
        """Reclaim only the unfinished tail after a durable signal decision.

        The EOD marker authorizes no new decision pass.  This claim therefore
        preserves the completed signal row and resets only the first unfinished
        execution-plan stage plus its untouched tail in the same pipeline run.
        """

        normalized_pipeline_run_id = int(pipeline_run_id)
        normalized_eod_run_id = int(reused_eod_collection_run_id)
        normalized_market_date = _normalize_market_date(market_date)
        normalized_target_trade_date = _normalize_market_date(
            target_trade_date
        )

        def reject(rejection_reason: str, **extra: Any) -> dict[str, Any]:
            return {
                'claimed': False,
                'pipeline_run_id': normalized_pipeline_run_id,
                'reason': rejection_reason,
                **extra,
            }

        if min(normalized_pipeline_run_id, normalized_eod_run_id) <= 0:
            return reject('invalid_rearm_resume_identity')
        if not isinstance(expected_summary_cutoff_proof, Mapping):
            return reject('summary_cutoff_proof_unavailable')
        expected_proof = dict(expected_summary_cutoff_proof)
        now = _utcnow()

        with session_scope(
            statement_timeout_ms=DAILY_PIPELINE_STATE_WRITE_TIMEOUT_MS
        ) as session:
            session.execute(
                text('SELECT pg_advisory_xact_lock(:source_key, :trade_key)'),
                {
                    'source_key': 20_001,
                    'trade_key': int(
                        normalized_market_date.strftime('%Y%m%d')
                    ),
                },
            )
            run_row = session.execute(
                select(DailyPipelineRun)
                .where(DailyPipelineRun.id == normalized_pipeline_run_id)
                .with_for_update()
            ).scalar_one_or_none()
            if run_row is None:
                return reject('pipeline_run_not_found')

            metadata = (
                dict(run_row.run_metadata)
                if isinstance(run_row.run_metadata, Mapping)
                else {}
            )
            interruption_reason = str(
                metadata.get('interrupted_reason') or ''
            ).strip()
            if not (
                run_row.market_date == normalized_market_date
                and str(run_row.trigger or '').strip()
                == 'auto_eod_followup_resume'
                and str(run_row.status or '').strip().lower()
                == 'interrupted'
                and tuple(metadata.get('resolved_stages') or ())
                == AUTO_PITR_INTRADAY_WATCH_RECOVERY_STAGE_ORDER
                and str(metadata.get('resume_from_stage') or '').strip()
                == AUTO_PITR_INTRADAY_WATCH_RECOVERY_STAGE_ORDER[0]
                and str(metadata.get('entrypoint') or '').strip()
                == 'daily_pipeline_stage_service.run'
                and _as_int(metadata.get('reused_eod_collection_run_id'))
                == normalized_eod_run_id
                and metadata.get('point_in_time_recovery') is True
                and metadata.get('force') is False
                and metadata.get('reuse_existing_feedback') is True
                and metadata.get('allow_expired_analysis_replay') is False
                and metadata.get(
                    'same_day_intraday_watch_continuation_admitted'
                ) is True
                and metadata.get('resumable') is True
                and isinstance(metadata.get('markets'), list)
                and bool(metadata.get('markets'))
                and all(
                    isinstance(market, str) and market.strip()
                    for market in metadata['markets']
                )
                and str(metadata.get('fs_div') or '').strip().upper()
                in {'CFS', 'OFS'}
                and interruption_reason
                and _parse_utc_datetime(metadata.get('interrupted_at'))
                is not None
                and str(run_row.error_message or '').strip()
                == interruption_reason
            ):
                return reject('rearm_resume_parent_contract_mismatch')

            current_proof = _intraday_summary_cutoff_proof(metadata)
            if current_proof is None or current_proof != expected_proof:
                return reject('summary_cutoff_proof_mismatch')

            eod_run = session.get(EODCollectionRun, normalized_eod_run_id)
            if eod_run is not None:
                session.refresh(eod_run, with_for_update=True)
            if not (
                eod_run is not None
                and str(eod_run.market or '').strip().upper() == 'KRX'
                and str(eod_run.source or '').strip().lower() == 'pykrx'
                and eod_run.trade_date == normalized_market_date
            ):
                return reject('eod_lineage_context_mismatch')
            eod_metadata = (
                eod_run.run_metadata
                if isinstance(eod_run.run_metadata, Mapping)
                else {}
            )
            marker = pending_same_day_intraday_watch_rearm_marker(
                eod_metadata.get(SAME_DAY_INTRADAY_WATCH_REARM_METADATA_KEY),
                target_trade_date=normalized_target_trade_date,
            )
            if marker is None:
                return reject('same_day_rearm_marker_invalid')

            lineage_rows = list(
                session.execute(
                    select(DailyPipelineRun)
                    .where(
                        DailyPipelineRun.market_date
                        == normalized_market_date,
                        DailyPipelineRun.trigger
                        == 'auto_eod_followup_resume',
                        DailyPipelineRun.run_metadata[
                            'reused_eod_collection_run_id'
                        ].as_integer()
                        == normalized_eod_run_id,
                    )
                    .order_by(
                        DailyPipelineRun.started_at.asc(),
                        DailyPipelineRun.id.asc(),
                    )
                    .with_for_update()
                ).scalars()
            )
            lineage_by_id = {int(row.id): row for row in lineage_rows}
            source_run = lineage_by_id.get(
                int(marker['source_false_skip_run_id'])
            )
            proof_run = lineage_by_id.get(int(marker['proof_pipeline_run_id']))
            ordered_ids = [int(row.id) for row in lineage_rows]
            if not (
                source_run is not None
                and proof_run is not None
                and ordered_ids
                and ordered_ids[-1] == normalized_pipeline_run_id
                and len(ordered_ids)
                <= SAME_DAY_INTRADAY_WATCH_REARM_ATTEMPT_LIMIT
                and int(proof_run.id) < int(source_run.id)
                < normalized_pipeline_run_id
            ):
                return reject(
                    'same_day_rearm_lineage_mismatch',
                    observed_pipeline_run_ids=ordered_ids,
                )
            marker_started_at = _parse_utc_datetime(marker.get('started_at'))
            source_completed_at = _as_utc_datetime(source_run.completed_at)
            current_started_at = _as_utc_datetime(run_row.started_at)
            proof_started_at = getattr(proof_run, 'started_at', None)
            source_started_at = getattr(source_run, 'started_at', None)
            if not (
                isinstance(proof_started_at, datetime)
                and proof_started_at.tzinfo is not None
                and proof_started_at.utcoffset() is not None
                and isinstance(source_started_at, datetime)
                and source_started_at.tzinfo is not None
                and source_started_at.utcoffset() is not None
                and proof_started_at.astimezone(timezone.utc)
                <= source_started_at.astimezone(timezone.utc)
            ):
                return reject('same_day_rearm_proof_chronology_mismatch')
            if not (
                marker_started_at is not None
                and source_completed_at is not None
                and current_started_at is not None
                and source_completed_at <= marker_started_at
                <= current_started_at
            ):
                return reject('same_day_rearm_marker_timeline_mismatch')
            proof_metadata = (
                proof_run.run_metadata
                if isinstance(proof_run.run_metadata, Mapping)
                else {}
            )
            if _intraday_summary_cutoff_proof(proof_metadata) != expected_proof:
                return reject('proof_pipeline_cutoff_mismatch')

            marker_evidence_stage_rows = list(
                session.execute(
                    select(DailyPipelineStageRun)
                    .where(
                        DailyPipelineStageRun.pipeline_run_id.in_(
                            [int(source_run.id), int(proof_run.id)]
                        ),
                        DailyPipelineStageRun.market_date
                        == normalized_market_date,
                    )
                    .order_by(DailyPipelineStageRun.id.asc())
                    .with_for_update()
                ).scalars()
            )
            marker_stages_by_run: dict[int, dict[str, dict[str, Any]]] = {}
            for stage_row in marker_evidence_stage_rows:
                stage_outcome = _stage_row_outcome(stage_row)
                stage_outcome['source_run_ids'] = (
                    dict(stage_row.source_run_ids)
                    if isinstance(stage_row.source_run_ids, Mapping)
                    else {}
                )
                marker_stages_by_run.setdefault(
                    int(stage_row.pipeline_run_id),
                    {},
                )[str(stage_row.stage_id or '').strip()] = stage_outcome

            def marker_pipeline_evidence(
                row: DailyPipelineRun,
            ) -> dict[str, Any]:
                return {
                    'id': int(row.id),
                    'market_date': row.market_date,
                    'trigger': row.trigger,
                    'status': row.status,
                    'current_stage': row.current_stage,
                    'completed_at': row.completed_at,
                    'error_message': row.error_message,
                    'run_metadata': row.run_metadata,
                    'stages': marker_stages_by_run.get(int(row.id), {}),
                }

            if not is_recoverable_same_day_intraday_watch_expiration(
                marker_pipeline_evidence(source_run),
                current_market_date=normalized_target_trade_date,
            ):
                return reject('source_false_skip_evidence_invalid')
            if not is_canonical_same_day_signal_rearm_proof(
                marker_pipeline_evidence(proof_run),
                expected_eod_collection_run_id=normalized_eod_run_id,
            ):
                return reject('proof_pipeline_evidence_invalid')

            active_rows = list(
                session.execute(
                    select(DailyPipelineRun)
                    .where(
                        DailyPipelineRun.market_date
                        == normalized_market_date,
                        DailyPipelineRun.status.in_(
                            ACTIVE_DAILY_PIPELINE_STATUSES
                        ),
                        DailyPipelineRun.id != normalized_pipeline_run_id,
                    )
                    .with_for_update()
                ).scalars()
            )
            if active_rows:
                return reject(
                    'overlapping_run_already_active',
                    active_pipeline_run_ids=[
                        int(active_row.id) for active_row in active_rows
                    ],
                )

            stage_rows = list(
                session.execute(
                    select(DailyPipelineStageRun)
                    .where(
                        DailyPipelineStageRun.pipeline_run_id
                        == normalized_pipeline_run_id
                    )
                    .order_by(DailyPipelineStageRun.id.asc())
                    .with_for_update()
                ).scalars()
            )
            stage_rows_by_id = {
                str(stage_row.stage_id or '').strip(): stage_row
                for stage_row in stage_rows
            }
            if not (
                stage_rows_by_id
                and set(stage_rows_by_id).issubset(
                    set(AUTO_PITR_INTRADAY_WATCH_RECOVERY_STAGE_ORDER)
                )
                and len(stage_rows_by_id) == len(stage_rows)
                and 'signal_decider' in stage_rows_by_id
            ):
                return reject('resolved_stage_rows_mismatch')

            def satisfied(stage_row: DailyPipelineStageRun) -> bool:
                return bool(
                    daily_pipeline_outcome_is_satisfied(
                        _stage_row_outcome(stage_row)
                    )
                    and stage_row.completed_at is not None
                    and not str(stage_row.error_message or '').strip()
                )

            signal_row = stage_rows_by_id['signal_decider']
            signal_sources = (
                signal_row.source_run_ids
                if isinstance(signal_row.source_run_ids, Mapping)
                else {}
            )
            if not (
                satisfied(signal_row)
                and str(
                    signal_sources.get('agent_feedback_run_id')
                    or signal_sources.get('run_id')
                    or ''
                ).strip()
            ):
                return reject('completed_signal_evidence_invalid')

            satisfied_prefix: list[str] = []
            for stage_id in AUTO_PITR_INTRADAY_WATCH_RECOVERY_STAGE_ORDER:
                stage_row = stage_rows_by_id.get(stage_id)
                if stage_row is None or not satisfied(stage_row):
                    break
                satisfied_prefix.append(stage_id)
            if len(satisfied_prefix) == len(
                AUTO_PITR_INTRADAY_WATCH_RECOVERY_STAGE_ORDER
            ):
                return reject('same_day_rearm_suffix_already_satisfied')
            first_unfinished_index = len(satisfied_prefix)
            if first_unfinished_index == 0:
                return reject('completed_signal_evidence_invalid')
            first_unfinished_stage = (
                AUTO_PITR_INTRADAY_WATCH_RECOVERY_STAGE_ORDER[
                    first_unfinished_index
                ]
            )

            def untouched_pending(stage_row: DailyPipelineStageRun) -> bool:
                return bool(
                    str(stage_row.status or '').strip().lower() == 'pending'
                    and all(
                        _as_int(getattr(stage_row, field, 0)) == 0
                        for field in (
                            'processed',
                            'total',
                            'succeeded',
                            'failed',
                            'remaining',
                        )
                    )
                    and stage_row.completed_at is None
                    and not str(stage_row.error_message or '').strip()
                    and isinstance(stage_row.source_run_ids, Mapping)
                    and not stage_row.source_run_ids
                )

            first_row = stage_rows_by_id.get(first_unfinished_stage)
            first_status = (
                str(first_row.status or '').strip().lower()
                if first_row is not None
                else 'absent'
            )
            current_stage = str(run_row.current_stage or '').strip()
            if first_status == 'absent':
                first_is_valid = current_stage in {
                    first_unfinished_stage,
                    satisfied_prefix[-1],
                }
            elif first_status == 'pending':
                first_is_valid = bool(
                    untouched_pending(first_row)
                    and current_stage
                    in {first_unfinished_stage, satisfied_prefix[-1]}
                )
            elif first_status == 'interrupted':
                details = (
                    first_row.details
                    if isinstance(first_row.details, Mapping)
                    else {}
                )
                first_is_valid = bool(
                    current_stage == first_unfinished_stage
                    and str(first_row.current_step or '').strip()
                    == 'core_restart_interrupted'
                    and first_row.completed_at is not None
                    and str(first_row.error_message or '').strip()
                    == interruption_reason
                    and details.get('resumable') is True
                    and str(details.get('interrupted_reason') or '').strip()
                    == interruption_reason
                )
            else:
                first_is_valid = False
            untouched_tail = all(
                stage_id not in stage_rows_by_id
                or untouched_pending(stage_rows_by_id[stage_id])
                for stage_id in AUTO_PITR_INTRADAY_WATCH_RECOVERY_STAGE_ORDER[
                    first_unfinished_index + 1 :
                ]
            )
            if not first_is_valid or not untouched_tail:
                return reject(
                    'same_day_rearm_stage_progress_invalid',
                    first_unfinished_stage=first_unfinished_stage,
                    first_unfinished_status=first_status,
                )

            persisted_stage_outcomes = {
                stage_id: self._serialize_stage(stage_rows_by_id[stage_id])
                for stage_id in satisfied_prefix
            }
            stage_statuses = {
                stage_id: str(stage_rows_by_id[stage_id].status or '')
                .strip()
                .lower()
                for stage_id in satisfied_prefix
            }
            for stage_id in AUTO_PITR_INTRADAY_WATCH_RECOVERY_STAGE_ORDER[
                first_unfinished_index:
            ]:
                stage_row = stage_rows_by_id.get(stage_id)
                stage_statuses[stage_id] = 'pending'
                if stage_row is None:
                    continue
                stage_row.status = 'pending'
                stage_row.processed = 0
                stage_row.total = 0
                stage_row.succeeded = 0
                stage_row.failed = 0
                stage_row.remaining = 0
                stage_row.current_step = (
                    'same_day_intraday_watch_rearm_pending'
                )
                stage_row.current_activity = (
                    f'Pending same-day recovery from {first_unfinished_stage}'
                )
                stage_row.current_symbol = None
                stage_row.current_period = None
                stage_row.started_at = now
                stage_row.updated_at = now
                stage_row.completed_at = None
                stage_row.error_message = None
                stage_row.source_run_ids = {}
                stage_row.details = {}

            metadata.update(
                {
                    'same_day_intraday_watch_rearm_resume_count': (
                        _as_int(
                            metadata.get(
                                'same_day_intraday_watch_rearm_resume_count'
                            )
                        )
                        + 1
                    ),
                    'same_day_intraday_watch_rearm_resumed_at': now.isoformat(),
                    'same_day_intraday_watch_rearm_resume_from_stage': (
                        first_unfinished_stage
                    ),
                    'stage_statuses': stage_statuses,
                    'resumable': True,
                }
            )
            run_row.status = 'running'
            run_row.current_stage = first_unfinished_stage
            run_row.completed_at = None
            run_row.error_message = None
            run_row.updated_at = now
            run_row.run_metadata = metadata
            session.flush()
            return {
                'claimed': True,
                'reason': 'same_day_intraday_watch_rearm_resumed',
                'pipeline_run_id': normalized_pipeline_run_id,
                'resume_from_stage': first_unfinished_stage,
                'pipeline_run': self._serialize_run(run_row, stage_rows),
                'persisted_stage_outcomes': persisted_stage_outcomes,
                'summary_cutoff_proof': current_proof,
            }

    def claim_terminal_continuation(
        self,
        *,
        pipeline_run_id: int,
        market_date: str | date,
        reused_eod_collection_run_id: int,
        resume_from_stage: str = 'agent_feedback_summaries',
        reason: str = 'summary_knowledge_cutoff_repair',
    ) -> dict[str, Any]:
        """Atomically claim the one safe terminal continuation shape.

        This is deliberately narrower than a general-purpose retry. It only
        reopens an automatic EOD follow-up whose summaries completed before a
        decider-only missing-upstream failure, preserving the prior terminal
        evidence before resetting the summary/decision suffix in place.
        """

        normalized_pipeline_run_id = int(pipeline_run_id)
        normalized_eod_run_id = int(reused_eod_collection_run_id)
        if normalized_pipeline_run_id <= 0:
            raise ValueError('pipeline_run_id must be greater than zero')
        if normalized_eod_run_id <= 0:
            raise ValueError(
                'reused_eod_collection_run_id must be greater than zero'
            )
        normalized_market_date = _normalize_market_date(market_date)
        normalized_resume_stage = str(resume_from_stage or '').strip()
        normalized_reason = str(reason or '').strip()

        def reject(rejection_reason: str, **extra: Any) -> dict[str, Any]:
            return {
                'claimed': False,
                'pipeline_run_id': normalized_pipeline_run_id,
                'reason': rejection_reason,
                **extra,
            }

        if normalized_resume_stage != 'agent_feedback_summaries':
            return reject('unsupported_terminal_continuation_stage')
        if normalized_reason != 'summary_knowledge_cutoff_repair':
            return reject('unsupported_terminal_continuation_reason')

        now = _utcnow()
        with session_scope(
            statement_timeout_ms=DAILY_PIPELINE_STATE_WRITE_TIMEOUT_MS
        ) as session:
            # Use the same market-date admission fence as start_run so a new
            # run cannot race this in-place terminal continuation claim.
            session.execute(
                text('SELECT pg_advisory_xact_lock(:source_key, :trade_key)'),
                {
                    'source_key': 20_001,
                    'trade_key': int(
                        normalized_market_date.strftime('%Y%m%d')
                    ),
                },
            )
            run_row = session.execute(
                select(DailyPipelineRun)
                .where(DailyPipelineRun.id == normalized_pipeline_run_id)
                .with_for_update()
            ).scalar_one_or_none()
            if run_row is None:
                return reject('pipeline_run_not_found')

            current_status = str(run_row.status or '').strip().lower()
            if run_row.market_date != normalized_market_date:
                return reject(
                    'market_date_mismatch',
                    status=current_status,
                )
            if str(run_row.trigger or '').strip() != 'auto_eod_followup_resume':
                return reject(
                    'trigger_mismatch',
                    status=current_status,
                )
            metadata = (
                dict(run_row.run_metadata)
                if isinstance(run_row.run_metadata, Mapping)
                else {}
            )
            continuation_suffix = (
                _resolved_terminal_continuation_stage_order(
                    metadata.get('resolved_stages')
                )
            )
            if continuation_suffix is None:
                return reject(
                    'terminal_continuation_suffix_mismatch',
                    status=current_status,
                )
            if (
                current_status in {'running', 'interrupted', 'failed'}
                and _as_int(metadata.get('terminal_continuation_count')) == 1
            ):
                return self._resume_claimed_terminal_continuation_locked(
                    session=session,
                    run_row=run_row,
                    metadata=metadata,
                    now=now,
                    normalized_pipeline_run_id=(
                        normalized_pipeline_run_id
                    ),
                    normalized_market_date=normalized_market_date,
                    normalized_eod_run_id=normalized_eod_run_id,
                    normalized_resume_stage=normalized_resume_stage,
                    normalized_reason=normalized_reason,
                    continuation_suffix=continuation_suffix,
                )
            if current_status != 'blocked':
                return reject(
                    'run_not_eligible_terminal_block',
                    status=current_status,
                )
            if (
                str(run_row.current_stage or '').strip()
                != continuation_suffix[-1]
            ):
                return reject(
                    'terminal_stage_mismatch',
                    status=current_status,
                )

            continuation_marker_keys = {
                'terminal_continuation_count',
                'terminal_continuation_version',
                'terminal_continuation_claimed_at',
                'terminal_continuation_reason',
                'terminal_continuation_evidence',
            }
            if continuation_marker_keys.intersection(metadata):
                return reject(
                    'terminal_continuation_already_claimed',
                    status=current_status,
                )
            execution_context_error = (
                _terminal_continuation_execution_context_error(
                    metadata,
                    reused_eod_collection_run_id=normalized_eod_run_id,
                )
            )
            if execution_context_error == 'entrypoint':
                return reject('entrypoint_mismatch', status=current_status)
            if execution_context_error == 'reused_eod_collection_run_id':
                return reject('eod_lineage_mismatch', status=current_status)
            if execution_context_error is not None:
                return reject(
                    'terminal_continuation_execution_context_invalid',
                    status=current_status,
                    field=execution_context_error,
                )

            raw_symbols = metadata['symbols']

            eod_run = session.get(EODCollectionRun, normalized_eod_run_id)
            if eod_run is None:
                return reject(
                    'eod_lineage_not_found',
                    status=current_status,
                )
            if (
                str(eod_run.market or '').strip().upper() != 'KRX'
                or str(eod_run.source or '').strip().lower() != 'pykrx'
                or eod_run.trade_date != normalized_market_date
            ):
                return reject(
                    'eod_lineage_context_mismatch',
                    status=current_status,
                )

            lineage_rows = list(
                session.execute(
                    select(DailyPipelineRun)
                    .where(
                        DailyPipelineRun.market_date
                        == normalized_market_date,
                        DailyPipelineRun.trigger
                        == 'auto_eod_followup_resume',
                        DailyPipelineRun.run_metadata[
                            'reused_eod_collection_run_id'
                        ].as_integer()
                        == normalized_eod_run_id,
                    )
                    .order_by(
                        DailyPipelineRun.started_at.asc(),
                        DailyPipelineRun.id.asc(),
                    )
                    .with_for_update()
                ).scalars()
            )
            lineage_run_ids = [int(item.id) for item in lineage_rows]
            lineage_run_count = len(lineage_run_ids)
            if (
                lineage_run_count
                != TERMINAL_CONTINUATION_EXPECTED_LINEAGE_RUN_COUNT
            ):
                return reject(
                    'terminal_continuation_lineage_count_mismatch',
                    status=current_status,
                    expected_run_count=(
                        TERMINAL_CONTINUATION_EXPECTED_LINEAGE_RUN_COUNT
                    ),
                    observed_run_count=lineage_run_count,
                )
            target_positions = [
                index + 1
                for index, run_id in enumerate(lineage_run_ids)
                if run_id == normalized_pipeline_run_id
            ]
            if (
                target_positions
                != [TERMINAL_CONTINUATION_EXPECTED_LINEAGE_RUN_COUNT]
                or lineage_run_ids[-1] != normalized_pipeline_run_id
            ):
                return reject(
                    'terminal_continuation_target_not_sixth_latest',
                    status=current_status,
                    target_ordinal=(
                        target_positions[0] if len(target_positions) == 1 else None
                    ),
                    latest_pipeline_run_id=lineage_run_ids[-1],
                )

            lineage_evidence: dict[str, Any] = {
                'reused_eod_collection_run_id': normalized_eod_run_id,
                'expected_run_count': (
                    TERMINAL_CONTINUATION_EXPECTED_LINEAGE_RUN_COUNT
                ),
                'observed_run_count': lineage_run_count,
                'ordered_pipeline_run_ids': lineage_run_ids,
                'target_ordinal': target_positions[0],
                'latest_pipeline_run_id': lineage_run_ids[-1],
            }
            raw_repair_checkpoint_run_id = metadata.get(
                'repair_checkpoint_pipeline_run_id'
            )
            if raw_repair_checkpoint_run_id is not None:
                repair_checkpoint_run_id = _as_int(
                    raw_repair_checkpoint_run_id
                )
                if repair_checkpoint_run_id <= 0:
                    return reject(
                        'repair_checkpoint_provenance_invalid',
                        status=current_status,
                    )
                lineage_evidence['repair_checkpoint_pipeline_run_id'] = (
                    repair_checkpoint_run_id
                )

            active_rows = list(
                session.execute(
                    select(DailyPipelineRun)
                    .where(
                        DailyPipelineRun.market_date
                        == normalized_market_date,
                        DailyPipelineRun.status.in_(
                            ACTIVE_DAILY_PIPELINE_STATUSES
                        ),
                        DailyPipelineRun.id != normalized_pipeline_run_id,
                    )
                    .order_by(
                        DailyPipelineRun.started_at.desc(),
                        DailyPipelineRun.id.desc(),
                    )
                    .with_for_update()
                ).scalars()
            )
            if active_rows:
                return reject(
                    'overlapping_run_already_active',
                    status=current_status,
                    active_pipeline_run_ids=[
                        int(active_row.id) for active_row in active_rows
                    ],
                )

            raw_resolved_stages = metadata.get('resolved_stages')
            if (
                not isinstance(raw_resolved_stages, list)
                or any(
                    not isinstance(stage_id, str) or not stage_id.strip()
                    for stage_id in raw_resolved_stages
                )
            ):
                return reject(
                    'resolved_stages_unavailable',
                    status=current_status,
                )
            resolved_stages = [
                str(stage_id).strip() for stage_id in raw_resolved_stages
            ]
            if (
                len(resolved_stages) != len(set(resolved_stages))
                or tuple(resolved_stages[-len(continuation_suffix) :])
                != continuation_suffix
            ):
                return reject(
                    'terminal_continuation_suffix_mismatch',
                    status=current_status,
                )

            stage_rows = list(
                session.execute(
                    select(DailyPipelineStageRun)
                    .where(
                        DailyPipelineStageRun.pipeline_run_id
                        == normalized_pipeline_run_id
                    )
                    .order_by(DailyPipelineStageRun.id.asc())
                    .with_for_update()
                ).scalars()
            )
            stage_rows_by_id: dict[str, DailyPipelineStageRun] = {}
            for stage_row in stage_rows:
                stage_id = str(stage_row.stage_id or '').strip()
                if stage_id in stage_rows_by_id:
                    return reject(
                        'duplicate_stage_rows',
                        status=current_status,
                        duplicate_stage_id=stage_id,
                    )
                stage_rows_by_id[stage_id] = stage_row
            if set(stage_rows_by_id) != set(resolved_stages):
                return reject(
                    'resolved_stage_rows_mismatch',
                    status=current_status,
                    missing_stage_ids=[
                        stage_id
                        for stage_id in resolved_stages
                        if stage_id not in stage_rows_by_id
                    ],
                    unexpected_stage_ids=sorted(
                        set(stage_rows_by_id).difference(resolved_stages)
                    ),
                )

            prior_stage_statuses = metadata.get('stage_statuses')
            if not isinstance(prior_stage_statuses, Mapping) or any(
                str(prior_stage_statuses.get(stage_id) or '')
                .strip()
                .lower()
                != str(stage_rows_by_id[stage_id].status or '')
                .strip()
                .lower()
                for stage_id in resolved_stages
            ):
                return reject(
                    'stage_status_evidence_mismatch',
                    status=current_status,
                )

            resume_index = resolved_stages.index(normalized_resume_stage)
            incomplete_prefix_stages = [
                stage_id
                for stage_id in resolved_stages[:resume_index]
                if not daily_pipeline_prefix_outcome_is_satisfied(
                    _stage_row_outcome(stage_rows_by_id[stage_id])
                )
            ]
            if incomplete_prefix_stages:
                return reject(
                    'prefix_stages_not_satisfied',
                    status=current_status,
                    incomplete_stage_ids=incomplete_prefix_stages,
                )

            summary_stage = stage_rows_by_id['agent_feedback_summaries']
            if (
                str(summary_stage.status or '').strip().lower()
                != 'completed'
                or not daily_pipeline_outcome_is_satisfied(
                    _stage_row_outcome(summary_stage)
                )
            ):
                return reject(
                    'summary_stage_not_completed',
                    status=current_status,
                )
            summary_source_run_ids = (
                summary_stage.source_run_ids
                if isinstance(summary_stage.source_run_ids, Mapping)
                else {}
            )
            summary_source_ids = {
                str(summary_source_run_ids.get(key) or '').strip()
                for key in ('agent_feedback_run_id', 'run_id')
                if str(summary_source_run_ids.get(key) or '').strip()
            }
            summary_details = (
                summary_stage.details
                if isinstance(summary_stage.details, Mapping)
                else {}
            )
            summary_result = (
                summary_details.get('result_summary')
                if isinstance(
                    summary_details.get('result_summary'),
                    Mapping,
                )
                else {}
            )
            summary_result_run_id = str(
                summary_result.get('run_id') or ''
            ).strip()
            if summary_result_run_id:
                summary_source_ids.add(summary_result_run_id)
            if len(summary_source_ids) != 1:
                return reject(
                    'summary_source_run_id_unavailable',
                    status=current_status,
                )
            summary_feedback_scope_mode = str(
                summary_result.get('feedback_scope_mode') or ''
            ).strip()
            if summary_feedback_scope_mode not in {
                FEEDBACK_SCOPE_MODE_BROAD_FEEDBACK_UNIVERSE,
                FEEDBACK_SCOPE_MODE_DECIDER_SCOPE_FAST_PATH,
            }:
                return reject(
                    'summary_feedback_scope_mode_unavailable',
                    status=current_status,
                )
            summary_requested_symbols = summary_result.get(
                'requested_symbols'
            )
            if summary_requested_symbols is not None and not isinstance(
                summary_requested_symbols,
                (list, tuple),
            ):
                return reject(
                    'summary_symbol_scope_invalid',
                    status=current_status,
                )

            decider_stage = stage_rows_by_id['signal_decider']
            decider_details = (
                decider_stage.details
                if isinstance(decider_stage.details, Mapping)
                else {}
            )
            decider_result = (
                decider_details.get('result_summary')
                if isinstance(
                    decider_details.get('result_summary'), Mapping
                )
                else {}
            )
            decider_progress = (
                decider_result.get('progress')
                if isinstance(decider_result.get('progress'), Mapping)
                else {}
            )
            decider_summary = (
                decider_progress.get('summary')
                if isinstance(decider_progress.get('summary'), Mapping)
                else {}
            )
            failure_groups = decider_summary.get('failure_groups')
            missing_upstream_group = (
                failure_groups.get('dependency/missing-upstream')
                if isinstance(failure_groups, Mapping)
                and len(failure_groups) == 1
                and isinstance(
                    failure_groups.get('dependency/missing-upstream'),
                    Mapping,
                )
                else {}
            )
            failure_count = _as_int(missing_upstream_group.get('count'))
            retryable_count = _as_int(
                missing_upstream_group.get('retryable_count')
            )
            failure_kinds = missing_upstream_group.get('failure_kinds')
            decider_failure_is_safe = bool(
                str(decider_stage.status or '').strip().lower() == 'failed'
                and str(decider_result.get('status') or '')
                .strip()
                .lower()
                == 'failed'
                and isinstance(failure_groups, Mapping)
                and len(failure_groups) == 1
                and str(
                    missing_upstream_group.get('failure_status') or ''
                )
                .strip()
                .lower()
                == 'dependency/missing-upstream'
                and str(
                    missing_upstream_group.get('failure_category') or ''
                )
                .strip()
                .lower()
                == 'dependency'
                and failure_count > 0
                and retryable_count == failure_count
                and _as_int(decider_summary.get('failed_items'))
                == failure_count
                and isinstance(failure_kinds, list)
                and failure_kinds == ['dependency_missing_upstream']
            )
            if not decider_failure_is_safe:
                return reject(
                    'signal_decider_failure_not_retryable_missing_upstream_only',
                    status=current_status,
                )

            next_open_stage = stage_rows_by_id[
                'next_open_execution_plan'
            ]
            next_open_details = (
                next_open_stage.details
                if isinstance(next_open_stage.details, Mapping)
                else {}
            )
            next_open_result = (
                next_open_details.get('result_summary')
                if isinstance(
                    next_open_details.get('result_summary'), Mapping
                )
                else {}
            )
            if not (
                str(next_open_stage.status or '').strip().lower()
                == 'blocked'
                and str(next_open_result.get('status') or '')
                .strip()
                .lower()
                == 'blocked'
                and next_open_result.get('triggered') is False
                and str(next_open_result.get('reason') or '').strip()
                == 'signal_decider_stage_incomplete'
                and str(next_open_result.get('upstream_status') or '')
                .strip()
                .lower()
                == 'failed'
            ):
                return reject(
                    'next_open_block_reason_mismatch',
                    status=current_status,
                )

            if (
                continuation_suffix
                == LEGACY_TERMINAL_CONTINUATION_STAGE_ORDER
            ):
                evaluation_stage = stage_rows_by_id[
                    'signal_decider_evaluations'
                ]
                evaluation_details = (
                    evaluation_stage.details
                    if isinstance(evaluation_stage.details, Mapping)
                    else {}
                )
                evaluation_result = (
                    evaluation_details.get('result_summary')
                    if isinstance(
                        evaluation_details.get('result_summary'), Mapping
                    )
                    else {}
                )
                if not (
                    str(evaluation_stage.status or '').strip().lower()
                    == 'blocked'
                    and str(evaluation_result.get('status') or '')
                    .strip()
                    .lower()
                    == 'blocked'
                    and evaluation_result.get('triggered') is False
                    and str(evaluation_result.get('reason') or '')
                    .strip()
                    == 'declared_dependencies_incomplete'
                    and evaluation_result.get('incomplete_dependencies')
                    == ['signal_decider']
                ):
                    return reject(
                        'evaluation_block_reason_mismatch',
                        status=current_status,
                    )

            summary_source_run_id = next(iter(summary_source_ids))
            cutoff_resolution = (
                _resolve_terminal_summary_knowledge_cutoff(
                    market_date=normalized_market_date,
                    source_run_id=summary_source_run_id,
                    feedback_scope_mode=summary_feedback_scope_mode,
                    requested_symbols=summary_requested_symbols,
                    fs_div=str(metadata.get('fs_div') or ''),
                    source_run_session=session,
                )
            )
            compact_cutoff_resolution = {
                'ready': bool(cutoff_resolution.get('ready')),
                'reason': cutoff_resolution.get('reason'),
                'knowledge_cutoff_at': cutoff_resolution.get(
                    'knowledge_cutoff_at'
                ),
                'source_run_id': cutoff_resolution.get('source_run_id'),
                'feedback_scope_mode': cutoff_resolution.get(
                    'feedback_scope_mode'
                ),
                'requested_symbols': cutoff_resolution.get(
                    'requested_symbols'
                ),
                'completed_scope_proof': cutoff_resolution.get(
                    'completed_scope_proof'
                ),
            }
            if not compact_cutoff_resolution['ready']:
                return reject(
                    'summary_knowledge_cutoff_unavailable',
                    status=current_status,
                    knowledge_cutoff_resolution={
                        key: value
                        for key, value in (
                            compact_cutoff_resolution.items()
                        )
                        if key != 'knowledge_cutoff_at'
                    },
                )
            if (
                compact_cutoff_resolution['source_run_id']
                != summary_source_run_id
                or compact_cutoff_resolution['knowledge_cutoff_at'] is None
                or compact_cutoff_resolution['feedback_scope_mode']
                != summary_feedback_scope_mode
                or not isinstance(
                    compact_cutoff_resolution['requested_symbols'],
                    list,
                )
            ):
                return reject(
                    'summary_knowledge_cutoff_proof_mismatch',
                    status=current_status,
                )
            if not completed_summary_scope_matches_parent(
                feedback_scope_mode=summary_feedback_scope_mode,
                completed_symbols=compact_cutoff_resolution[
                    'requested_symbols'
                ],
                completed_scope_proof=compact_cutoff_resolution.get(
                    'completed_scope_proof'
                ),
                parent_symbols=raw_symbols,
            ):
                return reject(
                    'summary_symbol_scope_mismatch',
                    status=current_status,
                )
            summary_proof = {
                **compact_cutoff_resolution,
                'knowledge_cutoff_at': _iso(
                    compact_cutoff_resolution['knowledge_cutoff_at']
                ),
                'requested_symbols': list(
                    compact_cutoff_resolution['requested_symbols']
                ),
                'requested_symbol_count': len(
                    compact_cutoff_resolution['requested_symbols']
                ),
            }

            suffix_stage_evidence = {
                stage_id: self._serialize_stage(
                    stage_rows_by_id[stage_id]
                )
                for stage_id in continuation_suffix
            }
            prior_resume_from_stage = metadata.get('resume_from_stage')
            metadata.update(
                {
                    'resume_from_stage': normalized_resume_stage,
                    'terminal_continuation_count': 1,
                    'terminal_continuation_version': 1,
                    'terminal_continuation_claimed_at': now.isoformat(),
                    'terminal_continuation_reason': normalized_reason,
                    'terminal_continuation_evidence': {
                        'parent': {
                            'status': current_status,
                            'current_stage': run_row.current_stage,
                            'started_at': _iso(run_row.started_at),
                            'updated_at': _iso(run_row.updated_at),
                            'completed_at': _iso(run_row.completed_at),
                            'error_message': run_row.error_message,
                            'resume_from_stage': prior_resume_from_stage,
                            'requested_stages': list(
                                metadata.get('requested_stages') or []
                            ),
                            'resolved_stages': list(resolved_stages),
                            'stage_statuses': dict(
                                prior_stage_statuses
                            ),
                        },
                        'suffix_stages': suffix_stage_evidence,
                        'lineage': lineage_evidence,
                        'summary_proof': summary_proof,
                    },
                }
            )
            active_projection = (
                _project_terminal_continuation_metadata_to_current_contract(
                    metadata
                )
            )
            if active_projection is None:
                return reject(
                    'terminal_continuation_suffix_mismatch',
                    status=current_status,
                )
            metadata, active_resolved_stages, _ = active_projection
            resumed_stage_statuses = dict(
                metadata.get('stage_statuses') or {}
            )
            resumed_stage_statuses.update(
                {
                    stage_id: 'pending'
                    for stage_id in TERMINAL_CONTINUATION_STAGE_ORDER
                }
            )
            metadata['stage_statuses'] = resumed_stage_statuses

            for stage_id in TERMINAL_CONTINUATION_STAGE_ORDER:
                stage_row = stage_rows_by_id[stage_id]
                stage_row.status = 'pending'
                stage_row.processed = 0
                stage_row.total = 0
                stage_row.succeeded = 0
                stage_row.failed = 0
                stage_row.remaining = 0
                stage_row.current_step = 'terminal_continuation_pending'
                stage_row.current_activity = (
                    'Pending terminal continuation from '
                    f'{normalized_resume_stage}'
                )
                stage_row.current_symbol = None
                stage_row.current_period = None
                stage_row.started_at = now
                stage_row.updated_at = now
                stage_row.completed_at = None
                stage_row.error_message = None
                stage_row.source_run_ids = {}
                stage_row.details = {}

            run_row.status = 'running'
            run_row.current_stage = normalized_resume_stage
            run_row.updated_at = now
            run_row.completed_at = None
            run_row.error_message = None
            run_row.run_metadata = metadata
            session.flush()

            pipeline_run = self._serialize_run(
                run_row,
                [
                    stage_rows_by_id[stage_id]
                    for stage_id in active_resolved_stages
                ],
            )
            return {
                'claimed': True,
                'reason': normalized_reason,
                'pipeline_run_id': normalized_pipeline_run_id,
                'pipeline_run': pipeline_run,
                'knowledge_cutoff_resolution': (
                    compact_cutoff_resolution
                ),
            }

    def _resume_claimed_terminal_continuation_locked(
        self,
        *,
        session: Any,
        run_row: DailyPipelineRun,
        metadata: dict[str, Any],
        now: datetime,
        normalized_pipeline_run_id: int,
        normalized_market_date: date,
        normalized_eod_run_id: int,
        normalized_resume_stage: str,
        normalized_reason: str,
        continuation_suffix: tuple[str, ...],
    ) -> dict[str, Any]:
        """Reclaim only an abandoned, untouched one-shot continuation."""

        current_status = str(run_row.status or '').strip().lower()

        def reject(rejection_reason: str, **extra: Any) -> dict[str, Any]:
            return {
                'claimed': False,
                'pipeline_run_id': normalized_pipeline_run_id,
                'reason': rejection_reason,
                'status': current_status,
                **extra,
            }

        continuation_evidence = metadata.get(
            'terminal_continuation_evidence'
        )
        if not (
            _as_int(metadata.get('terminal_continuation_count')) == 1
            and _as_int(metadata.get('terminal_continuation_version')) == 1
            and str(
                metadata.get('terminal_continuation_reason') or ''
            ).strip()
            == normalized_reason
            and str(metadata.get('resume_from_stage') or '').strip()
            == normalized_resume_stage
            and _parse_utc_datetime(
                metadata.get('terminal_continuation_claimed_at')
            )
            is not None
            and isinstance(continuation_evidence, Mapping)
        ):
            return reject('terminal_continuation_claim_evidence_invalid')

        stale_after_minutes = max(
            1,
            int(settings.eod_auto_pykrx_stale_run_minutes or 30),
        )
        stale_cutoff = now - timedelta(minutes=stale_after_minutes)
        if current_status == 'running':
            last_activity_at = _as_utc_datetime(
                run_row.updated_at or run_row.started_at
            )
            if (
                last_activity_at is None
                or last_activity_at > stale_cutoff
            ):
                return reject(
                    'terminal_continuation_still_active',
                    last_activity_at=_iso(last_activity_at),
                    stale_after_minutes=stale_after_minutes,
                )
        elif current_status == 'interrupted':
            if not (
                metadata.get('resumable') is True
                and str(metadata.get('interrupted_reason') or '').strip()
                and _parse_utc_datetime(metadata.get('interrupted_at'))
                is not None
            ):
                return reject(
                    'terminal_continuation_interruption_evidence_invalid'
                )
        elif current_status == 'failed':
            if (
                not terminal_continuation_resume_is_unconsumed(metadata)
                or str(run_row.current_stage or '').strip()
                != 'signal_decider'
            ):
                return reject(
                    'terminal_continuation_failed_lease_loss_ineligible'
                )
        else:
            return reject('run_not_eligible_terminal_continuation_resume')

        execution_context_error = (
            _terminal_continuation_execution_context_error(
                metadata,
                reused_eod_collection_run_id=normalized_eod_run_id,
            )
        )
        if execution_context_error is not None:
            return reject(
                'terminal_continuation_execution_context_invalid',
                field=execution_context_error,
            )
        raw_symbols = metadata['symbols']

        eod_run = session.get(EODCollectionRun, normalized_eod_run_id)
        if not (
            eod_run is not None
            and str(eod_run.market or '').strip().upper() == 'KRX'
            and str(eod_run.source or '').strip().lower() == 'pykrx'
            and eod_run.trade_date == normalized_market_date
        ):
            return reject('eod_lineage_context_mismatch')

        lineage_rows = list(
            session.execute(
                select(DailyPipelineRun)
                .where(
                    DailyPipelineRun.market_date
                    == normalized_market_date,
                    DailyPipelineRun.trigger
                    == 'auto_eod_followup_resume',
                    DailyPipelineRun.run_metadata[
                        'reused_eod_collection_run_id'
                    ].as_integer()
                    == normalized_eod_run_id,
                )
                .order_by(
                    DailyPipelineRun.started_at.asc(),
                    DailyPipelineRun.id.asc(),
                )
                .with_for_update()
            ).scalars()
        )
        lineage_run_ids = [int(item.id) for item in lineage_rows]
        if (
            len(lineage_run_ids)
            != TERMINAL_CONTINUATION_EXPECTED_LINEAGE_RUN_COUNT
            or lineage_run_ids[-1] != normalized_pipeline_run_id
        ):
            return reject(
                'terminal_continuation_lineage_changed',
                observed_pipeline_run_ids=lineage_run_ids,
            )

        lineage_evidence = continuation_evidence.get('lineage')
        if not isinstance(lineage_evidence, Mapping) or not (
            _as_int(lineage_evidence.get('reused_eod_collection_run_id'))
            == normalized_eod_run_id
            and _as_int(lineage_evidence.get('expected_run_count'))
            == TERMINAL_CONTINUATION_EXPECTED_LINEAGE_RUN_COUNT
            and _as_int(lineage_evidence.get('observed_run_count'))
            == TERMINAL_CONTINUATION_EXPECTED_LINEAGE_RUN_COUNT
            and lineage_evidence.get('ordered_pipeline_run_ids')
            == lineage_run_ids
            and _as_int(lineage_evidence.get('target_ordinal'))
            == TERMINAL_CONTINUATION_EXPECTED_LINEAGE_RUN_COUNT
            and _as_int(lineage_evidence.get('latest_pipeline_run_id'))
            == normalized_pipeline_run_id
        ):
            return reject('terminal_continuation_lineage_evidence_invalid')

        active_rows = list(
            session.execute(
                select(DailyPipelineRun)
                .where(
                    DailyPipelineRun.market_date
                    == normalized_market_date,
                    DailyPipelineRun.status.in_(
                        ACTIVE_DAILY_PIPELINE_STATUSES
                    ),
                    DailyPipelineRun.id != normalized_pipeline_run_id,
                )
                .order_by(
                    DailyPipelineRun.started_at.desc(),
                    DailyPipelineRun.id.desc(),
                )
                .with_for_update()
            ).scalars()
        )
        if active_rows:
            return reject(
                'overlapping_run_already_active',
                active_pipeline_run_ids=[
                    int(active_row.id) for active_row in active_rows
                ],
            )

        raw_resolved_stages = metadata.get('resolved_stages')
        if not isinstance(raw_resolved_stages, list):
            return reject('resolved_stages_unavailable')
        resolved_stages = [
            str(stage_id or '').strip()
            for stage_id in raw_resolved_stages
            if str(stage_id or '').strip()
        ]
        if (
            len(resolved_stages) != len(raw_resolved_stages)
            or len(resolved_stages) != len(set(resolved_stages))
            or tuple(resolved_stages[-len(continuation_suffix) :])
            != continuation_suffix
        ):
            return reject('terminal_continuation_suffix_mismatch')

        stage_rows = list(
            session.execute(
                select(DailyPipelineStageRun)
                .where(
                    DailyPipelineStageRun.pipeline_run_id
                    == normalized_pipeline_run_id
                )
                .order_by(DailyPipelineStageRun.id.asc())
                .with_for_update()
            ).scalars()
        )
        stage_rows_by_id = {
            str(stage_row.stage_id or '').strip(): stage_row
            for stage_row in stage_rows
        }
        archived_suffix_evidence = continuation_evidence.get(
            'suffix_stages'
        )
        archived_legacy_continuation = bool(
            isinstance(archived_suffix_evidence, Mapping)
            and set(archived_suffix_evidence)
            == set(LEGACY_TERMINAL_CONTINUATION_STAGE_ORDER)
        )
        allowed_stage_row_ids = set(resolved_stages)
        if archived_legacy_continuation:
            allowed_stage_row_ids.add('signal_decider_evaluations')
        if (
            len(stage_rows_by_id) != len(stage_rows)
            or set(stage_rows_by_id) != allowed_stage_row_ids
        ):
            return reject('resolved_stage_rows_mismatch')

        active_projection = (
            _project_terminal_continuation_metadata_to_current_contract(
                metadata
            )
        )
        if active_projection is None:
            return reject('terminal_continuation_suffix_mismatch')
        _, active_resolved_stages, _ = active_projection
        active_continuation_suffix = TERMINAL_CONTINUATION_STAGE_ORDER

        stage_statuses = metadata.get('stage_statuses')
        if not isinstance(stage_statuses, Mapping):
            return reject('stage_status_evidence_mismatch')

        resume_index = resolved_stages.index(normalized_resume_stage)
        if any(
            not daily_pipeline_prefix_outcome_is_satisfied(
                _stage_row_outcome(stage_rows_by_id[stage_id])
            )
            for stage_id in resolved_stages[:resume_index]
        ):
            return reject('prefix_stages_not_satisfied')

        def untouched_claim_stage(stage_row: DailyPipelineStageRun) -> bool:
            return bool(
                str(stage_row.status or '').strip().lower() == 'pending'
                and _as_int(stage_row.processed) == 0
                and _as_int(stage_row.total) == 0
                and _as_int(stage_row.succeeded) == 0
                and _as_int(stage_row.failed) == 0
                and _as_int(stage_row.remaining) == 0
                and str(stage_row.current_step or '').strip()
                == 'terminal_continuation_pending'
                and stage_row.completed_at is None
                and not str(stage_row.error_message or '').strip()
                and isinstance(stage_row.source_run_ids, Mapping)
                and not stage_row.source_run_ids
                and isinstance(stage_row.details, Mapping)
                and not stage_row.details
            )

        if any(
            str(stage_statuses.get(stage_id) or '').strip().lower()
            != str(stage_rows_by_id[stage_id].status or '').strip().lower()
            for stage_id in resolved_stages[:resume_index]
        ):
            return reject('stage_status_evidence_mismatch')

        satisfied_prefix: list[str] = []
        for stage_id in active_continuation_suffix:
            stage_row = stage_rows_by_id[stage_id]
            if not (
                daily_pipeline_outcome_is_satisfied(
                    _stage_row_outcome(stage_row)
                )
                and stage_row.completed_at is not None
                and not str(stage_row.error_message or '').strip()
            ):
                break
            satisfied_prefix.append(stage_id)

        if len(satisfied_prefix) == len(active_continuation_suffix):
            return reject('terminal_continuation_suffix_already_satisfied')

        first_unfinished_index = len(satisfied_prefix)
        first_unfinished_stage = active_continuation_suffix[
            first_unfinished_index
        ]
        first_unfinished_row = stage_rows_by_id[first_unfinished_stage]
        first_unfinished_status = str(
            first_unfinished_row.status or ''
        ).strip().lower()
        current_stage = str(run_row.current_stage or '').strip()
        failed_lease_child_run_id: str | None = None
        if current_status == 'failed':
            failed_lease_child_run_id = (
                terminal_continuation_feedback_lease_loss_run_id(
                    pipeline_run={
                        'status': run_row.status,
                        'current_stage': run_row.current_stage,
                        'market_date': run_row.market_date,
                        'completed_at': run_row.completed_at,
                        'error_message': run_row.error_message,
                        'run_metadata': metadata,
                    },
                    stage=self._serialize_stage(first_unfinished_row),
                )
            )
        elif current_status in {'running', 'interrupted'}:
            persisted_lease_child_run_id = str(
                metadata.get(
                    'terminal_continuation_feedback_lease_loss_run_id'
                )
                or ''
            ).strip()
            repeated_resume_lineage_is_valid = (
                terminal_continuation_lease_loss_resume_lineage_is_valid(
                    metadata
                )
            )
            if (
                persisted_lease_child_run_id
                and not repeated_resume_lineage_is_valid
            ):
                return reject(
                    'terminal_continuation_failed_lease_loss_ineligible'
                )
            if (
                persisted_lease_child_run_id
                and repeated_resume_lineage_is_valid
            ):
                failed_lease_child_run_id = persisted_lease_child_run_id

        metadata_prefix_size = 0
        metadata_pending_seen = False
        for stage_id in active_continuation_suffix:
            persisted_status = str(
                stage_statuses.get(stage_id) or ''
            ).strip().lower()
            if persisted_status == 'pending':
                metadata_pending_seen = True
                continue
            if metadata_pending_seen:
                return reject('stage_status_evidence_mismatch')
            live_status = str(
                stage_rows_by_id[stage_id].status or ''
            ).strip().lower()
            if (
                not persisted_status
                or persisted_status != live_status
                or not daily_pipeline_outcome_is_satisfied(
                    _stage_row_outcome(stage_rows_by_id[stage_id])
                )
            ):
                return reject('stage_status_evidence_mismatch')
            metadata_prefix_size += 1
        if metadata_prefix_size > len(satisfied_prefix):
            return reject('stage_status_evidence_mismatch')

        feedback_stage_activity_at: datetime | None = None
        if current_status == 'failed':
            first_unfinished_is_valid = bool(
                first_unfinished_status == 'failed'
                and failed_lease_child_run_id
            )
        elif first_unfinished_status == 'pending':
            expected_current_stages = {first_unfinished_stage}
            if satisfied_prefix:
                expected_current_stages.add(satisfied_prefix[-1])
            first_unfinished_is_valid = bool(
                untouched_claim_stage(first_unfinished_row)
                and current_stage in expected_current_stages
            )
        elif first_unfinished_status == 'running':
            first_unfinished_is_valid = bool(
                current_status == 'running'
                and current_stage == first_unfinished_stage
                and first_unfinished_row.completed_at is None
                and not str(
                    first_unfinished_row.error_message or ''
                ).strip()
            )
            if (
                first_unfinished_is_valid
                and first_unfinished_stage
                in {'agent_feedback_summaries', 'signal_decider'}
            ):
                feedback_stage_activity_at = _as_utc_datetime(
                    first_unfinished_row.updated_at
                    or first_unfinished_row.started_at
                )
        elif first_unfinished_status == 'interrupted':
            interrupted_details = (
                first_unfinished_row.details
                if isinstance(first_unfinished_row.details, Mapping)
                else {}
            )
            first_unfinished_is_valid = bool(
                current_status == 'interrupted'
                and current_stage == first_unfinished_stage
                and str(first_unfinished_row.current_step or '').strip()
                == 'core_restart_interrupted'
                and first_unfinished_row.completed_at is not None
                and str(
                    first_unfinished_row.error_message or ''
                ).strip()
                and interrupted_details.get('resumable') is True
                and str(
                    interrupted_details.get('interrupted_reason') or ''
                ).strip()
            )
            if (
                first_unfinished_is_valid
                and first_unfinished_stage
                in {'agent_feedback_summaries', 'signal_decider'}
            ):
                feedback_stage_activity_at = _as_utc_datetime(
                    first_unfinished_row.updated_at
                    or first_unfinished_row.started_at
                )
        else:
            first_unfinished_is_valid = False

        untouched_tail = all(
            untouched_claim_stage(stage_rows_by_id[stage_id])
            for stage_id in active_continuation_suffix[
                first_unfinished_index + 1 :
            ]
        )
        if not first_unfinished_is_valid or not untouched_tail:
            rejection_reason = (
                'terminal_continuation_suffix_already_started'
                if first_unfinished_status == 'pending'
                and not untouched_claim_stage(first_unfinished_row)
                else 'terminal_continuation_stage_progress_invalid'
            )
            return reject(
                rejection_reason,
                first_unfinished_stage=first_unfinished_stage,
                first_unfinished_status=first_unfinished_status,
            )
        if (
            first_unfinished_status in {'running', 'interrupted'}
            and first_unfinished_stage
            in {'agent_feedback_summaries', 'signal_decider'}
            and (
                first_unfinished_status == 'running'
                or feedback_stage_activity_at is None
                or feedback_stage_activity_at > stale_cutoff
            )
        ):
            return reject(
                'terminal_continuation_feedback_stage_still_active',
                first_unfinished_stage=first_unfinished_stage,
                last_activity_at=_iso(feedback_stage_activity_at),
                stale_after_minutes=stale_after_minutes,
            )

        parent_evidence = continuation_evidence.get('parent')
        suffix_evidence = continuation_evidence.get('suffix_stages')
        summary_proof = continuation_evidence.get('summary_proof')
        legacy_continuation = bool(
            continuation_suffix
            == LEGACY_TERMINAL_CONTINUATION_STAGE_ORDER
            or archived_legacy_continuation
        )
        archived_continuation_suffix = (
            LEGACY_TERMINAL_CONTINUATION_STAGE_ORDER
            if legacy_continuation
            else TERMINAL_CONTINUATION_STAGE_ORDER
        )
        if not (
            isinstance(parent_evidence, Mapping)
            and str(parent_evidence.get('status') or '').strip().lower()
            == 'blocked'
            and str(parent_evidence.get('current_stage') or '').strip()
            == archived_continuation_suffix[-1]
            and isinstance(suffix_evidence, Mapping)
            and set(suffix_evidence) == set(archived_continuation_suffix)
            and isinstance(summary_proof, Mapping)
            and summary_proof.get('ready') is True
        ):
            return reject('terminal_continuation_evidence_invalid')

        archived_summary = suffix_evidence['agent_feedback_summaries']
        archived_decider = suffix_evidence['signal_decider']
        archived_plan = suffix_evidence['next_open_execution_plan']
        archived_evaluations = (
            suffix_evidence.get('signal_decider_evaluations')
            if legacy_continuation
            else None
        )
        archived_summary_sources = (
            archived_summary.get('source_run_ids')
            if isinstance(archived_summary, Mapping)
            and isinstance(archived_summary.get('source_run_ids'), Mapping)
            else {}
        )
        archived_summary_source_ids = {
            str(archived_summary_sources.get(key) or '').strip()
            for key in ('agent_feedback_run_id', 'run_id')
            if str(archived_summary_sources.get(key) or '').strip()
        }
        archived_summary_result = (
            archived_summary.get('details', {}).get('result_summary')
            if isinstance(archived_summary, Mapping)
            and isinstance(archived_summary.get('details'), Mapping)
            and isinstance(
                archived_summary.get('details', {}).get(
                    'result_summary'
                ),
                Mapping,
            )
            else {}
        )
        archived_summary_result_run_id = str(
            archived_summary_result.get('run_id') or ''
        ).strip()
        if archived_summary_result_run_id:
            archived_summary_source_ids.add(
                archived_summary_result_run_id
            )
        archived_decider_result = (
            archived_decider.get('details', {}).get('result_summary')
            if isinstance(archived_decider, Mapping)
            and isinstance(archived_decider.get('details'), Mapping)
            and isinstance(
                archived_decider.get('details', {}).get('result_summary'),
                Mapping,
            )
            else {}
        )
        archived_decider_progress = (
            archived_decider_result.get('progress')
            if isinstance(archived_decider_result.get('progress'), Mapping)
            else {}
        )
        archived_decider_summary = (
            archived_decider_progress.get('summary')
            if isinstance(archived_decider_progress.get('summary'), Mapping)
            else {}
        )
        archived_failure_groups = archived_decider_summary.get(
            'failure_groups'
        )
        archived_missing_upstream = (
            archived_failure_groups.get('dependency/missing-upstream')
            if isinstance(archived_failure_groups, Mapping)
            and len(archived_failure_groups) == 1
            and isinstance(
                archived_failure_groups.get('dependency/missing-upstream'),
                Mapping,
            )
            else {}
        )
        archived_failure_count = _as_int(
            archived_missing_upstream.get('count')
        )
        archived_plan_result = (
            archived_plan.get('details', {}).get('result_summary')
            if isinstance(archived_plan, Mapping)
            and isinstance(archived_plan.get('details'), Mapping)
            and isinstance(
                archived_plan.get('details', {}).get('result_summary'),
                Mapping,
            )
            else {}
        )
        archived_evaluation_result = (
            archived_evaluations.get('details', {}).get('result_summary')
            if isinstance(archived_evaluations, Mapping)
            and isinstance(archived_evaluations.get('details'), Mapping)
            and isinstance(
                archived_evaluations.get('details', {}).get(
                    'result_summary'
                ),
                Mapping,
            )
            else {}
        )
        if not (
            isinstance(archived_summary, Mapping)
            and str(archived_summary.get('status') or '')
            .strip()
            .lower()
            == 'completed'
            and daily_pipeline_outcome_is_satisfied(
                {
                    **dict(archived_summary),
                    'stage': 'agent_feedback_summaries',
                }
            )
            and isinstance(archived_decider, Mapping)
            and str(archived_decider.get('status') or '')
            .strip()
            .lower()
            == 'failed'
            and str(archived_decider_result.get('status') or '')
            .strip()
            .lower()
            == 'failed'
            and isinstance(archived_failure_groups, Mapping)
            and len(archived_failure_groups) == 1
            and str(
                archived_missing_upstream.get('failure_status') or ''
            ).strip().lower()
            == 'dependency/missing-upstream'
            and str(
                archived_missing_upstream.get('failure_category') or ''
            ).strip().lower()
            == 'dependency'
            and archived_failure_count > 0
            and _as_int(
                archived_missing_upstream.get('retryable_count')
            )
            == archived_failure_count
            and _as_int(archived_decider_summary.get('failed_items'))
            == archived_failure_count
            and archived_missing_upstream.get('failure_kinds')
            == ['dependency_missing_upstream']
            and isinstance(archived_plan, Mapping)
            and str(archived_plan.get('status') or '')
            .strip()
            .lower()
            == 'blocked'
            and str(archived_plan_result.get('status') or '')
            .strip()
            .lower()
            == 'blocked'
            and archived_plan_result.get('triggered') is False
            and str(archived_plan_result.get('reason') or '').strip()
            == 'signal_decider_stage_incomplete'
            and str(
                archived_plan_result.get('upstream_status') or ''
            ).strip().lower()
            == 'failed'
            and (
                not legacy_continuation
                or (
                    isinstance(archived_evaluations, Mapping)
                    and str(archived_evaluations.get('status') or '')
                    .strip()
                    .lower()
                    == 'blocked'
                    and str(
                        archived_evaluation_result.get('status') or ''
                    )
                    .strip()
                    .lower()
                    == 'blocked'
                    and archived_evaluation_result.get('triggered')
                    is False
                    and str(
                        archived_evaluation_result.get('reason') or ''
                    ).strip()
                    == 'declared_dependencies_incomplete'
                    and archived_evaluation_result.get(
                        'incomplete_dependencies'
                    )
                    == ['signal_decider']
                )
            )
        ):
            return reject('terminal_continuation_archived_suffix_invalid')

        summary_source_run_id = str(
            summary_proof.get('source_run_id') or ''
        ).strip()
        summary_feedback_scope_mode = str(
            summary_proof.get('feedback_scope_mode') or ''
        ).strip()
        summary_requested_symbols = summary_proof.get(
            'requested_symbols'
        )
        summary_requested_symbol_count = summary_proof.get(
            'requested_symbol_count'
        )
        persisted_cutoff = _parse_utc_datetime(
            summary_proof.get('knowledge_cutoff_at')
        )
        if not (
            summary_source_run_id
            and persisted_cutoff is not None
            and archived_summary_source_ids == {summary_source_run_id}
            and summary_feedback_scope_mode
            in {
                FEEDBACK_SCOPE_MODE_BROAD_FEEDBACK_UNIVERSE,
                FEEDBACK_SCOPE_MODE_DECIDER_SCOPE_FAST_PATH,
            }
            and isinstance(summary_requested_symbols, list)
            and isinstance(summary_requested_symbol_count, int)
            and not isinstance(summary_requested_symbol_count, bool)
            and summary_requested_symbol_count
            == len(summary_requested_symbols)
        ):
            return reject('summary_knowledge_cutoff_proof_mismatch')

        persisted_scope_proof_present = (
            'completed_scope_proof' in summary_proof
        )
        persisted_scope_proof = summary_proof.get(
            'completed_scope_proof'
        )
        if persisted_scope_proof_present:
            if not completed_summary_scope_matches_parent(
                feedback_scope_mode=summary_feedback_scope_mode,
                completed_symbols=summary_requested_symbols,
                completed_scope_proof=persisted_scope_proof,
                parent_symbols=raw_symbols,
            ):
                return reject('summary_knowledge_cutoff_proof_mismatch')
            resolver_requested_symbols = persisted_scope_proof.get(
                'admitted_symbols'
            )
        else:
            normalized_summary_symbols = normalize_symbol_codes(
                summary_requested_symbols
            )
            normalized_parent_symbols = normalize_symbol_codes(raw_symbols)
            if not (
                normalized_summary_symbols
                and normalized_parent_symbols
                and summary_requested_symbols
                == normalized_summary_symbols
                and raw_symbols == normalized_parent_symbols
                and set(normalized_summary_symbols).issubset(
                    normalized_parent_symbols
                )
            ):
                return reject('summary_knowledge_cutoff_proof_mismatch')
            # Version-1 continuation claims predate completed-scope proofs.
            # Resolve the exact source without treating the completed subset
            # as that source run's broader admitted request scope.
            resolver_requested_symbols = None

        cutoff_resolution = _resolve_terminal_summary_knowledge_cutoff(
            market_date=normalized_market_date,
            source_run_id=summary_source_run_id,
            feedback_scope_mode=summary_feedback_scope_mode,
            requested_symbols=resolver_requested_symbols,
            fs_div=str(metadata.get('fs_div') or ''),
            source_run_session=session,
        )
        resolved_cutoff = _parse_utc_datetime(
            cutoff_resolution.get('knowledge_cutoff_at')
        )
        compact_cutoff_resolution = {
            'ready': bool(cutoff_resolution.get('ready')),
            'reason': cutoff_resolution.get('reason'),
            'knowledge_cutoff_at': resolved_cutoff,
            'source_run_id': cutoff_resolution.get('source_run_id'),
            'feedback_scope_mode': cutoff_resolution.get(
                'feedback_scope_mode'
            ),
            'requested_symbols': cutoff_resolution.get(
                'requested_symbols'
            ),
            'completed_scope_proof': cutoff_resolution.get(
                'completed_scope_proof'
            ),
        }
        if not (
            compact_cutoff_resolution['ready']
            and compact_cutoff_resolution['source_run_id']
            == summary_source_run_id
            and resolved_cutoff == persisted_cutoff
            and compact_cutoff_resolution['feedback_scope_mode']
            == summary_feedback_scope_mode
            and compact_cutoff_resolution['requested_symbols']
            == summary_requested_symbols
            and completed_summary_scope_matches_parent(
                feedback_scope_mode=summary_feedback_scope_mode,
                completed_symbols=compact_cutoff_resolution[
                    'requested_symbols'
                ],
                completed_scope_proof=compact_cutoff_resolution.get(
                    'completed_scope_proof'
                ),
                parent_symbols=raw_symbols,
            )
            and (
                not persisted_scope_proof_present
                or compact_cutoff_resolution.get(
                    'completed_scope_proof'
                )
                == persisted_scope_proof
            )
        ):
            return reject('summary_knowledge_cutoff_proof_mismatch')
        original_compact_cutoff_resolution = dict(
            compact_cutoff_resolution
        )

        feedback_stage_ids = {
            'agent_feedback_summaries',
            'signal_decider',
        }
        refreshed_summary_proof: dict[str, Any] | None = None
        for stage_id in satisfied_prefix:
            stage_row = stage_rows_by_id[stage_id]
            stage_status = str(stage_row.status or '').strip().lower()
            if stage_status == 'skipped':
                if not _expired_decision_skip_evidence_is_valid(
                    stage_row=stage_row,
                    stage_id=stage_id,
                    market_date=normalized_market_date,
                ):
                    return reject(
                        'terminal_continuation_feedback_prefix_evidence_invalid',
                        stage_id=stage_id,
                        field='safe_skip_context',
                    )
                continue
            if stage_id not in feedback_stage_ids:
                continue
            if stage_status != 'completed':
                return reject(
                    'terminal_continuation_feedback_prefix_evidence_invalid',
                    stage_id=stage_id,
                    field='status',
                )
            source_run_ids = (
                stage_row.source_run_ids
                if isinstance(stage_row.source_run_ids, Mapping)
                else {}
            )
            child_source_ids = {
                str(source_run_ids.get(key) or '').strip()
                for key in ('agent_feedback_run_id', 'run_id')
                if str(source_run_ids.get(key) or '').strip()
            }
            if len(child_source_ids) != 1:
                return reject(
                    'terminal_continuation_feedback_prefix_evidence_invalid',
                    stage_id=stage_id,
                    field='source_run_id',
                )
            child_run_id = next(iter(child_source_ids))
            child_run = session.execute(
                select(AgentContextFeedbackRun)
                .where(AgentContextFeedbackRun.run_id == child_run_id)
                .with_for_update()
            ).scalar_one_or_none()
            child_evidence_error = (
                terminal_feedback_completed_run_evidence_error(
                    child_run=child_run,
                    child_run_id=child_run_id,
                    stage_id=stage_id,
                    market_date=normalized_market_date,
                    metadata=metadata,
                    knowledge_cutoff_at=persisted_cutoff,
                    completed_summary_proof=(
                        refreshed_summary_proof
                        if stage_id == 'signal_decider'
                        else None
                    ),
                    expected_summary_source_run_id=(
                        str(
                            refreshed_summary_proof.get('source_run_id')
                            or ''
                        ).strip()
                        if stage_id == 'signal_decider'
                        and refreshed_summary_proof is not None
                        else None
                    ),
                )
            )
            if child_evidence_error is not None:
                return reject(
                    'terminal_continuation_feedback_prefix_evidence_invalid',
                    stage_id=stage_id,
                    field=child_evidence_error,
                )

            if stage_id != 'agent_feedback_summaries':
                continue
            stage_details = (
                stage_row.details
                if isinstance(stage_row.details, Mapping)
                else {}
            )
            stage_result_summary = (
                stage_details.get('result_summary')
                if isinstance(
                    stage_details.get('result_summary'),
                    Mapping,
                )
                else {}
            )
            child_request_payload = (
                child_run.request_payload
                if isinstance(child_run.request_payload, Mapping)
                else {}
            )
            refreshed_scope_mode = str(
                stage_result_summary.get('feedback_scope_mode') or ''
            ).strip()
            refreshed_admitted_symbols = child_request_payload.get(
                'requested_symbols'
            )
            if not (
                str(stage_result_summary.get('status') or '')
                .strip()
                .lower()
                == 'completed'
                and str(stage_result_summary.get('run_id') or '').strip()
                == child_run_id
                and refreshed_scope_mode
                == FEEDBACK_SCOPE_MODE_BROAD_FEEDBACK_UNIVERSE
                and isinstance(refreshed_admitted_symbols, list)
                and refreshed_admitted_symbols
                == raw_symbols
            ):
                return reject(
                    'terminal_continuation_feedback_prefix_evidence_invalid',
                    stage_id=stage_id,
                    field='result_summary_scope',
                )

            refreshed_cutoff_resolution = (
                _resolve_terminal_summary_knowledge_cutoff(
                    market_date=normalized_market_date,
                    source_run_id=child_run_id,
                    feedback_scope_mode=refreshed_scope_mode,
                    requested_symbols=refreshed_admitted_symbols,
                    fs_div=str(metadata.get('fs_div') or ''),
                    source_run_session=session,
                )
            )
            refreshed_cutoff = _parse_utc_datetime(
                refreshed_cutoff_resolution.get('knowledge_cutoff_at')
            )
            refreshed_compact_resolution = {
                'ready': bool(
                    refreshed_cutoff_resolution.get('ready')
                ),
                'reason': refreshed_cutoff_resolution.get('reason'),
                'knowledge_cutoff_at': refreshed_cutoff,
                'source_run_id': refreshed_cutoff_resolution.get(
                    'source_run_id'
                ),
                'feedback_scope_mode': refreshed_cutoff_resolution.get(
                    'feedback_scope_mode'
                ),
                'requested_symbols': refreshed_cutoff_resolution.get(
                    'requested_symbols'
                ),
                'completed_scope_proof': (
                    refreshed_cutoff_resolution.get(
                        'completed_scope_proof'
                    )
                ),
            }
            refreshed_completed_symbols = (
                refreshed_compact_resolution['requested_symbols']
            )
            if not (
                refreshed_compact_resolution['ready']
                and refreshed_compact_resolution['source_run_id']
                == child_run_id
                and refreshed_cutoff == persisted_cutoff
                and refreshed_compact_resolution[
                    'feedback_scope_mode'
                ]
                == refreshed_scope_mode
                and isinstance(refreshed_completed_symbols, list)
                and completed_summary_scope_matches_parent(
                    feedback_scope_mode=refreshed_scope_mode,
                    completed_symbols=refreshed_completed_symbols,
                    completed_scope_proof=(
                        refreshed_compact_resolution.get(
                            'completed_scope_proof'
                        )
                    ),
                    parent_symbols=raw_symbols,
                )
            ):
                return reject(
                    'terminal_continuation_feedback_prefix_evidence_invalid',
                    stage_id=stage_id,
                    field='summary_cutoff_proof',
                )
            compact_cutoff_resolution = refreshed_compact_resolution
            refreshed_summary_proof = {
                **refreshed_compact_resolution,
                'knowledge_cutoff_at': _iso(refreshed_cutoff),
                'requested_symbols': list(refreshed_completed_symbols),
                'requested_symbol_count': len(
                    refreshed_completed_symbols
                ),
            }

            if (
                'completed_prefix_summary_proof'
                in continuation_evidence
                and continuation_evidence.get(
                    'completed_prefix_summary_proof'
                )
                != refreshed_summary_proof
            ):
                return reject(
                    'terminal_continuation_feedback_prefix_evidence_invalid',
                    stage_id=stage_id,
                    field='completed_prefix_summary_proof',
                )

        if failed_lease_child_run_id:
            failed_child_run = session.execute(
                select(AgentContextFeedbackRun)
                .where(
                    AgentContextFeedbackRun.run_id
                    == failed_lease_child_run_id
                )
                .with_for_update()
            ).scalar_one_or_none()
            failed_child_error = (
                terminal_feedback_lease_loss_evidence_error(
                    child_run=failed_child_run,
                    child_run_id=failed_lease_child_run_id,
                    market_date=normalized_market_date,
                    metadata=metadata,
                    knowledge_cutoff_at=persisted_cutoff,
                    completed_summary_proof=refreshed_summary_proof,
                    expected_summary_source_run_id=(
                        str(
                            refreshed_summary_proof.get('source_run_id')
                            or ''
                        ).strip()
                        if refreshed_summary_proof is not None
                        else None
                    ),
                )
            )
            if failed_child_error is not None:
                return reject(
                    'terminal_continuation_failed_lease_loss_evidence_invalid',
                    field=failed_child_error,
                )

        backfilled_continuation_evidence = dict(continuation_evidence)
        continuation_evidence_changed = False
        if not persisted_scope_proof_present:
            backfilled_summary_proof = dict(summary_proof)
            backfilled_summary_proof['completed_scope_proof'] = dict(
                original_compact_cutoff_resolution[
                    'completed_scope_proof'
                ]
            )
            backfilled_continuation_evidence['summary_proof'] = (
                backfilled_summary_proof
            )
            continuation_evidence_changed = True
        if refreshed_summary_proof is not None:
            backfilled_continuation_evidence[
                'completed_prefix_summary_proof'
            ] = refreshed_summary_proof
            continuation_evidence_changed = True
        if continuation_evidence_changed:
            metadata['terminal_continuation_evidence'] = (
                backfilled_continuation_evidence
            )

        resume_count = _as_int(
            metadata.get('terminal_continuation_resume_count')
        ) + 1
        persisted_stage_outcomes = {
            stage_id: _stage_row_outcome(stage_rows_by_id[stage_id])
            for stage_id in satisfied_prefix
        }
        active_projection = (
            _project_terminal_continuation_metadata_to_current_contract(
                metadata
            )
        )
        if active_projection is None:
            return reject('terminal_continuation_suffix_mismatch')
        metadata, active_resolved_stages, _ = active_projection
        resumed_stage_statuses = dict(
            metadata.get('stage_statuses') or {}
        )
        resumed_stage_statuses.update(
            {
                stage_id: str(
                    stage_rows_by_id[stage_id].status or ''
                ).strip().lower()
                for stage_id in satisfied_prefix
            }
        )
        resumed_stage_statuses.update(
            {
                stage_id: 'pending'
                for stage_id in active_continuation_suffix[
                    first_unfinished_index:
                ]
            }
        )
        metadata.update(
            {
                'terminal_continuation_resume_count': resume_count,
                'terminal_continuation_resumed_at': now.isoformat(),
                'terminal_continuation_resumed_from_status': (
                    current_status
                ),
                'terminal_continuation_resume_stage': (
                    first_unfinished_stage
                ),
                'terminal_continuation_completed_prefix': list(
                    satisfied_prefix
                ),
                'stage_statuses': resumed_stage_statuses,
            }
        )
        if failed_lease_child_run_id:
            metadata[
                'terminal_continuation_feedback_lease_loss_run_id'
            ] = failed_lease_child_run_id
        for stage_id in active_continuation_suffix[
            first_unfinished_index:
        ]:
            stage_row = stage_rows_by_id[stage_id]
            stage_row.status = 'pending'
            stage_row.processed = 0
            stage_row.total = 0
            stage_row.succeeded = 0
            stage_row.failed = 0
            stage_row.remaining = 0
            stage_row.current_step = 'terminal_continuation_pending'
            stage_row.current_activity = (
                'Pending reclaimed terminal continuation from '
                f'{first_unfinished_stage}'
            )
            stage_row.current_symbol = None
            stage_row.current_period = None
            stage_row.started_at = now
            stage_row.updated_at = now
            stage_row.completed_at = None
            stage_row.error_message = None
            stage_row.source_run_ids = {}
            stage_row.details = {}

        run_row.status = 'running'
        run_row.current_stage = first_unfinished_stage
        run_row.updated_at = now
        run_row.completed_at = None
        run_row.error_message = None
        run_row.run_metadata = metadata
        session.flush()

        pipeline_run = self._serialize_run(
            run_row,
            [
                stage_rows_by_id[stage_id]
                for stage_id in active_resolved_stages
            ],
        )
        return {
            'claimed': True,
            'resumed': True,
            'reason': 'terminal_continuation_reclaimed',
            'pipeline_run_id': normalized_pipeline_run_id,
            'pipeline_run': pipeline_run,
            'resume_from_stage': first_unfinished_stage,
            'persisted_stage_outcomes': persisted_stage_outcomes,
            'knowledge_cutoff_resolution': compact_cutoff_resolution,
        }

    def converge_terminal_stages_run(
        self,
        *,
        pipeline_run_id: int,
        allow_satisfied_terminal: bool = False,
    ) -> dict[str, Any]:
        """Finalize an orphaned parent from complete persisted stage evidence.

        The caller must own the provider admission fence before asking a
        still-running parent to converge. This closes the checkpoint window
        where every stage commit succeeded but the final parent commit did
        not. Automatic follow-up recovery may explicitly opt in to sealing an
        already-terminal satisfied parent as non-resumable while preserving
        its status and diagnostics.
        """
        normalized_pipeline_run_id = int(pipeline_run_id)
        now = _utcnow()
        with session_scope() as session:
            run_row = session.execute(
                select(DailyPipelineRun)
                .where(DailyPipelineRun.id == normalized_pipeline_run_id)
                .with_for_update()
            ).scalar_one_or_none()
            if run_row is None:
                return {
                    'updated': False,
                    'pipeline_run_id': normalized_pipeline_run_id,
                    'status': None,
                    'reason': 'run_not_found',
                }

            current_status = str(run_row.status or '').strip().lower()
            converging_interrupted_parent = current_status in {
                'interrupted',
                'running',
            }
            sealing_satisfied_terminal = bool(
                allow_satisfied_terminal
                and current_status in {'completed', 'partial', 'skipped'}
            )
            if not (
                converging_interrupted_parent
                or sealing_satisfied_terminal
            ):
                return {
                    'updated': False,
                    'pipeline_run_id': normalized_pipeline_run_id,
                    'status': current_status,
                    'reason': 'run_not_convergeable',
                }

            metadata = (
                dict(run_row.run_metadata)
                if isinstance(run_row.run_metadata, Mapping)
                else {}
            )
            raw_resolved_stages = metadata.get('resolved_stages')
            if (
                not isinstance(raw_resolved_stages, list)
                or not raw_resolved_stages
                or any(
                    not isinstance(stage_id, str) or not stage_id.strip()
                    for stage_id in raw_resolved_stages
                )
            ):
                return {
                    'updated': False,
                    'pipeline_run_id': normalized_pipeline_run_id,
                    'status': current_status,
                    'reason': 'resolved_stages_unavailable',
                }
            resolved_stages = list(
                dict.fromkeys(
                    str(stage_id).strip()
                    for stage_id in raw_resolved_stages
                )
            )
            continuation_marker_valid = (
                terminal_continuation_marker_is_valid(metadata)
            )
            legacy_evaluation_retired = False
            if continuation_marker_valid:
                active_projection = (
                    _project_terminal_continuation_metadata_to_current_contract(
                        metadata
                    )
                )
                if active_projection is not None:
                    (
                        metadata,
                        resolved_stages,
                        legacy_evaluation_retired,
                    ) = active_projection

            stage_rows = list(
                session.execute(
                    select(DailyPipelineStageRun)
                    .where(
                        DailyPipelineStageRun.pipeline_run_id
                        == normalized_pipeline_run_id,
                        DailyPipelineStageRun.stage_id.in_(resolved_stages),
                    )
                    .with_for_update()
                ).scalars()
            )
            persisted_stage_outcomes = {
                str(stage_row.stage_id).strip(): _stage_row_outcome(stage_row)
                for stage_row in stage_rows
            }
            missing_stages = [
                stage_id
                for stage_id in resolved_stages
                if stage_id not in persisted_stage_outcomes
            ]
            if missing_stages:
                return {
                    'updated': False,
                    'pipeline_run_id': normalized_pipeline_run_id,
                    'status': current_status,
                    'reason': 'resolved_stage_rows_missing',
                    'missing_stages': missing_stages,
                }

            stage_statuses = {
                stage_id: str(persisted_stage_outcomes[stage_id]['status'])
                for stage_id in resolved_stages
            }
            outcome_is_satisfied = (
                daily_pipeline_prefix_outcome_is_satisfied
                if continuation_marker_valid
                else daily_pipeline_outcome_is_satisfied
            )
            incomplete_stages = {
                stage_id: status
                for stage_id, status in stage_statuses.items()
                if not outcome_is_satisfied(
                    persisted_stage_outcomes[stage_id]
                )
            }
            if incomplete_stages:
                return {
                    'updated': False,
                    'pipeline_run_id': normalized_pipeline_run_id,
                    'status': current_status,
                    'reason': 'resolved_stages_incomplete',
                    'incomplete_stages': incomplete_stages,
                }

            warning_metadata = daily_pipeline_warning_metadata(
                persisted_stage_outcomes,
            )
            warning_stage_ids = set(warning_metadata['warning_stage_ids'])
            parent_statuses = {
                stage_id: status
                for stage_id, status in stage_statuses.items()
                if stage_id not in warning_stage_ids
            }
            if any(
                status == 'partial'
                for status in parent_statuses.values()
            ):
                terminal_status = 'partial'
            elif parent_statuses and all(
                status == 'skipped'
                for status in parent_statuses.values()
            ):
                terminal_status = 'skipped'
            else:
                terminal_status = 'completed'
            if sealing_satisfied_terminal:
                optional_warning_upgrade = bool(
                    current_status == 'partial'
                    and terminal_status == 'completed'
                    and warning_stage_ids
                )
                retired_evaluation_upgrade = bool(
                    legacy_evaluation_retired
                    and current_status == 'partial'
                    and terminal_status == 'completed'
                )
                if (
                    terminal_status != current_status
                    and not optional_warning_upgrade
                    and not retired_evaluation_upgrade
                ):
                    return {
                        'updated': False,
                        'pipeline_run_id': normalized_pipeline_run_id,
                        'status': current_status,
                        'reason': 'terminal_status_mismatch',
                        'expected_status': terminal_status,
                    }
                if metadata.get('resumable') is False:
                    return {
                        'updated': False,
                        'pipeline_run_id': normalized_pipeline_run_id,
                        'status': current_status,
                        'reason': 'already_non_resumable',
                        'resolved_stages': resolved_stages,
                        'stage_statuses': stage_statuses,
                    }
                merged_stage_statuses = (
                    dict(metadata.get('stage_statuses') or {})
                    if isinstance(metadata.get('stage_statuses'), Mapping)
                    else {}
                )
                merged_stage_statuses.update(stage_statuses)
                metadata.update(
                    {
                        'resumable': False,
                        'terminal_satisfaction_confirmed_at': (
                            now.isoformat()
                        ),
                        'stage_statuses': merged_stage_statuses,
                        **warning_metadata,
                    }
                )
                if optional_warning_upgrade or retired_evaluation_upgrade:
                    run_row.status = terminal_status
                    run_row.error_message = None
                if legacy_evaluation_retired:
                    run_row.current_stage = resolved_stages[-1]
                run_row.updated_at = now
                run_row.run_metadata = metadata
                return {
                    'updated': True,
                    'pipeline_run_id': normalized_pipeline_run_id,
                    'status': terminal_status,
                    'resolved_stages': resolved_stages,
                    'stage_statuses': stage_statuses,
                }

            metadata.update(
                {
                    'resumable': False,
                    'converged_at': now.isoformat(),
                    'converged_from_status': current_status,
                    'stage_statuses': stage_statuses,
                    **warning_metadata,
                }
            )
            run_row.status = terminal_status
            if legacy_evaluation_retired:
                run_row.current_stage = resolved_stages[-1]
            run_row.error_message = None
            run_row.completed_at = now
            run_row.updated_at = now
            run_row.run_metadata = metadata

            return {
                'updated': True,
                'pipeline_run_id': normalized_pipeline_run_id,
                'status': terminal_status,
                'resolved_stages': resolved_stages,
                'stage_statuses': stage_statuses,
            }

    def link_eod_run(
        self,
        *,
        pipeline_run_id: int,
        eod_run_id: int,
    ) -> dict[str, int]:
        now = _utcnow()
        with session_scope() as session:
            run_row = session.execute(
                select(DailyPipelineRun)
                .where(DailyPipelineRun.id == int(pipeline_run_id))
                .with_for_update()
            ).scalar_one_or_none()
            if run_row is None:
                raise ValueError(f'daily pipeline run not found: {pipeline_run_id}')
            if run_row.status not in ACTIVE_DAILY_PIPELINE_STATUSES:
                raise ValueError(
                    f'daily pipeline run is not active: '
                    f'{pipeline_run_id} ({run_row.status})'
                )
            eod_run = session.get(EODCollectionRun, int(eod_run_id))
            if eod_run is None:
                raise ValueError(f'EOD collection run not found: {eod_run_id}')
            if eod_run.trade_date != run_row.market_date:
                raise ValueError(
                    'daily pipeline and EOD collection market dates do not match'
                )
            if (
                eod_run.market != 'KRX'
                or eod_run.source != 'pykrx'
                or eod_run.trigger != run_row.trigger
            ):
                raise ValueError(
                    'daily pipeline and EOD collection contexts do not match'
                )

            eod_metadata = dict(
                eod_run.run_metadata
                if isinstance(
                    getattr(eod_run, 'run_metadata', None),
                    dict,
                )
                else {}
            )
            reverse_pipeline_run_id = _as_int(
                eod_metadata.get('daily_pipeline_run_id')
            )
            if reverse_pipeline_run_id not in {0, int(pipeline_run_id)}:
                raise ValueError(
                    'EOD collection run is linked to a different daily '
                    'pipeline run'
                )
            eod_metadata['daily_pipeline_run_id'] = int(pipeline_run_id)
            eod_run.run_metadata = eod_metadata

            metadata = dict(run_row.run_metadata or {})
            metadata['eod_collection_run_id'] = int(eod_run_id)
            run_row.run_metadata = metadata
            run_row.updated_at = now
        return {
            'pipeline_run_id': int(pipeline_run_id),
            'eod_run_id': int(eod_run_id),
        }

    @_publish_live_interruptions
    def mark_active_runs_interrupted(
        self,
        *,
        reason: str,
    ) -> dict[str, Any]:
        now = _utcnow()
        interrupted_run_ids: list[int] = []
        interrupted_eod_run_ids: list[int] = []
        augmented_eod_run_ids: list[int] = []
        provider_lock_owned_run_ids: list[int] = []
        ambiguous_eod_link_run_ids: list[int] = []
        with session_scope() as session:
            run_rows = list(
                session.execute(
                    select(DailyPipelineRun).where(
                        DailyPipelineRun.status.in_(
                            ACTIVE_DAILY_PIPELINE_STATUSES
                        )
                    )
                ).scalars()
            )
            for run_row in run_rows:
                expected_market_date = _normalize_market_date(run_row.market_date)
                stage_rows = list(
                    session.execute(
                        select(DailyPipelineStageRun).where(
                            DailyPipelineStageRun.pipeline_run_id == run_row.id
                        )
                    ).scalars()
                )
                run_metadata = (
                    run_row.run_metadata
                    if isinstance(run_row.run_metadata, dict)
                    else {}
                )
                has_eod_reference = _as_int(
                    run_metadata.get('eod_collection_run_id')
                ) > 0 or any(
                    _as_int(
                        (stage_row.source_run_ids or {}).get('eod_run_id')
                        if isinstance(stage_row.source_run_ids, dict)
                        else None
                    )
                    > 0
                    for stage_row in stage_rows
                )
                entrypoint = str(
                    run_metadata.get('entrypoint') or ''
                ).strip()
                resolved_stage_ids = {
                    str(stage_id).strip()
                    for stage_id in (
                        run_metadata.get('resolved_stages') or []
                    )
                    if str(stage_id).strip()
                }
                is_auto_pykrx_parent = bool(
                    run_metadata.get('mode') == 'daily_auto'
                    or entrypoint
                    == 'PYKRX_BACKFILL_SERVICE.run_daily_pipeline_if_due'
                    or run_row.trigger == 'auto_eod_followup_resume'
                )
                is_internal_pykrx_parent = bool(
                    entrypoint == 'daily_pipeline_stage_service.run'
                    and 'price_collection' in resolved_stage_ids
                )
                is_pykrx_parent = bool(
                    is_auto_pykrx_parent or is_internal_pykrx_parent
                )
                if has_eod_reference or is_pykrx_parent:
                    admission_keys = (
                        eod_collection_admission_advisory_lock_keys(
                            market='KRX',
                            source='daily_price_bars',
                        )
                    )
                    if admission_keys is None:
                        raise RuntimeError(
                            'daily price-bar admission lock is unavailable'
                        )
                    admission_source_key, admission_trade_key = (
                        admission_keys
                    )
                    source_key, trade_key = eod_collection_advisory_lock_keys(
                        market='KRX',
                        trade_date=expected_market_date,
                        source='daily_price_bars',
                    )
                    lock_acquired = bool(
                        session.execute(
                            text(
                                'SELECT CASE WHEN '
                                'pg_try_advisory_xact_lock_shared('
                                f'{admission_source_key}, '
                                f'{admission_trade_key}) '
                                'THEN pg_try_advisory_xact_lock('
                                ':source_key, :trade_key) ELSE FALSE END'
                            ),
                            {
                                'source_key': source_key,
                                'trade_key': trade_key,
                            },
                        ).scalar()
                    )
                    if not lock_acquired:
                        provider_lock_owned_run_ids.append(int(run_row.id))
                        continue
                # A run can finish after the initial scan, including parents
                # without a PyKRX provider fence.
                session.refresh(run_row, with_for_update=True)
                for stage_row in stage_rows:
                    session.refresh(stage_row, with_for_update=True)
                if run_row.status not in ACTIVE_DAILY_PIPELINE_STATUSES:
                    continue

                linked_eod_ids: list[int] = []
                metadata_eod_run_id = _as_int(
                    (run_row.run_metadata or {}).get('eod_collection_run_id')
                    if isinstance(run_row.run_metadata, dict)
                    else None
                )
                if metadata_eod_run_id > 0:
                    linked_eod_ids.append(metadata_eod_run_id)
                for stage_row in stage_rows:
                    source_run_ids = (
                        stage_row.source_run_ids
                        if isinstance(stage_row.source_run_ids, dict)
                        else {}
                    )
                    eod_run_id = _as_int(source_run_ids.get('eod_run_id'))
                    if eod_run_id > 0 and eod_run_id not in linked_eod_ids:
                        linked_eod_ids.append(eod_run_id)

                linked_eod_runs: list[EODCollectionRun] = []
                for eod_run_id in linked_eod_ids:
                    eod_run = session.get(EODCollectionRun, eod_run_id)
                    if eod_run is not None:
                        session.refresh(eod_run, with_for_update=True)
                    if (
                        eod_run is not None
                        and eod_run.status in STARTUP_RECOVERABLE_EOD_STATUSES
                        and eod_run.market == 'KRX'
                        and eod_run.source == 'pykrx'
                        and eod_run.trade_date == expected_market_date
                        and eod_run.trigger == run_row.trigger
                    ):
                        linked_eod_runs.append(eod_run)

                # A process can stop after the provider row is committed but
                # before the parent-side link commits. Recover that narrow
                # window only through the exact reverse metadata authority;
                # same-date/trigger proximity is never ownership evidence.
                if not linked_eod_ids and is_pykrx_parent:
                    fallback_eod_runs = list(
                        session.execute(
                            select(EODCollectionRun)
                            .where(
                                EODCollectionRun.market == 'KRX',
                                EODCollectionRun.source == 'pykrx',
                                EODCollectionRun.trade_date
                                == expected_market_date,
                                EODCollectionRun.trigger == run_row.trigger,
                                EODCollectionRun.status.in_(
                                    STARTUP_RECOVERABLE_EOD_STATUSES
                                ),
                                EODCollectionRun.run_metadata[
                                    'daily_pipeline_run_id'
                                ].as_integer()
                                == int(run_row.id),
                            )
                            .order_by(
                                EODCollectionRun.started_at.desc(),
                                EODCollectionRun.id.desc(),
                            )
                            .limit(2)
                        ).scalars()
                    )
                    if len(fallback_eod_runs) > 1:
                        ambiguous_eod_link_run_ids.append(int(run_row.id))
                        linked_eod_runs = []
                    else:
                        for eod_run in fallback_eod_runs:
                            session.refresh(eod_run, with_for_update=True)
                        linked_eod_runs = [
                            eod_run
                            for eod_run in fallback_eod_runs
                            if eod_run.status in STARTUP_RECOVERABLE_EOD_STATUSES
                            and eod_run.market == 'KRX'
                            and eod_run.source == 'pykrx'
                            and eod_run.trade_date == expected_market_date
                            and eod_run.trigger == run_row.trigger
                        ]

                if len({int(row.id) for row in linked_eod_runs}) > 1:
                    ambiguous_eod_link_run_ids.append(int(run_row.id))
                    linked_eod_runs = []

                if not resolved_stage_ids:
                    resolved_stage_ids = {
                        str(stage_row.stage_id).strip()
                        for stage_row in stage_rows
                        if str(getattr(stage_row, 'stage_id', '')).strip()
                    }
                stage_outcomes = {
                    str(stage_row.stage_id).strip(): _stage_row_outcome(
                        stage_row
                    )
                    for stage_row in stage_rows
                    if str(getattr(stage_row, 'stage_id', '')).strip()
                }
                has_incomplete_downstream = any(
                    stage_id != 'price_collection'
                    and not daily_pipeline_outcome_is_satisfied(
                        stage_outcomes.get(stage_id)
                    )
                    for stage_id in resolved_stage_ids
                )

                interrupted_run_ids.append(int(run_row.id))
                metadata = dict(run_row.run_metadata or {})
                metadata['interrupted_reason'] = reason
                metadata['interrupted_at'] = now.isoformat()
                metadata['resumable'] = True
                run_row.status = 'interrupted'
                run_row.error_message = reason
                run_row.completed_at = now
                run_row.updated_at = now
                run_row.run_metadata = metadata

                for stage_row in stage_rows:
                    if stage_row.status not in ACTIVE_DAILY_PIPELINE_STATUSES:
                        continue
                    details = dict(stage_row.details or {})
                    details['interrupted_reason'] = reason
                    details['resumable'] = True
                    stage_row.status = 'interrupted'
                    stage_row.remaining = max(
                        _as_int(stage_row.total) - _as_int(stage_row.processed),
                        0,
                    )
                    stage_row.error_message = reason
                    stage_row.current_step = 'core_restart_interrupted'
                    stage_row.current_activity = reason
                    stage_row.completed_at = now
                    stage_row.updated_at = now
                    stage_row.details = details
                if not linked_eod_runs:
                    continue
                eod_run = linked_eod_runs[0]
                eod_run_id = int(eod_run.id)
                metadata = dict(eod_run.run_metadata or {})
                symbols_total = max(_as_int(eod_run.symbols_total), 0)
                persisted_symbols = [
                    str(symbol).strip()
                    for symbol in session.execute(
                        select(Symbol.symbol)
                        .join(DailyPriceBar, DailyPriceBar.symbol_id == Symbol.id)
                        .where(
                            daily_price_bar_has_current_eod_run_provenance(
                                eod_run_id,
                            ),
                            DailyPriceBar.trade_date == expected_market_date,
                        )
                        .distinct()
                        .order_by(Symbol.symbol.asc())
                    ).scalars()
                    if str(symbol).strip()
                ]
                persisted_symbol_set = set(persisted_symbols)
                requested_symbols = list(
                    dict.fromkeys(
                        str(symbol).strip()
                        for symbol in (
                            metadata.get('requested_symbols') or []
                        )
                        if str(symbol).strip()
                    )
                )
                requested_symbol_set = set(requested_symbols)
                has_exact_requested_scope = bool(
                    requested_symbols
                    and len(requested_symbol_set) == symbols_total
                )
                unexpected_persisted_symbols = (
                    sorted(persisted_symbol_set - requested_symbol_set)
                    if has_exact_requested_scope
                    else []
                )
                metadata['unexpected_persisted_symbols'] = (
                    unexpected_persisted_symbols
                )
                metadata['unexpected_persisted_symbols_count'] = len(
                    unexpected_persisted_symbols
                )
                inherited_downstream_symbols = list(
                    dict.fromkeys(
                        str(symbol).strip()
                        for symbol in (
                            metadata.get(
                                'inherited_downstream_retry_symbols'
                            )
                            or []
                        )
                        if str(symbol).strip()
                    )
                )
                inherited_day_symbol_set: set[str] = set()
                if inherited_downstream_symbols:
                    inherited_day_symbol_set = {
                        str(symbol).strip()
                        for symbol in session.execute(
                            select(Symbol.symbol)
                            .join(
                                DailyPriceBar,
                                DailyPriceBar.symbol_id == Symbol.id,
                            )
                            .where(
                                DailyPriceBar.trade_date
                                == expected_market_date,
                                Symbol.symbol.in_(
                                    inherited_downstream_symbols
                                ),
                            )
                            .distinct()
                            .order_by(Symbol.symbol.asc())
                        ).scalars()
                        if str(symbol).strip()
                    }
                reconciled_inherited_downstream_symbols = [
                    symbol
                    for symbol in inherited_downstream_symbols
                    if symbol in inherited_day_symbol_set
                ]
                inherited_day_symbol_set = set(
                    reconciled_inherited_downstream_symbols
                )
                metadata['inherited_downstream_retry_symbols'] = (
                    reconciled_inherited_downstream_symbols
                )
                metadata['inherited_downstream_retry_symbols_count'] = len(
                    reconciled_inherited_downstream_symbols
                )
                reconciled_failed_symbols = [
                    str(symbol).strip()
                    for symbol in (metadata.get('failed_symbols') or [])
                    if str(symbol).strip()
                    and str(symbol).strip() not in persisted_symbol_set
                ]
                reconciled_unattempted_symbols = [
                    str(symbol).strip()
                    for symbol in (metadata.get('unattempted_symbols') or [])
                    if str(symbol).strip()
                    and str(symbol).strip() not in persisted_symbol_set
                ]
                known_retry_symbols = set(
                    [
                        *reconciled_failed_symbols,
                        *reconciled_unattempted_symbols,
                    ]
                )
                for symbol in requested_symbols:
                    if (
                        not symbol
                        or symbol in persisted_symbol_set
                        or symbol in known_retry_symbols
                    ):
                        continue
                    reconciled_unattempted_symbols.append(symbol)
                    known_retry_symbols.add(symbol)
                metadata['failed_symbols'] = reconciled_failed_symbols
                metadata['unattempted_symbols'] = (
                    reconciled_unattempted_symbols
                )
                price_retry_symbols = known_retry_symbols
                exact_symbols_succeeded = len(
                    requested_symbol_set & persisted_symbol_set
                )
                reconciled_symbols_succeeded = (
                    exact_symbols_succeeded
                    if has_exact_requested_scope
                    else min(
                        max(
                            _as_int(eod_run.symbols_succeeded),
                            len(persisted_symbols),
                        ),
                        symbols_total,
                    )
                )
                reconciled_symbols_failed = max(
                    symbols_total - reconciled_symbols_succeeded,
                    0,
                )
                requested_success_symbols = [
                    symbol
                    for symbol in requested_symbols
                    if symbol not in price_retry_symbols
                    and symbol in persisted_symbol_set
                ]
                existing_downstream_retry_symbols = list(
                    dict.fromkeys(
                        str(symbol).strip()
                        for symbol in (
                            metadata.get('downstream_retry_symbols') or []
                        )
                        if str(symbol).strip()
                    )
                )
                downstream_retry_symbols: list[str] = []
                seen_downstream_symbols: set[str] = set()
                for raw_symbol in [
                    *requested_success_symbols,
                    *existing_downstream_retry_symbols,
                    *persisted_symbols,
                ]:
                    symbol = str(raw_symbol).strip()
                    if (
                        not symbol
                        or symbol in price_retry_symbols
                        or (
                            symbol not in persisted_symbol_set
                            and symbol not in inherited_day_symbol_set
                        )
                        or (
                            has_exact_requested_scope
                            and symbol not in requested_symbol_set
                            and symbol not in inherited_day_symbol_set
                        )
                        or symbol in seen_downstream_symbols
                    ):
                        continue
                    seen_downstream_symbols.add(symbol)
                    downstream_retry_symbols.append(symbol)
                if not has_incomplete_downstream:
                    existing_downstream_retry_symbol_set = set(
                        existing_downstream_retry_symbols
                    )
                    downstream_retry_symbols = [
                        symbol
                        for symbol in downstream_retry_symbols
                        if symbol in existing_downstream_retry_symbol_set
                    ]

                stage_progress = dict(metadata.get('stage_progress') or {})
                for stage_id, raw_progress in list(stage_progress.items()):
                    if not isinstance(raw_progress, dict):
                        continue
                    progress = dict(raw_progress)
                    if (
                        str(progress.get('status') or '').strip().lower()
                        != 'running'
                    ):
                        continue
                    progress.update(
                        {
                            'status': 'failed',
                            'current_step': 'core_restart_interrupted',
                            'current_activity': reason,
                            'completed_at': now.isoformat(),
                            'updated_at': now.isoformat(),
                        }
                    )
                    stage_progress[stage_id] = progress
                metadata.update(
                    {
                        'stage_progress': stage_progress,
                        'interrupted_reason': reason,
                        'interrupted_at': now.isoformat(),
                        'resumable': True,
                        'downstream_retry_symbols': downstream_retry_symbols,
                        'downstream_retry_symbols_count': len(
                            downstream_retry_symbols
                        ),
                        'collection_coverage_checked_at': now.isoformat(),
                        'collection_persisted_symbols_count': len(
                            persisted_symbols
                        ),
                        'collection_expected_symbols_count': symbols_total,
                        'collection_coverage_inconsistent': bool(
                            has_exact_requested_scope
                            and (
                                reconciled_symbols_failed
                                or unexpected_persisted_symbols
                            )
                        ),
                    }
                )
                if isinstance(metadata.get('failed_symbols'), list):
                    metadata['failed_symbols_count'] = len(
                        metadata['failed_symbols']
                    )
                if isinstance(metadata.get('unattempted_symbols'), list):
                    metadata['unattempted_symbols_count'] = len(
                        metadata['unattempted_symbols']
                    )

                if eod_run.status == 'running':
                    interrupted_eod_run_ids.append(eod_run_id)
                    metadata.update(
                        {
                            'current_step': 'core_restart_interrupted',
                            'current_activity': reason,
                            'last_progress_at': now.isoformat(),
                        }
                    )
                    eod_run.symbols_succeeded = reconciled_symbols_succeeded
                    eod_run.symbols_failed = reconciled_symbols_failed
                    prices_complete = bool(
                        symbols_total > 0
                        and eod_run.symbols_succeeded == symbols_total
                        and not price_retry_symbols
                    )
                    eod_run.status = (
                        'completed_with_errors' if prices_complete else 'failed'
                    )
                    eod_run.error_message = reason
                    eod_run.completed_at = now
                else:
                    augmented_eod_run_ids.append(eod_run_id)
                    if has_exact_requested_scope:
                        eod_run.symbols_succeeded = (
                            reconciled_symbols_succeeded
                        )
                        eod_run.symbols_failed = reconciled_symbols_failed
                        if reconciled_symbols_failed:
                            eod_run.status = 'completed_with_errors'
                            if not eod_run.error_message:
                                eod_run.error_message = (
                                    'Persisted price coverage is incomplete '
                                    'for the admitted symbol scope after '
                                    'restart reconciliation.'
                                )
                    metadata.update(
                        {
                            'followup_interrupted_reason': reason,
                            'followup_interrupted_at': now.isoformat(),
                            'followup_recovery_required': bool(
                                downstream_retry_symbols
                            ),
                        }
                    )
                eod_run.run_metadata = metadata
        return {
            'interrupted_runs': len(interrupted_run_ids),
            'run_ids': interrupted_run_ids,
            'interrupted_eod_runs': len(interrupted_eod_run_ids),
            'interrupted_eod_run_ids': interrupted_eod_run_ids,
            'augmented_eod_run_ids': augmented_eod_run_ids,
            'provider_lock_owned_run_ids': provider_lock_owned_run_ids,
            'ambiguous_eod_link_run_ids': ambiguous_eod_link_run_ids,
            'reason': reason,
        }


daily_pipeline_run_state_service = DailyPipelineRunStateService()
