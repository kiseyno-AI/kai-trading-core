from __future__ import annotations

from collections import defaultdict
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import logging
import math
import re
import threading
import time
from typing import Any, Callable, Mapping, Sequence
from uuid import uuid4

from sqlalchemy import select, text

from app.agent_context.orchestrator_helpers import normalize_requested_symbols as _normalize_requested_symbols
from app.agent_context.prerequisite_service import agent_feedback_prerequisite_service
from app.agent_context.eligibility import (
    AGENT_FEEDBACK_ELIGIBILITY_FILTERS,
    AGENT_FEEDBACK_ELIGIBILITY_RULE,
    build_agent_feedback_eligibility_diagnostics,
    build_agent_feedback_role_funnel,
    load_agent_feedback_eligible_symbols,
    load_agent_feedback_eligibility_records,
    resolve_agent_feedback_scope,
)
from app.agent_context.feedback_failure_taxonomy import FeedbackFailureKind
from app.agent_context.lease_loss_evidence import (
    RETRY_ADMISSION_LEASE_LOSS_SCHEMA_VERSION,
    RETRY_ADMISSION_SCHEMA_VERSION,
    lease_loss_child_receipt_matches,
    terminal_feedback_lease_loss_evidence_error,
)
from app.agent_context.orchestrator_helpers import (
    build_upstream_feedback_bundle as _build_upstream_feedback_bundle,
)
from app.agent_context.orchestrator import agent_feedback_orchestrator
from app.agent_context.progress_service import agent_context_progress_service
from app.agent_context.read_service import (
    resolve_external_news_knowledge_cutoff_for_symbols,
)
from app.agent_context.reuse_service import (
    FUNDAMENTAL_SUMMARIZER_AGENT_NAME,
    FeedbackReuseStaticInputs,
    agent_context_reuse_service,
    is_stale_dispatch_reason,
    recovered_feedback_source,
)
from app.agent_context.roles import (
    DECISION_SUPPORT_AGENT_NAMES,
    DEFAULT_AGENT_NAMES,
    SUMMARIZER_AGENT_NAMES,
)
from app.agent_context.signal_decider_weekly_learning_service import (
    signal_decider_weekly_learning_service,
)
from app.agent_context.run_modes import (
    DAILY_RETRY_CYCLE_MODE,
    FEEDBACK_SCOPE_AUTHORITY_COMPLETED_SUMMARY_INTERSECTION,
    FEEDBACK_SCOPE_AUTHORITY_SCHEMA_VERSION,
    FEEDBACK_SCOPE_MODE_BROAD_FEEDBACK_UNIVERSE,
    FEEDBACK_SCOPE_MODE_DECIDER_SCOPE_FAST_PATH,
    OPENCLAW_SHARED_DISPATCH_CIRCUIT_BREAKER_SCHEMA_VERSION,
    OPENCLAW_SHARED_DISPATCH_ORCHESTRATOR_SOURCE,
    OPENCLAW_SHARED_DISPATCH_RETRYABLE_FAILURE_KINDS,
    OPENCLAW_SHARED_DISPATCH_STOP_FAILURE_KINDS,
    normalize_feedback_scope_mode,
)
from app.agent_context.run_state_service import (
    agent_context_feedback_run_state_service,
    resolve_effective_decider_scope_authority_from_runs,
)
from app.agent_context.runtime_state import RuntimeFeedbackRunState, runtime_feedback_state_store
from app.core.settings import settings
from app.db import session_scope
from app.db_models import (
    AgentContextFeedback,
    AgentContextFeedbackFailure,
    AgentContextFeedbackRun,
    AgentFeedbackSessionCleanupFailure,
    SignalDeciderDecisionSnapshot,
)
from app.eod.summary_cutoff_contract import (
    COMPLETED_SUMMARIZER_INTERSECTION_PROOF_VERSION,
)
from app.market.session import (
    latest_krx_trading_date,
    next_krx_trading_date,
)
from app.market.clock import get_market_state

EXPECTED_ROLES: tuple[str, ...] = DEFAULT_AGENT_NAMES
CHILD_RUN_LINEAGE_SCHEMA_VERSION = 'agent_feedback_child_run_lineage_v1'
REUSE_FEEDBACK_EVIDENCE_SCHEMA_VERSION = 'agent_feedback_reuse_evidence_v1'
_LEASE_LOSS_REUSABLE_PARENT_STATUS = 'abandoned_lease_loss_reusable'
_POINT_IN_TIME_MODE_MISMATCH_CHILD_STATUS = (
    'point_in_time_recovery_mode_mismatch'
)
WEEKLY_POLICY_REBIND_SCHEMA_VERSION = 'weekly_policy_rebind_v1'
WEEKLY_POLICY_REBIND_RETRY_LINEAGE_SCHEMA_VERSION = (
    'weekly_policy_rebind_retry_lineage_v1'
)
logger = logging.getLogger(__name__)


def _normalize_optional_symbol_scope(symbols: Sequence[str]) -> list[str]:
    normalized: list[str] = []
    seen: set[str] = set()
    for raw_symbol in symbols:
        for piece in str(raw_symbol or '').split(','):
            symbol = piece.strip().upper()
            if not symbol or symbol in seen:
                continue
            seen.add(symbol)
            normalized.append(symbol)
    return normalized


def _ordered_symbol_union(symbol_scopes: Sequence[Sequence[str]]) -> list[str]:
    ordered: list[str] = []
    seen: set[str] = set()
    for scope in symbol_scopes:
        for symbol in _normalize_optional_symbol_scope(scope):
            if symbol in seen:
                continue
            seen.add(symbol)
            ordered.append(symbol)
    return ordered


def _resolve_terminal_role_success_scopes(
    *,
    progress_summary: Mapping[str, Any],
    roles: Sequence[str],
    expected_role_symbol_scopes: Mapping[
        str,
        Sequence[str],
    ] | None = None,
    allow_empty_roles: bool = False,
) -> dict[str, Any]:
    """Validate exact terminal success/failure partitions for every role.

    A terminal partial run may contain useful results, but aggregate coverage
    is not enough to authorize downstream work.  This validator reconciles
    each role's admitted scope, exact failed-symbol partition, and terminal
    counts without choosing intersection or independent-lane semantics.
    Any missing or contradictory evidence fails closed.
    """

    normalized_roles = tuple(
        str(role or '').strip().lower() for role in roles
    )
    base_result: dict[str, Any] = {
        'ready': False,
        'reason': 'terminal_role_scope_unproven',
        'completed_symbols': [],
        'admitted_symbols': [],
    }
    if (
        not normalized_roles
        or len(set(normalized_roles)) != len(normalized_roles)
        or not isinstance(progress_summary, Mapping)
    ):
        return base_result

    run_status = str(
        progress_summary.get('run_status') or ''
    ).strip().lower()
    run_table_status = str(
        progress_summary.get('run_table_status') or ''
    ).strip().lower()
    try:
        run_completed_at = _normalize_admission_knowledge_cutoff(
            progress_summary.get('run_completed_at')
        )
    except (TypeError, ValueError):
        run_completed_at = None
    if (
        run_status not in {'completed', 'partial'}
        or run_table_status != run_status
        or progress_summary.get('is_live') is not False
        or run_completed_at is None
    ):
        return {**base_result, 'reason': 'terminal_role_scope_not_finalized'}

    role_scopes = progress_summary.get('role_symbol_scopes')
    role_counts = progress_summary.get('role_symbol_counts')
    role_progress = progress_summary.get('role_progress')
    completed_by_role = progress_summary.get(
        'completed_symbols_by_role'
    )
    failed_by_role = progress_summary.get('failed_symbols_by_role')
    if not (
        isinstance(role_scopes, Mapping)
        and set(role_scopes) == set(normalized_roles)
        and isinstance(role_counts, Mapping)
        and set(role_counts) == set(normalized_roles)
        and isinstance(role_progress, Mapping)
        and set(role_progress) == set(normalized_roles)
        and isinstance(failed_by_role, Mapping)
        and set(failed_by_role).issubset(normalized_roles)
    ):
        return base_result

    def strict_nonnegative_int(value: Any) -> int | None:
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return None
        return value

    normalized_expected_role_scopes: dict[str, list[str]] | None = None
    if expected_role_symbol_scopes is not None:
        if not (
            isinstance(expected_role_symbol_scopes, Mapping)
            and set(expected_role_symbol_scopes) == set(normalized_roles)
        ):
            return base_result
        normalized_expected_role_scopes = {}
        for role in normalized_roles:
            raw_expected_scope = expected_role_symbol_scopes.get(role)
            if isinstance(raw_expected_scope, (str, bytes)) or not isinstance(
                raw_expected_scope,
                Sequence,
            ):
                return base_result
            expected_scope = _normalize_optional_symbol_scope(
                raw_expected_scope
            )
            if (
                (not expected_scope and not allow_empty_roles)
                or len(expected_scope) != len(raw_expected_scope)
            ):
                return base_result
            normalized_expected_role_scopes[role] = expected_scope

    completed_symbols_by_role: dict[str, list[str]] = {}
    admitted_scopes: list[list[str]] = []
    total_items = 0
    completed_items = 0
    failed_items = 0
    pending_items = 0
    normalized_failed_by_role: dict[str, list[str]] = {}

    for role in normalized_roles:
        raw_scope = role_scopes.get(role)
        raw_failed = failed_by_role.get(role, [])
        role_state = role_progress.get(role)
        if not (
            isinstance(raw_scope, list)
            and isinstance(raw_failed, list)
            and isinstance(role_state, Mapping)
        ):
            return base_result
        scope = _normalize_optional_symbol_scope(raw_scope)
        failed_symbols = _normalize_optional_symbol_scope(raw_failed)
        if (
            raw_scope != scope
            or raw_failed != failed_symbols
            or (not scope and not allow_empty_roles)
            or not set(failed_symbols).issubset(scope)
            or (
                normalized_expected_role_scopes is not None
                and set(scope)
                != set(normalized_expected_role_scopes[role])
            )
        ):
            return base_result

        total = strict_nonnegative_int(role_state.get('total_symbols'))
        processed = strict_nonnegative_int(
            role_state.get('processed_symbols')
        )
        completed = strict_nonnegative_int(
            role_state.get('completed_symbols')
        )
        terminal = strict_nonnegative_int(
            role_state.get('terminal_symbols')
        )
        failed = strict_nonnegative_int(role_state.get('failed_items'))
        in_progress = strict_nonnegative_int(
            role_state.get('in_progress_symbols')
        )
        pending = strict_nonnegative_int(
            role_state.get('pending_symbols')
        )
        retry_pending = strict_nonnegative_int(
            role_state.get('retry_pending_symbols')
        )
        persisted_role_count = strict_nonnegative_int(
            role_counts.get(role)
        )
        if any(
            value is None
            for value in (
                total,
                processed,
                completed,
                terminal,
                failed,
                in_progress,
                pending,
                retry_pending,
                persisted_role_count,
            )
        ):
            return base_result
        expected_role_status = (
            'incomplete'
            if pending > 0 or in_progress > 0
            else 'completed'
            if failed == 0
            else 'completed_with_failures'
            if completed > 0
            else 'failed'
        )
        exact_completed_symbols = sorted(set(scope) - set(failed_symbols))
        if pending > 0 or in_progress > 0:
            raw_completed = (
                completed_by_role.get(role)
                if isinstance(completed_by_role, Mapping)
                else None
            )
            if not isinstance(raw_completed, list):
                return base_result
            exact_completed_symbols = _normalize_optional_symbol_scope(
                raw_completed
            )
            if not (
                raw_completed == exact_completed_symbols
                and len(exact_completed_symbols) == completed
                and set(exact_completed_symbols).issubset(scope)
                and not set(exact_completed_symbols).intersection(
                    failed_symbols
                )
            ):
                return base_result
        if not (
            str(role_state.get('role') or '').strip().lower() == role
            and str(role_state.get('status') or '').strip().lower()
            == expected_role_status
            and str(
                role_state.get('boundary_status') or ''
            ).strip().lower()
            == expected_role_status
            and total == len(scope)
            and persisted_role_count == total
            and processed == completed + failed + in_progress
            and terminal == completed + failed
            and completed + failed + in_progress + pending == total
            and failed == len(failed_symbols)
            and in_progress == 0
            and retry_pending <= failed + pending
        ):
            return base_result

        admitted_scopes.append(scope)
        completed_symbols_by_role[role] = exact_completed_symbols
        normalized_failed_by_role[role] = failed_symbols
        total_items += total
        completed_items += completed
        failed_items += failed
        pending_items += pending

    expected_total = strict_nonnegative_int(
        progress_summary.get('expected_feedback_count')
    )
    reported_completed = strict_nonnegative_int(
        progress_summary.get('completed_feedback_count')
    )
    reported_failed = strict_nonnegative_int(
        progress_summary.get('failed_items')
    )
    if not (
        expected_total == total_items
        and reported_completed == completed_items
        and reported_failed == failed_items
        and completed_items + failed_items + pending_items == total_items
    ):
        return base_result

    expected_run_status = (
        'completed'
        if failed_items == 0
        else 'partial'
        if completed_items > 0
        else 'failed'
    )
    if run_status != expected_run_status:
        return base_result

    admitted_symbols = sorted(set().union(*map(set, admitted_scopes)))
    return {
        'ready': True,
        'reason': 'terminal_role_success_scopes',
        'completed_symbols_by_role': completed_symbols_by_role,
        'admitted_symbols': admitted_symbols,
        'failed_symbols_by_role': normalized_failed_by_role,
        'total_items': total_items,
        'completed_items': completed_items,
        'failed_items': failed_items,
        'pending_items': pending_items,
    }


def resolve_terminal_role_success_intersection(
    *,
    progress_summary: Mapping[str, Any],
    roles: Sequence[str],
    expected_role_symbol_scopes: Mapping[
        str,
        Sequence[str],
    ] | None = None,
) -> dict[str, Any]:
    """Prove the exact symbols completed by every required role."""

    resolution = _resolve_terminal_role_success_scopes(
        progress_summary=progress_summary,
        roles=roles,
        expected_role_symbol_scopes=expected_role_symbol_scopes,
    )
    if resolution.get('ready') is not True:
        return resolution
    completed_by_role = resolution.get('completed_symbols_by_role')
    if not isinstance(completed_by_role, Mapping) or not completed_by_role:
        return {
            'ready': False,
            'reason': 'terminal_role_scope_unproven',
            'completed_symbols': [],
            'admitted_symbols': [],
        }
    completed_intersection = sorted(
        set.intersection(
            *(set(symbols) for symbols in completed_by_role.values())
        )
    )
    if not completed_intersection:
        return {
            'ready': False,
            'reason': 'terminal_role_scope_zero_work',
            'completed_symbols': [],
            'admitted_symbols': [],
        }
    return {
        key: value
        for key, value in {
            **resolution,
            'reason': 'terminal_role_success_intersection',
            'completed_symbols': completed_intersection,
        }.items()
        if key != 'completed_symbols_by_role'
    }


def resolve_terminal_independent_role_success(
    *,
    progress_summary: Mapping[str, Any],
    roles: Sequence[str],
    expected_role_symbol_scopes: Mapping[
        str,
        Sequence[str],
    ] | None = None,
) -> dict[str, Any]:
    """Prove exact terminal successes while keeping role lanes independent."""

    resolution = _resolve_terminal_role_success_scopes(
        progress_summary=progress_summary,
        roles=roles,
        expected_role_symbol_scopes=expected_role_symbol_scopes,
        allow_empty_roles=True,
    )
    if resolution.get('ready') is not True:
        return resolution
    completed_by_role = resolution.get('completed_symbols_by_role')
    if not isinstance(completed_by_role, Mapping) or not completed_by_role:
        return {
            'ready': False,
            'reason': 'terminal_role_scope_unproven',
            'completed_symbols': [],
            'completed_symbols_by_role': {},
            'admitted_symbols': [],
        }
    completed_union = sorted(
        {
            symbol
            for symbols in completed_by_role.values()
            for symbol in symbols
        }
    )
    if not completed_union:
        return {
            'ready': False,
            'reason': 'terminal_role_scope_zero_work',
            'completed_symbols': [],
            'completed_symbols_by_role': dict(completed_by_role),
            'admitted_symbols': list(
                resolution.get('admitted_symbols') or []
            ),
        }
    return {
        **resolution,
        'reason': 'terminal_independent_role_success',
        'completed_symbols': completed_union,
    }


def _exact_completed_summary_scope(
    payload: Mapping[str, Any],
) -> tuple[list[str], int, dict[str, list[str]]] | None:
    """Return symbols completed by every summarizer plus role-item total."""

    raw_symbols = payload.get('symbols')
    raw_role_scopes = payload.get('role_symbol_scopes')
    if not isinstance(raw_symbols, list) or not isinstance(
        raw_role_scopes,
        Mapping,
    ):
        return None
    normalized_role_scopes = {
        str(role or '').strip(): symbols
        for role, symbols in raw_role_scopes.items()
        if str(role or '').strip()
    }
    if set(normalized_role_scopes) != set(SUMMARIZER_AGENT_NAMES):
        return None

    role_scopes: list[set[str]] = []
    canonical_role_scopes: dict[str, list[str]] = {}
    role_item_total = 0
    for role in SUMMARIZER_AGENT_NAMES:
        role_symbols = normalized_role_scopes.get(role)
        if not isinstance(role_symbols, list):
            return None
        normalized_symbol_list = sorted(
            _normalize_optional_symbol_scope(role_symbols)
        )
        if len(normalized_symbol_list) != len(role_symbols):
            return None
        normalized_symbols = set(normalized_symbol_list)
        role_scopes.append(normalized_symbols)
        canonical_role_scopes[role] = normalized_symbol_list
        role_item_total += len(normalized_symbols)

    dispatched_symbols = set(
        _normalize_optional_symbol_scope(raw_symbols)
    )
    if len(dispatched_symbols) != len(raw_symbols) or dispatched_symbols != set().union(
        *role_scopes
    ):
        return None

    raw_role_counts = payload.get('role_symbol_counts')
    if raw_role_counts is not None:
        if not isinstance(raw_role_counts, Mapping) or set(
            raw_role_counts
        ) != set(SUMMARIZER_AGENT_NAMES):
            return None
        for role, role_scope in zip(
            SUMMARIZER_AGENT_NAMES,
            role_scopes,
            strict=True,
        ):
            if (
                type(raw_role_counts.get(role)) is not int
                or raw_role_counts[role] != len(role_scope)
            ):
                return None

    completed_scope = set.intersection(*role_scopes)
    return sorted(completed_scope), role_item_total, canonical_role_scopes


def _feedback_retry_admission_lock_key(
    *,
    market_date: date,
    roles: Sequence[str],
    symbols: Sequence[str] | None,
) -> int:
    # One short transaction lock per market date serializes claim admission.
    # Overlap is then checked against durable running rows while this lock is
    # held. Keeping roles/symbols out of the key prevents A+B and A requests
    # from racing through different advisory locks.
    del roles, symbols
    digest = hashlib.sha256(
        (
            'agent-feedback-retry-admission:'
            f'{market_date.isoformat()}'
        ).encode('utf-8')
    ).digest()
    return int.from_bytes(digest[:8], byteorder='big', signed=True)


def _feedback_retry_owner_token_hash(owner_token: str) -> str:
    return hashlib.sha256(owner_token.encode('utf-8')).hexdigest()


def _normalize_admission_knowledge_cutoff(
    value: datetime | str | None,
) -> str | None:
    if value is None:
        return None
    parsed = (
        value
        if isinstance(value, datetime)
        else datetime.fromisoformat(str(value).strip().replace('Z', '+00:00'))
    )
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError('knowledge_cutoff_at must include a timezone offset')
    return parsed.astimezone(timezone.utc).isoformat()


def _previous_run_matches_knowledge_cutoff(
    previous_run: dict[str, Any] | None,
    effective_knowledge_cutoff_at: datetime | str,
) -> bool:
    if not isinstance(previous_run, dict):
        return False
    request_payload = previous_run.get('request_payload')
    if not isinstance(request_payload, dict):
        return False
    prior_cutoff_at = request_payload.get('admission_knowledge_cutoff_at')
    if prior_cutoff_at is None:
        prior_cutoff_at = request_payload.get('knowledge_cutoff_at')
    try:
        return _normalize_admission_knowledge_cutoff(
            prior_cutoff_at
        ) == _normalize_admission_knowledge_cutoff(
            effective_knowledge_cutoff_at
        )
    except (TypeError, ValueError):
        return False


def _request_payload_matches_point_in_time_recovery(
    request_payload: Mapping[str, Any],
    point_in_time_recovery: bool,
) -> bool:
    persisted = request_payload.get('point_in_time_recovery', False)
    return type(persisted) is bool and persisted is bool(
        point_in_time_recovery
    )


def _previous_run_matches_point_in_time_recovery(
    previous_run: dict[str, Any] | None,
    point_in_time_recovery: bool,
) -> bool:
    if not isinstance(previous_run, dict):
        return False
    request_payload = previous_run.get('request_payload')
    return bool(
        isinstance(request_payload, Mapping)
        and _request_payload_matches_point_in_time_recovery(
            request_payload,
            point_in_time_recovery,
        )
    )


def _normalize_feedback_fs_div(value: str | None) -> str:
    normalized = str(
        value or settings.dart_fundamentals_default_fs_div
    ).strip().upper()
    if normalized not in {'CFS', 'OFS'}:
        raise ValueError('fs_div must be one of CFS or OFS')
    return normalized


def _normalize_policy_context_as_of_date(
    value: date | datetime | str | None,
    *,
    market_date: date,
) -> date:
    if value is None:
        resolved = market_date
    elif isinstance(value, datetime):
        resolved = value.date()
    elif isinstance(value, date):
        resolved = value
    else:
        resolved = date.fromisoformat(str(value).strip())
    if resolved < market_date:
        raise ValueError(
            'policy_context_as_of_date must be on or after market_date'
        )
    return resolved


def build_weekly_policy_rebind_idempotency_key(
    *,
    artifact_version: str,
    content_sha256: str,
    source_summary_run_id: str,
    source_market_date: date,
    target_trade_date: date,
    policy_context_as_of_date: date,
    knowledge_cutoff_at: datetime | str,
    symbols: Sequence[str],
    roles: Sequence[str],
    role_symbol_scopes: Mapping[str, Sequence[str]],
    fs_div: str,
) -> str:
    """Bind one weekly-policy rebind to its immutable source authority."""

    material = {
        'schema_version': WEEKLY_POLICY_REBIND_SCHEMA_VERSION,
        'artifact_version': str(artifact_version or '').strip(),
        'content_sha256': str(content_sha256 or '').strip().lower(),
        'source_summary_run_id': str(source_summary_run_id or '').strip(),
        'source_market_date': source_market_date.isoformat(),
        'target_trade_date': target_trade_date.isoformat(),
        'policy_context_as_of_date': (
            policy_context_as_of_date.isoformat()
        ),
        'knowledge_cutoff_at': _normalize_admission_knowledge_cutoff(
            knowledge_cutoff_at
        ),
        'symbols': sorted(_normalize_optional_symbol_scope(symbols)),
        'roles': sorted(
            {
                str(role or '').strip().lower()
                for role in roles
                if str(role or '').strip()
            }
        ),
        'role_symbol_scopes': {
            str(role or '').strip().lower(): sorted(
                _normalize_optional_symbol_scope(role_symbols)
            )
            for role, role_symbols in sorted(role_symbol_scopes.items())
        },
        'fs_div': _normalize_feedback_fs_div(fs_div),
    }
    if not all(
        material[key]
        for key in (
            'artifact_version',
            'content_sha256',
            'source_summary_run_id',
            'knowledge_cutoff_at',
            'symbols',
            'roles',
            'role_symbol_scopes',
        )
    ):
        raise ValueError('weekly policy rebind identity is incomplete')
    digest = hashlib.sha256(
        json.dumps(
            material,
            ensure_ascii=True,
            sort_keys=True,
            separators=(',', ':'),
        ).encode('utf-8')
    ).hexdigest()
    return f'weekly-policy-rebind:{digest}'


def _previous_run_matches_policy_context_as_of_date(
    previous_run: dict[str, Any] | None,
    *,
    market_date: date,
    policy_context_as_of_date: date,
) -> bool:
    if not isinstance(previous_run, dict):
        return False
    request_payload = previous_run.get('request_payload')
    if not isinstance(request_payload, dict):
        return False
    try:
        prior = _normalize_policy_context_as_of_date(
            request_payload.get('policy_context_as_of_date'),
            market_date=market_date,
        )
    except (TypeError, ValueError):
        return False
    return prior == policy_context_as_of_date


def _previous_run_matches_fs_div(
    previous_run: dict[str, Any] | None,
    effective_fs_div: str,
) -> bool:
    if not isinstance(previous_run, dict):
        return False
    request_payload = previous_run.get('request_payload')
    if not isinstance(request_payload, dict):
        return False
    prior_fs_div = request_payload.get('fs_div')
    if prior_fs_div is None:
        return False
    try:
        return _normalize_feedback_fs_div(prior_fs_div) == effective_fs_div
    except ValueError:
        return False


def _normalize_role_symbol_scopes(
    value: Mapping[str, Sequence[str]] | None,
    *,
    roles: Sequence[str],
    requested_symbols: Sequence[str] | None,
) -> dict[str, list[str]] | None:
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise ValueError('role_symbol_scopes must be a mapping')
    normalized_roles = [
        str(role or '').strip().lower()
        for role in roles
        if str(role or '').strip()
    ]
    if set(value) != set(normalized_roles):
        raise ValueError('role_symbol_scopes must match requested roles')
    requested_set = (
        set(_normalize_optional_symbol_scope(requested_symbols))
        if requested_symbols is not None
        else None
    )
    normalized: dict[str, list[str]] = {}
    for role in normalized_roles:
        raw_symbols = value.get(role)
        if isinstance(raw_symbols, (str, bytes)) or not isinstance(
            raw_symbols, Sequence
        ):
            raise ValueError('role_symbol_scopes entries must be symbol lists')
        role_symbols = _normalize_optional_symbol_scope(raw_symbols)
        if len(role_symbols) != len(raw_symbols):
            raise ValueError(
                'role_symbol_scopes entries must be unique'
            )
        if requested_set is not None and not set(role_symbols).issubset(
            requested_set
        ):
            raise ValueError(
                'role_symbol_scopes must stay within requested symbols'
            )
        normalized[role] = role_symbols
    if not any(normalized.values()):
        raise ValueError('role_symbol_scopes must include at least one symbol')
    return normalized


def _normalize_feedback_scope_authority(
    value: Mapping[str, Any] | None,
    *,
    market_date: date,
    policy_context_as_of_date: date,
    roles: Sequence[str],
    requested_symbols: Sequence[str] | None,
    role_symbol_scopes: Mapping[str, Sequence[str]] | None,
    feedback_scope_mode: str,
    knowledge_cutoff_at: datetime | str,
    fs_div: str,
) -> dict[str, Any] | None:
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise ValueError('scope_authority must be a mapping when provided')
    if (
        str(value.get('schema_version') or '').strip()
        != FEEDBACK_SCOPE_AUTHORITY_SCHEMA_VERSION
        or str(value.get('kind') or '').strip()
        != FEEDBACK_SCOPE_AUTHORITY_COMPLETED_SUMMARY_INTERSECTION
    ):
        raise ValueError('scope_authority contract is unsupported')
    normalized_roles = {
        str(role or '').strip().lower()
        for role in roles
        if str(role or '').strip()
    }
    if normalized_roles != set(DECISION_SUPPORT_AGENT_NAMES):
        raise ValueError(
            'summary-intersection scope authority requires every '
            'decision-support role'
        )
    if requested_symbols is None:
        raise ValueError(
            'summary-intersection scope authority requires explicit symbols'
        )
    normalized_requested = sorted(
        _normalize_optional_symbol_scope(requested_symbols)
    )
    normalized_role_symbol_scopes = _normalize_role_symbol_scopes(
        role_symbol_scopes,
        roles=roles,
        requested_symbols=normalized_requested,
    )
    if not normalized_requested or len(normalized_requested) != len(
        requested_symbols
    ):
        raise ValueError(
            'summary-intersection scope authority requires unique symbols'
        )
    source_summary_run_id = str(
        value.get('source_summary_run_id') or ''
    ).strip()
    if not source_summary_run_id:
        raise ValueError(
            'summary-intersection scope authority requires source run id'
        )
    normalized_scope_mode = normalize_feedback_scope_mode(
        feedback_scope_mode
    )
    raw_source_scope_mode = value.get('source_feedback_scope_mode')
    raw_decision_scope_mode = value.get('decision_feedback_scope_mode')
    if not all(
        isinstance(scope_mode, str) and scope_mode.strip()
        for scope_mode in (
            raw_source_scope_mode,
            raw_decision_scope_mode,
        )
    ):
        raise ValueError(
            'summary-intersection scope authority modes are required'
        )
    source_scope_mode = normalize_feedback_scope_mode(
        raw_source_scope_mode
    )
    if normalize_feedback_scope_mode(
        raw_decision_scope_mode
    ) != normalized_scope_mode:
        raise ValueError(
            'summary-intersection scope authority mode does not match request'
        )
    normalized_cutoff = _normalize_admission_knowledge_cutoff(
        knowledge_cutoff_at
    )
    authority_cutoff = _normalize_admission_knowledge_cutoff(
        value.get('knowledge_cutoff_at')
    )
    if authority_cutoff != normalized_cutoff:
        raise ValueError(
            'summary-intersection scope authority cutoff does not match request'
        )
    normalized_fs_div = _normalize_feedback_fs_div(fs_div)
    raw_authority_fs_div = value.get('fs_div')
    if not isinstance(raw_authority_fs_div, str) or not (
        raw_authority_fs_div.strip()
    ) or _normalize_feedback_fs_div(raw_authority_fs_div) != normalized_fs_div:
        raise ValueError(
            'summary-intersection scope authority fs_div does not match request'
        )
    completed_scope_proof = value.get('completed_scope_proof')
    if not isinstance(completed_scope_proof, Mapping) or (
        str(completed_scope_proof.get('schema_version') or '').strip()
        != COMPLETED_SUMMARIZER_INTERSECTION_PROOF_VERSION
    ):
        raise ValueError(
            'summary-intersection scope authority proof is invalid'
        )
    raw_completed_symbols = completed_scope_proof.get(
        'completed_symbols'
    )
    raw_admitted_symbols = completed_scope_proof.get('admitted_symbols')
    if not isinstance(raw_completed_symbols, list) or not isinstance(
        raw_admitted_symbols,
        list,
    ):
        raise ValueError(
            'summary-intersection scope authority proof symbols are invalid'
        )
    normalized_completed = sorted(
        _normalize_optional_symbol_scope(raw_completed_symbols)
    )
    normalized_admitted = sorted(
        _normalize_optional_symbol_scope(raw_admitted_symbols)
    )
    if not (
        normalized_completed == normalized_requested
        and len(normalized_completed) == len(raw_completed_symbols)
        and normalized_admitted
        and len(normalized_admitted) == len(raw_admitted_symbols)
        and set(normalized_completed).issubset(normalized_admitted)
    ):
        raise ValueError(
            'summary-intersection scope authority proof is outside admission'
        )
    normalized_authority = {
        'schema_version': FEEDBACK_SCOPE_AUTHORITY_SCHEMA_VERSION,
        'kind': FEEDBACK_SCOPE_AUTHORITY_COMPLETED_SUMMARY_INTERSECTION,
        'source_summary_run_id': source_summary_run_id,
        'source_feedback_scope_mode': source_scope_mode,
        'decision_feedback_scope_mode': normalized_scope_mode,
        'knowledge_cutoff_at': normalized_cutoff,
        'fs_div': normalized_fs_div,
        'completed_scope_proof': {
            'schema_version': (
                COMPLETED_SUMMARIZER_INTERSECTION_PROOF_VERSION
            ),
            'completed_symbols': list(normalized_completed),
            'admitted_symbols': list(normalized_admitted),
        },
        'completed_symbols': normalized_completed,
        'admitted_symbol_count': len(normalized_admitted),
        'admitted_symbols_sha256': hashlib.sha256(
            '\n'.join(normalized_admitted).encode('utf-8')
        ).hexdigest(),
    }
    raw_policy_binding = value.get('policy_binding')
    if raw_policy_binding is None:
        return normalized_authority
    if not isinstance(raw_policy_binding, Mapping) or str(
        raw_policy_binding.get('schema_version') or ''
    ).strip() != WEEKLY_POLICY_REBIND_SCHEMA_VERSION:
        raise ValueError('weekly policy rebind binding is invalid')
    try:
        source_market_date = date.fromisoformat(
            str(raw_policy_binding.get('source_market_date') or '')
        )
        target_trade_date = date.fromisoformat(
            str(raw_policy_binding.get('target_trade_date') or '')
        )
        binding_policy_date = date.fromisoformat(
            str(
                raw_policy_binding.get('policy_context_as_of_date') or ''
            )
        )
    except ValueError as exc:
        raise ValueError('weekly policy rebind dates are invalid') from exc
    if not (
        source_market_date == market_date
        and target_trade_date == policy_context_as_of_date
        and binding_policy_date == policy_context_as_of_date
    ):
        raise ValueError('weekly policy rebind dates do not match request')
    if next_krx_trading_date(source_market_date) != target_trade_date:
        raise ValueError(
            'weekly policy rebind target must be the next KRX trading day'
        )
    artifact_version = str(
        raw_policy_binding.get('artifact_version') or ''
    ).strip()
    content_sha256 = str(
        raw_policy_binding.get('content_sha256') or ''
    ).strip().lower()
    if not artifact_version or not re.fullmatch(r'[0-9a-f]{64}', content_sha256):
        raise ValueError('weekly policy rebind artifact identity is invalid')
    binding_idempotency_key = str(
        raw_policy_binding.get('idempotency_key') or ''
    ).strip()
    expected_idempotency_key = build_weekly_policy_rebind_idempotency_key(
        artifact_version=artifact_version,
        content_sha256=content_sha256,
        source_summary_run_id=source_summary_run_id,
        source_market_date=source_market_date,
        target_trade_date=target_trade_date,
        policy_context_as_of_date=binding_policy_date,
        knowledge_cutoff_at=normalized_cutoff,
        symbols=normalized_requested,
        roles=roles,
        role_symbol_scopes=normalized_role_symbol_scopes or {},
        fs_div=normalized_fs_div,
    )
    if binding_idempotency_key != expected_idempotency_key:
        raise ValueError('weekly policy rebind idempotency binding mismatched')
    latest_policy = signal_decider_weekly_learning_service.get_latest_published(
        as_of_date=policy_context_as_of_date
    )
    latest_artifact = (
        latest_policy.get('artifact')
        if isinstance(latest_policy, Mapping)
        and latest_policy.get('available') is True
        and isinstance(latest_policy.get('artifact'), Mapping)
        else None
    )
    try:
        artifact_week_start = date.fromisoformat(
            str((latest_artifact or {}).get('week_start'))
        )
        artifact_week_end = date.fromisoformat(
            str((latest_artifact or {}).get('week_end'))
        )
    except (TypeError, ValueError):
        artifact_week_start = None
        artifact_week_end = None
    artifact_source_compatible = bool(
        artifact_week_start is not None
        and artifact_week_end is not None
        and (
            artifact_week_end <= source_market_date
            or (
                artifact_week_start
                <= source_market_date
                <= artifact_week_end
                and latest_krx_trading_date(artifact_week_end)
                == source_market_date
            )
        )
    )
    if not (
        isinstance(latest_artifact, Mapping)
        and latest_artifact.get('artifact_version') == artifact_version
        and str(latest_artifact.get('content_sha256') or '').lower()
        == content_sha256
        and artifact_source_compatible
    ):
        raise ValueError(
            'weekly policy rebind artifact is not authoritative for target date'
        )
    normalized_authority['policy_binding'] = {
        'schema_version': WEEKLY_POLICY_REBIND_SCHEMA_VERSION,
        'artifact_version': artifact_version,
        'content_sha256': content_sha256,
        'source_market_date': source_market_date.isoformat(),
        'target_trade_date': target_trade_date.isoformat(),
        'policy_context_as_of_date': binding_policy_date.isoformat(),
        'idempotency_key': binding_idempotency_key,
    }
    persisted_role_symbol_scopes = value.get('decider_role_symbol_scopes')
    if normalized_role_symbol_scopes is None or (
        persisted_role_symbol_scopes != normalized_role_symbol_scopes
    ):
        raise ValueError(
            'weekly policy rebind role_symbol_scopes binding mismatched'
        )
    normalized_authority['decider_role_symbol_scopes'] = {
        role: list(symbols)
        for role, symbols in normalized_role_symbol_scopes.items()
    }
    _validate_weekly_policy_rebind_authority_against_persisted_state(
        market_date=market_date,
        roles=roles,
        requested_symbols=normalized_requested,
        role_symbol_scopes=normalized_role_symbol_scopes,
        knowledge_cutoff_at=normalized_cutoff,
        fs_div=normalized_fs_div,
        normalized_authority=normalized_authority,
    )
    return normalized_authority


def _previous_run_matches_scope_authority(
    previous_run: dict[str, Any] | None,
    scope_authority: Mapping[str, Any] | None,
) -> bool:
    if not isinstance(previous_run, dict):
        return False
    request_payload = previous_run.get('request_payload')
    if not isinstance(request_payload, dict):
        return False
    persisted_authority = request_payload.get('scope_authority')
    if scope_authority is None:
        return persisted_authority is None
    return persisted_authority == dict(scope_authority)


def _previous_run_matches_retry_contract(
    previous_run: dict[str, Any] | None,
    *,
    roles: Sequence[str],
    requested_symbols: Sequence[str] | None,
    role_symbol_scopes: Mapping[str, Sequence[str]] | None,
    feedback_scope_mode: str,
    outer_batch_size: int,
    idempotency_key: str | None,
    point_in_time_recovery: bool,
) -> bool:
    if not isinstance(previous_run, dict):
        return False
    request_payload = previous_run.get('request_payload')
    if not isinstance(request_payload, dict):
        return False
    try:
        prior_roles = tuple(
            str(role or '').strip().lower()
            for role in request_payload.get('roles') or ()
        )
        prior_symbols = tuple(
            _normalize_requested_symbols(
                request_payload.get('requested_symbols') or ()
            )
        )
        prior_role_symbol_scopes = _normalize_role_symbol_scopes(
            request_payload.get('role_symbol_scopes'),
            roles=prior_roles,
            requested_symbols=prior_symbols,
        )
        prior_scope_mode = normalize_feedback_scope_mode(
            request_payload.get('feedback_scope_mode')
        )
        prior_outer_batch_size = int(
            request_payload.get('outer_batch_size') or 0
        )
    except (TypeError, ValueError):
        return False
    return bool(
        prior_roles
        == tuple(str(role or '').strip().lower() for role in roles)
        and prior_symbols == tuple(requested_symbols or ())
        and prior_role_symbol_scopes == role_symbol_scopes
        and prior_scope_mode == feedback_scope_mode
        and prior_outer_batch_size == outer_batch_size
        and _request_payload_matches_point_in_time_recovery(
            request_payload,
            point_in_time_recovery,
        )
        and (
            str(request_payload.get('idempotency_key') or '').strip()
            or None
        )
        == idempotency_key
    )


def resolve_latest_completed_summary_knowledge_cutoff(
    *,
    market_date: date | str,
    feedback_scope_mode: str,
    fs_div: str | None = None,
    source_run_id: str | None = None,
    requested_symbols: Sequence[str] | None = None,
    now: datetime | None = None,
    source_run_session: Any | None = None,
) -> dict[str, Any]:
    """Resolve the cutoff owned by a proven summary cycle.

    Decision-support retries must reuse the same point-in-time boundary as
    their upstream summaries. Falling back to the current wall clock would
    make valid persisted summaries look stale while the decider-only retry is
    unable to refresh them. When ``source_run_id`` is provided, resolve only
    that persisted run and require its requested-symbol scope when supplied.
    """

    normalized_market_date = (
        market_date
        if isinstance(market_date, date)
        else date.fromisoformat(str(market_date).strip()[:10])
    )
    normalized_scope_mode = normalize_feedback_scope_mode(
        feedback_scope_mode
    )
    normalized_fs_div = (
        _normalize_feedback_fs_div(fs_div)
        if fs_div is not None
        else None
    )
    normalized_source_run_id = (
        str(source_run_id or '').strip()
        if source_run_id is not None
        else None
    )
    if source_run_id is not None and not normalized_source_run_id:
        raise ValueError('source_run_id must be non-empty when provided')
    if isinstance(requested_symbols, (str, bytes)):
        raise ValueError('requested_symbols must be a sequence of symbols')
    normalized_requested_symbols = (
        sorted(_normalize_optional_symbol_scope(requested_symbols))
        if requested_symbols is not None
        else None
    )
    if source_run_session is not None and normalized_source_run_id is None:
        raise ValueError(
            'source_run_session requires an exact source_run_id'
        )
    if normalized_source_run_id is not None:
        get_run_kwargs: dict[str, Any] = {
            'run_id': normalized_source_run_id,
        }
        if source_run_session is not None:
            get_run_kwargs.update(
                {
                    'session': source_run_session,
                    'for_update': True,
                }
            )
        latest_run = agent_context_feedback_run_state_service.get_run(
            **get_run_kwargs
        )
    else:
        latest_run_kwargs: dict[str, Any] = {
            'market_date': normalized_market_date,
            'requested_roles': list(SUMMARIZER_AGENT_NAMES),
            'request_modes': [DAILY_RETRY_CYCLE_MODE],
            'feedback_scope_mode': normalized_scope_mode,
        }
        if normalized_requested_symbols is not None:
            latest_run_kwargs['requested_symbols'] = list(
                normalized_requested_symbols
            )
        latest_run = agent_context_feedback_run_state_service.find_latest_run(
            **latest_run_kwargs
        )
    return _completed_summary_cutoff_from_row(
        latest_run, normalized_market_date=normalized_market_date,
        normalized_scope_mode=normalized_scope_mode, normalized_fs_div=normalized_fs_div,
        normalized_source_run_id=normalized_source_run_id,
        normalized_requested_symbols=normalized_requested_symbols, now=now,
    )


def _completed_summary_cutoff_from_row(
    latest_run: dict[str, Any] | None, *, normalized_market_date: date,
    normalized_scope_mode: str, normalized_fs_div: str | None,
    normalized_source_run_id: str | None,
    normalized_requested_symbols: list[str] | None = None,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Validate a summary from the caller's own read, including under a plan lock."""
    resolved_source_run_id = normalized_source_run_id
    if resolved_source_run_id is None and isinstance(latest_run, dict):
        resolved_source_run_id = str(
            latest_run.get('run_id') or ''
        ).strip()
    base_result: dict[str, Any] = {
        'ready': False,
        'knowledge_cutoff_at': None,
        'source_run_id': resolved_source_run_id,
        'requested_symbols': normalized_requested_symbols,
        'feedback_scope_mode': normalized_scope_mode,
    }
    if not isinstance(latest_run, dict):
        return {**base_result, 'reason': 'summary_run_missing'}

    request_payload = (
        latest_run.get('request_payload')
        if isinstance(latest_run.get('request_payload'), dict)
        else {}
    )
    summary_payload = (
        latest_run.get('summary_payload')
        if isinstance(latest_run.get('summary_payload'), dict)
        else {}
    )
    summary_request = (
        summary_payload.get('request')
        if isinstance(summary_payload.get('request'), dict)
        else {}
    )
    represented_request_payloads = [
        payload
        for payload in (request_payload, summary_request)
        if payload
    ]
    actual_source_run_id = str(latest_run.get('run_id') or '').strip()
    if (
        normalized_source_run_id is not None
        and actual_source_run_id != normalized_source_run_id
    ):
        return {**base_result, 'reason': 'summary_source_run_id_mismatch'}

    if normalized_source_run_id is not None:
        raw_run_market_date = latest_run.get('market_date')
        if raw_run_market_date is None:
            raw_run_market_date = request_payload.get('market_date')
        try:
            run_market_date = (
                raw_run_market_date.date()
                if isinstance(raw_run_market_date, datetime)
                else raw_run_market_date
                if isinstance(raw_run_market_date, date)
                else date.fromisoformat(
                    str(raw_run_market_date or '').strip()[:10]
                )
            )
        except (TypeError, ValueError):
            run_market_date = None
        if run_market_date != normalized_market_date:
            return {**base_result, 'reason': 'summary_run_market_date_mismatch'}
        for payload in represented_request_payloads:
            if 'market_date' not in payload:
                continue
            raw_payload_market_date = payload.get('market_date')
            try:
                payload_market_date = (
                    raw_payload_market_date.date()
                    if isinstance(raw_payload_market_date, datetime)
                    else raw_payload_market_date
                    if isinstance(raw_payload_market_date, date)
                    else date.fromisoformat(
                        str(raw_payload_market_date or '').strip()[:10]
                    )
                )
            except (TypeError, ValueError):
                payload_market_date = None
            if payload_market_date != normalized_market_date:
                return {
                    **base_result,
                    'reason': 'summary_run_market_date_mismatch',
                }
        if (
            str(request_payload.get('mode') or '').strip()
            != DAILY_RETRY_CYCLE_MODE
        ):
            return {**base_result, 'reason': 'summary_run_mode_mismatch'}
        if any(
            'mode' in payload
            and str(payload.get('mode') or '').strip()
            != DAILY_RETRY_CYCLE_MODE
            for payload in represented_request_payloads
        ):
            return {**base_result, 'reason': 'summary_run_mode_mismatch'}
        raw_persisted_scope_mode = request_payload.get(
            'feedback_scope_mode'
        )
        if not (
            isinstance(raw_persisted_scope_mode, str)
            and raw_persisted_scope_mode.strip()
        ):
            return {
                **base_result,
                'reason': 'summary_run_feedback_scope_mode_mismatch',
            }
        try:
            persisted_scope_mode = normalize_feedback_scope_mode(
                raw_persisted_scope_mode
            )
        except ValueError:
            persisted_scope_mode = None
        if persisted_scope_mode != normalized_scope_mode:
            return {
                **base_result,
                'reason': 'summary_run_feedback_scope_mode_mismatch',
            }
        for payload in represented_request_payloads:
            raw_represented_scope_mode = payload.get(
                'feedback_scope_mode'
            )
            if not (
                isinstance(raw_represented_scope_mode, str)
                and raw_represented_scope_mode.strip()
            ):
                return {
                    **base_result,
                    'reason': 'summary_run_feedback_scope_mode_mismatch',
                }
            try:
                represented_scope_mode = normalize_feedback_scope_mode(
                    raw_represented_scope_mode
                )
            except ValueError:
                represented_scope_mode = None
            if represented_scope_mode != normalized_scope_mode:
                return {
                    **base_result,
                    'reason': 'summary_run_feedback_scope_mode_mismatch',
                }
        if normalized_fs_div is not None:
            for payload in represented_request_payloads:
                raw_persisted_fs_div = payload.get('fs_div')
                if not (
                    isinstance(raw_persisted_fs_div, str)
                    and raw_persisted_fs_div.strip()
                ):
                    return {
                        **base_result,
                        'reason': 'summary_run_fs_div_mismatch',
                    }
                try:
                    persisted_fs_div = _normalize_feedback_fs_div(
                        raw_persisted_fs_div
                    )
                except ValueError:
                    persisted_fs_div = None
                if (
                    persisted_fs_div != normalized_fs_div
                ):
                    return {
                        **base_result,
                        'reason': 'summary_run_fs_div_mismatch',
                    }

    for payload in represented_request_payloads:
        if payload is not request_payload and 'roles' not in payload:
            continue
        run_roles = payload.get('roles')
        if sorted(run_roles if isinstance(run_roles, list) else []) != sorted(
            SUMMARIZER_AGENT_NAMES
        ):
            return {**base_result, 'reason': 'summary_run_roles_mismatch'}

    represented_symbol_scopes: list[list[str] | None] = []
    for payload in represented_request_payloads:
        if 'requested_symbols' not in payload:
            continue
        raw_symbols = payload.get('requested_symbols')
        if raw_symbols is None:
            represented_symbol_scopes.append(None)
            continue
        if not isinstance(raw_symbols, (list, tuple, set)):
            return {
                **base_result,
                'reason': 'summary_run_symbol_scope_unavailable',
            }
        represented_symbol_scopes.append(
            sorted(_normalize_optional_symbol_scope(raw_symbols))
        )

    if normalized_requested_symbols is not None:
        if not represented_symbol_scopes or any(
            persisted_scope is None
            for persisted_scope in represented_symbol_scopes
        ):
            return {
                **base_result,
                'reason': 'summary_run_symbol_scope_unavailable',
            }
        if any(
            persisted_scope != normalized_requested_symbols
            for persisted_scope in represented_symbol_scopes
        ):
            return {
                **base_result,
                'reason': 'summary_run_symbol_scope_mismatch',
            }
    elif represented_symbol_scopes:
        first_scope = represented_symbol_scopes[0]
        if any(
            persisted_scope != first_scope
            for persisted_scope in represented_symbol_scopes[1:]
        ):
            return {
                **base_result,
                'reason': 'summary_run_symbol_scope_mismatch',
            }
        base_result['requested_symbols'] = first_scope
    if normalized_source_run_id is not None:
        for payload in represented_request_payloads:
            if (
                payload.get('request_run_id') is not None
                and str(payload.get('request_run_id') or '').strip()
                != normalized_source_run_id
            ):
                return {
                    **base_result,
                    'reason': 'summary_run_lineage_mismatch',
                }
            if 'child_run_lineage' not in payload:
                continue
            raw_lineage = payload.get('child_run_lineage')
            if not isinstance(raw_lineage, Mapping) or (
                str(raw_lineage.get('schema_version') or '').strip()
                != CHILD_RUN_LINEAGE_SCHEMA_VERSION
                or str(raw_lineage.get('parent_run_id') or '').strip()
                != normalized_source_run_id
                or str(raw_lineage.get('child_link_field') or '').strip()
                != 'parent_run_id'
            ):
                return {
                    **base_result,
                    'reason': 'summary_run_lineage_mismatch',
                }

    exact_summary_item_total: int | None = None
    completed_role_scopes: list[dict[str, list[str]]] = []
    if normalized_source_run_id is not None:
        completed_scope_evidence = [
            _exact_completed_summary_scope(payload)
            for payload in represented_request_payloads
        ]
        if not completed_scope_evidence or any(
            evidence is None for evidence in completed_scope_evidence
        ):
            return {
                **base_result,
                'reason': 'summary_run_symbol_scope_unavailable',
            }
        completed_scopes = [
            evidence[0]
            for evidence in completed_scope_evidence
            if evidence is not None
        ]
        completed_item_totals = [
            evidence[1]
            for evidence in completed_scope_evidence
            if evidence is not None
        ]
        completed_role_scopes = [
            evidence[2]
            for evidence in completed_scope_evidence
            if evidence is not None
        ]
        if any(
            scope != completed_scopes[0]
            for scope in completed_scopes[1:]
        ) or any(
            item_total != completed_item_totals[0]
            for item_total in completed_item_totals[1:]
        ) or any(
            role_scopes != completed_role_scopes[0]
            for role_scopes in completed_role_scopes[1:]
        ):
            return {
                **base_result,
                'reason': 'summary_run_symbol_scope_mismatch',
            }
        completed_scope = completed_scopes[0]
        if not completed_scope:
            return {**base_result, 'reason': 'summary_run_zero_work'}
        admitted_scope = (
            represented_symbol_scopes[0]
            if represented_symbol_scopes
            else None
        )
        if not admitted_scope or not set(completed_scope).issubset(
            admitted_scope
        ):
            return {
                **base_result,
                'reason': 'summary_run_symbol_scope_mismatch',
            }
        base_result['requested_symbols'] = completed_scope
        base_result['completed_scope_proof'] = {
            'schema_version': (
                COMPLETED_SUMMARIZER_INTERSECTION_PROOF_VERSION
            ),
            'completed_symbols': list(completed_scope),
            'admitted_symbols': list(admitted_scope),
        }
        exact_summary_item_total = completed_item_totals[0]

    status = str(latest_run.get('status') or '').strip().lower()
    completed_at = latest_run.get('completed_at')
    try:
        normalized_completed_at = _normalize_admission_knowledge_cutoff(
            completed_at
        )
    except (TypeError, ValueError):
        normalized_completed_at = None
    if normalized_completed_at is None:
        return {**base_result, 'reason': 'summary_run_not_finalized'}
    raw_counts = (
        latest_run.get('symbols_total'),
        latest_run.get('completed_count'),
        latest_run.get('failed_count'),
    )
    if any(type(value) is not int or value < 0 for value in raw_counts):
        return {**base_result, 'reason': 'summary_run_counts_invalid'}
    symbols_total, completed_count, failed_count = raw_counts
    if normalized_source_run_id is not None and (
        symbols_total <= 0
        or exact_summary_item_total is None
        or symbols_total != exact_summary_item_total
    ):
        return {**base_result, 'reason': 'summary_run_counts_invalid'}
    if status == 'completed':
        if failed_count != 0 or completed_count != symbols_total:
            return {**base_result, 'reason': 'summary_run_incomplete'}
    elif status == 'partial' and normalized_source_run_id is not None:
        progress_summary = summary_payload.get('progress_summary')
        terminal_scope = resolve_terminal_role_success_intersection(
            progress_summary=(
                progress_summary
                if isinstance(progress_summary, Mapping)
                else {}
            ),
            roles=SUMMARIZER_AGENT_NAMES,
            expected_role_symbol_scopes=completed_role_scopes[0],
        )
        if not (
            terminal_scope.get('ready') is True
            and terminal_scope.get('total_items') == symbols_total
            and terminal_scope.get('completed_items') == completed_count
            and terminal_scope.get('failed_items') == failed_count
            and completed_count > 0
            and (
                failed_count > 0
                or terminal_scope.get('pending_items', 0) > 0
            )
            and completed_count
            + failed_count
            + terminal_scope.get('pending_items', 0)
            == symbols_total
        ):
            return {**base_result, 'reason': 'summary_run_incomplete'}
        completed_scope = terminal_scope['completed_symbols']
        admitted_scope = (
            represented_symbol_scopes[0]
            if represented_symbol_scopes
            else None
        )
        if not (
            isinstance(admitted_scope, list)
            and admitted_scope
            and set(completed_scope).issubset(admitted_scope)
        ):
            return {
                **base_result,
                'reason': 'summary_run_symbol_scope_mismatch',
            }
        base_result['requested_symbols'] = list(completed_scope)
        base_result['completed_scope_proof'] = {
            'schema_version': (
                COMPLETED_SUMMARIZER_INTERSECTION_PROOF_VERSION
            ),
            'completed_symbols': list(completed_scope),
            'admitted_symbols': list(admitted_scope),
        }
        base_result['terminal_role_scope_proof'] = {
            'schema_version': 'terminal_role_success_intersection_v1',
            'failed_symbols_by_role': {
                role: list(symbols)
                for role, symbols in terminal_scope[
                    'failed_symbols_by_role'
                ].items()
            },
            'total_items': terminal_scope['total_items'],
            'completed_items': terminal_scope['completed_items'],
            'failed_items': terminal_scope['failed_items'],
        }
    else:
        return {**base_result, 'reason': 'summary_run_incomplete'}

    try:
        represented_cutoffs: list[str] = []
        for payload in represented_request_payloads:
            payload_cutoffs = {
                normalized
                for key in (
                    'admission_knowledge_cutoff_at',
                    'knowledge_cutoff_at',
                )
                if key in payload and payload.get(key) is not None
                for normalized in (
                    _normalize_admission_knowledge_cutoff(payload.get(key)),
                )
                if normalized is not None
            }
            if len(payload_cutoffs) > 1:
                return {
                    **base_result,
                    'reason': 'summary_cutoff_mismatch',
                }
            if payload_cutoffs:
                represented_cutoffs.append(next(iter(payload_cutoffs)))
        if not represented_cutoffs:
            raise ValueError('summary cutoff missing')
        normalized_cutoff = represented_cutoffs[0]
        if any(
            represented_cutoff != normalized_cutoff
            for represented_cutoff in represented_cutoffs[1:]
        ):
            return {
                **base_result,
                'reason': 'summary_cutoff_mismatch',
            }
        cutoff = datetime.fromisoformat(normalized_cutoff)
    except (TypeError, ValueError):
        return {**base_result, 'reason': 'summary_cutoff_invalid'}

    resolved_now = now or datetime.now(timezone.utc)
    if resolved_now.tzinfo is None or resolved_now.utcoffset() is None:
        raise ValueError('now must include a timezone offset')
    if cutoff > resolved_now.astimezone(timezone.utc):
        return {**base_result, 'reason': 'summary_cutoff_in_future'}

    return {
        **base_result,
        'ready': True,
        'reason': 'latest_completed_summary_cutoff',
        'knowledge_cutoff_at': cutoff,
    }


def _validate_weekly_policy_rebind_authority_against_persisted_state(
    *,
    market_date: date,
    roles: Sequence[str],
    requested_symbols: Sequence[str],
    role_symbol_scopes: Mapping[str, Sequence[str]],
    knowledge_cutoff_at: datetime | str,
    fs_div: str,
    normalized_authority: Mapping[str, Any],
) -> None:
    persisted_scope = resolve_effective_decider_scope_authority_from_runs(
        agent_context_feedback_run_state_service.list_runs(
            market_date=market_date,
        )
    )
    persisted_parent = persisted_scope.get('base_parent')
    parent_request = (
        persisted_parent.get('request_payload')
        if isinstance(persisted_parent, Mapping)
        and isinstance(persisted_parent.get('request_payload'), Mapping)
        else None
    )
    parent_authority = (
        parent_request.get('scope_authority')
        if isinstance(parent_request, Mapping)
        and isinstance(parent_request.get('scope_authority'), Mapping)
        else None
    )
    if (
        persisted_scope.get('ready') is not True
        or parent_request is None
        or parent_authority is None
    ):
        raise ValueError(
            'weekly policy rebind authoritative decider parent is unavailable'
        )
    source_summary_run_id = str(
        normalized_authority.get('source_summary_run_id') or ''
    ).strip()
    source_feedback_scope_mode = str(
        normalized_authority.get('source_feedback_scope_mode') or ''
    ).strip()
    if not (
        source_summary_run_id
        and source_summary_run_id
        == str(parent_authority.get('source_summary_run_id') or '').strip()
        and source_feedback_scope_mode
        == str(
            parent_authority.get('source_feedback_scope_mode') or ''
        ).strip()
        and _normalize_admission_knowledge_cutoff(
            parent_authority.get('knowledge_cutoff_at')
        )
        == _normalize_admission_knowledge_cutoff(knowledge_cutoff_at)
        and _normalize_feedback_fs_div(parent_authority.get('fs_div'))
        == _normalize_feedback_fs_div(fs_div)
    ):
        raise ValueError(
            'weekly policy rebind source authority does not match persisted '
            'decider lineage'
        )
    persisted_role_symbol_scopes = _normalize_role_symbol_scopes(
        persisted_scope.get('role_symbol_scopes'),
        roles=roles,
        requested_symbols=requested_symbols,
    )
    normalized_role_symbol_scopes = _normalize_role_symbol_scopes(
        role_symbol_scopes,
        roles=roles,
        requested_symbols=requested_symbols,
    )
    if persisted_role_symbol_scopes != normalized_role_symbol_scopes:
        raise ValueError(
            'weekly policy rebind role scopes do not match persisted decider '
            'lineage'
        )
    exact_summary = resolve_latest_completed_summary_knowledge_cutoff(
        market_date=market_date,
        feedback_scope_mode=source_feedback_scope_mode,
        fs_div=fs_div,
        source_run_id=source_summary_run_id,
    )
    if exact_summary.get('ready') is not True:
        raise ValueError(
            'weekly policy rebind source summary is not authoritative: '
            f"{exact_summary.get('reason') or 'unknown'}"
        )
    exact_symbols = sorted(
        _normalize_optional_symbol_scope(
            exact_summary.get('requested_symbols') or []
        )
    )
    exact_cutoff = _normalize_admission_knowledge_cutoff(
        exact_summary.get('knowledge_cutoff_at')
    )
    exact_proof = exact_summary.get('completed_scope_proof')
    expected_proof = normalized_authority.get('completed_scope_proof')
    if not (
        exact_symbols == sorted(_normalize_optional_symbol_scope(
            requested_symbols
        ))
        and exact_cutoff
        == _normalize_admission_knowledge_cutoff(knowledge_cutoff_at)
        and isinstance(exact_proof, Mapping)
        and dict(exact_proof) == dict(expected_proof or {})
    ):
        raise ValueError(
            'weekly policy rebind summary proof does not match persisted '
            'authority'
        )


def _normalized_admission_scope(
    *,
    roles: Sequence[str],
    symbols: Sequence[str] | None,
) -> dict[str, frozenset[str] | None]:
    normalized_symbols = (
        frozenset(_normalize_optional_symbol_scope(symbols))
        if symbols is not None
        else None
    )
    return {
        str(role or '').strip().lower(): normalized_symbols
        for role in roles
        if str(role or '').strip()
    }


def _admission_scope_from_payload(
    payload: dict[str, Any],
) -> dict[str, frozenset[str] | None]:
    raw_admission_scope = payload.get('admission_scope_by_role')
    if isinstance(raw_admission_scope, dict):
        return {
            str(role or '').strip().lower(): (
                frozenset(_normalize_optional_symbol_scope(symbols))
                if isinstance(symbols, list)
                else None
            )
            for role, symbols in raw_admission_scope.items()
            if str(role or '').strip()
        }

    raw_role_scopes = payload.get('role_symbol_scopes')
    if isinstance(raw_role_scopes, dict) and raw_role_scopes:
        return {
            str(role or '').strip().lower(): frozenset(
                _normalize_optional_symbol_scope(symbols)
            )
            for role, symbols in raw_role_scopes.items()
            if str(role or '').strip() and isinstance(symbols, list)
        }

    roles = payload.get('roles')
    if not isinstance(roles, list):
        return {}
    if 'requested_symbols' in payload:
        raw_symbols = payload.get('requested_symbols')
    else:
        raw_symbols = payload.get('symbols')
    return _normalized_admission_scope(
        roles=roles,
        symbols=raw_symbols if isinstance(raw_symbols, list) else None,
    )


def _admission_scopes_overlap(
    left: dict[str, frozenset[str] | None],
    right: dict[str, frozenset[str] | None],
) -> bool:
    for role in set(left) & set(right):
        left_symbols = left[role]
        right_symbols = right[role]
        if left_symbols is None or right_symbols is None:
            return True
        if left_symbols & right_symbols:
            return True
    return False


def _feedback_retry_run_is_stale(row: dict[str, Any]) -> bool:
    if str(row.get('status') or '').strip().lower() != 'running':
        return False
    updated_at = row.get('updated_at') or row.get('started_at')
    if not isinstance(updated_at, datetime):
        return False
    if updated_at.tzinfo is None or updated_at.utcoffset() is None:
        updated_at = updated_at.replace(tzinfo=timezone.utc)
    else:
        updated_at = updated_at.astimezone(timezone.utc)
    max_age_minutes = max(
        1,
        int(settings.eod_auto_pykrx_stale_run_minutes or 30),
    )
    return datetime.now(timezone.utc) - updated_at > timedelta(
        minutes=max_age_minutes
    )


def _serialize_feedback_retry_run(row: AgentContextFeedbackRun) -> dict[str, Any]:
    return {
        'id': int(row.id),
        'run_id': str(row.run_id or ''),
        'market_date': row.market_date,
        'status': str(row.status or ''),
        'symbols_total': int(row.symbols_total or 0),
        'completed_count': int(row.completed_count or 0),
        'failed_count': int(row.failed_count or 0),
        'request_payload': (
            dict(row.request_payload)
            if isinstance(row.request_payload, dict)
            else {}
        ),
        'summary_payload': (
            dict(row.summary_payload)
            if isinstance(row.summary_payload, dict)
            else {}
        ),
        'started_at': row.started_at,
        'completed_at': row.completed_at,
        'updated_at': row.updated_at,
    }


def find_feedback_retry_run_by_idempotency_key(
    *,
    market_date: date,
    idempotency_key: str,
) -> dict[str, Any] | None:
    normalized_key = str(idempotency_key or '').strip()
    if not normalized_key:
        raise ValueError('idempotency_key must be non-empty')
    with session_scope() as session:
        rows = session.execute(
            select(AgentContextFeedbackRun)
            .where(AgentContextFeedbackRun.market_date == market_date)
            .order_by(
                AgentContextFeedbackRun.started_at.desc(),
                AgentContextFeedbackRun.id.desc(),
            )
        ).scalars().all()
        for row in rows:
            payload = (
                row.request_payload
                if isinstance(row.request_payload, dict)
                else {}
            )
            if str(payload.get('idempotency_key') or '').strip() == normalized_key:
                return _serialize_feedback_retry_run(row)
    return None


def feedback_retry_run_is_complete_for_weekly_policy_rebind(
    run: Mapping[str, Any] | None,
    *,
    idempotency_key: str,
    role_symbol_scopes: Mapping[str, Sequence[str]],
    point_in_time_recovery: bool = False,
) -> bool:
    if not isinstance(run, Mapping):
        return False
    payload = run.get('request_payload')
    if not isinstance(payload, Mapping):
        return False
    authority = payload.get('scope_authority')
    policy_binding = (
        authority.get('policy_binding')
        if isinstance(authority, Mapping)
        else None
    )
    if not (
        isinstance(policy_binding, Mapping)
        and str(policy_binding.get('schema_version') or '').strip()
        == WEEKLY_POLICY_REBIND_SCHEMA_VERSION
        and str(payload.get('idempotency_key') or '').strip()
        == str(idempotency_key or '').strip()
        and str(policy_binding.get('idempotency_key') or '').strip()
        == str(idempotency_key or '').strip()
        and _request_payload_matches_point_in_time_recovery(
            payload,
            point_in_time_recovery,
        )
    ):
        return False
    try:
        normalized_roles = tuple(
            str(role or '').strip().lower()
            for role in payload.get('roles') or []
            if str(role or '').strip()
        )
        expected_scopes = _normalize_role_symbol_scopes(
            role_symbol_scopes,
            roles=normalized_roles,
            requested_symbols=payload.get('requested_symbols'),
        )
        persisted_scopes = _normalize_role_symbol_scopes(
            payload.get('role_symbol_scopes'),
            roles=normalized_roles,
            requested_symbols=payload.get('requested_symbols'),
        )
        symbols_total = int(run.get('symbols_total') or 0)
        completed_count = int(run.get('completed_count') or 0)
        failed_count = int(run.get('failed_count') or 0)
    except (TypeError, ValueError):
        return False
    exact_scope_total = sum(
        len(symbols) for symbols in (expected_scopes or {}).values()
    )
    return bool(
        set(normalized_roles) == set(DECISION_SUPPORT_AGENT_NAMES)
        and expected_scopes is not None
        and persisted_scopes == expected_scopes
        and exact_scope_total > 0
        and str(run.get('status') or '').strip().lower() == 'completed'
        and run.get('completed_at') is not None
        and failed_count == 0
        and symbols_total == exact_scope_total
        and completed_count == exact_scope_total
    )


def _assert_weekly_policy_target_session_not_open(
    *,
    policy_binding: Mapping[str, Any],
    stage: str,
    market_state_provider: Callable[[], Any] | None = None,
    **_: Any,
) -> None:
    try:
        target_trade_date = date.fromisoformat(
            str(policy_binding.get('target_trade_date') or '')
        )
    except ValueError as exc:
        raise ValueError(
            'weekly policy rebind target_trade_date is invalid'
        ) from exc
    market_state = (market_state_provider or get_market_state)()
    try:
        current_calendar_date = date.fromisoformat(
            str(getattr(market_state, 'current_calendar_date', '') or '')
        )
    except ValueError as exc:
        raise RuntimeError(
            'weekly policy rebind current KRX date is unavailable'
        ) from exc
    state = str(getattr(market_state, 'state', '') or '').strip().upper()
    is_open = bool(getattr(market_state, 'is_open', False))
    target_is_safe = bool(
        not is_open
        and state != 'OPEN'
        and (
            current_calendar_date < target_trade_date
            or (
                current_calendar_date == target_trade_date
                and state == 'PREOPEN'
            )
        )
    )
    if not target_is_safe:
        raise RuntimeError(
            'weekly policy rebind target session is not safely before open: '
            f'stage={stage}'
        )


def _weekly_policy_zero_effect_retry_lineage(
    *,
    session: Any,
    row: AgentContextFeedbackRun,
    payload: Mapping[str, Any],
    exact_binding: bool,
    idempotency_key: str,
) -> dict[str, Any] | None:
    """Prove that a failed first weekly attempt had no durable effects."""

    authority = payload.get('scope_authority')
    policy_binding = (
        authority.get('policy_binding')
        if isinstance(authority, Mapping)
        else None
    )
    retry_admission = (
        payload.get('retry_admission')
        if isinstance(payload.get('retry_admission'), Mapping)
        else {}
    )
    raw_attempt = payload.get(
        'idempotency_attempt',
        retry_admission.get('idempotency_attempt'),
    )
    if raw_attempt is not None and type(raw_attempt) is not int:
        return None
    try:
        idempotency_attempt = (
            1 if raw_attempt is None else raw_attempt
        )
        symbols_total = int(row.symbols_total or 0)
        completed_count = int(row.completed_count or 0)
        failed_count = int(row.failed_count or 0)
    except (TypeError, ValueError):
        return None
    summary = row.summary_payload
    cycle_result = (
        summary.get('cycle_result')
        if isinstance(summary, Mapping)
        else None
    )
    progress_summary = (
        summary.get('progress_summary')
        if isinstance(summary, Mapping)
        else None
    )
    if not (
        exact_binding
        and isinstance(policy_binding, Mapping)
        and str(policy_binding.get('schema_version') or '').strip()
        == WEEKLY_POLICY_REBIND_SCHEMA_VERSION
        and str(policy_binding.get('idempotency_key') or '').strip()
        == idempotency_key
        and str(row.status or '').strip().lower() == 'failed'
        and row.completed_at is not None
        and symbols_total > 0
        and completed_count == 0
        and failed_count == 0
        and isinstance(summary, Mapping)
        and str(summary.get('lifecycle_stage') or '').strip() == 'finished'
        and isinstance(cycle_result, Mapping)
        and type(cycle_result.get('cycles_completed')) is int
        and cycle_result.get('cycles_completed') == 0
        and isinstance(progress_summary, Mapping)
        and type(progress_summary.get('completed_feedback_count')) is int
        and progress_summary.get('completed_feedback_count') == 0
        and type(progress_summary.get('failed_items')) is int
        and progress_summary.get('failed_items') == 0
        and not str(payload.get('retry_of_run_id') or '').strip()
        and not str(retry_admission.get('retry_of_run_id') or '').strip()
        and idempotency_attempt == 1
    ):
        return None

    predecessor_run_id = str(row.run_id or '').strip()
    child_run = session.execute(
        select(AgentContextFeedbackRun.id).where(
            AgentContextFeedbackRun.request_payload[
                'parent_run_id'
            ].as_string()
            == predecessor_run_id
        ).limit(1)
    ).first()
    if child_run is not None:
        return None

    linked_run_ids = (predecessor_run_id,)
    durable_effect_queries = (
        select(AgentContextFeedback.id).where(
            AgentContextFeedback.run_id.in_(linked_run_ids)
        ),
        select(AgentContextFeedbackFailure.id).where(
            AgentContextFeedbackFailure.run_id.in_(linked_run_ids)
        ),
        select(AgentFeedbackSessionCleanupFailure.id).where(
            AgentFeedbackSessionCleanupFailure.run_id.in_(linked_run_ids)
        ),
        select(SignalDeciderDecisionSnapshot.id).where(
            SignalDeciderDecisionSnapshot.decision_run_id.in_(
                linked_run_ids
            )
        ),
    )
    if any(
        session.execute(query.limit(1)).first() is not None
        for query in durable_effect_queries
    ):
        return None

    return {
        'schema_version': (
            WEEKLY_POLICY_REBIND_RETRY_LINEAGE_SCHEMA_VERSION
        ),
        'retry_of_run_id': predecessor_run_id,
        'idempotency_attempt': 2,
    }


def _claim_feedback_retry_run(
    *,
    market_date: date,
    roles: Sequence[str],
    requested_symbols: Sequence[str] | None,
    feedback_scope_mode: str,
    run_id: str,
    started_at: datetime,
    admission_knowledge_cutoff_at: datetime | str | None = None,
    policy_context_as_of_date: date | str | None = None,
    idempotency_key: str | None = None,
    role_symbol_scopes: Mapping[str, Sequence[str]] | None = None,
    fs_div: str | None = None,
    scope_authority: Mapping[str, Any] | None = None,
    point_in_time_recovery: bool = False,
    source_summary_run_id: str | None = None,
) -> dict[str, Any]:
    """Atomically claim a durable retry scope without holding a pool slot."""

    normalized_roles = tuple(
        sorted(
            {
                str(role or '').strip().lower()
                for role in roles
                if str(role or '').strip()
            }
        )
    )
    normalized_symbols = (
        tuple(sorted(_normalize_optional_symbol_scope(requested_symbols)))
        if requested_symbols is not None
        else None
    )
    normalized_feedback_scope_mode = normalize_feedback_scope_mode(
        feedback_scope_mode
    )
    normalized_admission_knowledge_cutoff_at = (
        _normalize_admission_knowledge_cutoff(
            admission_knowledge_cutoff_at
        )
    )
    normalized_policy_context_as_of_date = (
        _normalize_policy_context_as_of_date(
            policy_context_as_of_date,
            market_date=market_date,
        )
    )
    normalized_idempotency_key = str(idempotency_key or '').strip() or None
    normalized_role_symbol_scopes = _normalize_role_symbol_scopes(
        role_symbol_scopes,
        roles=normalized_roles,
        requested_symbols=normalized_symbols,
    )
    normalized_fs_div = _normalize_feedback_fs_div(fs_div)
    normalized_point_in_time_recovery = bool(point_in_time_recovery)
    requested_scope = _normalized_admission_scope(
        roles=normalized_roles,
        symbols=normalized_symbols,
    )
    now = datetime.now(timezone.utc)
    owner_token = uuid4().hex
    lock_key = _feedback_retry_admission_lock_key(
        market_date=market_date,
        roles=normalized_roles,
        symbols=normalized_symbols,
    )
    retry_lineage: dict[str, Any] | None = None

    def exact_admission_binding(payload: Mapping[str, Any]) -> bool:
        active_scope = _admission_scope_from_payload(payload)
        try:
            active_feedback_scope_mode = normalize_feedback_scope_mode(
                payload.get('feedback_scope_mode')
            )
            raw_active_cutoff = (
                payload.get('admission_knowledge_cutoff_at')
                if 'admission_knowledge_cutoff_at' in payload
                else payload.get('requested_knowledge_cutoff_at')
                if 'requested_knowledge_cutoff_at' in payload
                else payload.get('knowledge_cutoff_at')
            )
            active_knowledge_cutoff_at = (
                _normalize_admission_knowledge_cutoff(raw_active_cutoff)
            )
            active_policy_context_as_of_date = (
                _normalize_policy_context_as_of_date(
                    payload.get('policy_context_as_of_date'),
                    market_date=market_date,
                )
            )
            raw_active_fs_div = payload.get('fs_div')
            active_fs_div = (
                _normalize_feedback_fs_div(raw_active_fs_div)
                if raw_active_fs_div is not None
                else '__missing_active_fs_div__'
            )
        except (TypeError, ValueError):
            return False
        return bool(
            requested_scope == active_scope
            and normalized_feedback_scope_mode
            == active_feedback_scope_mode
            and normalized_admission_knowledge_cutoff_at
            == active_knowledge_cutoff_at
            and normalized_policy_context_as_of_date
            == active_policy_context_as_of_date
            and (
                str(payload.get('idempotency_key') or '').strip()
                or None
            )
            == normalized_idempotency_key
            and payload.get('role_symbol_scopes')
            == normalized_role_symbol_scopes
            and normalized_fs_div == active_fs_div
            and (str(payload.get('source_summary_run_id') or '').strip() or None)
            == (str(source_summary_run_id or '').strip() or None)
            and _request_payload_matches_point_in_time_recovery(
                payload,
                normalized_point_in_time_recovery,
            )
            and payload.get('scope_authority')
            == (
                dict(scope_authority)
                if scope_authority is not None
                else None
            )
        )

    with session_scope() as session:
        bind = session.get_bind()
        if bind is not None and bind.dialect.name == 'postgresql':
            session.execute(
                text('SELECT pg_advisory_xact_lock(:lock_key)'),
                {'lock_key': lock_key},
            )

        existing_rows = session.execute(
            select(AgentContextFeedbackRun)
            .where(
                AgentContextFeedbackRun.market_date == market_date,
            )
            .with_for_update()
            .order_by(
                AgentContextFeedbackRun.started_at.desc(),
                AgentContextFeedbackRun.id.desc(),
            )
        ).scalars().all()
        if normalized_idempotency_key is not None:
            for row in existing_rows:
                payload = (
                    dict(row.request_payload)
                    if isinstance(row.request_payload, dict)
                    else {}
                )
                if str(payload.get('idempotency_key') or '').strip() != (
                    normalized_idempotency_key
                ):
                    continue
                snapshot = _serialize_feedback_retry_run(row)
                if _feedback_retry_run_is_stale(snapshot):
                    break
                exact_binding = exact_admission_binding(payload)
                retry_lineage = _weekly_policy_zero_effect_retry_lineage(
                    session=session,
                    row=row,
                    payload=payload,
                    exact_binding=exact_binding,
                    idempotency_key=normalized_idempotency_key,
                )
                if retry_lineage is not None:
                    break
                return {
                    'acquired': False,
                    'run_id': None,
                    'owner_token': None,
                    'conflict_run': snapshot,
                    'exact_scope': exact_binding,
                    'idempotency_match': True,
                }

        running_rows = [
            row
            for row in reversed(existing_rows)
            if str(row.status or '').strip().lower() == 'running'
        ]
        for row in running_rows:
            payload = (
                dict(row.request_payload)
                if isinstance(row.request_payload, dict)
                else {}
            )
            if str(payload.get('mode') or '').strip() != DAILY_RETRY_CYCLE_MODE:
                continue
            snapshot = _serialize_feedback_retry_run(row)
            if _feedback_retry_run_is_stale(snapshot):
                stale_admission = (
                    dict(payload.get('retry_admission'))
                    if isinstance(payload.get('retry_admission'), dict)
                    else {}
                )
                stale_admission.update(
                    {
                        'ownership_revoked_at': now.isoformat(),
                        'ownership_revoked_reason': 'lease_expired_takeover',
                        'superseded_by_run_id': run_id,
                    }
                )
                payload['retry_admission'] = stale_admission
                row.request_payload = payload
                row.status = 'abandoned'
                row.failed_count = max(
                    int(row.failed_count or 0),
                    max(
                        int(row.symbols_total or 0)
                        - int(row.completed_count or 0),
                        0,
                    ),
                )
                row.completed_at = now
                row.updated_at = now
                stale_summary = dict(row.summary_payload or {})
                stale_summary['stale_running_abandoned_at'] = now.isoformat()
                stale_summary['stale_running_abandoned_reason'] = (
                    'Replaced during atomic retry admission after its durable '
                    'lease expired.'
                )
                row.summary_payload = stale_summary
                continue

            active_scope = _admission_scope_from_payload(payload)
            if not _admission_scopes_overlap(requested_scope, active_scope):
                continue
            return {
                'acquired': False,
                'run_id': None,
                'owner_token': None,
                'conflict_run': snapshot,
                'exact_scope': exact_admission_binding(payload),
                'idempotency_match': bool(
                    normalized_idempotency_key is not None
                    and str(
                        payload.get('idempotency_key') or ''
                    ).strip()
                    == normalized_idempotency_key
                ),
            }

        admission_scope_payload = {
            role: (
                sorted(symbols) if symbols is not None else None
            )
            for role, symbols in requested_scope.items()
        }
        policy_binding = (
            scope_authority.get('policy_binding')
            if isinstance(scope_authority, Mapping)
            and isinstance(scope_authority.get('policy_binding'), Mapping)
            else None
        )
        initial_weekly_attempt = bool(
            retry_lineage is None
            and isinstance(policy_binding, Mapping)
            and str(policy_binding.get('schema_version') or '').strip()
            == WEEKLY_POLICY_REBIND_SCHEMA_VERSION
        )
        idempotency_attempt = (
            int(retry_lineage['idempotency_attempt'])
            if retry_lineage is not None
            else 1 if initial_weekly_attempt else None
        )
        retry_of_run_id = (
            str(retry_lineage['retry_of_run_id'])
            if retry_lineage is not None
            else None
        )
        session.add(
            AgentContextFeedbackRun(
                run_id=run_id,
                market_date=market_date,
                status='running',
                symbols_total=(
                    len(normalized_symbols or ()) * len(normalized_roles)
                ),
                completed_count=0,
                failed_count=0,
                request_payload={
                    'market_date': market_date.isoformat(),
                    'mode': DAILY_RETRY_CYCLE_MODE,
                    'roles': list(normalized_roles),
                    'requested_symbols': (
                        list(normalized_symbols)
                        if normalized_symbols is not None
                        else None
                    ),
                    'feedback_scope_mode': normalized_feedback_scope_mode,
                    'fs_div': normalized_fs_div,
                    **({'source_summary_run_id': source_summary_run_id} if source_summary_run_id else {}),
                    'admission_knowledge_cutoff_at': (
                        normalized_admission_knowledge_cutoff_at
                    ),
                    'policy_context_as_of_date': (
                        normalized_policy_context_as_of_date.isoformat()
                    ),
                    'idempotency_key': normalized_idempotency_key,
                    'role_symbol_scopes': normalized_role_symbol_scopes,
                    'point_in_time_recovery': (
                        normalized_point_in_time_recovery
                    ),
                    'admission_scope_by_role': admission_scope_payload,
                    **(
                        {'idempotency_attempt': idempotency_attempt}
                        if idempotency_attempt is not None
                        else {}
                    ),
                    **(
                        {'retry_of_run_id': retry_of_run_id}
                        if retry_of_run_id is not None
                        else {}
                    ),
                    **(
                        {'scope_authority': dict(scope_authority)}
                        if scope_authority is not None
                        else {}
                    ),
                    'retry_admission': {
                        'schema_version': RETRY_ADMISSION_SCHEMA_VERSION,
                        'claimed_at': now.isoformat(),
                        'owner_token_hash': (
                            _feedback_retry_owner_token_hash(owner_token)
                        ),
                        **(
                            {
                                'retry_lineage_schema_version': (
                                    WEEKLY_POLICY_REBIND_RETRY_LINEAGE_SCHEMA_VERSION
                                ),
                                'retry_of_run_id': retry_of_run_id,
                                'idempotency_attempt': idempotency_attempt,
                            }
                            if retry_of_run_id is not None
                            else {}
                        ),
                    },
                },
                summary_payload={
                    'lifecycle_stage': 'admission_claimed',
                    'admission_scope_by_role': admission_scope_payload,
                    **(
                        {'idempotency_retry': dict(retry_lineage)}
                        if retry_lineage is not None
                        else {}
                    ),
                },
                started_at=started_at,
                completed_at=None,
            )
        )
    return {
        'acquired': True,
        'run_id': run_id,
        'owner_token': owner_token,
        'conflict_run': None,
        'exact_scope': True,
        'idempotency_match': False,
        'retry_of_run_id': retry_of_run_id,
        'idempotency_attempt': idempotency_attempt,
    }


def _retry_admission_owner_matches(
    row: AgentContextFeedbackRun,
    *,
    owner_token: str,
) -> bool:
    payload = (
        row.request_payload
        if isinstance(row.request_payload, dict)
        else {}
    )
    admission = (
        payload.get('retry_admission')
        if isinstance(payload.get('retry_admission'), dict)
        else {}
    )
    return bool(
        owner_token
        and admission.get('owner_token_hash')
        == _feedback_retry_owner_token_hash(owner_token)
        and not admission.get('ownership_revoked_at')
    )


def _refresh_feedback_retry_claim(
    *,
    run_id: str,
    owner_token: str,
) -> bool:
    # Shared worker-pool saturation must not be mistaken for lease loss.
    with session_scope(isolated_connection=True) as session:
        row = session.execute(
            select(AgentContextFeedbackRun).where(
                AgentContextFeedbackRun.run_id == run_id
            ).with_for_update()
        ).scalar_one_or_none()
        if (
            row is None
            or str(row.status or '').strip().lower() != 'running'
            or not _retry_admission_owner_matches(
                row,
                owner_token=owner_token,
            )
        ):
            return False
        row.updated_at = datetime.now(timezone.utc)
    return True


def _record_feedback_retry_lease_loss(
    *,
    run_id: str,
    owner_token: str,
    stage: str,
    reason: str,
    error_type: str | None = None,
) -> bool:
    now = datetime.now(timezone.utc)
    try:
        with session_scope() as session:
            row = session.execute(
                select(AgentContextFeedbackRun).where(
                    AgentContextFeedbackRun.run_id == run_id
                ).with_for_update()
            ).scalar_one_or_none()
            if row is None:
                return False
            payload = (
                row.request_payload
                if isinstance(row.request_payload, dict)
                else {}
            )
            admission = (
                payload.get('retry_admission')
                if isinstance(payload.get('retry_admission'), dict)
                else {}
            )
            if admission.get(
                'owner_token_hash'
            ) != _feedback_retry_owner_token_hash(owner_token):
                return False
            admission.setdefault('ownership_revoked_at', now.isoformat())
            admission.setdefault('ownership_revoked_reason', reason)
            admission['ownership_loss_detected_stage'] = stage
            payload = dict(payload)
            payload['retry_admission'] = admission
            row.request_payload = payload
            loss_event = {
                'schema_version': RETRY_ADMISSION_LEASE_LOSS_SCHEMA_VERSION,
                'detected_at': now.isoformat(),
                'stage': stage,
                'reason': reason,
                'owner_token_fingerprint': hashlib.sha256(
                    owner_token.encode('utf-8')
                ).hexdigest()[:16],
            }
            if error_type:
                loss_event['error_type'] = error_type
            summary_payload = dict(row.summary_payload or {})
            summary_payload['admission_lease_loss'] = loss_event
            row.summary_payload = summary_payload
            if str(row.status or '').strip().lower() == 'running':
                row.status = 'abandoned'
                row.failed_count = max(
                    int(row.failed_count or 0),
                    max(
                        int(row.symbols_total or 0)
                        - int(row.completed_count or 0),
                        0,
                    ),
                )
                row.completed_at = now
            row.updated_at = now
        return True
    except Exception:
        logger.warning(
            'Failed to persist feedback retry lease-loss event',
            extra={'run_id': run_id, 'stage': stage, 'reason': reason},
            exc_info=True,
        )
        return False


class FeedbackRetryLeaseLostError(RuntimeError):
    """Raised when a retry worker can no longer prove durable ownership."""


class _FeedbackRetryClaimLease:
    def __init__(
        self,
        *,
        run_id: str,
        owner_token: str,
        heartbeat_grace_seconds: float,
    ) -> None:
        self.run_id = run_id
        self.owner_token = owner_token
        self.heartbeat_grace_seconds = max(0.0, heartbeat_grace_seconds)
        self._lock = threading.RLock()
        self._lost_event = threading.Event()
        self._finalizing_event = threading.Event()
        self._last_confirmed_monotonic = time.monotonic()
        self._loss_reason: str | None = None
        self._loss_error_type: str | None = None
        self._loss_persisted = False

    @property
    def is_lost(self) -> bool:
        return self._lost_event.is_set()

    @property
    def is_finalizing(self) -> bool:
        return self._finalizing_event.is_set()

    def begin_finalization(self) -> None:
        with self._lock:
            if self._lost_event.is_set():
                self._persist_loss(stage='before_parent_finish')
                self._raise_lost(stage='before_parent_finish')
            self._finalizing_event.set()

    def mark_confirmed(self) -> None:
        with self._lock:
            if self._lost_event.is_set():
                return
            self._last_confirmed_monotonic = time.monotonic()

    def mark_lost(
        self,
        *,
        reason: str,
        stage: str,
        error_type: str | None = None,
    ) -> None:
        with self._lock:
            # Once the final ownership check has atomically moved this lease
            # into finalization, a late heartbeat result must not reinterpret
            # the run's normal completed status as an ownership loss.
            if self._finalizing_event.is_set():
                return
            if not self._lost_event.is_set():
                self._loss_reason = reason
                self._loss_error_type = error_type
                self._lost_event.set()
        self._persist_loss(stage=stage)

    def note_heartbeat_exception(self, exc: Exception) -> None:
        with self._lock:
            elapsed = time.monotonic() - self._last_confirmed_monotonic
        if elapsed < self.heartbeat_grace_seconds:
            return
        self.mark_lost(
            reason='heartbeat_refresh_grace_exceeded',
            stage='heartbeat',
            error_type=type(exc).__name__,
        )

    def assert_owned(self, *, stage: str) -> None:
        if self.is_lost:
            self._persist_loss(stage=stage)
            self._raise_lost(stage=stage)
        try:
            owned = _refresh_feedback_retry_claim(
                run_id=self.run_id,
                owner_token=self.owner_token,
            )
        except Exception as exc:
            self.mark_lost(
                reason='ownership_verification_failed',
                stage=stage,
                error_type=type(exc).__name__,
            )
            self._raise_lost(stage=stage)
        if not owned:
            self.mark_lost(
                reason='durable_claim_not_owned',
                stage=stage,
            )
            self._raise_lost(stage=stage)
        self.mark_confirmed()
        if self.is_lost:
            self._persist_loss(stage=stage)
            self._raise_lost(stage=stage)

    def _persist_loss(self, *, stage: str) -> None:
        with self._lock:
            if self._loss_persisted:
                return
            reason = self._loss_reason or 'durable_claim_not_owned'
            error_type = self._loss_error_type
        persisted = _record_feedback_retry_lease_loss(
            run_id=self.run_id,
            owner_token=self.owner_token,
            stage=stage,
            reason=reason,
            error_type=error_type,
        )
        if persisted:
            with self._lock:
                self._loss_persisted = True

    def _raise_lost(self, *, stage: str) -> None:
        reason = self._loss_reason or 'durable_claim_not_owned'
        raise FeedbackRetryLeaseLostError(
            'feedback retry lease ownership lost '
            f'for {self.run_id} at {stage}: {reason}'
        )


@contextmanager
def _feedback_retry_claim_lease(
    *,
    run_id: str,
    owner_token: str,
):
    """Refresh the durable claim without reserving a database connection."""

    stop_event = threading.Event()
    stale_seconds = max(
        60,
        max(1, int(settings.eod_auto_pykrx_stale_run_minutes or 30)) * 60,
    )
    interval_seconds = max(
        5,
        min(
            60,
            stale_seconds // 3,
        ),
    )
    heartbeat_grace_seconds = max(
        float(interval_seconds),
        min(120.0, stale_seconds / 2),
    )
    lease = _FeedbackRetryClaimLease(
        run_id=run_id,
        owner_token=owner_token,
        heartbeat_grace_seconds=heartbeat_grace_seconds,
    )

    def heartbeat() -> None:
        while not stop_event.wait(interval_seconds):
            if lease.is_finalizing:
                return
            try:
                owned = _refresh_feedback_retry_claim(
                    run_id=run_id,
                    owner_token=owner_token,
                )
                if stop_event.is_set() or lease.is_finalizing:
                    return
                if not owned:
                    lease.mark_lost(
                        reason='durable_claim_not_owned',
                        stage='heartbeat',
                    )
                    return
                lease.mark_confirmed()
            except Exception as exc:
                if stop_event.is_set() or lease.is_finalizing:
                    return
                lease.note_heartbeat_exception(exc)
                logger.warning(
                    'Failed to refresh feedback retry durable admission lease',
                    extra={
                        'run_id': run_id,
                        'heartbeat_grace_seconds': heartbeat_grace_seconds,
                    },
                    exc_info=True,
                )
                if lease.is_lost:
                    return

    thread = threading.Thread(
        target=heartbeat,
        name=f'feedback-retry-lease-{run_id[-12:]}',
        daemon=True,
    )
    thread.start()
    try:
        yield lease
    finally:
        stop_event.set()
        thread.join(timeout=1)


def _finish_feedback_retry_claim_if_running(
    *,
    run_id: str,
    owner_token: str,
    status: str,
    error: Exception | None = None,
) -> None:
    now = datetime.now(timezone.utc)
    with session_scope() as session:
        row = session.execute(
            select(AgentContextFeedbackRun).where(
                AgentContextFeedbackRun.run_id == run_id
            ).with_for_update()
        ).scalar_one_or_none()
        if (
            row is None
            or not _retry_admission_owner_matches(
                row,
                owner_token=owner_token,
            )
        ):
            return
        current_status = str(row.status or '').strip().lower()
        if current_status != 'running':
            if error is None or current_status not in {
                'completed',
                'partial',
                'failed',
            }:
                return
            summary_payload = dict(row.summary_payload or {})
            summary_payload['admission_owner_error'] = (
                _sanitize_feedback_retry_exception(error)
            )
            summary_payload['admission_owner_error_observed_at'] = (
                now.isoformat()
            )
            row.summary_payload = summary_payload
            row.updated_at = now
            return
        resolved_status = (
            status
            if status in {'completed', 'partial', 'failed'}
            else 'failed'
        )
        row.status = resolved_status
        if resolved_status == 'failed':
            row.failed_count = max(
                int(row.failed_count or 0),
                max(
                    int(row.symbols_total or 0)
                    - int(row.completed_count or 0),
                    0,
                ),
            )
        row.completed_at = now
        row.updated_at = now
        summary_payload = dict(row.summary_payload or {})
        summary_payload['admission_owner_finalized_at'] = now.isoformat()
        if error is not None:
            summary_payload['admission_owner_error'] = (
                _sanitize_feedback_retry_exception(error)
            )
        row.summary_payload = summary_payload


def _sanitize_feedback_retry_exception(
    error: Exception,
) -> dict[str, str]:
    error_type = re.sub(
        r'[^A-Za-z0-9_.-]+',
        '',
        type(error).__name__,
    )[:128] or 'Exception'
    message = str(error)
    configured_secrets = (
        getattr(settings, 'upstream_bearer_token', None),
        getattr(settings, 'signal_decider_exec_bearer_token', None),
        getattr(settings, 'kis_app_key', None),
        getattr(settings, 'kis_app_secret', None),
        getattr(settings, 'naver_search_client_id', None),
        getattr(settings, 'naver_search_client_secret', None),
        getattr(settings, 'openclaw_gateway_token', None),
        getattr(settings, 'postgres_password', None),
    )
    for secret in configured_secrets:
        normalized_secret = str(secret or '')
        if normalized_secret:
            message = message.replace(normalized_secret, '[REDACTED]')
    message = re.sub(
        r'(?i)\b(access[_-]?token|api[_-]?key|authorization|bearer|'
        r'password|secret|token)\s*[:=]\s*'
        r'(?:Bearer\s+)?(?:"[^"]*"|\'[^\']*\'|[^\s,;]+)',
        lambda match: f'{match.group(1)}=[REDACTED]',
        message,
    )
    message = re.sub(
        r'(?i)([a-z][a-z0-9+.-]*://)[^/@\s]+@',
        r'\1[REDACTED]@',
        message,
    )
    message = ' '.join(message.split())[:1000]
    return {'type': error_type, 'message': message}


@dataclass(frozen=True)
class FeedbackRetryCycleConfig:
    market_date: date
    roles: tuple[str, ...]
    symbols: tuple[str, ...] | None = None
    knowledge_cutoff_at: datetime | str | None = None
    policy_context_as_of_date: date | str | None = None
    idempotency_key: str | None = None
    fs_div: str | None = None
    feedback_scope_mode: str = FEEDBACK_SCOPE_MODE_DECIDER_SCOPE_FAST_PATH
    max_cycles: int = 3
    outer_batch_size: int = 20
    reuse_existing: bool = True
    force_recompute: bool = False
    point_in_time_recovery: bool = False
    reuse_parent_run_id: str | None = None
    source_summary_run_id: str | None = None
    scope_authority: Mapping[str, Any] | None = None
    role_symbol_scopes: Mapping[str, Sequence[str]] | None = None
    progress_callback: Callable[..., Any] | None = None
    technical_codex_enabled: bool = False
    daily_codex_enabled: bool = False
    reusable_decision_identities: frozenset[tuple[str, str, int, str]] | None = None


def _prepared_summary_decider_scopes(
    payload: Mapping[str, Any],
) -> tuple[list[str], dict[str, list[str]], str]:
    prepared = _exact_completed_summary_scope(payload)
    if prepared is None or not prepared[0]:
        raise ValueError('source summary prepared role scope is unavailable')
    prepared_symbols = prepared[0]
    frozen = payload.get('prepared_decider_role_symbol_scopes')
    provenance = 'frozen_decider_role_scopes_v1'
    if frozen is None:
        # Old parents prove prerequisite membership, never an invented role ranking.
        frozen = {role: prepared_symbols for role in DECISION_SUPPORT_AGENT_NAMES}
        provenance = 'legacy_prepared_summary_scope'
    frozen = _normalize_role_symbol_scopes(
        frozen, roles=DECISION_SUPPORT_AGENT_NAMES, requested_symbols=prepared_symbols,
    )
    if frozen is None:
        raise ValueError('source summary role scope is unavailable')
    return prepared_symbols, frozen, provenance


def lease_loss_parent_is_reusable(
    row: Mapping[str, Any], *, market_date: date, rows_by_run_id: Mapping[str, Mapping[str, Any]],
) -> bool:
    """Verify the original admission and the exact upstream summary before reusing a child."""
    payload = row.get('request_payload')
    if row.get('status') != 'abandoned' or not isinstance(payload, dict):
        return False
    raw_cutoff = payload.get('knowledge_cutoff_at')
    try:
        normalized_cutoff = _normalize_admission_knowledge_cutoff(
            raw_cutoff
        )
        knowledge_cutoff_at = (
            datetime.fromisoformat(normalized_cutoff)
            if normalized_cutoff is not None
            else None
        )
    except (TypeError, ValueError):
        return False
    if knowledge_cutoff_at is None:
        return False
    symbols = payload.get('requested_symbols')
    authority = payload.get('scope_authority')
    proof = None
    source_id = None
    if isinstance(authority, Mapping):
        source_mode = authority.get('source_feedback_scope_mode')
        if source_mode not in (
            FEEDBACK_SCOPE_MODE_BROAD_FEEDBACK_UNIVERSE, FEEDBACK_SCOPE_MODE_DECIDER_SCOPE_FAST_PATH,
        ):
            return False
        # The parent requested the intersection. Its digest covers the
        # original admission, which must come from the exact summary run.
        source_id = payload.get('source_summary_run_id')
        if (
            not isinstance(source_id, str)
            or not source_id.strip()
            or source_id != authority.get('source_summary_run_id')
        ):
            return False
        source = rows_by_run_id.get(source_id)
        if not source or not isinstance(source.get('request_payload'), Mapping) or not isinstance(symbols, list):
            return False
        mode = payload.get('point_in_time_recovery', False)
        if type(mode) is not bool or not _request_payload_matches_point_in_time_recovery(source['request_payload'], mode):
            return False
        try:
            _, frozen, _ = _prepared_summary_decider_scopes(source['request_payload'])
            selected = _normalize_role_symbol_scopes(
                payload.get('role_symbol_scopes'),
                roles=DECISION_SUPPORT_AGENT_NAMES,
                requested_symbols=symbols,
            )
            if not selected or any(
                not set(scope).issubset(frozen[role]) for role, scope in selected.items()
            ):
                return False
            proof = _completed_summary_cutoff_from_row(
                dict(source), normalized_market_date=market_date, normalized_scope_mode=source_mode,
                normalized_source_run_id=source_id, normalized_fs_div=_normalize_feedback_fs_div(payload.get('fs_div')),
            )
        except (TypeError, ValueError):
            return False
        scope = proof.get('completed_scope_proof')
        if (
            proof.get('ready') is not True
            or not isinstance(scope, Mapping)
            or scope != authority.get('completed_scope_proof')
            or proof.get('requested_symbols') != symbols
        ):
            return False
        proof = {**proof, 'requested_symbol_count': len(symbols)}
        symbols = scope.get('admitted_symbols')
    return terminal_feedback_lease_loss_evidence_error(
        child_run=row,
        child_run_id=str(row.get('run_id') or '').strip(),
        market_date=market_date,
        metadata={
            'symbols': symbols,
            'fs_div': payload.get('fs_div'),
            'reuse_existing_feedback': payload.get(
                'reuse_existing'
            ),
            'force': payload.get('force_recompute'),
        },
        knowledge_cutoff_at=knowledge_cutoff_at,
        completed_summary_proof=proof,
        expected_summary_source_run_id=source_id,
    ) is None


def _bind_source_summary_scope(config: FeedbackRetryCycleConfig) -> tuple[FeedbackRetryCycleConfig, dict | None]:
    source_id = str(getattr(config, 'source_summary_run_id', None) or '').strip()
    if not source_id:
        return config, None
    if not config.roles or not set(config.roles).issubset(DECISION_SUPPORT_AGENT_NAMES):
        raise ValueError('source summary binding requires decision-support roles')
    source = agent_context_feedback_run_state_service.get_run(run_id=source_id)
    if not isinstance(source, Mapping):
        raise ValueError('source summary run is unavailable')
    payload = source.get('request_payload') or {}
    if not isinstance(payload, Mapping):
        raise ValueError('source summary request is invalid')
    if config.scope_authority is not None and config.scope_authority.get('source_summary_run_id') != source_id:
        raise ValueError('source summary does not match the completed-scope authority')
    cutoff = _normalize_admission_knowledge_cutoff(config.knowledge_cutoff_at)
    if (
        source.get('run_id') != source_id
        or str(source.get('market_date'))[:10] != config.market_date.isoformat()
        or source.get('status') not in {'completed', 'partial'}
        or not source.get('completed_at')
        or payload.get('mode') != DAILY_RETRY_CYCLE_MODE
        or set(payload.get('roles') or []) != set(SUMMARIZER_AGENT_NAMES)
        or _normalize_feedback_fs_div(payload.get('fs_div')) != _normalize_feedback_fs_div(config.fs_div)
        or cutoff is None
        or _normalize_admission_knowledge_cutoff(payload.get('knowledge_cutoff_at')) != cutoff
    ):
        raise ValueError('source summary date, cutoff or terminal authority does not match request')
    prepared_symbols, frozen, provenance = _prepared_summary_decider_scopes(payload)
    selected = config.role_symbol_scopes or {role: frozen[role] for role in config.roles}
    selected = _normalize_role_symbol_scopes(
        selected, roles=config.roles,
        requested_symbols=config.symbols if config.role_symbol_scopes is not None else prepared_symbols,
    )
    if any(not set(symbols).issubset(frozen[role]) for role, symbols in selected.items()):
        raise ValueError('source summary role scope does not cover requested decisions')
    requested = set(config.symbols) if config.symbols is not None else set(prepared_symbols)
    selected = {role: [symbol for symbol in symbols if symbol in requested] for role, symbols in selected.items()}
    bound_role_scopes = {
        role: [symbol for symbol in frozen[role] if symbol in requested]
        for role in DECISION_SUPPORT_AGENT_NAMES
    }
    active_symbols = _ordered_symbol_union(list(selected.values()))
    if not active_symbols:
        raise ValueError('source summary scope contains no requested decisions')
    return replace(
        config, source_summary_run_id=source_id, role_symbol_scopes=selected,
        symbols=config.symbols if config.scope_authority is not None else tuple(active_symbols),
    ), {
        'source_summary_run_id': source_id, 'knowledge_cutoff_at': cutoff,
        'provenance': provenance,
        'prepared_symbols': [symbol for symbol in prepared_symbols if symbol in requested],
        'prepared_decider_role_symbol_scopes': bound_role_scopes,
    }


@dataclass(frozen=True)
class RoleSequenceRoleState:
    role: str
    total_symbols: int
    completed_symbols: tuple[str, ...]
    failed_symbols: tuple[str, ...]
    terminal_symbols: tuple[str, ...]
    boundary_pending_symbols: tuple[str, ...]
    retry_pending_symbols: tuple[str, ...]
    boundary_status: str
    reused_symbols: tuple[str, ...] = ()
    reused_feedback_evidence: dict[str, dict[str, Any]] = field(
        default_factory=dict
    )
    stale_symbols: tuple[str, ...] = ()


@dataclass(frozen=True)
class _SameDayTerminalSymbols:
    completed_by_role: dict[str, set[str]]
    failed_by_role: dict[str, set[str]]
    retryable_failed_by_role: dict[str, set[str]]
    dependency_changed_retryable_failed_by_role: dict[str, set[str]]

    def __iter__(self):
        # Preserve the existing two-value unpacking contract for callers that
        # only need terminal success/failure state.
        yield self.completed_by_role
        yield self.failed_by_role


@dataclass(frozen=True)
class RoleSequenceSnapshot:
    market_date: date
    symbols: tuple[str, ...]
    roles: tuple[str, ...]
    role_states: dict[str, RoleSequenceRoleState]
    role_symbol_scopes: dict[str, tuple[str, ...]] = field(default_factory=dict)

    def boundary_pending_roles(self) -> list[str]:
        return [
            role
            for role in self.roles
            if self.role_states[role].boundary_pending_symbols
        ]

    def retry_pending_roles(self) -> list[str]:
        return [
            role
            for role in self.roles
            if self.role_states[role].retry_pending_symbols
        ]


@dataclass(frozen=True)
class RetryCyclePlan:
    cycle_number: int
    completed_cycles: int
    mode: str
    current_role: str
    plan_roles: tuple[str, ...]
    completed_roles: tuple[str, ...]
    remaining_roles: tuple[str, ...]


class AgentFeedbackRetryService:
    def _load_eligible_symbols(
        self,
        *,
        market_date: date,
        requested_symbols: Sequence[str] | None = None,
        apply_entry_economics: bool = True,
    ) -> list[str]:
        return load_agent_feedback_eligible_symbols(
            market_date=market_date,
            requested_symbols=requested_symbols,
            apply_entry_economics=apply_entry_economics,
        )

    def load_incomplete_symbols(
        self,
        *,
        market_date: date,
        roles: Sequence[str],
        eligible_symbols: Sequence[str] | None = None,
        force_recompute: bool = False,
        reuse_existing: bool = True,
        knowledge_cutoff_at: datetime | str | None = None,
        fs_div: str | None = None,
        reuse_decisions: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> list[str]:
        expected_roles = tuple(roles)
        symbols = list(eligible_symbols) if eligible_symbols is not None else self._load_eligible_symbols(market_date=market_date)
        if not symbols:
            return []

        decision_kwargs: dict[str, Any] = {
            'market_date': market_date,
            'symbols': symbols,
            'roles': expected_roles,
            'force_recompute': force_recompute,
            'fs_div': _normalize_feedback_fs_div(fs_div),
        }
        if knowledge_cutoff_at is not None:
            decision_kwargs['knowledge_cutoff_at'] = knowledge_cutoff_at
        decisions = (
            reuse_decisions
            if reuse_decisions is not None
            else (
                agent_context_reuse_service.build_latest_decisions(
                    **decision_kwargs
                )
                if reuse_existing
                else {}
            )
        )
        completed_by_role: dict[str, set[str]] = {}
        if not force_recompute and reuse_existing:
            completed_by_role, _ = self._load_same_day_terminal_symbols(
                market_date=market_date,
                roles=expected_roles,
                symbols=symbols,
                knowledge_cutoff_at=knowledge_cutoff_at,
            )
        incomplete: list[str] = []
        for symbol in symbols:
            if (
                not force_recompute
                and expected_roles
                and all(symbol in completed_by_role.get(role, set()) for role in expected_roles)
            ):
                continue
            symbol_decisions = decisions.get(symbol, {})
            if any(
                symbol_decisions.get(role) is None or symbol_decisions[role].should_dispatch
                for role in expected_roles
            ):
                incomplete.append(symbol)
        return incomplete

    def _load_same_day_terminal_symbols(
        self,
        *,
        market_date: date,
        roles: Sequence[str],
        symbols: Sequence[str],
        required_parent_run_id: str | None = None,
        knowledge_cutoff_at: datetime | str | None = None,
        source_run_session: Any | None = None,
    ) -> _SameDayTerminalSymbols:
        completed_by_role: dict[str, set[str]] = defaultdict(set)
        failed_by_role: dict[str, set[str]] = defaultdict(set)
        retryable_failed_by_role: dict[str, set[str]] = defaultdict(set)
        dependency_changed_retryable_failed_by_role: dict[str, set[str]] = (
            defaultdict(set)
        )
        if not roles or not symbols:
            return _SameDayTerminalSymbols(
                completed_by_role=completed_by_role,
                failed_by_role=failed_by_role,
                retryable_failed_by_role=retryable_failed_by_role,
                dependency_changed_retryable_failed_by_role=(
                    dependency_changed_retryable_failed_by_role
                ),
            )

        normalized_roles = {
            str(role or '').strip().lower()
            for role in roles
            if str(role or '').strip()
        }
        normalized_symbols = {
            str(symbol or '').strip().upper()
            for symbol in symbols
            if str(symbol or '').strip()
        }

        with (
            nullcontext(source_run_session)
            if source_run_session is not None else session_scope()
        ) as session:
            persisted_feedback_rows = session.execute(
                select(
                    AgentContextFeedback.id,
                    AgentContextFeedback.symbol,
                    AgentContextFeedback.agent_name,
                    AgentContextFeedback.run_id,
                    AgentContextFeedback.received_at,
                )
                .where(AgentContextFeedback.market_date == market_date)
                .where(AgentContextFeedback.symbol.in_(list(symbols)))
                .where(AgentContextFeedback.agent_name.in_(list(roles)))
                .order_by(
                    AgentContextFeedback.received_at.asc(),
                    AgentContextFeedback.id.asc(),
                )
            ).all()
            persisted_failure_rows = session.execute(
                select(
                    AgentContextFeedbackFailure.id,
                    AgentContextFeedbackFailure.symbol,
                    AgentContextFeedbackFailure.agent_name,
                    AgentContextFeedbackFailure.run_id,
                    AgentContextFeedbackFailure.failure_kind,
                    AgentContextFeedbackFailure.retryable,
                    AgentContextFeedbackFailure.received_at,
                )
                .where(AgentContextFeedbackFailure.market_date == market_date)
                .where(AgentContextFeedbackFailure.symbol.in_(list(symbols)))
                .where(AgentContextFeedbackFailure.agent_name.in_(list(roles)))
                .order_by(
                    AgentContextFeedbackFailure.received_at.asc(),
                    AgentContextFeedbackFailure.id.asc(),
                )
            ).all()
            feedback_rows = [
                {
                    'id': int(row.id),
                    'symbol': str(row.symbol).upper(),
                    'agent_name': str(row.agent_name).lower(),
                    'run_id': str(row.run_id or '').strip(),
                    'received_at': row.received_at,
                }
                for row in persisted_feedback_rows
            ]
            failure_rows = [
                {
                    'id': int(row.id),
                    'symbol': str(row.symbol).upper(),
                    'agent_name': str(row.agent_name).lower(),
                    'run_id': str(row.run_id or '').strip(),
                    'failure_kind': str(row.failure_kind or '').strip(),
                    'retryable': bool(row.retryable),
                    'received_at': row.received_at,
                }
                for row in persisted_failure_rows
            ]
            if knowledge_cutoff_at is not None:
                evidence_run_ids = {
                    row['run_id']
                    for row in (*feedback_rows, *failure_rows)
                    if row['run_id']
                }
                matching_run_ids: set[str] = set()
                if evidence_run_ids:
                    cutoff_run_rows = session.execute(
                        select(
                            AgentContextFeedbackRun.run_id,
                            AgentContextFeedbackRun.request_payload,
                        ).where(
                            AgentContextFeedbackRun.run_id.in_(
                                evidence_run_ids
                            )
                        )
                    ).all()
                    matching_run_ids = {
                        str(row.run_id)
                        for row in cutoff_run_rows
                        if _previous_run_matches_knowledge_cutoff(
                            {
                                'request_payload': (
                                    dict(row.request_payload)
                                    if isinstance(
                                        row.request_payload,
                                        dict,
                                    )
                                    else {}
                                )
                            },
                            knowledge_cutoff_at,
                        )
                    }
                feedback_rows = [
                    row
                    for row in feedback_rows
                    if row['run_id'] in matching_run_ids
                ]
                failure_rows = [
                    row
                    for row in failure_rows
                    if row['run_id'] in matching_run_ids
                ]
            child_run_rows: list[dict[str, Any]] = []
            if required_parent_run_id:
                persisted_child_run_rows = session.execute(
                    select(
                        AgentContextFeedbackRun.id,
                        AgentContextFeedbackRun.run_id,
                        AgentContextFeedbackRun.status,
                        AgentContextFeedbackRun.failed_count,
                        AgentContextFeedbackRun.request_payload,
                        AgentContextFeedbackRun.summary_payload,
                        AgentContextFeedbackRun.started_at,
                        AgentContextFeedbackRun.updated_at,
                    )
                    .where(AgentContextFeedbackRun.market_date == market_date)
                    .order_by(
                        AgentContextFeedbackRun.started_at.desc(),
                        AgentContextFeedbackRun.id.desc(),
                    )
                ).all()
                child_run_rows = [
                    {
                        'id': int(row.id),
                        'run_id': str(row.run_id or '').strip(),
                        'status': str(row.status or '').strip().lower(),
                        'failed_count': int(row.failed_count or 0),
                        'request_payload': (
                            dict(row.request_payload)
                            if isinstance(row.request_payload, dict)
                            else {}
                        ),
                        'summary_payload': (
                            dict(row.summary_payload)
                            if isinstance(row.summary_payload, dict)
                            else {}
                        ),
                        'started_at': row.started_at,
                        'updated_at': row.updated_at,
                    }
                    for row in persisted_child_run_rows
                ]

        def normalized_observed_at(value: Any) -> datetime:
            if not isinstance(value, datetime):
                return datetime.min.replace(tzinfo=timezone.utc)
            if value.tzinfo is None or value.utcoffset() is None:
                return value.replace(tzinfo=timezone.utc)
            return value.astimezone(timezone.utc)

        def latest_evidence_indexes(
            rows: Sequence[dict[str, Any]],
        ) -> tuple[
            dict[tuple[str, str], dict[str, Any]],
            dict[tuple[str, str, str], dict[str, Any]],
        ]:
            latest_by_key: dict[tuple[str, str], dict[str, Any]] = {}
            latest_by_run_key: dict[
                tuple[str, str, str], dict[str, Any]
            ] = {}

            def retain_latest(
                index: dict[Any, dict[str, Any]],
                key: Any,
                row: dict[str, Any],
            ) -> None:
                current = index.get(key)
                row_order = (
                    normalized_observed_at(row['received_at']),
                    int(row['id']),
                )
                if current is None or row_order > (
                    normalized_observed_at(current['received_at']),
                    int(current['id']),
                ):
                    index[key] = row

            for row in rows:
                key = (row['symbol'], row['agent_name'])
                retain_latest(latest_by_key, key, row)
                retain_latest(
                    latest_by_run_key,
                    (*key, row['run_id']),
                    row,
                )
            return latest_by_key, latest_by_run_key

        feedback_by_key, feedback_by_run_key = latest_evidence_indexes(
            feedback_rows
        )
        failure_by_key, failure_by_run_key = latest_evidence_indexes(
            failure_rows
        )

        def scoped_evidence(
            *,
            key: tuple[str, str],
            required_run_id: str | None,
            by_key: dict[tuple[str, str], dict[str, Any]],
            by_run_key: dict[tuple[str, str, str], dict[str, Any]],
        ) -> dict[str, Any] | None:
            if required_run_id is None:
                return by_key.get(key)
            return by_run_key.get((*key, required_run_id))

        def mark_failed(
            *,
            symbol: str,
            role: str,
            required_run_id: str | None = None,
        ) -> None:
            failed_by_role[role].add(symbol)
            failure = scoped_evidence(
                key=(symbol, role),
                required_run_id=required_run_id,
                by_key=failure_by_key,
                by_run_key=failure_by_run_key,
            )
            if failure is None:
                return
            if not failure['retryable']:
                return
            retryable_failed_by_role[role].add(symbol)
            if (
                failure['failure_kind']
                == (
                    FeedbackFailureKind
                    .DEPENDENCY_UPSTREAM_CHANGED_DURING_DISPATCH
                    .value
                )
            ):
                dependency_changed_retryable_failed_by_role[role].add(
                    symbol
                )

        def latest_evidence_kind(
            *,
            key: tuple[str, str],
            required_run_id: str | None = None,
        ) -> str | None:
            feedback = scoped_evidence(
                key=key,
                required_run_id=required_run_id,
                by_key=feedback_by_key,
                by_run_key=feedback_by_run_key,
            )
            failure = scoped_evidence(
                key=key,
                required_run_id=required_run_id,
                by_key=failure_by_key,
                by_run_key=failure_by_run_key,
            )
            if failure is None:
                return 'completed' if feedback is not None else None
            if feedback is None:
                return 'failed'
            failure_key = (
                normalized_observed_at(failure['received_at']),
                int(failure['id']),
            )
            feedback_key = (
                normalized_observed_at(feedback['received_at']),
                int(feedback['id']),
            )
            # IDs belong to different tables, so an equal receipt time is
            # ambiguous and must fail closed rather than prefer success.
            return 'failed' if failure_key[0] >= feedback_key[0] else 'completed'

        if not required_parent_run_id:
            for key in set(feedback_by_key) | set(failure_by_key):
                symbol, role = key
                if symbol not in normalized_symbols or role not in normalized_roles:
                    continue
                evidence_kind = latest_evidence_kind(key=key)
                if evidence_kind == 'completed':
                    completed_by_role[role].add(symbol)
                elif evidence_kind == 'failed':
                    mark_failed(symbol=symbol, role=role)
            return _SameDayTerminalSymbols(
                completed_by_role=completed_by_role,
                failed_by_role=failed_by_role,
                retryable_failed_by_role=retryable_failed_by_role,
                dependency_changed_retryable_failed_by_role=(
                    dependency_changed_retryable_failed_by_role
                ),
            )

        def scopes_for_payload(payload: dict[str, Any]) -> dict[str, list[str]]:
            scopes: dict[str, list[str]] = {}
            raw_scopes = payload.get('role_symbol_scopes')
            if isinstance(raw_scopes, dict):
                for raw_role, raw_scope in raw_scopes.items():
                    role = str(raw_role or '').strip().lower()
                    if role not in normalized_roles or not isinstance(raw_scope, list):
                        continue
                    scopes[role] = _normalize_optional_symbol_scope(raw_scope)
            if scopes:
                return scopes
            raw_roles = payload.get('roles')
            raw_symbols = (
                payload.get('requested_symbols')
                if isinstance(payload.get('requested_symbols'), list)
                else payload.get('symbols')
            )
            if not isinstance(raw_roles, list) or not isinstance(raw_symbols, list):
                return {}
            fallback_symbols = _normalize_optional_symbol_scope(raw_symbols)
            return {
                str(raw_role or '').strip().lower(): fallback_symbols
                for raw_role in raw_roles
                if str(raw_role or '').strip().lower() in normalized_roles
            }

        latest_child_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        for row in child_run_rows:
            payload = row['request_payload']
            if str(payload.get('parent_run_id') or '').strip() != required_parent_run_id:
                continue
            for role, scoped_symbols in scopes_for_payload(payload).items():
                for symbol in scoped_symbols:
                    key = (symbol, role)
                    if symbol in normalized_symbols:
                        latest_child_by_key.setdefault(key, row)

        def failed_scope_keys_for_child(
            child: dict[str, Any],
        ) -> set[tuple[str, str]]:
            child_scopes = scopes_for_payload(child['request_payload'])
            all_child_keys = {
                (symbol, role)
                for role, scoped_symbols in child_scopes.items()
                for symbol in scoped_symbols
            }
            summary_payload = child.get('summary_payload')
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
            for container in containers:
                raw_by_role = container.get('failed_symbols_by_role')
                if not isinstance(raw_by_role, dict):
                    continue
                for raw_role, raw_symbols in raw_by_role.items():
                    role = str(raw_role or '').strip().lower()
                    if not isinstance(raw_symbols, list):
                        continue
                    failed_keys.update(
                        (str(symbol or '').strip().upper(), role)
                        for symbol in raw_symbols
                        if str(symbol or '').strip()
                    )
            failed_count = max(0, int(child.get('failed_count') or 0))
            if child.get('status') == 'failed' or failed_count > len(
                failed_keys
            ):
                return all_child_keys
            return failed_keys & all_child_keys

        terminal_child_statuses = {
            'completed',
            'completed_with_failures',
            'partial',
            'failed',
        }
        for key, child in latest_child_by_key.items():
            symbol, role = key
            status = child['status']
            stale_running = (
                status == 'running'
                and agent_context_feedback_run_state_service._is_stale_running_row(
                    child
                )
            )
            if status in {'abandoned', 'failed'} or stale_running:
                mark_failed(
                    symbol=symbol,
                    role=role,
                    required_run_id=child['run_id'],
                )
                continue
            if key in failed_scope_keys_for_child(child):
                mark_failed(
                    symbol=symbol,
                    role=role,
                    required_run_id=child['run_id'],
                )
                continue
            if status not in terminal_child_statuses:
                continue
            evidence_kind = latest_evidence_kind(
                key=key,
                required_run_id=child['run_id'],
            )
            if evidence_kind == 'completed':
                completed_by_role[role].add(symbol)
            else:
                # A terminal child without its own success receipt is an
                # incomplete result, even if an older sibling succeeded.
                failed_by_role[role].add(symbol)
        return _SameDayTerminalSymbols(
            completed_by_role=completed_by_role,
            failed_by_role=failed_by_role,
            retryable_failed_by_role=retryable_failed_by_role,
            dependency_changed_retryable_failed_by_role=(
                dependency_changed_retryable_failed_by_role
            ),
        )

    @staticmethod
    def _reuse_feedback_evidence(decision: Any) -> dict[str, Any] | None:
        latest_feedback = getattr(decision, 'latest_feedback', None)
        if not isinstance(latest_feedback, dict):
            return None
        feedback_run_id = str(latest_feedback.get('run_id') or '').strip()
        feedback_received_at = str(
            getattr(decision, 'latest_feedback_received_at', None)
            or latest_feedback.get('received_at')
            or ''
        ).strip()
        if not feedback_run_id or not feedback_received_at:
            return None
        feedback_id = getattr(decision, 'latest_feedback_id', None)
        evidence = {
            'schema_version': REUSE_FEEDBACK_EVIDENCE_SCHEMA_VERSION,
            'feedback_id': int(feedback_id) if feedback_id is not None else None,
            'feedback_run_id': feedback_run_id,
            'feedback_received_at': feedback_received_at,
            'decision_snapshot_id': getattr(
                decision,
                'latest_decision_snapshot_id',
                None,
            ),
            'decision_snapshot_fingerprint': getattr(
                decision,
                'latest_decision_snapshot_fingerprint',
                None,
            ),
            'decision_snapshot_observed_at': getattr(
                decision,
                'latest_decision_snapshot_observed_at',
                None,
            ),
        }
        recovered_source = recovered_feedback_source(
            latest_feedback.get('summary_payload'),
            latest_feedback.get('context_payload'),
        )
        if recovered_source is not None:
            (
                evidence['recovery_source_run_id'],
                evidence['recovery_source_failure_id'],
            ) = recovered_source
        return evidence

    @staticmethod
    def _exact_retry_parent_failed_scope(
        *,
        containers: Sequence[Mapping[str, Any]],
        failed_count: int,
        all_scope_keys: set[tuple[str, str]],
        normalized_roles: set[str],
    ) -> set[tuple[str, str]] | None:
        def parse_field(
            field: str,
        ) -> tuple[bool, set[tuple[str, str]] | None]:
            parsed_values: list[set[tuple[str, str]]] = []
            for container in containers:
                if field not in container:
                    continue
                raw_by_role = container.get(field)
                if not isinstance(raw_by_role, dict):
                    return True, None
                parsed: set[tuple[str, str]] = set()
                for raw_role, raw_symbols in raw_by_role.items():
                    role = str(raw_role or '').strip().lower()
                    if role not in normalized_roles or not isinstance(
                        raw_symbols,
                        list,
                    ):
                        return True, None
                    for raw_symbol in raw_symbols:
                        symbol = str(raw_symbol or '').strip().upper()
                        key = (symbol, role)
                        if (
                            not symbol
                            or key not in all_scope_keys
                            or key in parsed
                        ):
                            return True, None
                        parsed.add(key)
                parsed_values.append(parsed)
            if not parsed_values:
                return False, None
            first = parsed_values[0]
            if any(value != first for value in parsed_values[1:]):
                return True, None
            return True, first

        canonical_present, canonical = parse_field(
            'failed_symbols_by_role'
        )
        if canonical_present:
            return (
                canonical
                if canonical is not None
                and len(canonical) == failed_count
                else None
            )
        if failed_count == 0:
            return set()

        # Older retry-parent checkpoints persisted only the immutable
        # first-pass set.  Accept it as final failure evidence only when the
        # raw scope is exact and its unique cardinality matches the durable
        # aggregate count.  Any conflict remains fail-closed.
        legacy_present, legacy = parse_field(
            'first_pass_failed_symbols_by_role'
        )
        if not legacy_present or legacy is None:
            return None
        return legacy if len(legacy) == failed_count else None

    def _load_reuse_lineage_context(
        self,
        *,
        market_date: date,
        roles: Sequence[str],
        symbols: Sequence[str],
        current_parent_run_id: str,
        current_parent_started_at: datetime,
        required_prior_parent_run_id: str | None = None,
        point_in_time_recovery: bool = False,
        reuse_decisions: Mapping[str, Mapping[str, Any]] | None = None,
    ) -> tuple[
        dict[tuple[str, str], tuple[str, str]],
        dict[str, str | None],
        dict[tuple[str, str, str], tuple[str, str]],
        dict[tuple[str, str, str], dict[str, Any]],
    ]:
        normalized_roles = {
            str(role or '').strip().lower()
            for role in roles
            if str(role or '').strip()
        }
        normalized_symbols = {
            str(symbol or '').strip().upper()
            for symbol in symbols
            if str(symbol or '').strip()
        }
        parent_started_at = current_parent_started_at
        if parent_started_at.tzinfo is None or parent_started_at.utcoffset() is None:
            parent_started_at = parent_started_at.replace(tzinfo=timezone.utc)
        else:
            parent_started_at = parent_started_at.astimezone(timezone.utc)

        with session_scope() as session:
            persisted_rows = session.execute(
                select(AgentContextFeedbackRun)
                .where(AgentContextFeedbackRun.market_date == market_date)
                .order_by(
                    AgentContextFeedbackRun.started_at.desc(),
                    AgentContextFeedbackRun.id.desc(),
                )
            ).scalars().all()
            rows = []
            for row in persisted_rows:
                raw_request_payload = row.request_payload
                request_payload_is_mapping = isinstance(
                    raw_request_payload,
                    Mapping,
                )
                request_payload = (
                    dict(raw_request_payload)
                    if request_payload_is_mapping
                    else {}
                )
                rows.append(
                    {
                        'id': int(row.id),
                        'run_id': str(row.run_id or ''),
                        'request_payload': request_payload,
                        'point_in_time_recovery_matches': (
                            request_payload_is_mapping
                            and _request_payload_matches_point_in_time_recovery(
                                request_payload,
                                point_in_time_recovery,
                            )
                        ),
                        'status': str(row.status or '').strip().lower(),
                        'market_date': row.market_date,
                        'symbols_total': row.symbols_total,
                        'completed_count': row.completed_count,
                        'failed_count': max(0, int(row.failed_count or 0)),
                        'summary_payload': (
                            dict(row.summary_payload)
                            if isinstance(row.summary_payload, dict)
                            else {}
                        ),
                        'started_at': row.started_at,
                        'completed_at': row.completed_at,
                    }
                )

        rows_by_run_id = {row['run_id'].strip(): row for row in rows if row['run_id'].strip()}
        current_payload = rows_by_run_id.get(current_parent_run_id, {}).get('request_payload', {})

        def scopes_for_payload(payload: dict[str, Any]) -> dict[str, list[str]]:
            scopes: dict[str, list[str]] = {}
            raw_scopes = payload.get('role_symbol_scopes')
            if isinstance(raw_scopes, dict):
                for raw_role, raw_scope in raw_scopes.items():
                    role = str(raw_role or '').strip().lower()
                    if role not in normalized_roles or not isinstance(raw_scope, list):
                        continue
                    scopes[role] = _normalize_optional_symbol_scope(raw_scope)
            if scopes:
                return scopes
            raw_roles = payload.get('roles')
            raw_symbols = (
                payload.get('requested_symbols')
                if isinstance(payload.get('requested_symbols'), list)
                else payload.get('symbols')
            )
            if not isinstance(raw_roles, list) or not isinstance(raw_symbols, list):
                return {}
            fallback_symbols = _normalize_optional_symbol_scope(raw_symbols)
            return {
                str(raw_role or '').strip().lower(): fallback_symbols
                for raw_role in raw_roles
                if str(raw_role or '').strip().lower() in normalized_roles
            }

        parent_by_child_run_id: dict[str, str | None] = {}
        latest_parent_by_key: dict[tuple[str, str], tuple[str, str]] = {}
        latest_child_by_parent_key: dict[
            tuple[str, str, str],
            tuple[str, str],
        ] = {}
        reuse_attestation_by_parent_key: dict[
            tuple[str, str, str],
            dict[str, Any],
        ] = {}
        current_parent_row_id = rows_by_run_id.get(current_parent_run_id, {}).get('id')

        def failed_scope_keys_for_run(
            *,
            row: dict[str, Any],
            scopes: dict[str, list[str]],
        ) -> set[tuple[str, str]]:
            all_scope_keys = {
                (symbol, role)
                for role, scoped_symbols in scopes.items()
                for symbol in scoped_symbols
            }
            summary_payload = row.get('summary_payload')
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
            failed_count = max(0, int(row.get('failed_count') or 0))
            if row.get('status') == 'failed':
                return all_scope_keys
            exact_failed_keys = self._exact_retry_parent_failed_scope(
                containers=containers,
                failed_count=failed_count,
                all_scope_keys=all_scope_keys,
                normalized_roles=normalized_roles,
            )
            return (
                exact_failed_keys
                if exact_failed_keys is not None
                else all_scope_keys
            )

        def reused_evidence_by_key_for_run(
            *,
            row: dict[str, Any],
            scopes: dict[str, list[str]],
        ) -> dict[tuple[str, str], dict[str, Any]]:
            summary_payload = row.get('summary_payload')
            if not isinstance(summary_payload, dict):
                return {}
            raw_reused_by_role = summary_payload.get(
                'reused_symbols_by_role'
            )
            raw_evidence_by_role = summary_payload.get(
                'reused_feedback_evidence_by_role'
            )
            if not isinstance(raw_reused_by_role, dict) or not isinstance(
                raw_evidence_by_role,
                dict,
            ):
                return {}

            reused_evidence_by_key: dict[
                tuple[str, str],
                dict[str, Any],
            ] = {}
            for role, scoped_symbols in scopes.items():
                raw_reused_symbols = raw_reused_by_role.get(role)
                role_evidence = raw_evidence_by_role.get(role)
                if not isinstance(raw_reused_symbols, list) or not isinstance(
                    role_evidence,
                    dict,
                ):
                    continue
                reused_symbols = _normalize_optional_symbol_scope(
                    raw_reused_symbols
                )
                if (
                    len(reused_symbols) != len(raw_reused_symbols)
                    or not set(reused_symbols).issubset(scoped_symbols)
                ):
                    continue
                for symbol in reused_symbols:
                    evidence = role_evidence.get(symbol)
                    if not isinstance(evidence, dict) or not (
                        str(evidence.get('schema_version') or '').strip()
                        == REUSE_FEEDBACK_EVIDENCE_SCHEMA_VERSION
                        and str(
                            evidence.get('feedback_run_id') or ''
                        ).strip()
                        and str(
                            evidence.get('feedback_received_at') or ''
                        ).strip()
                    ):
                        continue
                    reused_evidence_by_key[(symbol, role)] = dict(evidence)
            return reused_evidence_by_key

        for row in rows:
            run_id = str(row['run_id'] or '').strip()
            payload = row['request_payload']
            child_parent_run_id = str(
                payload.get('parent_run_id') or ''
            ).strip() or None
            row_mode_matches = bool(
                row['point_in_time_recovery_matches']
            )
            lineage_mode_matches = bool(
                row_mode_matches
                and (
                    child_parent_run_id is None
                    or rows_by_run_id.get(child_parent_run_id, {}).get('point_in_time_recovery_matches') is True
                )
            )
            if lineage_mode_matches:
                parent_by_child_run_id[run_id] = child_parent_run_id
            scopes = scopes_for_payload(payload)
            status = str(row['status'] or '').strip().lower()
            if child_parent_run_id:
                failed_scope_keys = failed_scope_keys_for_run(
                    row=row,
                    scopes=scopes,
                )
                for role, scoped_symbols in scopes.items():
                    for symbol in scoped_symbols:
                        child_key = (child_parent_run_id, symbol, role)
                        if (
                            symbol in normalized_symbols
                            and child_key not in latest_child_by_parent_key
                        ):
                            # Keep an incompatible newest child as a barrier;
                            # dropping it would revive an older matching child.
                            latest_child_by_parent_key[child_key] = (
                                run_id,
                                (
                                    _POINT_IN_TIME_MODE_MISMATCH_CHILD_STATUS
                                    if not lineage_mode_matches
                                    else (
                                        'failed'
                                        if status
                                        in {
                                            'completed',
                                            'completed_with_failures',
                                            'partial',
                                            'failed',
                                        }
                                        and (symbol, role)
                                        in failed_scope_keys
                                        else status
                                    )
                                ),
                            )

            if run_id == current_parent_run_id:
                continue
            if not row_mode_matches:
                continue
            row_started_at = row['started_at']
            if row_started_at.tzinfo is None or row_started_at.utcoffset() is None:
                row_started_at = row_started_at.replace(tzinfo=timezone.utc)
            else:
                row_started_at = row_started_at.astimezone(timezone.utc)
            if row_started_at > parent_started_at or (
                row_started_at == parent_started_at
                and current_parent_row_id is not None
                and int(row['id']) >= current_parent_row_id
            ):
                continue
            if str(payload.get('mode') or '').strip() != DAILY_RETRY_CYCLE_MODE:
                continue
            if (
                required_prior_parent_run_id is not None
                and run_id != required_prior_parent_run_id
            ):
                continue

            failed_parent_scope_keys = failed_scope_keys_for_run(
                row=row,
                scopes=scopes,
            )
            lease_loss_parent_reusable = lease_loss_parent_is_reusable(
                row, market_date=market_date, rows_by_run_id=rows_by_run_id,
            )
            versioned_loss = status == 'abandoned' and (
                'scope_authority' in payload or 'scope_authority' in current_payload
            )
            if versioned_loss:
                lease_loss_parent_reusable = (
                    lease_loss_parent_reusable
                    and _request_payload_matches_point_in_time_recovery(current_payload, point_in_time_recovery)
                    and all(
                        payload.get(field) == current_payload.get(field)
                        for field in ('source_summary_run_id', 'scope_authority', 'role_symbol_scopes')
                    )
                )
            invalid_authority = versioned_loss and not lease_loss_parent_reusable
            # A pinned ID cannot override a failed authority check. An unpinned
            # lookup must retain this parent as a barrier to older receipts.
            if invalid_authority:
                if required_prior_parent_run_id is not None:
                    continue
                # Damaged parent scopes can omit a child that actually ran.
                for parent_id, symbol, role in latest_child_by_parent_key:
                    if parent_id == run_id:
                        latest_parent_by_key.setdefault((symbol, role), (run_id, status))
            reused_parent_evidence_by_key = {} if invalid_authority else reused_evidence_by_key_for_run(
                row=row,
                scopes=scopes,
            )
            for (symbol, role), evidence in (
                reused_parent_evidence_by_key.items()
            ):
                reuse_attestation_by_parent_key[
                    (run_id, symbol, role)
                ] = evidence
            for role, scoped_symbols in scopes.items():
                for symbol in scoped_symbols:
                    key = (symbol, role)
                    child_key = (run_id, symbol, role)
                    prior_child = latest_child_by_parent_key.get(child_key)
                    if versioned_loss and prior_child is not None:
                        # An invalid newest child must still shadow any older success,
                        # including for a pinned retry. Planning checks the same receipt.
                        child_id, _ = prior_child
                        decision = (reuse_decisions or {}).get(symbol, {}).get(role)
                        if not lease_loss_child_receipt_matches(
                            parent=row, child=rows_by_run_id.get(child_id, {}),
                            observed_at=getattr(decision, 'latest_decision_snapshot_observed_at', None),
                            received_at=getattr(decision, 'latest_feedback_received_at', None),
                            resumed_at=parent_started_at,
                        ):
                            latest_child_by_parent_key[child_key] = (child_id, 'unverified_lease_receipt')
                    if (
                        key in reused_parent_evidence_by_key
                        and (run_id, symbol, role)
                        not in latest_child_by_parent_key
                        and required_prior_parent_run_id is None
                    ):
                        # A reuse-only parent did not create new authority for
                        # this scope. Keep walking to the original parent/child
                        # whose durable feedback receipt it attested.
                        continue
                    if symbol in normalized_symbols and key not in latest_parent_by_key:
                        latest_parent_by_key[key] = (
                            run_id,
                            _LEASE_LOSS_REUSABLE_PARENT_STATUS
                            if lease_loss_parent_reusable
                            else (
                                'failed'
                                if key in failed_parent_scope_keys
                                else status
                            ),
                        )

        return (
            latest_parent_by_key,
            parent_by_child_run_id,
            latest_child_by_parent_key,
            reuse_attestation_by_parent_key,
        )

    def _filter_decider_retry_ready_symbols(
        self,
        *,
        market_date: date,
        symbols: Sequence[str],
        knowledge_cutoff_at: datetime | str | None = None,
        fs_div: str | None = None,
        reuse_static_inputs: FeedbackReuseStaticInputs | None = None,
    ) -> tuple[str, ...]:
        normalized_symbols = _normalize_optional_symbol_scope(symbols)
        if not normalized_symbols:
            return ()

        decision_kwargs: dict[str, Any] = {
            'market_date': market_date,
            'symbols': normalized_symbols,
            'roles': SUMMARIZER_AGENT_NAMES,
            'force_recompute': False,
            'fs_div': _normalize_feedback_fs_div(fs_div),
        }
        if knowledge_cutoff_at is not None:
            decision_kwargs['knowledge_cutoff_at'] = knowledge_cutoff_at
        if reuse_static_inputs is not None:
            decision_kwargs['static_inputs'] = reuse_static_inputs
        upstream_decisions = agent_context_reuse_service.build_latest_decisions(
            **decision_kwargs
        )
        ready_symbols: list[str] = []
        for symbol in normalized_symbols:
            _, _, missing_roles = _build_upstream_feedback_bundle(
                symbol=symbol,
                market_date=market_date,
                buffered_lookup={},
                upstream_reuse_decisions=upstream_decisions,
                upstream_summary_roles=SUMMARIZER_AGENT_NAMES,
            )
            if not missing_roles:
                ready_symbols.append(symbol)
        return tuple(ready_symbols)

    def _filter_automatic_decider_upstream_ready_symbols(
        self,
        *,
        market_date: date,
        symbols: Sequence[str],
        knowledge_cutoff_at: datetime | str | None = None,
        fs_div: str | None = None,
        reuse_static_inputs: FeedbackReuseStaticInputs | None = None,
    ) -> tuple[str, ...]:
        normalized_symbols = _normalize_optional_symbol_scope(symbols)
        if not normalized_symbols:
            return ()

        completed_by_role, _ = self._load_same_day_terminal_symbols(
            market_date=market_date,
            roles=SUMMARIZER_AGENT_NAMES,
            symbols=normalized_symbols,
            knowledge_cutoff_at=knowledge_cutoff_at,
        )
        non_fundamental_roles = tuple(
            role
            for role in SUMMARIZER_AGENT_NAMES
            if role != FUNDAMENTAL_SUMMARIZER_AGENT_NAME
        )
        upstream_revalidation_candidates = tuple(
            symbol
            for symbol in normalized_symbols
            if all(
                symbol in completed_by_role.get(role, set())
                for role in non_fundamental_roles
            )
        )
        upstream_ready = set()
        if upstream_revalidation_candidates:
            upstream_ready.update(
                self._filter_decider_retry_ready_symbols(
                    market_date=market_date,
                    symbols=upstream_revalidation_candidates,
                    knowledge_cutoff_at=knowledge_cutoff_at,
                    fs_div=fs_div,
                    reuse_static_inputs=reuse_static_inputs,
                )
            )
        return tuple(
            symbol
            for symbol in normalized_symbols
            if symbol in upstream_ready
        )

    @staticmethod
    def _classify_role_boundary_status(
        *,
        total_symbols: int,
        completed_count: int,
        failed_count: int,
        pending_count: int,
    ) -> str:
        if total_symbols == 0:
            return 'completed'
        if pending_count > 0:
            return 'incomplete' if (completed_count or failed_count) else 'pending'
        if failed_count == 0:
            return 'completed'
        if completed_count > 0:
            return 'completed_with_failures'
        return 'failed'

    def _build_role_sequence_snapshot(
        self,
        *,
        market_date: date,
        roles: Sequence[str],
        eligible_symbols: Sequence[str],
        role_symbol_scopes: dict[str, Sequence[str]] | None = None,
        force_recompute: bool = False,
        reuse_existing: bool = True,
        parent_run_id: str | None = None,
        parent_started_at: datetime | None = None,
        reuse_parent_run_id: str | None = None,
        knowledge_cutoff_at: datetime | str | None = None,
        fs_div: str | None = None,
        reuse_static_inputs: FeedbackReuseStaticInputs | None = None,
        point_in_time_recovery: bool = False,
    ) -> RoleSequenceSnapshot:
        normalized_roles = tuple(roles)
        normalized_symbols = tuple(eligible_symbols)
        normalized_symbol_set = set(normalized_symbols)
        normalized_role_scopes = {
            role: tuple(
                symbol
                for symbol in _normalize_optional_symbol_scope(scope)
                if symbol in normalized_symbol_set
            )
            for role, scope in (role_symbol_scopes or {}).items()
        }
        terminal_state = self._load_same_day_terminal_symbols(
            market_date=market_date,
            roles=normalized_roles,
            symbols=normalized_symbols,
        )
        _, failed_by_role = terminal_state
        retryable_failed_by_role = getattr(
            terminal_state,
            'retryable_failed_by_role',
            failed_by_role,
        )
        dependency_changed_retryable_failed_by_role = getattr(
            terminal_state,
            'dependency_changed_retryable_failed_by_role',
            {},
        )
        current_completed_by_role: dict[str, set[str]] = defaultdict(set)
        current_failed_by_role: dict[str, set[str]] = defaultdict(set)
        current_retryable_failed_by_role: dict[str, set[str]] = defaultdict(
            set
        )
        current_dependency_changed_retryable_failed_by_role: dict[
            str,
            set[str],
        ] = defaultdict(set)
        if parent_run_id:
            current_terminal_state = self._load_same_day_terminal_symbols(
                market_date=market_date,
                roles=normalized_roles,
                symbols=normalized_symbols,
                required_parent_run_id=parent_run_id,
            )
            current_completed_by_role, current_failed_by_role = (
                current_terminal_state
            )
            current_retryable_failed_by_role = getattr(
                current_terminal_state,
                'retryable_failed_by_role',
                current_failed_by_role,
            )
            current_dependency_changed_retryable_failed_by_role = getattr(
                current_terminal_state,
                'dependency_changed_retryable_failed_by_role',
                {},
            )
        if parent_run_id or force_recompute or not reuse_existing:
            failed_by_role = current_failed_by_role
            retryable_failed_by_role = current_retryable_failed_by_role
            dependency_changed_retryable_failed_by_role = (
                current_dependency_changed_retryable_failed_by_role
            )
        decision_kwargs: dict[str, Any] = {
            'market_date': market_date,
            'symbols': normalized_symbols,
            'roles': normalized_roles,
            'force_recompute': force_recompute,
            'fs_div': _normalize_feedback_fs_div(fs_div),
        }
        if knowledge_cutoff_at is not None:
            decision_kwargs['knowledge_cutoff_at'] = knowledge_cutoff_at
        if reuse_static_inputs is not None:
            decision_kwargs['static_inputs'] = reuse_static_inputs
        reuse_decisions = (
            agent_context_reuse_service.build_latest_decisions(
                **decision_kwargs
            )
            if reuse_existing and normalized_symbols and normalized_roles
            else {}
        )

        normalized_parent_started_at = parent_started_at
        if (
            normalized_parent_started_at is not None
            and (
                normalized_parent_started_at.tzinfo is None
                or normalized_parent_started_at.utcoffset() is None
            )
        ):
            normalized_parent_started_at = normalized_parent_started_at.replace(
                tzinfo=timezone.utc
            )
        elif normalized_parent_started_at is not None:
            normalized_parent_started_at = normalized_parent_started_at.astimezone(
                timezone.utc
            )

        latest_prior_parent_by_key: dict[
            tuple[str, str],
            tuple[str, str],
        ] = {}
        parent_by_child_run_id: dict[str, str | None] = {}
        latest_child_by_parent_key: dict[
            tuple[str, str, str],
            tuple[str, str],
        ] = {}
        reuse_attestation_by_parent_key: dict[
            tuple[str, str, str],
            dict[str, Any],
        ] = {}
        if parent_run_id and normalized_parent_started_at is not None:
            (
                latest_prior_parent_by_key,
                parent_by_child_run_id,
                latest_child_by_parent_key,
                reuse_attestation_by_parent_key,
            ) = self._load_reuse_lineage_context(
                market_date=market_date,
                roles=normalized_roles,
                symbols=normalized_symbols,
                current_parent_run_id=parent_run_id,
                current_parent_started_at=normalized_parent_started_at,
                required_prior_parent_run_id=reuse_parent_run_id,
                point_in_time_recovery=point_in_time_recovery,
                reuse_decisions=reuse_decisions,
            )

        def decision_is_reusable(symbol: str, role: str) -> bool:
            if force_recompute or not reuse_existing:
                return False
            if parent_run_id and (
                parent_run_id,
                symbol,
                role,
            ) in latest_child_by_parent_key:
                # Once the current parent dispatched this scope, that child is
                # the authority.  Pending, abandoned, or malformed children
                # must not fall back to an older persisted success.
                return False
            decision = reuse_decisions.get(symbol, {}).get(role)
            if decision is None:
                return False
            reuse_evidence = self._reuse_feedback_evidence(decision)
            if reuse_static_inputs is not None and role in DECISION_SUPPORT_AGENT_NAMES:
                allowed = reuse_static_inputs.reusable_decision_identities
                if allowed is not None:
                    if decision.should_dispatch or not reuse_evidence:
                        return False
                    identity = (
                        role, symbol, reuse_evidence['decision_snapshot_id'], reuse_evidence['feedback_run_id'],
                    )
                    if identity not in allowed:
                        return False
            failure_shadowed_by_latest_lineage = bool(
                decision.should_dispatch
                and str(getattr(decision, 'reason', '') or '')
                == 'latest_failure_pending_retry'
                and parent_run_id
                and normalized_parent_started_at is not None
            )
            exact_recovery_is_proven = bool(
                reuse_parent_run_id
                and (reuse_evidence or {}).get('recovery_source_run_id')
            )
            if (
                bool(decision.should_dispatch)
                and not failure_shadowed_by_latest_lineage
                and not exact_recovery_is_proven
            ):
                return False
            if parent_run_id and reuse_evidence is None:
                return False
            if (
                parent_run_id
                and role in DECISION_SUPPORT_AGENT_NAMES
                and not (reuse_evidence or {}).get('decision_snapshot_id')
                and not (reuse_evidence or {}).get(
                    'decision_snapshot_fingerprint'
                )
            ):
                return False
            if normalized_parent_started_at is None:
                return True
            raw_received_at = getattr(
                decision,
                'latest_feedback_received_at',
                None,
            )
            if not raw_received_at:
                return False
            try:
                received_at = datetime.fromisoformat(
                    str(raw_received_at).replace('Z', '+00:00')
                )
            except ValueError:
                return False
            if received_at.tzinfo is None or received_at.utcoffset() is None:
                received_at = received_at.replace(tzinfo=timezone.utc)
            else:
                received_at = received_at.astimezone(timezone.utc)
            if received_at > normalized_parent_started_at:
                return False

            feedback_run_id = str(
                (reuse_evidence or {}).get('feedback_run_id') or ''
            ).strip()
            lineage_run_id = str(
                (reuse_evidence or {}).get('recovery_source_run_id')
                or feedback_run_id
            ).strip()
            if lineage_run_id not in parent_by_child_run_id:
                # Reuse authority must come from a run in the requested
                # point-in-time mode. Legacy rows without the flag are normal
                # mode only; malformed or opposite-mode rows are rejected.
                return False
            prior_parent = latest_prior_parent_by_key.get((symbol, role))
            if prior_parent is None:
                if reuse_parent_run_id is not None:
                    return False
                return not failure_shadowed_by_latest_lineage
            prior_parent_run_id, prior_parent_status = prior_parent
            prior_child = latest_child_by_parent_key.get(
                (prior_parent_run_id, symbol, role)
            )
            if reuse_parent_run_id is not None:
                direct_child_matches = (
                    prior_parent_run_id == reuse_parent_run_id
                    and parent_by_child_run_id.get(lineage_run_id)
                    == reuse_parent_run_id
                    and prior_child is not None
                    and prior_child[0] == lineage_run_id
                    and (
                        prior_child[1]
                        in {
                            'completed',
                            'completed_with_failures',
                            'partial',
                        }
                        or (
                            prior_child[1] == 'failed'
                            and exact_recovery_is_proven
                        )
                    )
                )
                if direct_child_matches:
                    return True
                if prior_child is not None:
                    # Once the exact reuse parent dispatched this scope, its
                    # latest child is authoritative. A stale reuse attestation
                    # must never shadow a pending, failed, or newer child.
                    return False
                attested_evidence = reuse_attestation_by_parent_key.get(
                    (reuse_parent_run_id, symbol, role)
                )
                if not isinstance(attested_evidence, dict) or any(
                    attested_evidence.get(field)
                    != (reuse_evidence or {}).get(field)
                    for field in (
                        'schema_version',
                        'feedback_id',
                        'feedback_run_id',
                        'feedback_received_at',
                        'decision_snapshot_id',
                        'decision_snapshot_fingerprint',
                        'decision_snapshot_observed_at',
                    )
                ):
                    return False
                source_parent_run_id = parent_by_child_run_id.get(
                    feedback_run_id
                )
                source_child = (
                    latest_child_by_parent_key.get(
                        (source_parent_run_id, symbol, role)
                    )
                    if source_parent_run_id is not None
                    else None
                )
                return (
                    source_child is not None
                    and source_child[0] == feedback_run_id
                    and source_child[1]
                    in {
                        'completed',
                        'completed_with_failures',
                        'partial',
                    }
                )
            if prior_parent_status not in {
                'completed',
                'completed_with_failures',
                'partial',
                _LEASE_LOSS_REUSABLE_PARENT_STATUS,
            }:
                return False
            return (
                parent_by_child_run_id.get(feedback_run_id)
                == prior_parent_run_id
                and prior_child is not None
                and prior_child[0] == feedback_run_id
                and prior_child[1]
                in {
                    'completed',
                    'completed_with_failures',
                    'partial',
                }
            )

        role_states: dict[str, RoleSequenceRoleState] = {}
        for role in normalized_roles:
            role_symbols = normalized_role_scopes.get(role, normalized_symbols)
            current_completed_symbols = current_completed_by_role.get(role, set())
            current_failed_symbols = current_failed_by_role.get(role, set())
            reused_symbols = tuple(
                symbol
                for symbol in role_symbols
                if symbol not in current_completed_symbols
                and symbol not in current_failed_symbols
                and decision_is_reusable(symbol, role)
            )
            reused_feedback_evidence = {
                symbol: evidence
                for symbol in reused_symbols
                if (
                    evidence := self._reuse_feedback_evidence(
                        reuse_decisions[symbol][role]
                    )
                ) is not None
            }
            completed_symbols = tuple(
                symbol
                for symbol in role_symbols
                if symbol in current_completed_symbols
                or symbol in set(reused_symbols)
            )
            failed_symbols = tuple(
                symbol
                for symbol in role_symbols
                if symbol in failed_by_role.get(role, set())
                and symbol not in set(completed_symbols)
            )
            stale_symbols = tuple(
                symbol
                for symbol in role_symbols
                if (reuse_decisions.get(symbol, {}).get(role) is not None)
                and reuse_decisions[symbol][role].should_dispatch
                and is_stale_dispatch_reason(
                    getattr(reuse_decisions[symbol][role], 'reason', None)
                )
            )
            terminal_symbol_set = set(completed_symbols) | set(failed_symbols)
            boundary_pending_symbols = tuple(symbol for symbol in role_symbols if symbol not in terminal_symbol_set)
            incomplete_symbols = set(
                self.load_incomplete_symbols(
                    market_date=market_date,
                    roles=[role],
                    eligible_symbols=role_symbols,
                    force_recompute=force_recompute,
                    reuse_existing=reuse_existing,
                    knowledge_cutoff_at=knowledge_cutoff_at,
                    fs_div=fs_div,
                    reuse_decisions=reuse_decisions,
                )
            )
            failed_symbol_set = set(failed_symbols)
            retryable_failed_symbols = set(
                retryable_failed_by_role.get(role, set())
            )
            retry_pending_symbols = tuple(
                symbol
                for symbol in role_symbols
                if symbol not in set(completed_symbols)
                and (
                    (
                        symbol not in failed_symbol_set
                        and symbol in incomplete_symbols
                    )
                    or symbol in retryable_failed_symbols
                )
            )
            if (
                role in DECISION_SUPPORT_AGENT_NAMES
                and not boundary_pending_symbols
            ):
                dependency_changed_symbols = set(
                    dependency_changed_retryable_failed_by_role.get(
                        role,
                        set(),
                    )
                )
                revalidation_candidates = tuple(
                    symbol
                    for symbol in retry_pending_symbols
                    if symbol not in dependency_changed_symbols
                )
                upstream_ready_symbols = (
                    self._filter_decider_retry_ready_symbols(
                        market_date=market_date,
                        symbols=revalidation_candidates,
                        knowledge_cutoff_at=knowledge_cutoff_at,
                        fs_div=fs_div,
                        reuse_static_inputs=reuse_static_inputs,
                    )
                    if revalidation_candidates
                    else ()
                )
                retry_ready_symbols = dependency_changed_symbols | set(
                    upstream_ready_symbols
                )
                retry_pending_symbols = tuple(
                    symbol
                    for symbol in role_symbols
                    if symbol in retry_ready_symbols
                )
            role_states[role] = RoleSequenceRoleState(
                role=role,
                total_symbols=len(role_symbols),
                completed_symbols=completed_symbols,
                failed_symbols=failed_symbols,
                reused_symbols=reused_symbols,
                stale_symbols=stale_symbols,
                terminal_symbols=tuple(symbol for symbol in role_symbols if symbol in terminal_symbol_set),
                boundary_pending_symbols=boundary_pending_symbols,
                retry_pending_symbols=retry_pending_symbols,
                boundary_status=self._classify_role_boundary_status(
                    total_symbols=len(role_symbols),
                    completed_count=len(completed_symbols),
                    failed_count=len(failed_symbols),
                    pending_count=len(boundary_pending_symbols),
                ),
                reused_feedback_evidence=reused_feedback_evidence,
            )

        return RoleSequenceSnapshot(
            market_date=market_date,
            symbols=normalized_symbols,
            roles=normalized_roles,
            role_states=role_states,
            role_symbol_scopes={
                role: normalized_role_scopes.get(role, normalized_symbols)
                for role in normalized_roles
            },
        )

    @staticmethod
    def _extract_prior_cycle_state(previous_run: dict[str, Any] | None) -> tuple[int, int]:
        if not isinstance(previous_run, dict):
            return 0, 0
        summary_payload = previous_run.get('summary_payload') if isinstance(previous_run.get('summary_payload'), dict) else {}
        progress_summary = summary_payload.get('progress_summary') if isinstance(summary_payload.get('progress_summary'), dict) else {}
        previous_cycle_number = int(progress_summary.get('cycle_number') or summary_payload.get('cycle_number') or 0)
        previous_completed_cycles = int(progress_summary.get('completed_cycles') or summary_payload.get('completed_cycles') or 0)
        return previous_cycle_number, previous_completed_cycles

    def _resolve_cycle_plan(
        self,
        *,
        snapshot: RoleSequenceSnapshot,
        max_cycles: int,
        previous_cycle_number: int,
        previous_completed_cycles: int,
        enforce_max_cycles: bool = True,
        retry_attempted_symbols_by_role: dict[str, set[str]] | None = None,
    ) -> RetryCyclePlan | None:
        boundary_pending_roles = snapshot.boundary_pending_roles()
        if boundary_pending_roles:
            cycle_number = max(
                previous_cycle_number or 1,
                previous_completed_cycles + 1,
            )
            summarizer_first_pass_incomplete = all(
                role in SUMMARIZER_AGENT_NAMES
                for role in boundary_pending_roles
            )
            # Retry budgets must not truncate unattempted summarizer fanout.
            # A no-progress guard in the execution loop still bounds stalls.
            if (
                enforce_max_cycles
                and cycle_number > max_cycles
                and not summarizer_first_pass_incomplete
            ):
                return None
            current_role = boundary_pending_roles[0]
            current_index = snapshot.roles.index(current_role)
            return RetryCyclePlan(
                cycle_number=cycle_number,
                completed_cycles=max(0, min(previous_completed_cycles, cycle_number - 1)),
                mode='boundary_resume',
                current_role=current_role,
                plan_roles=tuple(snapshot.roles[current_index:]),
                completed_roles=tuple(snapshot.roles[:current_index]),
                remaining_roles=tuple(snapshot.roles[current_index:]),
            )

        retry_pending_roles = self._retry_pending_roles(
            snapshot,
            retry_attempted_symbols_by_role=retry_attempted_symbols_by_role,
        )
        if not retry_pending_roles:
            return None

        cycle_number = max(1, previous_completed_cycles + 1)
        if enforce_max_cycles and cycle_number > max_cycles:
            return None
        return RetryCyclePlan(
            cycle_number=cycle_number,
            completed_cycles=max(0, cycle_number - 1),
            mode='retry_followup',
            current_role=retry_pending_roles[0],
            plan_roles=tuple(retry_pending_roles),
            completed_roles=tuple(role for role in snapshot.roles if role not in retry_pending_roles),
            remaining_roles=tuple(retry_pending_roles),
        )

    def _sync_runtime_state(
        self,
        *,
        market_date: date,
        run_id: str,
        snapshot: RoleSequenceSnapshot,
        current_role: str | None,
        completed_roles: Sequence[str],
        remaining_roles: Sequence[str],
        cycle_number: int | None,
        completed_cycles: int | None,
        max_cycles: int,
        cycle_mode: str | None,
        cycle_status: str,
        status: str,
        funnel_diagnostics: dict[str, Any] | None = None,
    ) -> RuntimeFeedbackRunState | None:
        role_symbol_scopes = {
            role: list(scope)
            for role, scope in snapshot.role_symbol_scopes.items()
        } if snapshot.role_symbol_scopes else {
            role: list(snapshot.symbols)
            for role in snapshot.roles
        }

        def _update(current: RuntimeFeedbackRunState | None) -> None:
            if current is None:
                return
            current.status = status
            current.current_role = current_role
            current.completed_roles = list(completed_roles)
            current.remaining_roles = list(remaining_roles)
            current.cycle_number = cycle_number
            current.completed_cycles = completed_cycles
            current.max_cycles = max_cycles
            current.cycle_mode = cycle_mode
            current.cycle_status = cycle_status
            current.completed_symbols_by_role = {
                role: set(role_state.completed_symbols)
                for role, role_state in snapshot.role_states.items()
                if role_state.completed_symbols
            }
            current.failed_symbols_by_role = {
                role: set(role_state.failed_symbols)
                for role, role_state in snapshot.role_states.items()
                if role_state.failed_symbols
            }
            current.reused_symbols_by_role = {
                role: set(role_state.reused_symbols)
                for role, role_state in snapshot.role_states.items()
                if role_state.reused_symbols
            }
            current.reused_feedback_evidence_by_role = {
                role: {
                    symbol: dict(evidence)
                    for symbol, evidence in role_state.reused_feedback_evidence.items()
                }
                for role, role_state in snapshot.role_states.items()
                if role_state.reused_feedback_evidence
            }
            current.stale_symbols_by_role = {
                role: set(role_state.stale_symbols)
                for role, role_state in snapshot.role_states.items()
                if role_state.stale_symbols
            }
            current.retry_pending_symbols_by_role = {
                role: set(self._retry_symbols_for_role(role_state))
                for role, role_state in snapshot.role_states.items()
                if self._retry_symbols_for_role(role_state)
            }
            for role, role_state in snapshot.role_states.items():
                if role_state.boundary_pending_symbols:
                    continue
                current.first_pass_completed_symbols_by_role.setdefault(
                    role,
                    set(role_state.terminal_symbols),
                )
                current.first_pass_failed_symbols_by_role.setdefault(
                    role,
                    set(role_state.failed_symbols),
                )
                retry_subset = self._retry_symbols_for_role(role_state)
                if retry_subset:
                    current.retry_queued_symbols_by_role.setdefault(role, set(retry_subset))
            current.role_boundary_statuses = {
                role: role_state.boundary_status
                for role, role_state in snapshot.role_states.items()
            }
            current.role_symbol_scopes = role_symbol_scopes
            if funnel_diagnostics is not None:
                current.funnel_diagnostics = funnel_diagnostics
            current.logical_total_symbols = len(snapshot.symbols)
            current.logical_expected_feedback_count = sum(
                len(role_symbol_scopes.get(role, list(snapshot.symbols)))
                for role in snapshot.roles
            )
            current.logical_completed_feedback_count = sum(
                len(role_state.completed_symbols)
                for role_state in snapshot.role_states.values()
            )
            current.logical_failed_items = sum(
                len(role_state.failed_symbols)
                for role_state in snapshot.role_states.values()
            )
            current.logical_completed_symbols = None
            current.logical_in_progress_symbols = None
            current.logical_pending_symbols = None
            current.last_activity_at = datetime.now(timezone.utc)
            current.in_flight_slots_by_role = {}

        return runtime_feedback_state_store.update_run(
            market_date,
            _update,
            run_id=run_id,
            logical=True,
        )

    def _build_run_summary_payload(
        self,
        *,
        market_date: date,
        request_payload: dict[str, Any],
        state: RuntimeFeedbackRunState,
        lifecycle_stage: str,
        cycle_result: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        progress_summary = state.to_progress_summary()
        role_progress = progress_summary.get('role_progress') if isinstance(progress_summary.get('role_progress'), dict) else {}
        return {
            'market_date': market_date.isoformat(),
            'request': request_payload,
            'mode': DAILY_RETRY_CYCLE_MODE,
            'feedback_scope_mode': state.feedback_scope_mode or request_payload.get('feedback_scope_mode'),
            'lifecycle_stage': lifecycle_stage,
            'current_role': progress_summary.get('current_role'),
            'completed_roles': list(progress_summary.get('completed_roles') or []),
            'remaining_roles': list(progress_summary.get('remaining_roles') or []),
            'cycle_number': progress_summary.get('cycle_number'),
            'completed_cycles': progress_summary.get('completed_cycles'),
            'max_cycles': progress_summary.get('max_cycles'),
            'cycle_mode': progress_summary.get('cycle_mode'),
            'cycle_status': progress_summary.get('cycle_status'),
            'role_sequence': list(state.role_sequence),
            'role_statuses': {
                role: role_payload.get('status')
                for role, role_payload in role_progress.items()
                if isinstance(role_payload, dict)
            },
            'role_retry_pending_counts': {
                role: int(role_payload.get('retry_pending_symbols') or 0)
                for role, role_payload in role_progress.items()
                if isinstance(role_payload, dict)
            },
            'reused_symbols_by_role': {
                role: sorted(symbols)
                for role, symbols in state.reused_symbols_by_role.items()
            },
            'reused_feedback_evidence_by_role': {
                role: {
                    symbol: dict(evidence)
                    for symbol, evidence in sorted(symbol_evidence.items())
                }
                for role, symbol_evidence in sorted(
                    state.reused_feedback_evidence_by_role.items()
                )
            },
            'role_symbol_counts': progress_summary.get('role_symbol_counts'),
            'funnel_diagnostics': progress_summary.get('funnel_diagnostics'),
            'progress_summary': progress_summary,
            'cycle_result': cycle_result,
            **(
                {
                    'idempotency_retry': {
                        'schema_version': (
                            WEEKLY_POLICY_REBIND_RETRY_LINEAGE_SCHEMA_VERSION
                        ),
                        'retry_of_run_id': request_payload[
                            'retry_of_run_id'
                        ],
                        'idempotency_attempt': request_payload[
                            'idempotency_attempt'
                        ],
                    }
                }
                if request_payload.get('retry_of_run_id') is not None
                and request_payload.get('idempotency_attempt') is not None
                else {}
            ),
            'resumed_from_run_id': request_payload.get('resumed_from_run_id'),
            'last_activity_at': state.last_activity_at.isoformat() if state.last_activity_at else None,
        }

    def _checkpoint_run_state(
        self,
        *,
        market_date: date,
        request_run_id: str,
        request_payload: dict[str, Any],
        lifecycle_stage: str,
        status: str,
        cycle_result: dict[str, Any] | None = None,
        progress_callback: Callable[..., Any] | None = None,
        claim_lease: _FeedbackRetryClaimLease | None = None,
    ) -> dict[str, Any]:
        if claim_lease is not None:
            claim_lease.assert_owned(
                stage=f'before_checkpoint:{lifecycle_stage}'
            )
        state = runtime_feedback_state_store.get_run(market_date, run_id=request_run_id, logical=True)
        if state is None:
            raise RuntimeError(f'feedback retry runtime state missing for {request_run_id}')
        summary_payload = self._build_run_summary_payload(
            market_date=market_date,
            request_payload=request_payload,
            state=state,
            lifecycle_stage=lifecycle_stage,
            cycle_result=cycle_result,
        )
        completed_count = int(summary_payload['progress_summary'].get('completed_feedback_count') or 0)
        failed_count = int(summary_payload['progress_summary'].get('failed_items') or 0)
        checkpoint = agent_context_feedback_run_state_service.checkpoint_run(
            run_id=request_run_id,
            status=status,
            completed_count=completed_count,
            failed_count=failed_count,
            summary_payload=summary_payload,
        )
        self._emit_progress_callback(
            progress_callback=progress_callback,
            request_run_id=request_run_id,
            lifecycle_stage=lifecycle_stage,
            status=status,
            completed_count=completed_count,
            failed_count=failed_count,
            summary_payload=summary_payload,
            cycle_result=cycle_result,
        )
        return checkpoint

    @staticmethod
    def _emit_progress_callback(
        *,
        progress_callback: Callable[..., Any] | None,
        request_run_id: str,
        lifecycle_stage: str,
        status: str,
        completed_count: int,
        failed_count: int,
        summary_payload: dict[str, Any],
        cycle_result: dict[str, Any] | None,
    ) -> None:
        if progress_callback is None:
            return
        progress_summary = (
            summary_payload.get('progress_summary')
            if isinstance(summary_payload.get('progress_summary'), dict)
            else {}
        )
        total = int(progress_summary.get('expected_feedback_count') or summary_payload.get('expected_feedback_count') or 0)
        processed = min(completed_count + failed_count, total) if total else completed_count + failed_count
        current_role = str(progress_summary.get('current_role') or summary_payload.get('current_role') or '').strip() or None
        cycle_status = str(progress_summary.get('cycle_status') or summary_payload.get('cycle_status') or status).strip()
        activity_role = current_role or 'agent feedback'
        progress_callback(
            status=status,
            stage=lifecycle_stage,
            current_step=lifecycle_stage,
            current_activity=f'Agent feedback {lifecycle_stage.replace("_", " ")}: {activity_role}',
            processed=processed,
            total=total,
            succeeded=completed_count,
            failed=failed_count,
            remaining=max(total - processed, 0) if total else 0,
            current_period=current_role,
            source_run_ids={'agent_feedback_run_id': request_run_id},
            details={
                'source': 'agent_context_feedback_run_state',
                'run_id': request_run_id,
                'cycle_status': cycle_status,
                'cycle_number': progress_summary.get('cycle_number') or summary_payload.get('cycle_number'),
                'completed_cycles': progress_summary.get('completed_cycles') or summary_payload.get('completed_cycles'),
                'max_cycles': progress_summary.get('max_cycles') or summary_payload.get('max_cycles'),
                'completed_roles': list(progress_summary.get('completed_roles') or summary_payload.get('completed_roles') or []),
                'remaining_roles': list(progress_summary.get('remaining_roles') or summary_payload.get('remaining_roles') or []),
                'expected_feedback_count': total,
                'completed_feedback_count': completed_count,
                'failed_items': failed_count,
                'role_progress': progress_summary.get('role_progress') if isinstance(progress_summary.get('role_progress'), dict) else {},
                'role_symbol_counts': progress_summary.get('role_symbol_counts') or summary_payload.get('role_symbol_counts'),
                'feedback_scope_mode': progress_summary.get('feedback_scope_mode') or summary_payload.get('feedback_scope_mode'),
                'current_role': current_role,
                'cycle_result': cycle_result,
            },
        )

    @staticmethod
    def _retry_symbols_for_role(
        role_state: RoleSequenceRoleState,
        *,
        attempted_symbols: set[str] | None = None,
    ) -> tuple[str, ...]:
        attempted = attempted_symbols or set()
        if (
            role_state.role in DECISION_SUPPORT_AGENT_NAMES
            and not role_state.boundary_pending_symbols
        ):
            retry_ready = set(role_state.retry_pending_symbols)
            return tuple(
                symbol for symbol in role_state.failed_symbols
                if symbol in retry_ready and symbol not in attempted
            )
        return tuple(symbol for symbol in role_state.retry_pending_symbols if symbol not in attempted)

    def _retry_pending_roles(
        self,
        snapshot: RoleSequenceSnapshot,
        *,
        retry_attempted_symbols_by_role: dict[str, set[str]] | None = None,
    ) -> list[str]:
        return [
            role
            for role in snapshot.roles
            if self._retry_symbols_for_role(
                snapshot.role_states[role],
                attempted_symbols=(retry_attempted_symbols_by_role or {}).get(role),
            )
        ]

    def _collect_retry_pending_symbols(
        self,
        snapshot: RoleSequenceSnapshot,
        *,
        retry_attempted_symbols_by_role: dict[str, set[str]] | None = None,
    ) -> list[str]:
        ordered: list[str] = []
        seen: set[str] = set()
        for role in snapshot.roles:
            for symbol in self._retry_symbols_for_role(
                snapshot.role_states[role],
                attempted_symbols=(retry_attempted_symbols_by_role or {}).get(role),
            ):
                if symbol in seen:
                    continue
                seen.add(symbol)
                ordered.append(symbol)
        return ordered

    @staticmethod
    def _mark_retry_attempted_symbols(
        *,
        market_date: date,
        run_id: str,
        role: str,
        symbols: Sequence[str],
    ) -> None:
        def _mark_retry_attempted(current: RuntimeFeedbackRunState) -> None:
            current.retry_attempted_symbols_by_role.setdefault(role, set()).update(symbols)
            current.last_activity_at = datetime.now(timezone.utc)

        runtime_feedback_state_store.update_run(
            market_date,
            _mark_retry_attempted,
            run_id=run_id,
            logical=True,
        )

    @staticmethod
    def _collect_terminal_items(snapshot: RoleSequenceSnapshot) -> int:
        return sum(
            len(role_state.terminal_symbols)
            for role_state in snapshot.role_states.values()
        )

    @staticmethod
    def _resolve_final_status(
        *,
        eligible_symbols: Sequence[str],
        snapshot: RoleSequenceSnapshot,
        retry_pending_symbols: Sequence[str],
        boundary_pending_roles: Sequence[str],
    ) -> str:
        if not eligible_symbols:
            return 'completed'

        failed_items = sum(
            len(role_state.failed_symbols)
            for role_state in snapshot.role_states.values()
        )
        terminal_items = AgentFeedbackRetryService._collect_terminal_items(snapshot)
        completed_items = max(terminal_items - failed_items, 0)
        if retry_pending_symbols or boundary_pending_roles:
            return 'partial' if terminal_items > 0 else 'failed'
        if failed_items > 0:
            return 'partial' if completed_items > 0 else 'failed'
        return 'completed'

    @staticmethod
    def _symbol_chunks(symbols: Sequence[str], *, batch_size: int) -> list[list[str]]:
        resolved_batch_size = max(1, int(batch_size or 1))
        return [
            list(symbols[index:index + resolved_batch_size])
            for index in range(0, len(symbols), resolved_batch_size)
        ]

    @staticmethod
    def _aggregate_dispatch_summaries(dispatch_results: Sequence[dict[str, Any]]) -> dict[str, Any]:
        summaries = [
            result.get('summary') if isinstance(result.get('summary'), dict) else {}
            for result in dispatch_results
        ]
        completed = sum(int(summary.get('completed') or 0) for summary in summaries)
        failed = sum(int(summary.get('failed') or 0) for summary in summaries)
        statuses = {str(summary.get('status') or '').strip().lower() for summary in summaries}
        status = 'partial' if failed > 0 or statuses.intersection({'failed', 'partial', 'blocked'}) else 'completed'
        return {
            'status': status,
            'completed': completed,
            'failed': failed,
            'chunks': len(dispatch_results),
        }

    @staticmethod
    def _dispatch_circuit_breaker_from_result(
        dispatch_result: Mapping[str, Any],
        *,
        role: str,
    ) -> dict[str, Any] | None:
        request = (
            dispatch_result.get('request')
            if isinstance(dispatch_result.get('request'), Mapping)
            else {}
        )
        explicit_breaker_present = (
            'openclaw_dispatch_circuit_breaker' in request
        )
        explicit_breaker = request.get(
            'openclaw_dispatch_circuit_breaker'
        )
        if explicit_breaker_present:
            if not isinstance(explicit_breaker, Mapping):
                return {
                    'schema_version': (
                        OPENCLAW_SHARED_DISPATCH_CIRCUIT_BREAKER_SCHEMA_VERSION
                    ),
                    'failure_kind': 'dispatch_failed',
                    'failure_status': 'contract/invalid',
                    'role': role,
                    'retryable': False,
                    'source': 'invalid_child_dispatch_circuit_breaker',
                }
            failure_kind = str(
                explicit_breaker.get('failure_kind') or ''
            ).strip()
            failure_status = str(
                explicit_breaker.get('failure_status') or ''
            ).strip()
            retryable = explicit_breaker.get('retryable') is True
            expected_retryable = (
                failure_kind
                in OPENCLAW_SHARED_DISPATCH_RETRYABLE_FAILURE_KINDS
            )
            marker_valid = bool(
                explicit_breaker.get('schema_version')
                == OPENCLAW_SHARED_DISPATCH_CIRCUIT_BREAKER_SCHEMA_VERSION
                and explicit_breaker.get('source')
                == OPENCLAW_SHARED_DISPATCH_ORCHESTRATOR_SOURCE
                and failure_kind
                in OPENCLAW_SHARED_DISPATCH_STOP_FAILURE_KINDS
                and failure_status
                and str(explicit_breaker.get('role') or '').strip()
                == role
                and isinstance(explicit_breaker.get('retryable'), bool)
                and retryable == expected_retryable
            )
            if not marker_valid:
                return {
                    'schema_version': (
                        OPENCLAW_SHARED_DISPATCH_CIRCUIT_BREAKER_SCHEMA_VERSION
                    ),
                    'failure_kind': 'dispatch_failed',
                    'failure_status': 'contract/invalid',
                    'role': role,
                    'retryable': False,
                    'source': 'invalid_child_dispatch_circuit_breaker',
                }
            marker = {
                'schema_version': (
                    OPENCLAW_SHARED_DISPATCH_CIRCUIT_BREAKER_SCHEMA_VERSION
                ),
                'failure_kind': failure_kind,
                'failure_status': failure_status,
                'role': str(explicit_breaker.get('role') or role),
                'retryable': retryable,
                'source': 'child_dispatch_circuit_breaker',
            }
            retry_after_seconds = explicit_breaker.get(
                'retry_after_seconds'
            )
            if (
                isinstance(retry_after_seconds, (int, float))
                and not isinstance(retry_after_seconds, bool)
                and math.isfinite(retry_after_seconds)
                and retry_after_seconds > 0
            ):
                marker['retry_after_seconds'] = math.ceil(
                    retry_after_seconds
                )
            for optional_field in (
                'retry_not_before',
                'retry_after_source',
            ):
                optional_value = explicit_breaker.get(optional_field)
                if (
                    isinstance(optional_value, str)
                    and optional_value.strip()
                ):
                    marker[optional_field] = optional_value.strip()
            return marker

        summary = (
            dispatch_result.get('summary')
            if isinstance(dispatch_result.get('summary'), Mapping)
            else {}
        )
        if summary.get('run_level_failure') is not True:
            return None
        preflight = (
            summary.get('openclaw_dispatch_preflight')
            if isinstance(
                summary.get('openclaw_dispatch_preflight'),
                Mapping,
            )
            else {}
        )
        failure_kind = str(
            summary.get('failure_kind')
            or preflight.get('failure_kind')
            or FeedbackFailureKind.DISPATCH_FAILED.value
        )
        marker = {
            'schema_version': (
                OPENCLAW_SHARED_DISPATCH_CIRCUIT_BREAKER_SCHEMA_VERSION
            ),
            'failure_kind': failure_kind,
            'failure_status': str(
                preflight.get('failure_status')
                or preflight.get('reason')
                or 'dispatch/run-level-failure'
            ),
            'role': role,
            'retryable': bool(
                preflight.get('retryable') is True
                and failure_kind
                in OPENCLAW_SHARED_DISPATCH_RETRYABLE_FAILURE_KINDS
            ),
            'run_level_failure': True,
            'source': 'child_run_level_failure',
        }
        retry_after_seconds = preflight.get('retry_after_seconds')
        if (
            isinstance(retry_after_seconds, (int, float))
            and not isinstance(retry_after_seconds, bool)
            and math.isfinite(retry_after_seconds)
            and retry_after_seconds > 0
        ):
            marker['retry_after_seconds'] = math.ceil(
                retry_after_seconds
            )
        for optional_field in (
            'retry_not_before',
            'retry_after_source',
        ):
            optional_value = preflight.get(optional_field)
            if (
                isinstance(optional_value, str)
                and optional_value.strip()
            ):
                marker[optional_field] = optional_value.strip()
        return marker

    def run_retry_cycles(
        self,
        *,
        config: FeedbackRetryCycleConfig,
        force: bool = False,
        bypass_prerequisite_gate: bool = False,
    ) -> dict[str, Any]:
        config, source_summary_scope = _bind_source_summary_scope(config)
        roles = tuple(config.roles)
        point_in_time_recovery = bool(
            getattr(config, 'point_in_time_recovery', False)
        )
        resolved_idempotency_key = str(
            getattr(config, 'idempotency_key', None) or ''
        ).strip() or None
        if resolved_idempotency_key is not None and len(
            resolved_idempotency_key
        ) > 128:
            raise ValueError('idempotency_key must be at most 128 characters')
        resolved_policy_context_as_of_date = (
            _normalize_policy_context_as_of_date(
                getattr(config, 'policy_context_as_of_date', None),
                market_date=config.market_date,
            )
        )
        resolved_fs_div = _normalize_feedback_fs_div(
            getattr(config, 'fs_div', None)
        )
        raw_requested_symbols = getattr(config, 'symbols', None)
        requested_symbols = (
            tuple(_normalize_requested_symbols(raw_requested_symbols))
            if raw_requested_symbols is not None
            else None
        )
        resolved_role_symbol_scopes = _normalize_role_symbol_scopes(
            getattr(config, 'role_symbol_scopes', None),
            roles=roles,
            requested_symbols=requested_symbols,
        )
        feedback_scope_mode = normalize_feedback_scope_mode(
            getattr(config, 'feedback_scope_mode', None)
        )
        raw_knowledge_cutoff_at = getattr(config, 'knowledge_cutoff_at', None)
        effective_knowledge_cutoff_at: datetime | None = None
        knowledge_cutoff_source: str | None = None
        if requested_symbols is not None or raw_knowledge_cutoff_at is not None:
            (
                effective_knowledge_cutoff_at,
                knowledge_cutoff_source,
            ) = resolve_external_news_knowledge_cutoff_for_symbols(
                market_date=config.market_date,
                symbols=requested_symbols,
                knowledge_cutoff_at=raw_knowledge_cutoff_at,
            )
        normalized_scope_authority: dict[str, Any] | None = None
        policy_binding: Mapping[str, Any] | None = None
        if getattr(config, 'scope_authority', None) is not None:
            if effective_knowledge_cutoff_at is None:
                raise ValueError(
                    'scope_authority requires an explicit symbol cutoff'
                )
            normalized_scope_authority = _normalize_feedback_scope_authority(
                getattr(config, 'scope_authority', None),
                market_date=config.market_date,
                policy_context_as_of_date=(
                    resolved_policy_context_as_of_date
                ),
                roles=roles,
                requested_symbols=requested_symbols,
                role_symbol_scopes=resolved_role_symbol_scopes,
                feedback_scope_mode=feedback_scope_mode,
                knowledge_cutoff_at=effective_knowledge_cutoff_at,
                fs_div=resolved_fs_div,
            )
            policy_binding = (
                normalized_scope_authority.get('policy_binding')
                if isinstance(normalized_scope_authority, Mapping)
                and isinstance(
                    normalized_scope_authority.get('policy_binding'),
                    Mapping,
                )
                else None
            )
        weekly_policy_session_guard: Callable[..., Any] | None = None
        if policy_binding is not None:
            bound_key = str(
                policy_binding.get('idempotency_key') or ''
            ).strip()
            if resolved_idempotency_key != bound_key:
                raise ValueError(
                    'idempotency_key must match weekly policy rebind binding'
                )
            if force or bypass_prerequisite_gate:
                raise ValueError(
                    'weekly policy rebind cannot bypass prerequisite gates'
                )
            if getattr(config, 'force_recompute', False) is not True:
                raise ValueError(
                    'weekly policy rebind requires force_recompute=true'
                )
            if getattr(config, 'reuse_existing', True) is not True:
                raise ValueError(
                    'weekly policy rebind requires reuse_existing=true'
                )
            if int(getattr(config, 'max_cycles', 0) or 0) != 3:
                raise ValueError(
                    'weekly policy rebind requires max_cycles=3'
                )
            if int(getattr(config, 'outer_batch_size', 0) or 0) != 20:
                raise ValueError(
                    'weekly policy rebind requires outer_batch_size=20'
                )
            def weekly_policy_session_guard(**kwargs: Any) -> None:
                _assert_weekly_policy_target_session_not_open(
                    policy_binding=policy_binding,
                    **kwargs,
                )

            weekly_policy_session_guard(stage='admission')
        elif resolved_idempotency_key is not None:
            raise ValueError(
                'idempotency_key requires a weekly policy rebind binding'
            )
        should_bypass_prerequisite_gate = bool(
            force or bypass_prerequisite_gate
        )
        eligible_symbols = self._load_eligible_symbols(
            market_date=config.market_date,
            requested_symbols=requested_symbols,
            **({'apply_entry_economics': False} if resolved_role_symbol_scopes is not None else {}),
        )
        if requested_symbols is not None and not eligible_symbols:
            prerequisites = {
                'status': 'blocked',
                'ready': False,
                'blocked_stage_ids': ['market_risk_filter'],
                'waiting_stage_ids': [],
                'missing_prerequisites': [
                    {
                        'stage': 'market_risk_filter',
                        'gate_status': 'blocked',
                        'reason': 'requested_scope_has_no_eligible_symbols',
                    }
                ],
            }
        else:
            prerequisites = (
                agent_feedback_prerequisite_service.inspect_feedback_prerequisites(
                    market_date=config.market_date,
                    fs_div=resolved_fs_div,
                    symbols=eligible_symbols,
                )
            )
        if not should_bypass_prerequisite_gate and not prerequisites['ready']:
            return self._run_retry_cycles_admitted(
                config=config,
                force=force,
                bypass_prerequisite_gate=bypass_prerequisite_gate,
                prerequisites=prerequisites,
                preloaded_eligible_symbols=eligible_symbols,
                weekly_policy_session_guard=(
                    weekly_policy_session_guard
                ),
                **({'source_summary_scope': source_summary_scope} if source_summary_scope is not None else {}),
            )
        if effective_knowledge_cutoff_at is None:
            (
                effective_knowledge_cutoff_at,
                knowledge_cutoff_source,
            ) = resolve_external_news_knowledge_cutoff_for_symbols(
                market_date=config.market_date,
                symbols=eligible_symbols,
                knowledge_cutoff_at=None,
            )
        requested_knowledge_cutoff_at = (
            effective_knowledge_cutoff_at.isoformat()
            if raw_knowledge_cutoff_at is not None
            else None
        )

        def idempotent_binding_is_exact(
            run: Mapping[str, Any],
        ) -> bool:
            prior_request = (
                run.get('request_payload')
                if isinstance(run.get('request_payload'), Mapping)
                else {}
            )
            return bool(
                prior_request.get('scope_authority')
                == dict(normalized_scope_authority or {})
                and prior_request.get('source_summary_run_id') == getattr(config, 'source_summary_run_id', None)
                and prior_request.get('policy_context_as_of_date')
                == resolved_policy_context_as_of_date.isoformat()
                and _normalize_optional_symbol_scope(
                    prior_request.get('requested_symbols') or []
                )
                == _normalize_optional_symbol_scope(
                    requested_symbols or ()
                )
                and sorted(prior_request.get('roles') or [])
                == sorted(roles)
                and prior_request.get('role_symbol_scopes')
                == resolved_role_symbol_scopes
                and str(prior_request.get('fs_div') or '').upper()
                == resolved_fs_div
                and _normalize_admission_knowledge_cutoff(
                    prior_request.get('admission_knowledge_cutoff_at')
                    or prior_request.get('knowledge_cutoff_at')
                )
                == _normalize_admission_knowledge_cutoff(
                    effective_knowledge_cutoff_at
                )
                and _request_payload_matches_point_in_time_recovery(
                    prior_request,
                    point_in_time_recovery,
                )
            )

        def idempotent_replay_response(
            run: Mapping[str, Any],
        ) -> dict[str, Any]:
            return {
                'market_date': config.market_date.isoformat(),
                'policy_context_as_of_date': (
                    resolved_policy_context_as_of_date.isoformat()
                ),
                'roles': list(roles),
                'max_cycles': int(
                    getattr(config, 'max_cycles', 3) or 3
                ),
                'outer_batch_size': int(
                    getattr(config, 'outer_batch_size', 20) or 20
                ),
                'reuse_existing': bool(
                    getattr(config, 'reuse_existing', True)
                ),
                'force_recompute': bool(
                    force or getattr(config, 'force_recompute', False)
                ),
                'point_in_time_recovery': point_in_time_recovery,
                'feedback_scope_mode': feedback_scope_mode,
                'scope_authority': dict(
                    normalized_scope_authority or {}
                ),
                'requested_symbols': list(requested_symbols or ()),
                'role_symbol_scopes': resolved_role_symbol_scopes,
                'eligible_symbols': list(requested_symbols or ()),
                'skipped_symbols': [],
                'run_id': run.get('run_id'),
                'status': 'completed',
                'cycles': [],
                'final_pending': 0,
                'completed': True,
                'idempotency_key': resolved_idempotency_key,
                'idempotent_replay': True,
                'progress': run.get('summary_payload'),
            }

        if resolved_idempotency_key is not None:
            idempotent_run = find_feedback_retry_run_by_idempotency_key(
                market_date=config.market_date,
                idempotency_key=resolved_idempotency_key,
            )
            if isinstance(idempotent_run, dict):
                if not idempotent_binding_is_exact(idempotent_run):
                    raise ValueError('idempotency_key collision detected')
                if feedback_retry_run_is_complete_for_weekly_policy_rebind(
                    idempotent_run,
                    idempotency_key=resolved_idempotency_key,
                    role_symbol_scopes=resolved_role_symbol_scopes or {},
                    point_in_time_recovery=point_in_time_recovery,
                ):
                    return idempotent_replay_response(idempotent_run)

        previous_run = None
        reuse_parent_run_id = str(
            getattr(config, 'reuse_parent_run_id', None) or ''
        ).strip()
        if not bool(force or getattr(config, 'force_recompute', False)):
            if reuse_parent_run_id:
                previous_run = (
                    agent_context_feedback_run_state_service.get_run(
                        run_id=reuse_parent_run_id
                    )
                )
            else:
                previous_run = (
                    agent_context_feedback_run_state_service.find_latest_run(
                        market_date=config.market_date,
                        requested_symbols=(
                            list(requested_symbols)
                            if requested_symbols is not None
                            else None
                        ),
                        requested_roles=list(roles),
                        request_modes=[DAILY_RETRY_CYCLE_MODE],
                        feedback_scope_mode=feedback_scope_mode,
                    )
                )
            if not _previous_run_matches_knowledge_cutoff(
                previous_run,
                effective_knowledge_cutoff_at,
            ) or not _previous_run_matches_policy_context_as_of_date(
                previous_run,
                market_date=config.market_date,
                policy_context_as_of_date=(
                    resolved_policy_context_as_of_date
                ),
            ) or not _previous_run_matches_fs_div(
                previous_run,
                resolved_fs_div,
            ) or not _previous_run_matches_scope_authority(
                previous_run,
                normalized_scope_authority,
            ) or not _previous_run_matches_point_in_time_recovery(
                previous_run,
                point_in_time_recovery,
            ) or (
                bool(reuse_parent_run_id)
                and not _previous_run_matches_retry_contract(
                    previous_run,
                    roles=roles,
                    requested_symbols=requested_symbols,
                    role_symbol_scopes=resolved_role_symbol_scopes,
                    feedback_scope_mode=feedback_scope_mode,
                    outer_batch_size=int(
                        getattr(config, 'outer_batch_size', 20) or 20
                    ),
                    idempotency_key=resolved_idempotency_key,
                    point_in_time_recovery=point_in_time_recovery,
                )
            ):
                previous_run = None
            if reuse_parent_run_id and isinstance(previous_run, dict):
                previous_request = (
                    previous_run.get('request_payload')
                    if isinstance(
                        previous_run.get('request_payload'),
                        dict,
                    )
                    else {}
                )
                if not (
                    previous_run.get('market_date') == config.market_date
                    and str(
                        previous_run.get('status') or ''
                    ).strip().lower()
                    in {'partial', 'failed'}
                    and str(
                        previous_request.get('mode') or ''
                    ).strip()
                    == DAILY_RETRY_CYCLE_MODE
                ):
                    previous_run = None
            if reuse_parent_run_id and previous_run is None:
                raise ValueError(
                    'required feedback reuse parent does not match the '
                    'requested cutoff, policy context, fs_div, or exact '
                    'scope contract'
                )
        request_run_id = (
            f"feedback-cycle-{config.market_date.isoformat()}-"
            f"{uuid4().hex[:10]}"
        )
        parent_started_at = datetime.now(timezone.utc)
        admission = _claim_feedback_retry_run(
            market_date=config.market_date,
            roles=roles,
            requested_symbols=requested_symbols,
            feedback_scope_mode=feedback_scope_mode,
            run_id=request_run_id,
            started_at=parent_started_at,
            admission_knowledge_cutoff_at=(
                effective_knowledge_cutoff_at.isoformat()
            ),
            policy_context_as_of_date=resolved_policy_context_as_of_date,
            idempotency_key=resolved_idempotency_key,
            role_symbol_scopes=resolved_role_symbol_scopes,
            fs_div=resolved_fs_div,
            scope_authority=normalized_scope_authority,
            **({'source_summary_run_id': config.source_summary_run_id} if source_summary_scope is not None else {}),
            point_in_time_recovery=point_in_time_recovery,
        )
        if not admission['acquired']:
            active_run = admission.get('conflict_run')
            if admission.get('idempotency_match'):
                if not admission.get('exact_scope'):
                    raise ValueError('idempotency_key collision detected')
                if feedback_retry_run_is_complete_for_weekly_policy_rebind(
                    active_run,
                    idempotency_key=resolved_idempotency_key or '',
                    role_symbol_scopes=resolved_role_symbol_scopes or {},
                    point_in_time_recovery=point_in_time_recovery,
                ):
                    return idempotent_replay_response(active_run)
            active_run_id = (
                str(active_run.get('run_id') or '').strip()
                if isinstance(active_run, dict)
                else ''
            )
            active_status = (
                str(active_run.get('status') or '').strip().lower()
                if isinstance(active_run, dict)
                else ''
            )
            idempotent_terminal = bool(
                admission.get('idempotency_match')
                and active_status
                and active_status != 'running'
            )
            progress = self._get_retry_progress(
                market_date=config.market_date,
                roles=roles,
                symbols=(
                    list(requested_symbols)
                    if requested_symbols is not None
                    else None
                ),
                run_id=active_run_id or None,
            )
            pending = int(
                (progress.get('summary') or {}).get('pending_symbols') or 0
            )
            return {
                'market_date': config.market_date.isoformat(),
                'policy_context_as_of_date': (
                    resolved_policy_context_as_of_date.isoformat()
                ),
                'idempotency_key': resolved_idempotency_key,
                'roles': list(roles),
                'max_cycles': int(getattr(config, 'max_cycles', 3) or 3),
                'outer_batch_size': int(
                    getattr(config, 'outer_batch_size', 20) or 20
                ),
                'reuse_existing': bool(
                    getattr(config, 'reuse_existing', True)
                ),
                'force_recompute': bool(
                    force or getattr(config, 'force_recompute', False)
                ),
                'fs_div': resolved_fs_div,
                'feedback_scope_mode': feedback_scope_mode,
                'requested_symbols': (
                    list(requested_symbols)
                    if requested_symbols is not None
                    else None
                ),
                'role_symbol_scopes': resolved_role_symbol_scopes,
                'eligible_symbols': None,
                'skipped_symbols': [],
                'run_id': active_run_id or None,
                'status': (
                    active_status
                    if idempotent_terminal
                    else 'running' if active_run_id else 'waiting'
                ),
                'gated': bool(
                    idempotent_terminal
                    or not admission.get('exact_scope')
                ),
                'cycles': [],
                'final_pending': pending,
                'completed': False,
                'joined_existing_run': bool(
                    active_run_id
                    and admission.get('exact_scope')
                    and not idempotent_terminal
                ),
                'admission_status': (
                    'idempotent_terminal_run_incomplete'
                    if idempotent_terminal
                    else
                    'active_scope_joined'
                    if admission.get('exact_scope')
                    else 'overlapping_scope_active'
                ),
                'idempotent_replay': bool(
                    admission.get('idempotency_match')
                ),
                'progress': progress,
            }

        owner_token = str(admission.get('owner_token') or '').strip()
        if not owner_token:
            raise RuntimeError(
                f'feedback retry durable admission owner token missing for {request_run_id}'
            )
        try:
            with _feedback_retry_claim_lease(
                run_id=request_run_id,
                owner_token=owner_token,
            ) as claim_lease:
                result = self._run_retry_cycles_admitted(
                    config=config,
                    force=force,
                    bypass_prerequisite_gate=bypass_prerequisite_gate,
                    request_run_id=request_run_id,
                    parent_started_at=parent_started_at,
                    prerequisites=prerequisites,
                    previous_run=previous_run,
                    claim_lease=claim_lease,
                    preloaded_eligible_symbols=eligible_symbols,
                    effective_knowledge_cutoff_at=(
                        effective_knowledge_cutoff_at
                    ),
                    knowledge_cutoff_source=knowledge_cutoff_source,
                    requested_knowledge_cutoff_at=(
                        requested_knowledge_cutoff_at
                    ),
                    normalized_scope_authority=(
                        normalized_scope_authority
                    ),
                    weekly_policy_session_guard=(
                        weekly_policy_session_guard
                    ),
                    retry_of_run_id=admission.get('retry_of_run_id'),
                    idempotency_attempt=admission.get(
                        'idempotency_attempt'
                    ),
                    **({'source_summary_scope': source_summary_scope} if source_summary_scope is not None else {}),
                )
        except Exception as exc:
            _finish_feedback_retry_claim_if_running(
                run_id=request_run_id,
                owner_token=owner_token,
                status='failed',
                error=exc,
            )
            raise
        _finish_feedback_retry_claim_if_running(
            run_id=request_run_id,
            owner_token=owner_token,
            status=str(result.get('status') or ''),
        )
        return result

    def _run_retry_cycles_admitted(
        self,
        *,
        config: FeedbackRetryCycleConfig,
        force: bool = False,
        bypass_prerequisite_gate: bool = False,
        request_run_id: str | None = None,
        parent_started_at: datetime | None = None,
        prerequisites: dict[str, Any] | None = None,
        previous_run: dict[str, Any] | None = None,
        claim_lease: _FeedbackRetryClaimLease | None = None,
        preloaded_eligible_symbols: Sequence[str] | None = None,
        effective_knowledge_cutoff_at: datetime | None = None,
        knowledge_cutoff_source: str | None = None,
        requested_knowledge_cutoff_at: str | None = None,
        normalized_scope_authority: Mapping[str, Any] | None = None,
        weekly_policy_session_guard: Callable[..., Any] | None = None,
        retry_of_run_id: str | None = None,
        idempotency_attempt: int | None = None,
        source_summary_scope: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        roles = tuple(config.roles)
        resolved_idempotency_key = str(
            getattr(config, 'idempotency_key', None) or ''
        ).strip() or None
        resolved_policy_context_as_of_date = (
            _normalize_policy_context_as_of_date(
                getattr(config, 'policy_context_as_of_date', None),
                market_date=config.market_date,
            )
        )
        resolved_fs_div = _normalize_feedback_fs_div(
            getattr(config, 'fs_div', None)
        )
        caller_progress_callback = getattr(config, 'progress_callback', None)
        if weekly_policy_session_guard is not None or (
            caller_progress_callback is not None
        ):
            def progress_callback(**kwargs: Any) -> None:
                if weekly_policy_session_guard is not None:
                    weekly_policy_session_guard(**kwargs)
                if caller_progress_callback is not None:
                    caller_progress_callback(**kwargs)
        else:
            progress_callback = None
        feedback_scope_mode = normalize_feedback_scope_mode(getattr(config, 'feedback_scope_mode', None))
        effective_force_recompute = bool(force or getattr(config, 'force_recompute', False))
        point_in_time_recovery = bool(
            getattr(config, 'point_in_time_recovery', False)
        )
        should_bypass_prerequisite_gate = bool(force or bypass_prerequisite_gate)
        raw_requested_symbols = getattr(config, 'symbols', None)
        requested_symbols = (
            tuple(_normalize_requested_symbols(raw_requested_symbols))
            if raw_requested_symbols is not None
            else None
        )
        resolved_role_symbol_scopes = _normalize_role_symbol_scopes(
            getattr(config, 'role_symbol_scopes', None),
            roles=roles,
            requested_symbols=requested_symbols,
        )
        eligible_symbols = (
            list(preloaded_eligible_symbols)
            if preloaded_eligible_symbols is not None
            else self._load_eligible_symbols(
                market_date=config.market_date,
                requested_symbols=requested_symbols,
                **({'apply_entry_economics': False} if resolved_role_symbol_scopes is not None else {}),
            )
        )
        if prerequisites is None:
            if requested_symbols is not None and not eligible_symbols:
                prerequisites = {
                    'status': 'blocked',
                    'ready': False,
                    'blocked_stage_ids': ['market_risk_filter'],
                    'waiting_stage_ids': [],
                    'missing_prerequisites': [
                        {
                            'stage': 'market_risk_filter',
                            'gate_status': 'blocked',
                            'reason': 'requested_scope_has_no_eligible_symbols',
                        }
                    ],
                }
            else:
                prerequisites = (
                    agent_feedback_prerequisite_service.inspect_feedback_prerequisites(
                        market_date=config.market_date,
                        fs_div=resolved_fs_div,
                        symbols=eligible_symbols,
                    )
                )
        if not should_bypass_prerequisite_gate and not prerequisites['ready']:
            progress = self._get_retry_progress(
                market_date=config.market_date,
                roles=roles,
                symbols=list(requested_symbols) if requested_symbols is not None else None,
                run_id=None,
            )
            return {
                'market_date': config.market_date.isoformat(),
                'policy_context_as_of_date': (
                    resolved_policy_context_as_of_date.isoformat()
                ),
                'idempotency_key': resolved_idempotency_key,
                'roles': list(roles),
                'max_cycles': config.max_cycles,
                'outer_batch_size': config.outer_batch_size,
                'reuse_existing': config.reuse_existing,
                'force_recompute': effective_force_recompute,
                'feedback_scope_mode': feedback_scope_mode,
                'requested_symbols': list(requested_symbols) if requested_symbols is not None else None,
                'role_symbol_scopes': resolved_role_symbol_scopes,
                'eligible_symbols': eligible_symbols,
                'skipped_symbols': [
                    symbol
                    for symbol in (requested_symbols or ())
                    if symbol not in set(eligible_symbols)
                ],
                'run_id': None,
                'status': prerequisites['status'],
                'gated': True,
                'cycles': [],
                'final_pending': int(progress.get('summary', {}).get('pending_symbols') or 0),
                'completed': False,
                'prerequisites': prerequisites,
                'progress': progress,
            }
        eligibility_records = load_agent_feedback_eligibility_records(
            market_date=config.market_date,
            requested_symbols=requested_symbols,
            apply_entry_economics=resolved_role_symbol_scopes is None,
        )
        eligibility_diagnostics = build_agent_feedback_eligibility_diagnostics(
            records=eligibility_records,
            requested_symbols=requested_symbols,
        )
        freeze_decider_scopes = set(roles) == set(SUMMARIZER_AGENT_NAMES)
        role_funnel = build_agent_feedback_role_funnel(
            records=eligibility_records,
            roles=(*roles, *DECISION_SUPPORT_AGENT_NAMES) if freeze_decider_scopes else roles,
            requested_symbols=requested_symbols,
            candidate_symbols=eligible_symbols,
            feedback_scope_mode=feedback_scope_mode,
        )
        prepared_decider_scopes = (
            {role: list(role_funnel.get('role_symbols', {}).get(role, [])) for role in DECISION_SUPPORT_AGENT_NAMES}
            if freeze_decider_scopes else None
        )
        if freeze_decider_scopes:
            for key in ('role_symbols', 'role_symbol_counts', 'role_diagnostics'):
                role_funnel[key] = {role: value for role, value in role_funnel.get(key, {}).items() if role in roles}
        role_symbol_scopes = {
            role: tuple(symbols)
            for role, symbols in role_funnel.get('role_symbols', {}).items()
            if isinstance(symbols, list)
        }
        explicit_role_symbol_scopes = resolved_role_symbol_scopes
        if explicit_role_symbol_scopes is not None:
            eligible_symbol_set = set(eligible_symbols)
            if any(
                not set(symbols).issubset(eligible_symbol_set)
                for symbols in explicit_role_symbol_scopes.values()
            ):
                raise ValueError(
                    'role_symbol_scopes contain currently ineligible symbols'
                )
            role_symbol_scopes = {
                role: tuple(symbols)
                for role, symbols in explicit_role_symbol_scopes.items()
            }
            role_funnel['role_symbols'] = {
                role: list(symbols)
                for role, symbols in explicit_role_symbol_scopes.items()
            }
            role_funnel['apply_entry_economics'] = False
            role_funnel['role_symbol_counts'] = {
                role: len(symbols)
                for role, symbols in explicit_role_symbol_scopes.items()
            }
            exact_decider_symbols = _ordered_symbol_union(
                list(explicit_role_symbol_scopes.values())
            )
            role_funnel['decider_scope'] = {
                **(
                    role_funnel.get('decider_scope')
                    if isinstance(role_funnel.get('decider_scope'), dict)
                    else {}
                ),
                'symbols': exact_decider_symbols,
                'symbol_count': len(exact_decider_symbols),
                'authority': 'persisted_role_symbol_scopes',
            }
        scoped_feedback_symbols = _ordered_symbol_union(
            [role_symbol_scopes.get(role, ()) for role in roles]
        )
        if prepared_decider_scopes is not None:
            prepared_symbols = set.intersection(*(set(role_symbol_scopes.get(role, ())) for role in SUMMARIZER_AGENT_NAMES))
            prepared_decider_scopes = {
                role: [symbol for symbol in symbols if symbol in prepared_symbols]
                for role, symbols in prepared_decider_scopes.items()
            }
        entry_economics_scope_empty = not scoped_feedback_symbols and any(
            diagnostic.get('entry_economics_exclusions')
            for diagnostic in (eligibility_diagnostics, *role_funnel.get('role_diagnostics', {}).values())
        )
        if not scoped_feedback_symbols and not entry_economics_scope_empty:
            scoped_feedback_symbols = list(eligible_symbols)
        if effective_knowledge_cutoff_at is None:
            raw_knowledge_cutoff_at = getattr(
                config,
                'knowledge_cutoff_at',
                None,
            )
            (
                effective_knowledge_cutoff_at,
                knowledge_cutoff_source,
            ) = resolve_external_news_knowledge_cutoff_for_symbols(
                market_date=config.market_date,
                symbols=(
                    requested_symbols
                    if requested_symbols is not None
                    else scoped_feedback_symbols
                ),
                knowledge_cutoff_at=raw_knowledge_cutoff_at,
            )
            requested_knowledge_cutoff_at = (
                effective_knowledge_cutoff_at.isoformat()
                if raw_knowledge_cutoff_at is not None
                else None
            )
        knowledge_cutoff_at = effective_knowledge_cutoff_at.isoformat()
        frozen_parent_id = str(getattr(config, 'reuse_parent_run_id', None) or '').strip()
        if freeze_decider_scopes and frozen_parent_id:
            parent_payload = (
                previous_run.get('request_payload', {})
                if isinstance(previous_run, dict) else {}
            )
            parent_scope = (
                _exact_completed_summary_scope(parent_payload)
                if isinstance(parent_payload, Mapping) else None
            )
            if not (
                isinstance(previous_run, dict)
                and isinstance(parent_payload, Mapping)
                and previous_run.get('run_id') == frozen_parent_id
                and str(previous_run.get('market_date')) == config.market_date.isoformat()
                and parent_payload.get('mode') == DAILY_RETRY_CYCLE_MODE
                and set(parent_payload.get('roles') or ()) == set(SUMMARIZER_AGENT_NAMES)
                and _previous_run_matches_knowledge_cutoff(previous_run, knowledge_cutoff_at)
                and _previous_run_matches_fs_div(previous_run, resolved_fs_div)
                and _previous_run_matches_policy_context_as_of_date(
                    previous_run, market_date=config.market_date,
                    policy_context_as_of_date=resolved_policy_context_as_of_date,
                )
                and parent_scope is not None
                and parent_scope[2] == {
                    role: sorted(symbols) for role, symbols in role_symbol_scopes.items()
                }
            ):
                raise ValueError('frozen decider summary retry parent contract does not match')
            raw_prepared_scopes = parent_payload.get('prepared_decider_role_symbol_scopes')
            try:
                prepared_decider_scopes = (
                    {role: [] for role in DECISION_SUPPORT_AGENT_NAMES}
                    if isinstance(raw_prepared_scopes, Mapping)
                    and set(raw_prepared_scopes) == set(DECISION_SUPPORT_AGENT_NAMES)
                    and all(symbols == [] for symbols in raw_prepared_scopes.values())
                    else _normalize_role_symbol_scopes(
                        raw_prepared_scopes, roles=DECISION_SUPPORT_AGENT_NAMES,
                        requested_symbols=parent_scope[0],
                    )
                )
            except (TypeError, ValueError) as exc:
                raise ValueError('frozen decider role scope is invalid') from exc
            if prepared_decider_scopes is None:
                raise ValueError('frozen decider role scope is unavailable')
        if normalized_scope_authority is None:
            normalized_scope_authority = (
                _normalize_feedback_scope_authority(
                    getattr(config, 'scope_authority', None),
                    market_date=config.market_date,
                    policy_context_as_of_date=(
                        resolved_policy_context_as_of_date
                    ),
                    roles=roles,
                    requested_symbols=requested_symbols,
                    role_symbol_scopes=resolved_role_symbol_scopes,
                    feedback_scope_mode=feedback_scope_mode,
                    knowledge_cutoff_at=knowledge_cutoff_at,
                    fs_div=resolved_fs_div,
                )
            )
        weekly_policy_binding = (
            normalized_scope_authority.get('policy_binding')
            if isinstance(normalized_scope_authority, Mapping)
            and isinstance(
                normalized_scope_authority.get('policy_binding'), Mapping
            )
            else None
        )
        if weekly_policy_binding is not None:
            if requested_symbols is None or (
                set(eligible_symbols) != set(requested_symbols)
                or len(eligible_symbols) != len(requested_symbols)
            ):
                raise ValueError(
                    'weekly policy rebind eligibility cohort changed'
                )
            eligible_symbols = list(requested_symbols)
        decider_scope_symbols = _ordered_symbol_union(
            [
                role_symbol_scopes.get(role, ())
                for role in roles
                if role in DECISION_SUPPORT_AGENT_NAMES
            ]
        )
        decider_only_fast_path = bool(roles) and (
            feedback_scope_mode
            == FEEDBACK_SCOPE_MODE_DECIDER_SCOPE_FAST_PATH
            and set(roles).issubset(set(DECISION_SUPPORT_AGENT_NAMES))
        )
        automatic_scope = requested_symbols is None
        decider_upstream_admission: dict[str, Any] = {
            'applied': False,
            'candidate_count': len(decider_scope_symbols),
            'ready_count': None,
            'excluded_count': 0,
            'excluded_symbols': [],
            'scope_preserved': bool(
                decider_only_fast_path and not automatic_scope
            ),
            'fallback_reason': (
                'requested_scope'
                if decider_only_fast_path and not automatic_scope
                else 'not_decider_only_fast_path'
                if not decider_only_fast_path
                else None
            ),
        }
        reuse_static_inputs = (
            FeedbackReuseStaticInputs(
                reusable_decision_identities=getattr(config, 'reusable_decision_identities', None),
            )
            if config.reuse_existing
            else None
        )
        if decider_only_fast_path and automatic_scope:
            ready_symbols = self._filter_automatic_decider_upstream_ready_symbols(
                market_date=config.market_date,
                symbols=tuple(decider_scope_symbols),
                knowledge_cutoff_at=effective_knowledge_cutoff_at,
                fs_div=resolved_fs_div,
                reuse_static_inputs=reuse_static_inputs,
            )
            ready_symbol_set = set(ready_symbols)
            repair_symbols = [
                symbol
                for symbol in decider_scope_symbols
                if symbol not in ready_symbol_set
            ]
            if repair_symbols:
                # A decider rerun cannot repair invalid upstream provenance.
                # Re-enter the existing role sequence for only those symbols.
                roles = tuple(
                    dict.fromkeys((*SUMMARIZER_AGENT_NAMES, *roles))
                )
                role_funnel = build_agent_feedback_role_funnel(
                    records=eligibility_records,
                    roles=roles,
                    requested_symbols=requested_symbols,
                    candidate_symbols=eligible_symbols,
                    feedback_scope_mode=feedback_scope_mode,
                )
                role_symbol_scopes = {
                    role: tuple(symbols)
                    for role, symbols in role_funnel.get(
                        'role_symbols', {}
                    ).items()
                    if isinstance(symbols, list)
                }
                decider_upstream_admission.update(
                    {
                        'applied': True,
                        'ready_count': len(ready_symbols),
                        'excluded_count': 0,
                        'excluded_symbols': [],
                        'scope_preserved': True,
                        'fallback_reason': 'full_role_repair',
                        'repair_count': len(repair_symbols),
                        'repair_symbols': repair_symbols,
                        'repair_roles': list(SUMMARIZER_AGENT_NAMES),
                    }
                )
                for role in roles:
                    effective_symbols = (
                        repair_symbols
                        if role in SUMMARIZER_AGENT_NAMES
                        else list(decider_scope_symbols)
                    )
                    role_symbol_scopes[role] = tuple(effective_symbols)
                    role_funnel['role_symbols'][role] = effective_symbols
                    role_funnel['role_symbol_counts'][role] = len(
                        effective_symbols
                    )
                    role_diagnostics = role_funnel.get(
                        'role_diagnostics', {}
                    ).get(role)
                    if isinstance(role_diagnostics, dict):
                        role_diagnostics['symbols'] = effective_symbols
                        role_diagnostics[
                            'decider_upstream_admission'
                        ] = dict(decider_upstream_admission)
                        scope_alignment = role_diagnostics.get(
                            'scope_alignment'
                        )
                        if isinstance(scope_alignment, dict):
                            scope_alignment[
                                'decider_scope_symbol_count'
                            ] = len(effective_symbols)
                decider_scope = role_funnel.get('decider_scope')
                if isinstance(decider_scope, dict):
                    decider_scope['symbols'] = list(decider_scope_symbols)
                    decider_scope['symbol_count'] = len(
                        decider_scope_symbols
                    )
                scoped_feedback_symbols = list(decider_scope_symbols)
            else:
                decider_upstream_admission.update(
                    {
                        'applied': True,
                        'ready_count': len(ready_symbols),
                        'scope_preserved': False,
                        'fallback_reason': None,
                    }
                )
                for role in roles:
                    filtered_symbols = [
                        symbol
                        for symbol in role_symbol_scopes.get(role, ())
                        if symbol in ready_symbol_set
                    ]
                    role_symbol_scopes[role] = tuple(filtered_symbols)
                    role_funnel['role_symbols'][role] = filtered_symbols
                    role_funnel['role_symbol_counts'][role] = len(
                        filtered_symbols
                    )
                    role_diagnostics = role_funnel.get(
                        'role_diagnostics', {}
                    ).get(role)
                    if isinstance(role_diagnostics, dict):
                        role_diagnostics['symbols'] = filtered_symbols
                        role_diagnostics[
                            'decider_upstream_admission'
                        ] = dict(decider_upstream_admission)
                        scope_alignment = role_diagnostics.get(
                            'scope_alignment'
                        )
                        if isinstance(scope_alignment, dict):
                            scope_alignment[
                                'decider_scope_symbol_count'
                            ] = len(filtered_symbols)
                decider_scope = role_funnel.get('decider_scope')
                if isinstance(decider_scope, dict):
                    decider_scope['symbols'] = list(ready_symbols)
                    decider_scope['symbol_count'] = len(ready_symbols)
                scoped_feedback_symbols = _ordered_symbol_union(
                    [role_symbol_scopes.get(role, ()) for role in roles]
                )
        role_funnel['decider_upstream_admission'] = dict(
            decider_upstream_admission
        )
        scoped_role_symbol_total = sum(
            len(role_symbol_scopes.get(role, ()))
            for role in roles
        )
        if scoped_role_symbol_total == 0 and not entry_economics_scope_empty:
            scoped_role_symbol_total = len(scoped_feedback_symbols) * max(1, len(roles))
        skipped_symbols = (
            [symbol for symbol in requested_symbols or () if symbol not in set(eligible_symbols)]
            if requested_symbols is not None
            else []
        )
        previous_cycle_number, previous_completed_cycles = self._extract_prior_cycle_state(previous_run)
        required_reuse_parent_run_id = str(
            getattr(config, 'reuse_parent_run_id', None) or ''
        ).strip() or None
        request_run_id = request_run_id or (
            f"feedback-cycle-{config.market_date.isoformat()}-"
            f"{uuid4().hex[:10]}"
        )
        parent_started_at = parent_started_at or datetime.now(timezone.utc)
        initial_snapshot = self._build_role_sequence_snapshot(
            market_date=config.market_date,
            roles=roles,
            eligible_symbols=scoped_feedback_symbols,
            role_symbol_scopes=role_symbol_scopes,
            force_recompute=effective_force_recompute,
            reuse_existing=config.reuse_existing,
            parent_run_id=request_run_id,
            parent_started_at=parent_started_at,
            reuse_parent_run_id=required_reuse_parent_run_id,
            knowledge_cutoff_at=knowledge_cutoff_at,
            fs_div=resolved_fs_div,
            reuse_static_inputs=reuse_static_inputs,
            point_in_time_recovery=point_in_time_recovery,
        )
        next_plan = self._resolve_cycle_plan(
            snapshot=initial_snapshot,
            max_cycles=config.max_cycles,
            previous_cycle_number=previous_cycle_number,
            previous_completed_cycles=previous_completed_cycles,
        )
        daily_codex_enabled = getattr(config, 'daily_codex_enabled', False) is True
        technical_codex_enabled = daily_codex_enabled or getattr(config, 'technical_codex_enabled', False) is True
        codex_by_role = {}

        request_payload = {
            'market_date': config.market_date.isoformat(),
            'policy_context_as_of_date': (
                resolved_policy_context_as_of_date.isoformat()
            ),
            'idempotency_key': resolved_idempotency_key,
            **(
                {'retry_of_run_id': retry_of_run_id}
                if retry_of_run_id is not None
                else {}
            ),
            **(
                {'idempotency_attempt': int(idempotency_attempt)}
                if idempotency_attempt is not None
                else {}
            ),
            'symbols': list(scoped_feedback_symbols),
            'broad_symbols': list(eligible_symbols),
            'broad_symbol_count': len(eligible_symbols),
            'requested_symbols': list(requested_symbols) if requested_symbols is not None else list(scoped_feedback_symbols),
            'request_run_id': request_run_id,
            'child_run_lineage': {
                'schema_version': CHILD_RUN_LINEAGE_SCHEMA_VERSION,
                'parent_run_id': request_run_id,
                'child_link_field': 'parent_run_id',
            },
            'roles': list(roles),
            'daily_codex_enabled': daily_codex_enabled,
            **({'technical_codex_enabled': technical_codex_enabled} if 'technical-summarizer' in roles else {}),
            'max_cycles': config.max_cycles,
            'outer_batch_size': config.outer_batch_size,
            'fs_div': resolved_fs_div,
            'knowledge_cutoff_at': knowledge_cutoff_at,
            'admission_knowledge_cutoff_at': knowledge_cutoff_at,
            'knowledge_cutoff_source': knowledge_cutoff_source,
            'requested_knowledge_cutoff_at': (
                requested_knowledge_cutoff_at
            ),
            'parallel_subtasks': max(1, int(settings.openclaw_agent_parallel_subtasks)),
            'reuse_existing': config.reuse_existing,
            'force_recompute': effective_force_recompute,
            'point_in_time_recovery': point_in_time_recovery,
            'scope': resolve_agent_feedback_scope(requested_symbols=requested_symbols),
            **(
                {'scope_authority': dict(normalized_scope_authority)}
                if normalized_scope_authority is not None
                else {}
            ),
            'feedback_scope_mode': feedback_scope_mode,
            'eligibility_rule': AGENT_FEEDBACK_ELIGIBILITY_RULE,
            'eligibility_filters': list(AGENT_FEEDBACK_ELIGIBILITY_FILTERS),
            'eligibility_diagnostics': eligibility_diagnostics,
            'funnel_diagnostics': role_funnel,
            **(
                {'prepared_decider_role_symbol_scopes': prepared_decider_scopes}
                if prepared_decider_scopes is not None else {}
            ),
            **(
                {'source_summary_run_id': config.source_summary_run_id, 'source_summary_scope': dict(source_summary_scope)}
                if source_summary_scope is not None else {}
            ),
            'decider_upstream_admission': decider_upstream_admission,
            'role_symbol_scopes': {
                role: list(symbols)
                for role, symbols in role_symbol_scopes.items()
            },
            'admission_scope_by_role': {
                role: (
                    list(requested_symbols)
                    if requested_symbols is not None
                    else None
                )
                for role in roles
            },
            'retry_admission': {
                'schema_version': RETRY_ADMISSION_SCHEMA_VERSION,
                'claimed_at': parent_started_at.isoformat(),
                'owner_token_hash': (
                    _feedback_retry_owner_token_hash(
                        claim_lease.owner_token
                    )
                    if claim_lease is not None
                    else None
                ),
                **(
                    {
                        'retry_lineage_schema_version': (
                            WEEKLY_POLICY_REBIND_RETRY_LINEAGE_SCHEMA_VERSION
                        ),
                        'retry_of_run_id': retry_of_run_id,
                        'idempotency_attempt': int(
                            idempotency_attempt
                        ),
                    }
                    if retry_of_run_id is not None
                    and idempotency_attempt is not None
                    else {}
                ),
            },
            'role_symbol_counts': {
                role: len(symbols)
                for role, symbols in role_symbol_scopes.items()
            },
            'skipped_symbols': skipped_symbols,
            'mode': DAILY_RETRY_CYCLE_MODE,
            'resumed_from_run_id': previous_run.get('run_id') if isinstance(previous_run, dict) else None,
        }
        logical_state = RuntimeFeedbackRunState(
            run_id=request_run_id,
            market_date=config.market_date,
            requested_symbols=list(scoped_feedback_symbols),
            requested_roles=list(roles),
            role_sequence=list(roles),
            parallel_per_role=max(1, int(settings.openclaw_agent_parallel_subtasks)),
            batch_size=max(1, config.outer_batch_size),
            started_at=parent_started_at,
            current_role=next_plan.current_role if next_plan is not None else None,
            role_symbol_scopes={
                role: list(symbols)
                for role, symbols in role_symbol_scopes.items()
            },
            funnel_diagnostics=role_funnel,
            feedback_scope_mode=feedback_scope_mode,
        )
        runtime_feedback_state_store.start_run(logical_state, replace=True, logical=True)
        self._sync_runtime_state(
            market_date=config.market_date,
            run_id=request_run_id,
            snapshot=initial_snapshot,
            current_role=next_plan.current_role if next_plan is not None else None,
            completed_roles=next_plan.completed_roles if next_plan is not None else tuple(roles),
            remaining_roles=next_plan.remaining_roles if next_plan is not None else (),
            cycle_number=next_plan.cycle_number if next_plan is not None else previous_completed_cycles,
            completed_cycles=next_plan.completed_cycles if next_plan is not None else previous_completed_cycles,
            max_cycles=config.max_cycles,
            cycle_mode=next_plan.mode if next_plan is not None else None,
            cycle_status='running' if next_plan is not None else 'completed',
            status='running' if next_plan is not None else 'completed',
            funnel_diagnostics=role_funnel,
        )

        state = runtime_feedback_state_store.get_run(config.market_date, run_id=request_run_id, logical=True)
        if state is None:
            raise RuntimeError(f'feedback retry runtime state missing for {request_run_id}')
        if claim_lease is not None:
            claim_lease.assert_owned(stage='before_parent_start')
        agent_context_feedback_run_state_service.start_run(
            run_id=request_run_id,
            market_date=config.market_date,
            symbols_total=scoped_role_symbol_total,
            request_payload=request_payload,
            started_at=parent_started_at,
            summary_payload=self._build_run_summary_payload(
                market_date=config.market_date,
                request_payload=request_payload,
                state=state,
                lifecycle_stage='run_started',
                cycle_result=None,
            ),
        )

        cycles: list[dict[str, Any]] = []
        blocked = False
        shared_dispatch_circuit_open: dict[str, Any] | None = None
        active_plan = next_plan
        completed_cycles = next_plan.completed_cycles if next_plan is not None else previous_completed_cycles

        try:
            while active_plan is not None:
                cycle_roles: list[dict[str, Any]] = []
                cycle_snapshot_before = (
                    initial_snapshot if not cycles else snapshot_after_cycle
                )
                cycle_start_terminal_items = self._collect_terminal_items(
                    cycle_snapshot_before
                )
                cycle_state_before = runtime_feedback_state_store.get_run(
                    config.market_date,
                    run_id=request_run_id,
                    logical=True,
                )
                retry_attempted_before = (
                    cycle_state_before.retry_attempted_symbols_by_role
                    if cycle_state_before is not None
                    else {}
                )
                cycle_start_pending = len(
                    self._collect_retry_pending_symbols(
                        cycle_snapshot_before,
                        retry_attempted_symbols_by_role=retry_attempted_before,
                    )
                )
                self._sync_runtime_state(
                    market_date=config.market_date,
                    run_id=request_run_id,
                    snapshot=initial_snapshot if not cycles else snapshot_after_cycle,
                    current_role=active_plan.current_role,
                    completed_roles=active_plan.completed_roles,
                    remaining_roles=active_plan.remaining_roles,
                    cycle_number=active_plan.cycle_number,
                    completed_cycles=active_plan.completed_cycles,
                    max_cycles=config.max_cycles,
                    cycle_mode=active_plan.mode,
                    cycle_status='running',
                    status='running',
                )
                self._checkpoint_run_state(
                    market_date=config.market_date,
                    request_run_id=request_run_id,
                    request_payload=request_payload,
                    lifecycle_stage='cycle_started',
                    status='running',
                    progress_callback=progress_callback,
                    claim_lease=claim_lease,
                    cycle_result={
                        'cycle': active_plan.cycle_number,
                        'mode': active_plan.mode,
                        'completed_roles': list(active_plan.completed_roles),
                        'remaining_roles': list(active_plan.remaining_roles),
                    },
                )

                for index, role in enumerate(active_plan.plan_roles):
                    snapshot_before_role = self._build_role_sequence_snapshot(
                        market_date=config.market_date,
                        roles=roles,
                        eligible_symbols=scoped_feedback_symbols,
                        role_symbol_scopes=role_symbol_scopes,
                        force_recompute=effective_force_recompute,
                        reuse_existing=config.reuse_existing,
                        parent_run_id=request_run_id,
                        parent_started_at=parent_started_at,
                        reuse_parent_run_id=(
                            required_reuse_parent_run_id
                        ),
                        knowledge_cutoff_at=knowledge_cutoff_at,
                        fs_div=resolved_fs_div,
                        reuse_static_inputs=reuse_static_inputs,
                        point_in_time_recovery=point_in_time_recovery,
                    )
                    completed_roles_before = tuple(
                        list(active_plan.completed_roles) + list(active_plan.plan_roles[:index])
                    )
                    remaining_roles_before = tuple(active_plan.plan_roles[index:])
                    self._sync_runtime_state(
                        market_date=config.market_date,
                        run_id=request_run_id,
                        snapshot=snapshot_before_role,
                        current_role=role,
                        completed_roles=completed_roles_before,
                        remaining_roles=remaining_roles_before,
                        cycle_number=active_plan.cycle_number,
                        completed_cycles=active_plan.completed_cycles,
                        max_cycles=config.max_cycles,
                        cycle_mode=active_plan.mode,
                        cycle_status='running',
                        status='running',
                        funnel_diagnostics=role_funnel,
                    )

                    role_state_before = snapshot_before_role.role_states[role]
                    dispatch_symbols = list(
                        role_symbol_scopes.get(role, scoped_feedback_symbols)
                        if effective_force_recompute
                        and active_plan.mode != 'retry_followup'
                        else role_state_before.boundary_pending_symbols
                        if active_plan.mode == 'boundary_resume'
                        else self._retry_symbols_for_role(role_state_before)
                    )
                    if active_plan.mode == 'retry_followup' and dispatch_symbols:
                        self._mark_retry_attempted_symbols(
                            market_date=config.market_date,
                            run_id=request_run_id,
                            role=role,
                            symbols=dispatch_symbols,
                        )
                    self._checkpoint_run_state(
                        market_date=config.market_date,
                        request_run_id=request_run_id,
                        request_payload=request_payload,
                        lifecycle_stage='role_started',
                        status='running',
                        progress_callback=progress_callback,
                        claim_lease=claim_lease,
                        cycle_result={
                            'cycle': active_plan.cycle_number,
                            'mode': active_plan.mode,
                            'role': role,
                            'dispatch_symbols': list(dispatch_symbols),
                        },
                    )

                    role_result: dict[str, Any] = {
                        'role': role,
                        'dispatch_symbols': list(dispatch_symbols),
                    }
                    role_exception: Exception | None = None
                    if dispatch_symbols:
                        try:
                            dispatch_results: list[dict[str, Any]] = []
                            dispatch_options = {}
                            if (daily_codex_enabled and role in DEFAULT_AGENT_NAMES) or (
                                role == 'technical-summarizer' and technical_codex_enabled
                            ):
                                # Reuse provider state across chunks and retries for this role only.
                                if role not in codex_by_role:
                                    from app.agent_context.daily_codex import DailyCodex

                                    codex_by_role[role] = DailyCodex(role)
                                dispatch_options['daily_codex'] = codex_by_role[role]
                            dispatch_chunks = self._symbol_chunks(
                                dispatch_symbols,
                                batch_size=config.outer_batch_size,
                            )
                            for chunk_index, dispatch_chunk in enumerate(dispatch_chunks, start=1):
                                if claim_lease is not None:
                                    claim_lease.assert_owned(
                                        stage='before_child_dispatch'
                                    )
                                dispatch_result = agent_feedback_orchestrator.dispatch_for_symbols(
                                    market_date=config.market_date,
                                    policy_context_as_of_date=(
                                        resolved_policy_context_as_of_date
                                    ),
                                    symbols=dispatch_chunk,
                                    roles=[role],
                                    fs_div=resolved_fs_div,
                                    knowledge_cutoff_at=knowledge_cutoff_at,
                                    parent_run_id=request_run_id,
                                    # The parent already resolved reuse for this exact
                                    # role/symbol scope. Anything still queued here
                                    # must be recomputed, not reclassified by the child.
                                    reuse_existing=False,
                                    # `bypass_prerequisite_gate` is deliberately
                                    # separate from `force_recompute`, but the child
                                    # orchestrator uses `force` for its own copy of
                                    # the prerequisite gate. Propagate the resolved
                                    # gate-bypass decision so a safe resume is not
                                    # blocked again inside every child batch.
                                    force=should_bypass_prerequisite_gate,
                                    force_recompute=effective_force_recompute,
                                    point_in_time_recovery=(
                                        point_in_time_recovery
                                    ),
                                    auto_scope=requested_symbols is None,
                                    role_symbol_scopes={role: dispatch_chunk},
                                    funnel_diagnostics={
                                        **role_funnel,
                                        'role_symbols': {role: list(dispatch_chunk)},
                                        'role_symbol_counts': {role: len(dispatch_chunk)},
                                        'role_diagnostics': {
                                            role: role_funnel.get('role_diagnostics', {}).get(role, {})
                                        },
                                        'dispatch_chunk': {
                                            'index': chunk_index,
                                            'total': len(dispatch_chunks),
                                            'outer_batch_size': max(1, int(config.outer_batch_size or 1)),
                                        },
                                    },
                                    upstream_summary_run_id=(
                                        str(
                                            getattr(config, 'source_summary_run_id', None)
                                            or (normalized_scope_authority or {}).get(
                                                'source_summary_run_id'
                                            )
                                            or ''
                                        ).strip()
                                        if role
                                        in DECISION_SUPPORT_AGENT_NAMES
                                        else None
                                    ),
                                    persistence_guard=(
                                        progress_callback
                                        if weekly_policy_binding is not None
                                        else None
                                    ),
                                    expected_weekly_policy_binding=(
                                        weekly_policy_binding
                                    ),
                                    **dispatch_options,
                                )
                                dispatch_results.append(dispatch_result)
                                shared_dispatch_circuit_open = (
                                    self._dispatch_circuit_breaker_from_result(
                                        dispatch_result,
                                        role=role,
                                    )
                                )
                                if shared_dispatch_circuit_open is not None:
                                    request_payload[
                                        'openclaw_dispatch_circuit_breaker'
                                    ] = dict(shared_dispatch_circuit_open)
                                    break
                                if chunk_index >= len(dispatch_chunks):
                                    continue
                                snapshot_after_chunk = self._build_role_sequence_snapshot(
                                    market_date=config.market_date,
                                    roles=roles,
                                    eligible_symbols=scoped_feedback_symbols,
                                    role_symbol_scopes=role_symbol_scopes,
                                    force_recompute=effective_force_recompute,
                                    reuse_existing=config.reuse_existing,
                                    parent_run_id=request_run_id,
                                    parent_started_at=parent_started_at,
                                    reuse_parent_run_id=(
                                        required_reuse_parent_run_id
                                    ),
                                    knowledge_cutoff_at=knowledge_cutoff_at,
                                    fs_div=resolved_fs_div,
                                    reuse_static_inputs=reuse_static_inputs,
                                    point_in_time_recovery=(
                                        point_in_time_recovery
                                    ),
                                )
                                self._sync_runtime_state(
                                    market_date=config.market_date,
                                    run_id=request_run_id,
                                    snapshot=snapshot_after_chunk,
                                    current_role=role,
                                    completed_roles=completed_roles_before,
                                    remaining_roles=remaining_roles_before,
                                    cycle_number=active_plan.cycle_number,
                                    completed_cycles=active_plan.completed_cycles,
                                    max_cycles=config.max_cycles,
                                    cycle_mode=active_plan.mode,
                                    cycle_status='running',
                                    status='running',
                                    funnel_diagnostics=role_funnel,
                                )
                                self._checkpoint_run_state(
                                    market_date=config.market_date,
                                    request_run_id=request_run_id,
                                    request_payload=request_payload,
                                    lifecycle_stage='role_batch_completed',
                                    status='running',
                                    progress_callback=progress_callback,
                                    claim_lease=claim_lease,
                                    cycle_result={
                                        'cycle': active_plan.cycle_number,
                                        'mode': active_plan.mode,
                                        'role': role,
                                        'chunk_index': chunk_index,
                                        'chunk_total': len(dispatch_chunks),
                                        'chunk_symbols': list(dispatch_chunk),
                                        'chunk_request': dispatch_result.get('request'),
                                        'chunk_summary': dispatch_result.get('summary'),
                                    },
                                )
                            aggregate_summary = self._aggregate_dispatch_summaries(dispatch_results)
                            role_result.update(
                                {
                                    'status': aggregate_summary['status'],
                                    'summary': aggregate_summary,
                                    'request': {
                                        'roles': [role],
                                        'symbols': list(dispatch_symbols),
                                        'chunks': len(dispatch_results),
                                    },
                                    'chunk_results': [
                                        {
                                            'request': result.get('request'),
                                            'summary': result.get('summary'),
                                        }
                                        for result in dispatch_results
                                    ],
                                }
                            )
                            if shared_dispatch_circuit_open is not None:
                                role_result.update(
                                    {
                                        'status': 'blocked',
                                        'openclaw_dispatch_circuit_breaker': dict(
                                            shared_dispatch_circuit_open
                                        ),
                                    }
                                )
                        except FeedbackRetryLeaseLostError:
                            raise
                        except Exception as exc:  # noqa: BLE001
                            role_exception = exc
                            role_result.update(
                                {
                                    'status': 'failed',
                                    'error_type': type(exc).__name__,
                                    'error': str(exc),
                                }
                            )
                    else:
                        role_result.update(
                            {
                                'status': 'skipped',
                                'reason': 'no_symbols_remaining_for_role',
                            }
                        )

                    snapshot_after_role = self._build_role_sequence_snapshot(
                        market_date=config.market_date,
                        roles=roles,
                        eligible_symbols=scoped_feedback_symbols,
                        role_symbol_scopes=role_symbol_scopes,
                        force_recompute=effective_force_recompute,
                        reuse_existing=config.reuse_existing,
                        parent_run_id=request_run_id,
                        parent_started_at=parent_started_at,
                        reuse_parent_run_id=(
                            required_reuse_parent_run_id
                        ),
                        knowledge_cutoff_at=knowledge_cutoff_at,
                        fs_div=resolved_fs_div,
                        reuse_static_inputs=reuse_static_inputs,
                        point_in_time_recovery=point_in_time_recovery,
                    )
                    role_state_after = snapshot_after_role.role_states[role]
                    role_boundary_complete = len(role_state_after.boundary_pending_symbols) == 0
                    completed_roles_after = tuple(
                        list(active_plan.completed_roles) + list(active_plan.plan_roles[:index + (1 if role_boundary_complete else 0)])
                    )
                    remaining_roles_after = tuple(
                        active_plan.plan_roles[index + 1:]
                        if role_boundary_complete
                        else active_plan.plan_roles[index:]
                    )
                    current_role_after = (
                        active_plan.plan_roles[index + 1]
                        if role_boundary_complete and index + 1 < len(active_plan.plan_roles)
                        else (role if not role_boundary_complete else None)
                    )
                    cycle_status = 'blocked' if not role_boundary_complete else ('running' if remaining_roles_after else 'completed')
                    self._sync_runtime_state(
                        market_date=config.market_date,
                        run_id=request_run_id,
                        snapshot=snapshot_after_role,
                        current_role=current_role_after,
                        completed_roles=completed_roles_after,
                        remaining_roles=remaining_roles_after,
                        cycle_number=active_plan.cycle_number,
                        completed_cycles=active_plan.completed_cycles,
                        max_cycles=config.max_cycles,
                        cycle_mode=active_plan.mode,
                        cycle_status=cycle_status,
                        status='running',
                        funnel_diagnostics=role_funnel,
                    )
                    self._checkpoint_run_state(
                        market_date=config.market_date,
                        request_run_id=request_run_id,
                        request_payload=request_payload,
                        lifecycle_stage='role_completed',
                        status='running',
                        progress_callback=progress_callback,
                        claim_lease=claim_lease,
                        cycle_result={
                            **role_result,
                            'cycle': active_plan.cycle_number,
                            'mode': active_plan.mode,
                            'boundary_status': role_state_after.boundary_status,
                            'retry_pending_symbols': len(role_state_after.retry_pending_symbols),
                            'completed_roles': list(completed_roles_after),
                            'remaining_roles': list(remaining_roles_after),
                        },
                    )
                    cycle_roles.append(
                        {
                            **role_result,
                            'boundary_status': role_state_after.boundary_status,
                            'retry_pending_symbols': len(role_state_after.retry_pending_symbols),
                            'completed_roles': list(completed_roles_after),
                            'remaining_roles': list(remaining_roles_after),
                        }
                    )
                    if shared_dispatch_circuit_open is not None:
                        blocked = True
                        break
                    if role_exception is not None and not role_boundary_complete:
                        blocked = True
                        break

                snapshot_after_cycle = self._build_role_sequence_snapshot(
                    market_date=config.market_date,
                    roles=roles,
                    eligible_symbols=scoped_feedback_symbols,
                    role_symbol_scopes=role_symbol_scopes,
                    force_recompute=effective_force_recompute,
                    reuse_existing=config.reuse_existing,
                    parent_run_id=request_run_id,
                    parent_started_at=parent_started_at,
                    reuse_parent_run_id=required_reuse_parent_run_id,
                    knowledge_cutoff_at=knowledge_cutoff_at,
                    fs_div=resolved_fs_div,
                    reuse_static_inputs=reuse_static_inputs,
                    point_in_time_recovery=point_in_time_recovery,
                )
                cycle_state = runtime_feedback_state_store.get_run(
                    config.market_date,
                    run_id=request_run_id,
                    logical=True,
                )
                retry_attempted_after = (
                    cycle_state.retry_attempted_symbols_by_role
                    if cycle_state is not None
                    else {}
                )
                retry_pending_symbols = self._collect_retry_pending_symbols(
                    snapshot_after_cycle,
                    retry_attempted_symbols_by_role=retry_attempted_after,
                )
                boundary_progress_stalled = (
                    active_plan.mode == 'boundary_resume'
                    and bool(snapshot_after_cycle.boundary_pending_roles())
                    and self._collect_terminal_items(snapshot_after_cycle)
                    <= cycle_start_terminal_items
                )
                cycle_status = 'blocked' if blocked else ('completed' if not retry_pending_symbols else 'partial')
                if not blocked and not boundary_progress_stalled:
                    completed_cycles = active_plan.cycle_number
                cycles.append(
                    {
                        'cycle': active_plan.cycle_number,
                        'mode': active_plan.mode,
                        'status': cycle_status,
                        'start_pending': cycle_start_pending,
                        'end_pending': len(retry_pending_symbols),
                        'completed_roles': list(cycle_state.completed_roles if cycle_state is not None else active_plan.completed_roles),
                        'remaining_roles': list(cycle_state.remaining_roles if cycle_state is not None else active_plan.remaining_roles),
                        'role_batches': cycle_roles,
                        'boundary_progress_stalled': boundary_progress_stalled,
                    }
                )
                if blocked or not retry_pending_symbols or boundary_progress_stalled:
                    initial_snapshot = snapshot_after_cycle
                    break

                initial_snapshot = snapshot_after_cycle
                active_plan = self._resolve_cycle_plan(
                    snapshot=snapshot_after_cycle,
                    max_cycles=config.max_cycles,
                    previous_cycle_number=active_plan.cycle_number,
                    previous_completed_cycles=completed_cycles,
                    retry_attempted_symbols_by_role=retry_attempted_after,
                )
        finally:
            if claim_lease is not None:
                claim_lease.assert_owned(stage='before_parent_finalization')
            final_snapshot = self._build_role_sequence_snapshot(
                market_date=config.market_date,
                roles=roles,
                eligible_symbols=scoped_feedback_symbols,
                role_symbol_scopes=role_symbol_scopes,
                force_recompute=effective_force_recompute,
                reuse_existing=config.reuse_existing,
                parent_run_id=request_run_id,
                parent_started_at=parent_started_at,
                reuse_parent_run_id=required_reuse_parent_run_id,
                knowledge_cutoff_at=knowledge_cutoff_at,
                fs_div=resolved_fs_div,
                reuse_static_inputs=reuse_static_inputs,
                point_in_time_recovery=point_in_time_recovery,
            )
            final_state_before_finish = runtime_feedback_state_store.get_run(
                config.market_date,
                run_id=request_run_id,
                logical=True,
            )
            final_retry_attempted = (
                final_state_before_finish.retry_attempted_symbols_by_role
                if final_state_before_finish is not None
                else {}
            )
            final_retry_pending_symbols = self._collect_retry_pending_symbols(
                final_snapshot,
                retry_attempted_symbols_by_role=final_retry_attempted,
            )
            final_boundary_pending_roles = final_snapshot.boundary_pending_roles()
            final_status = self._resolve_final_status(
                eligible_symbols=eligible_symbols,
                snapshot=final_snapshot,
                retry_pending_symbols=final_retry_pending_symbols,
                boundary_pending_roles=final_boundary_pending_roles,
            )
            resume_plan = self._resolve_cycle_plan(
                snapshot=final_snapshot,
                max_cycles=max(config.max_cycles, completed_cycles + 1),
                previous_cycle_number=active_plan.cycle_number if active_plan is not None else completed_cycles,
                previous_completed_cycles=completed_cycles,
                enforce_max_cycles=False,
                retry_attempted_symbols_by_role=final_retry_attempted,
            )
            resolved_cycle_status = (
                'failed'
                if final_status == 'failed'
                else ('partial' if final_status == 'partial' else 'completed')
            )
            self._sync_runtime_state(
                market_date=config.market_date,
                run_id=request_run_id,
                snapshot=final_snapshot,
                current_role=resume_plan.current_role if resume_plan is not None else None,
                completed_roles=resume_plan.completed_roles if resume_plan is not None else tuple(roles),
                remaining_roles=resume_plan.remaining_roles if resume_plan is not None else (),
                cycle_number=resume_plan.cycle_number if resume_plan is not None else completed_cycles,
                completed_cycles=completed_cycles,
                max_cycles=config.max_cycles,
                cycle_mode=resume_plan.mode if resume_plan is not None else None,
                cycle_status=resolved_cycle_status,
                status=final_status,
                funnel_diagnostics=role_funnel,
            )
            final_state = runtime_feedback_state_store.get_run(config.market_date, run_id=request_run_id, logical=True)
            if final_state is not None:
                final_state.completed_at = datetime.now(timezone.utc)
                final_state.last_activity_at = final_state.completed_at
            if final_state is None:
                raise RuntimeError(f'feedback retry runtime state missing for {request_run_id}')
            if claim_lease is not None:
                claim_lease.assert_owned(stage='before_parent_finish')
                claim_lease.begin_finalization()
            agent_context_feedback_run_state_service.finish_run(
                run_id=request_run_id,
                status=final_status,
                completed_count=int(final_state.to_progress_summary().get('completed_feedback_count') or 0),
                failed_count=int(final_state.to_progress_summary().get('failed_items') or 0),
                summary_payload=self._build_run_summary_payload(
                    market_date=config.market_date,
                    request_payload=request_payload,
                    state=final_state,
                    lifecycle_stage='finished',
                    cycle_result={
                        'cycles_completed': len(cycles),
                        'blocked': blocked,
                        'final_pending_symbols': list(final_retry_pending_symbols),
                        'final_boundary_pending_roles': list(final_boundary_pending_roles),
                    },
                ),
            )

        progress = self._get_retry_progress(
            market_date=config.market_date,
            roles=roles,
            symbols=list(requested_symbols) if requested_symbols is not None else None,
            run_id=request_run_id,
        )
        final_pending_symbols = self._collect_retry_pending_symbols(
            self._build_role_sequence_snapshot(
                market_date=config.market_date,
                roles=roles,
                eligible_symbols=scoped_feedback_symbols,
                role_symbol_scopes=role_symbol_scopes,
                force_recompute=effective_force_recompute,
                reuse_existing=config.reuse_existing,
                parent_run_id=request_run_id,
                parent_started_at=parent_started_at,
                reuse_parent_run_id=required_reuse_parent_run_id,
                knowledge_cutoff_at=knowledge_cutoff_at,
                fs_div=resolved_fs_div,
                reuse_static_inputs=reuse_static_inputs,
                point_in_time_recovery=point_in_time_recovery,
            ),
            retry_attempted_symbols_by_role=(
                final_state.retry_attempted_symbols_by_role
                if final_state is not None
                else {}
            ),
        )

        return {
            'market_date': config.market_date.isoformat(),
            'knowledge_cutoff_at': knowledge_cutoff_at,
            'policy_context_as_of_date': (
                resolved_policy_context_as_of_date.isoformat()
            ),
            'idempotency_key': resolved_idempotency_key,
            'roles': list(roles),
            'max_cycles': config.max_cycles,
            'outer_batch_size': config.outer_batch_size,
            'reuse_existing': config.reuse_existing,
            'force_recompute': effective_force_recompute,
            'point_in_time_recovery': point_in_time_recovery,
            'feedback_scope_mode': feedback_scope_mode,
            'scope_authority': (
                dict(normalized_scope_authority)
                if normalized_scope_authority is not None
                else None
            ),
            **(
                {'source_summary_scope': dict(source_summary_scope)}
                if source_summary_scope is not None else {}
            ),
            'requested_symbols': list(requested_symbols) if requested_symbols is not None else None,
            'role_symbol_scopes': (
                {
                    role: list(symbols)
                    for role, symbols in role_symbol_scopes.items()
                }
                if resolved_role_symbol_scopes is not None
                else None
            ),
            'eligible_symbols': list(eligible_symbols) if requested_symbols is not None else None,
            'skipped_symbols': skipped_symbols,
            'run_id': request_run_id,
            'status': 'skipped' if entry_economics_scope_empty else final_status,
            **(
                {
                    'triggered': False,
                    'reason': 'no_agent_feedback_eligible_symbols',
                    'entry_economics_scope_empty': True,
                }
                if entry_economics_scope_empty else {}
            ),
            'cycles': cycles,
            'final_pending': len(final_pending_symbols),
            'completed': final_status == 'completed',
            'progress': progress,
            **(
                {
                    'openclaw_dispatch_circuit_breaker': dict(
                        shared_dispatch_circuit_open
                    )
                }
                if shared_dispatch_circuit_open is not None
                else {}
            ),
        }

    def _get_retry_progress(
        self,
        *,
        market_date: date,
        roles: Sequence[str],
        symbols: Sequence[str] | None = None,
        run_id: str | None = None,
    ) -> dict[str, Any]:
        return agent_context_progress_service.get_feedback_progress(
            market_date=market_date,
            symbols=list(symbols) if symbols is not None else None,
            expected_agents=roles,
            run_id=run_id,
        )


agent_feedback_retry_service = AgentFeedbackRetryService()
