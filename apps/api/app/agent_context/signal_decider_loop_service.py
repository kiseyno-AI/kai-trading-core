from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
import hashlib
import json
from types import SimpleNamespace
from typing import Any, Sequence

from sqlalchemy import case, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError

from app.agent_context.decider_replay_service import (
    DECIDER_REPLAY_RULE_CONFIG_SCHEMA_VERSION,
    DECIDER_REPLAY_SCHEMA_VERSION,
    DEFAULT_REPLAY_NOTIONAL_KRW,
    DEFAULT_TOP_EXAMPLES_LIMIT,
    MIN_PROMOTION_FEE_BPS,
    MIN_PROMOTION_SLIPPAGE_BPS,
    DeciderReplayService,
)
from app.agent_context.decision_delta import build_decision_delta
from app.agent_context.roles import (
    SHORT_TERM_DECIDER_AGENT_NAME,
    SIGNAL_DECIDER_AGENT_NAME,
    canonical_evaluation_action,
    short_term_tactical_action_to_decision_action,
)
from app.agent_context.wait_reason_taxonomy import derive_wait_reason
from app.agent_context.model_identity import (
    expected_decider_model,
    select_model_identity_cohort_rows,
)
from app.agent_context.signal_decider_snapshot_validity import (
    is_decision_snapshot_valid_for_source_date,
)
from app.market.session import next_krx_trading_date
from app.core.settings import settings
from app.db import session_scope as _base_session_scope
from app.db_models import (
    AgentContextFeedback,
    SignalDeciderDecisionSnapshot,
    SignalDeciderEvaluation,
    SignalDeciderPolicyCandidate,
    SignalDeciderPolicyVersion,
    SignalDeciderRealizedOutcome,
)
from app.market_data_store import load_daily_bars_for_symbol_range
from app.orders.entry_pattern_entry_score import resolve_snapshot_entry_selection
from app.orders.signal_decider_execution_outcomes import signal_decider_execution_outcome_service
from app.core.numbers import finite_float as _to_float
from app.market.symbol_codes import split_symbol_list as _normalize_symbols

DEFAULT_SIGNAL_DECIDER_POLICY_VERSION = 'signal_decider_policy_v1'
DEFAULT_SHORT_TERM_DECIDER_POLICY_VERSION = 'short_term_decider_contract_v1'
DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION = 'signal_decider_eval_v1'
DEFAULT_SIGNAL_DECIDER_POLICY_CREATED_BY = 'system:bootstrap'
DEFAULT_SIGNAL_DECIDER_POLICY_ACTIVATION_MODE = 'manual_only'
DEFAULT_POLICY_CANDIDATE_STATUS = 'generated'
DEFAULT_SIGNAL_DECIDER_EVALUATION_LOOKBACK_DAYS = 30
# Evaluations only read stored decision snapshots and the price bars after
# each decision, so they gate on price-derived readiness instead of the full
# feedback prerequisite set (DART, Piotroski, factors). The full set kept this
# stage blocked every day by unrelated partial fundamentals coverage.
SIGNAL_DECIDER_EVALUATION_PREREQUISITE_STAGE_IDS: tuple[str, ...] = ('technical_snapshots',)
# Keep each transaction deliberately small because signal-decider rows contain
# large JSON payloads and maintain several indexes. Every chunk is committed by
# its own session_scope, releasing locks and memory before the next write.
SIGNAL_DECIDER_BULK_UPSERT_CHUNK_SIZE = 10


def session_scope():
    return _base_session_scope(
        statement_timeout_ms=settings.signal_decider_db_statement_timeout_ms,
        lock_timeout_ms=settings.signal_decider_db_lock_timeout_ms,
    )


def _iter_bulk_upsert_chunks(
    items: Sequence[dict[str, Any]],
    *,
    chunk_size: int | None = None,
) -> list[list[dict[str, Any]]]:
    if chunk_size is None:
        chunk_size = SIGNAL_DECIDER_BULK_UPSERT_CHUNK_SIZE
    if chunk_size < 1:
        raise ValueError('chunk_size must be >= 1')
    item_list = list(items)
    return [item_list[index : index + chunk_size] for index in range(0, len(item_list), chunk_size)]


def _iter_snapshot_atomic_bulk_upsert_chunks(
    items: Sequence[dict[str, Any]],
    *,
    chunk_size: int | None = None,
) -> list[list[dict[str, Any]]]:
    """Chunk snapshot-scoped rows without splitting a decision snapshot."""

    if chunk_size is None:
        chunk_size = SIGNAL_DECIDER_BULK_UPSERT_CHUNK_SIZE
    if chunk_size < 1:
        raise ValueError('chunk_size must be >= 1')
    grouped_items: dict[Any, list[dict[str, Any]]] = {}
    for item in items:
        grouped_items.setdefault(item.get('decision_snapshot_id'), []).append(item)
    chunks: list[list[dict[str, Any]]] = []
    current_chunk: list[dict[str, Any]] = []
    for snapshot_items in grouped_items.values():
        if current_chunk and len(current_chunk) + len(snapshot_items) > chunk_size:
            chunks.append(current_chunk)
            current_chunk = []
        current_chunk.extend(snapshot_items)
        if len(current_chunk) >= chunk_size:
            chunks.append(current_chunk)
            current_chunk = []
    if current_chunk:
        chunks.append(current_chunk)
    return chunks


DEFAULT_SIGNAL_DECIDER_REVIEW_PRIMARY_HORIZON = 5
DEFAULT_SIGNAL_DECIDER_REVIEW_HORIZONS: tuple[int, ...] = (1, 3, 5)
SIGNAL_DECIDER_REPLAY_REVIEW_VERSION = 'signal_decider_replay_review_v1'
SIGNAL_DECIDER_POLICY_STATUSES: tuple[str, ...] = ('draft', 'candidate', 'active', 'retired')
SIGNAL_DECIDER_POLICY_ACTIVATION_EVIDENCE_SCHEMA_VERSION = (
    'signal_decider_policy_activation_evidence_v1'
)
SIGNAL_DECIDER_REPLAY_SCHEMA_VERSION = DECIDER_REPLAY_SCHEMA_VERSION
SIGNAL_DECIDER_PROMOTION_COHORT_BASIS = 'fixed_horizon_counterfactual'
SIGNAL_DECIDER_EVALUATION_HORIZONS: tuple[int, ...] = (1, 3, 5, 10)
SIGNAL_DECIDER_ACTIONS: tuple[str, ...] = ('buy', 'wait', 'reject')
SHORT_TERM_DECIDER_ACTIONS: tuple[str, ...] = (
    'scalp_buy_candidate',
    'watch_for_trigger',
    'avoid_chase',
    'wait',
    'reject',
)
SIGNAL_DECIDER_GRADE_LABELS: tuple[str, ...] = (
    'good_buy',
    'bad_buy',
    'missed_opportunity_after_wait',
    'correct_wait',
    'missed_opportunity_after_reject',
    'correct_reject',
    'pending_horizon',
)
NEGATIVE_SIGNAL_DECIDER_GRADE_LABELS: tuple[str, ...] = (
    'bad_buy',
    'missed_opportunity_after_wait',
    'missed_opportunity_after_reject',
)
SIGNAL_DECIDER_EVALUATION_COVERAGE_REASONS: tuple[str, ...] = (
    'computed',
    'pending_maturity',
    'insufficient_price_data',
    'not_computed',
)
POLICY_VERSION_AUDIT_METADATA_KEYS: tuple[str, ...] = (
    'activation_history',
    'last_activation_note',
    'promotion_evidence',
    'retired_by_activation_of',
)
SIGNAL_DECIDER_REPLAY_PATH_MARKERS: tuple[str, ...] = (
    'pending',
    'target_hit',
    'stop_hit',
    'collision',
    'neither',
)
SIGNAL_DECIDER_REPLAY_INSIGHT_TAXONOMY: dict[str, dict[str, Any]] = {
    'evaluation_pending': {
        'code': 'evaluation_pending',
        'label': 'Replay pending',
        'label_key': 'signal_decider.review.evaluation_pending',
        'priority': 'medium',
        'decision_actions': list(SIGNAL_DECIDER_ACTIONS),
        'description': 'The requested replay horizon is not fully evaluated yet.',
        'outcome_tone': 'pending',
    },
    'buy_should_have_taken': {
        'code': 'buy_should_have_taken',
        'label': 'Buy held up',
        'label_key': 'signal_decider.review.buy_should_have_taken',
        'priority': 'low',
        'decision_actions': ['buy'],
        'description': 'The buy decision kept a constructive replay path on the requested horizon.',
        'outcome_tone': 'positive',
    },
    'buy_stopped_out': {
        'code': 'buy_stopped_out',
        'label': 'Buy stopped out',
        'label_key': 'signal_decider.review.buy_stopped_out',
        'priority': 'high',
        'decision_actions': ['buy'],
        'description': 'The replay path would have touched the stop before resolving favorably.',
        'outcome_tone': 'negative',
    },
    'buy_no_edge': {
        'code': 'buy_no_edge',
        'label': 'Buy had no edge',
        'label_key': 'signal_decider.review.buy_no_edge',
        'priority': 'medium',
        'decision_actions': ['buy'],
        'description': 'The buy decision finished without a convincing positive edge on the replay window.',
        'outcome_tone': 'negative',
    },
    'wait_correct': {
        'code': 'wait_correct',
        'label': 'Wait was correct',
        'label_key': 'signal_decider.review.wait_correct',
        'priority': 'low',
        'decision_actions': ['wait'],
        'description': 'The replay path did not justify entering on the requested horizon.',
        'outcome_tone': 'positive',
    },
    'wait_missed_opportunity': {
        'code': 'wait_missed_opportunity',
        'label': 'Wait missed opportunity',
        'label_key': 'signal_decider.review.wait_missed_opportunity',
        'priority': 'high',
        'decision_actions': ['wait'],
        'description': 'The replay path later justified a buy, so waiting was too conservative.',
        'outcome_tone': 'negative',
    },
    'reject_correct': {
        'code': 'reject_correct',
        'label': 'Reject was correct',
        'label_key': 'signal_decider.review.reject_correct',
        'priority': 'low',
        'decision_actions': ['reject'],
        'description': 'The rejected setup did not earn a later buy on the requested horizon.',
        'outcome_tone': 'positive',
    },
    'reject_too_conservative': {
        'code': 'reject_too_conservative',
        'label': 'Reject was too conservative',
        'label_key': 'signal_decider.review.reject_too_conservative',
        'priority': 'high',
        'decision_actions': ['reject'],
        'description': 'The rejected setup later showed a buyable replay path.',
        'outcome_tone': 'negative',
    },
    'ambiguous_target_stop_collision': {
        'code': 'ambiguous_target_stop_collision',
        'label': 'Ambiguous target/stop collision',
        'label_key': 'signal_decider.review.ambiguous_target_stop_collision',
        'priority': 'high',
        'decision_actions': list(SIGNAL_DECIDER_ACTIONS),
        'description': 'Target and stop were both touchable on the same replay session, so the path is ambiguous.',
        'outcome_tone': 'ambiguous',
    },
}


@dataclass(frozen=True)
class HorizonThreshold:
    good_return_pct: float
    opportunity_return_pct: float
    loss_return_pct: float


@dataclass(frozen=True)
class SignalDeciderEvaluationProfile:
    requested_version: str
    rule_set_version: str
    buy_severe_drawdown_multiplier: float = 1.5


@dataclass(frozen=True)
class SignalDeciderDecisionSnapshotRecord:
    id: int
    feedback_id: int | None
    market_date: date
    symbol: str
    agent_name: str
    agent_version: str | None
    decision_run_id: str | None
    feedback_received_at: datetime | None
    policy_version: str
    decision_action: str
    preferred_action: str
    next_day_open_action: str
    entry_price_basis: str
    target_price: int | None
    expected_return_pct: Decimal | float | None
    stop_loss_price: int | None
    suggested_holding_period: str | None
    confidence_score_10: Decimal | float | None
    conviction_score_10: Decimal | float | None
    thesis_summary: str
    supporting_evidence_payload: list | dict
    decision_risks_payload: list | dict
    invalidation_conditions_payload: list | dict
    data_quality_warnings_payload: list | dict
    specialist_disagreement_payload: list | dict
    traceability_payload: dict
    input_feature_snapshot_payload: dict
    request_payload: dict
    response_payload: dict
    response_summary_payload: dict
    created_at: datetime | None
    updated_at: datetime | None


SignalDeciderDecisionSnapshotRow = SignalDeciderDecisionSnapshot | SignalDeciderDecisionSnapshotRecord


HORIZON_THRESHOLDS: dict[int, HorizonThreshold] = {
    1: HorizonThreshold(good_return_pct=0.010, opportunity_return_pct=0.015, loss_return_pct=0.010),
    3: HorizonThreshold(good_return_pct=0.020, opportunity_return_pct=0.025, loss_return_pct=0.020),
    5: HorizonThreshold(good_return_pct=0.030, opportunity_return_pct=0.035, loss_return_pct=0.025),
    10: HorizonThreshold(good_return_pct=0.050, opportunity_return_pct=0.060, loss_return_pct=0.035),
}


def _normalize_market_date(value: str | date) -> date:
    if isinstance(value, date):
        return value
    return date.fromisoformat(value)


def _normalize_optional_symbol(value: str | None) -> str | None:
    if value is None:
        return None
    normalized = value.strip().upper()
    return normalized or None


def _normalize_optional_action_filter(value: str | None) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip().lower()
    if not normalized:
        return None
    if normalized not in SIGNAL_DECIDER_ACTIONS:
        raise ValueError(f'action must be one of {list(SIGNAL_DECIDER_ACTIONS)}')
    return normalized


def _normalize_optional_verdict(value: str | None) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip().lower()
    if not normalized:
        return None
    if normalized not in SIGNAL_DECIDER_GRADE_LABELS:
        raise ValueError(f'verdict must be one of {list(SIGNAL_DECIDER_GRADE_LABELS)}')
    return normalized


def _normalize_optional_policy_status(value: str | None) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip().lower()
    if not normalized:
        return None
    if normalized not in SIGNAL_DECIDER_POLICY_STATUSES:
        raise ValueError(f'status must be one of {list(SIGNAL_DECIDER_POLICY_STATUSES)}')
    return normalized


def _normalize_limit(limit: int | None, *, default: int) -> int:
    if limit is None:
        return default
    return max(1, limit)


def _normalize_horizons(horizons: Sequence[int] | None) -> list[int]:
    if not horizons:
        return list(SIGNAL_DECIDER_EVALUATION_HORIZONS)
    normalized = sorted({int(value) for value in horizons})
    invalid = [value for value in normalized if value not in SIGNAL_DECIDER_EVALUATION_HORIZONS]
    if invalid:
        raise ValueError(
            f'horizons must be drawn from {list(SIGNAL_DECIDER_EVALUATION_HORIZONS)}; got {invalid}'
        )
    return normalized


def _decision_snapshot_feedback_dedupe_key(row: SignalDeciderDecisionSnapshotRow) -> tuple[Any, ...]:
    feedback_id = getattr(row, 'feedback_id', None)
    if feedback_id is not None:
        return ('feedback', int(feedback_id))
    return (
        'fallback',
        getattr(row, 'market_date'),
        str(getattr(row, 'symbol')),
        str(getattr(row, 'agent_name')),
    )


_DECISION_SNAPSHOT_FINGERPRINT_EXCLUDED_FIELDS = frozenset(
    {'id', 'content_fingerprint', 'feedback_received_at', 'created_at', 'updated_at'}
)


def _canonical_fingerprint_value(value: Any) -> Any:
    if value is None or isinstance(value, (bool, str)):
        return value
    if isinstance(value, (int, float, Decimal)):
        decimal_value = Decimal(str(value))
        if not decimal_value.is_finite():
            raise ValueError('decision snapshot fingerprint values must be finite')
        return {'__number__': format(decimal_value.normalize(), 'f')}
    if isinstance(value, datetime):
        return {'__datetime__': value.isoformat()}
    if isinstance(value, date):
        return {'__date__': value.isoformat()}
    if isinstance(value, dict):
        return {
            str(key): _canonical_fingerprint_value(nested_value)
            for key, nested_value in sorted(value.items(), key=lambda item: str(item[0]))
        }
    if isinstance(value, (list, tuple)):
        return [_canonical_fingerprint_value(item) for item in value]
    raise ValueError(
        f'unsupported decision snapshot fingerprint value type: {type(value).__name__}'
    )


def _decision_snapshot_content_fingerprint(item: dict[str, Any]) -> str:
    fingerprint_payload = {
        str(key): _canonical_fingerprint_value(value)
        for key, value in item.items()
        if key not in _DECISION_SNAPSHOT_FINGERPRINT_EXCLUDED_FIELDS
    }
    encoded = json.dumps(
        fingerprint_payload,
        ensure_ascii=False,
        separators=(',', ':'),
        sort_keys=True,
    ).encode('utf-8')
    return hashlib.sha256(encoded).hexdigest()


def _dedupe_decision_snapshot_rows(
    rows: Sequence[SignalDeciderDecisionSnapshotRow],
) -> list[SignalDeciderDecisionSnapshotRow]:
    deduped: list[SignalDeciderDecisionSnapshotRow] = []
    seen_keys: set[tuple[Any, ...]] = set()
    for row in rows:
        dedupe_key = _decision_snapshot_feedback_dedupe_key(row)
        if dedupe_key in seen_keys:
            continue
        seen_keys.add(dedupe_key)
        deduped.append(row)
    return deduped


def _resolve_review_horizons(
    horizons: Sequence[int] | None,
    *,
    primary_horizon_days: int | None = None,
) -> tuple[list[int], int]:
    normalized_primary = (
        DEFAULT_SIGNAL_DECIDER_REVIEW_PRIMARY_HORIZON if primary_horizon_days is None else int(primary_horizon_days)
    )
    if normalized_primary not in SIGNAL_DECIDER_EVALUATION_HORIZONS:
        raise ValueError(
            f'primary_horizon_days must be drawn from {list(SIGNAL_DECIDER_EVALUATION_HORIZONS)}'
        )
    normalized_horizons = (
        list(DEFAULT_SIGNAL_DECIDER_REVIEW_HORIZONS)
        if not horizons
        else _normalize_horizons(horizons)
    )
    if normalized_primary not in normalized_horizons:
        normalized_horizons = sorted({*normalized_horizons, normalized_primary})
    return normalized_horizons, normalized_primary


def _resolve_calendar_month_window(month: str) -> tuple[str, date, date]:
    normalized = str(month or '').strip()
    if len(normalized) != 7 or normalized[4] != '-':
        raise ValueError('month must use YYYY-MM format')
    try:
        start_date = date.fromisoformat(f'{normalized}-01')
    except ValueError as exc:
        raise ValueError('month must use YYYY-MM format') from exc
    if start_date.month == 12:
        next_month = date(start_date.year + 1, 1, 1)
    else:
        next_month = date(start_date.year, start_date.month + 1, 1)
    end_date = next_month - timedelta(days=1)
    return normalized, start_date, end_date


def _resolve_market_date_window(
    *,
    market_date: str | date | None = None,
    market_date_from: str | date | None = None,
    market_date_to: str | date | None = None,
) -> tuple[date, date]:
    if market_date is not None:
        resolved = _normalize_market_date(market_date)
        return resolved, resolved
    if market_date_from is None and market_date_to is None:
        raise ValueError('market_date or market_date_from/market_date_to is required')
    resolved_from = _normalize_market_date(market_date_from or market_date_to)
    resolved_to = _normalize_market_date(market_date_to or market_date_from)
    if resolved_from > resolved_to:
        raise ValueError('market_date_from must be on or before market_date_to')
    return resolved_from, resolved_to


def _normalize_optional_text(value: str | None, *, default: str | None = None, max_length: int | None = None) -> str | None:
    normalized = str(value or '').strip()
    if normalized and max_length is not None and max_length > 0:
        return normalized[:max_length]
    if normalized:
        return normalized
    return default


def _normalize_optional_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        normalized = value.strip()
        if not normalized:
            return None
        if normalized.endswith('Z'):
            normalized = normalized[:-1] + '+00:00'
        return datetime.fromisoformat(normalized)
    return None


def _normalize_action(value: Any) -> str:
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in {'buy', 'wait', 'reject'}:
            return normalized
    return 'wait'


def _normalize_short_term_action(value: Any) -> str:
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in SHORT_TERM_DECIDER_ACTIONS:
            return normalized
    return 'wait'


def _short_term_generic_action(tactical_action: str) -> str:
    return short_term_tactical_action_to_decision_action(tactical_action) or 'wait'


def _to_int(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, Decimal):
        return int(value)
    if isinstance(value, float):
        return int(round(value))
    if isinstance(value, str):
        try:
            return int(float(value.strip()))
        except ValueError:
            return None
    return None


def _bar_has_complete_ohlc(bar: dict[str, Any]) -> bool:
    open_price = _to_int(bar.get('open_price'))
    high_price = _to_int(bar.get('high_price'))
    low_price = _to_int(bar.get('low_price'))
    close_price = _to_int(bar.get('close_price'))
    return all(
        value is not None and value > 0
        for value in (open_price, high_price, low_price, close_price)
    )


def _normalize_text_list(value: Any) -> list[str]:
    if isinstance(value, str):
        normalized = value.strip()
        return [normalized] if normalized else []
    if not isinstance(value, list):
        return []
    items: list[str] = []
    seen: set[str] = set()
    for item in value:
        if item is None:
            continue
        normalized = str(item).strip()
        if not normalized or normalized in seen:
            continue
        seen.add(normalized)
        items.append(normalized)
    return items


def _pre_decider_enrichment_context_from_payload(context_payload: dict[str, Any] | None) -> dict[str, Any]:
    payload = _maybe_dict(context_payload)
    pre_decider = _maybe_dict(payload.get('pre_decider_enrichment_context'))
    if pre_decider:
        return pre_decider
    return _maybe_dict(_maybe_dict(payload.get('symbol_day_context')).get('pre_decider_enrichment_context'))


def _pre_decider_warning_category(warning: str) -> str | None:
    text = warning.lower()
    if any(
        token in text
        for token in (
            'quote',
            'orderbook',
            'order book',
            'bid/ask',
            'bid ask',
            'spread',
            'realtime',
            'real-time',
            '호가',
            '스프레드',
            '실시간',
        )
    ):
        return 'quote_orderbook_snapshot'
    if any(
        token in text
        for token in (
            'turnover',
            'trading value',
            'raw trade value',
            'raw trading value',
            'price x volume',
            'price×volume',
            '거래대금',
        )
    ):
        return 'trading_value'
    if any(token in text for token in ('investor flow', 'net buy', 'net sell', 'foreign', 'institution', '수급', '투자자')):
        return 'investor_flow'
    if any(token in text for token in ('short sell', 'short-selling', 'short selling', 'short interest', '공매도')):
        return 'short_selling'
    if any(token in text for token in ('sector peer', 'sector', 'peer', '업종', '섹터', '피어')):
        return 'sector_peer'
    return None


def _resolved_pre_decider_warning_categories(context_payload: dict[str, Any] | None) -> dict[str, dict[str, Any]]:
    pre_decider = _pre_decider_enrichment_context_from_payload(context_payload)
    if not pre_decider:
        return {}

    resolved: dict[str, dict[str, Any]] = {}
    quote_snapshot = _maybe_dict(pre_decider.get('quote_orderbook_snapshot'))
    quote_status = str(quote_snapshot.get('status') or '').strip().lower()
    if quote_status in {'available', 'partial', 'stale_eod', 'not_applicable'}:
        resolved['quote_orderbook_snapshot'] = {
            'status': quote_status,
            'reason': quote_snapshot.get('reason'),
            'snapshot_type': quote_snapshot.get('snapshot_type'),
        }

    trading_value = _maybe_dict(pre_decider.get('trading_value'))
    trading_value_source = str(trading_value.get('source') or '').strip().lower()
    if trading_value_source == 'raw':
        resolved['trading_value'] = {
            'status': trading_value.get('status'),
            'source': trading_value_source,
            'source_detail': trading_value.get('source_detail'),
        }

    flow_context = _maybe_dict(pre_decider.get('flow_short_sector_context'))
    for category, key in (
        ('investor_flow', 'investor_flow'),
        ('short_selling', 'short_selling'),
        ('sector_peer', 'sector_peers'),
    ):
        block = _maybe_dict(flow_context.get(key))
        block_status = str(block.get('status') or '').strip().lower()
        if block_status in {'available', 'partial'}:
            resolved[category] = {
                'status': block_status,
                'source_status': block.get('source_status'),
            }
    return resolved


def _filter_pre_decider_resolved_data_quality_warnings(
    warnings: Any,
    context_payload: dict[str, Any] | None,
) -> tuple[list[str], list[dict[str, Any]]]:
    normalized_warnings = _normalize_text_list(warnings)
    resolved_categories = _resolved_pre_decider_warning_categories(context_payload)
    if not normalized_warnings or not resolved_categories:
        return normalized_warnings, []

    filtered: list[str] = []
    resolved_warnings: list[dict[str, Any]] = []
    for warning in normalized_warnings:
        category = _pre_decider_warning_category(warning)
        if category is not None and category in resolved_categories:
            resolved_warnings.append(
                {
                    'warning': warning,
                    'category': category,
                    'resolution': resolved_categories[category],
                }
            )
            continue
        filtered.append(warning)
    return filtered, resolved_warnings


def _attach_pre_decider_warning_resolution(
    *,
    request_payload: dict[str, Any],
    resolved_warnings: list[dict[str, Any]],
) -> dict[str, Any]:
    if not resolved_warnings:
        return request_payload
    existing = _maybe_dict(request_payload.get('pre_decider_warning_resolution'))
    return {
        **request_payload,
        'pre_decider_warning_resolution': {
            **existing,
            'schema_version': 'pre_decider_warning_resolution_v1',
            'resolved_warnings': [
                *list(existing.get('resolved_warnings') or []),
                *resolved_warnings,
            ],
        },
    }


def _maybe_dict(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    return {}


def _decision_delta_details_key(agent_name: str) -> str | None:
    if agent_name == SIGNAL_DECIDER_AGENT_NAME:
        return 'decision_support'
    if agent_name == SHORT_TERM_DECIDER_AGENT_NAME:
        return 'tactical_decision_support'
    return None


def _attach_decision_delta_to_payload(
    *,
    agent_name: str,
    payload: dict[str, Any],
    decision_delta: dict[str, Any],
) -> dict[str, Any]:
    if not isinstance(payload, dict):
        payload = {}
    details = _maybe_dict(payload.get('details'))
    details_key = _decision_delta_details_key(agent_name)
    if details_key is None:
        return {
            **payload,
            'decision_delta': decision_delta,
        }
    details_block = _maybe_dict(details.get(details_key))
    return {
        **payload,
        'decision_delta': decision_delta,
        'details': {
            **details,
            details_key: {
                **details_block,
                'decision_delta': decision_delta,
            },
        },
    }


def _merge_policy_metadata_preserving_audit(
    *,
    metadata_payload: Any,
    existing_metadata_payload: Any,
) -> dict[str, Any]:
    merged_metadata = dict(_maybe_dict(metadata_payload))
    existing_metadata = _maybe_dict(existing_metadata_payload)
    for key in POLICY_VERSION_AUDIT_METADATA_KEYS:
        if key in existing_metadata:
            merged_metadata[key] = existing_metadata[key]
    return merged_metadata


def _promotion_decimal(value: Any, *, field: str) -> Decimal:
    if value is None or isinstance(value, bool):
        raise ValueError(f'replay_evidence {field} must be a finite number')
    try:
        resolved = Decimal(str(value))
    except (ArithmeticError, ValueError) as exc:
        raise ValueError(f'replay_evidence {field} must be a finite number') from exc
    if not resolved.is_finite():
        raise ValueError(f'replay_evidence {field} must be a finite number')
    return resolved


def _candidate_replay_rule_config(
    *,
    policy_version: str,
    candidate_kind: str,
    feature_key: Any,
    feature_value: Any,
) -> dict[str, Any] | None:
    if candidate_kind != 'tighten_buy_gate':
        return None
    normalized_feature_key = str(feature_key or '').strip()
    if not normalized_feature_key:
        raise ValueError('candidate policy feature gate key is required')
    replay_feature_value = (
        True
        if feature_value == 'true'
        else False
        if feature_value == 'false'
        else feature_value
    )
    return {
        'schema_version': DECIDER_REPLAY_RULE_CONFIG_SCHEMA_VERSION,
        'candidate_policy_version': policy_version,
        'rules': [
            {
                'name': 'candidate_policy_rule',
                'predicates': [
                    {
                        'type': 'field',
                        'field': normalized_feature_key,
                        'op': '==',
                        'value': replay_feature_value,
                    }
                ],
            }
        ],
    }


def _policy_promotion_replay_contract(
    *,
    policy_version: str,
    target: dict[str, Any],
) -> dict[str, Any]:
    rule_bundle = _maybe_dict(target.get('rule_bundle'))
    candidate_kind = str(rule_bundle.get('candidate_kind') or '').strip()
    if candidate_kind in {'relax_wait_gate', 'relax_reject_gate'}:
        raise ValueError(
            f'{candidate_kind} activation requires a dedicated counterfactual replay implementation'
        )
    if candidate_kind != 'tighten_buy_gate':
        raise ValueError('candidate policy kind is not supported for activation')

    proposed_changes = rule_bundle.get('proposed_changes')
    if not isinstance(proposed_changes, list) or len(proposed_changes) != 1:
        raise ValueError('candidate policy must contain exactly one proposed feature gate')
    proposed_change = _maybe_dict(proposed_changes[0])
    if proposed_change.get('change_type') != candidate_kind:
        raise ValueError('candidate policy proposed change does not match its candidate kind')
    feature_gate = _maybe_dict(proposed_change.get('feature_gate'))
    expected_rule_config = _candidate_replay_rule_config(
        policy_version=policy_version,
        candidate_kind=candidate_kind,
        feature_key=feature_gate.get('key'),
        feature_value=feature_gate.get('value'),
    )

    replay_contract = _maybe_dict(rule_bundle.get('replay_contract'))
    if not replay_contract:
        raise ValueError('candidate policy rule bundle is missing its replay contract')
    if _canonical_fingerprint_value(replay_contract.get('rule_config')) != (
        _canonical_fingerprint_value(expected_rule_config)
    ):
        raise ValueError('candidate policy replay rule does not match its proposed feature gate')
    if replay_contract.get('agent_name') != SIGNAL_DECIDER_AGENT_NAME:
        raise ValueError('candidate policy replay contract must target signal-decider')

    base_policy_version = str(rule_bundle.get('base_policy_version') or '').strip()
    if not base_policy_version:
        raise ValueError('candidate policy rule bundle is missing its base policy version')
    if str(target.get('parent_policy_version') or '').strip() != base_policy_version:
        raise ValueError('candidate policy base version conflicts with its parent policy version')
    contract_policy_versions = replay_contract.get('policy_versions')
    if (
        not isinstance(contract_policy_versions, list)
        or [str(value).strip() for value in contract_policy_versions] != [base_policy_version]
    ):
        raise ValueError('candidate policy replay contract must target only its base policy version')

    evaluation_summary = _maybe_dict(_maybe_dict(target.get('metadata')).get('evaluation_summary'))
    required_fields = ('market_date_from', 'market_date_to', 'horizon_days', 'symbols')
    missing_fields = [field for field in required_fields if field not in evaluation_summary]
    if missing_fields:
        raise ValueError(
            'candidate policy metadata is missing replay binding fields: '
            + ', '.join(missing_fields)
        )
    market_date_from = _normalize_market_date(evaluation_summary['market_date_from'])
    market_date_to = _normalize_market_date(evaluation_summary['market_date_to'])
    if market_date_from > market_date_to:
        raise ValueError('candidate policy replay window is invalid')
    if isinstance(evaluation_summary.get('horizon_days'), bool):
        raise ValueError('candidate policy replay horizon_days must be a positive integer')
    horizon_days = int(evaluation_summary['horizon_days'])
    if horizon_days < 1:
        raise ValueError('candidate policy replay horizon_days must be a positive integer')
    if not isinstance(evaluation_summary.get('symbols'), list):
        raise ValueError('candidate policy replay symbols must be a list')
    symbols = _normalize_symbols(evaluation_summary['symbols'])

    market_date_window = _maybe_dict(rule_bundle.get('market_date_window'))
    if (
        str(market_date_window.get('from') or '') != market_date_from.isoformat()
        or str(market_date_window.get('to') or '') != market_date_to.isoformat()
        or int(rule_bundle.get('primary_horizon_days') or 0) != horizon_days
    ):
        raise ValueError('candidate policy rule bundle conflicts with its evaluation window')
    if (
        str(replay_contract.get('market_date_from') or '') != market_date_from.isoformat()
        or str(replay_contract.get('market_date_to') or '') != market_date_to.isoformat()
        or replay_contract.get('horizon_days') != horizon_days
    ):
        raise ValueError('candidate policy replay contract conflicts with its evaluation window')
    if not isinstance(replay_contract.get('symbols'), list):
        raise ValueError('candidate policy replay contract symbols must be a list')
    if _normalize_symbols(replay_contract['symbols']) != symbols:
        raise ValueError('candidate policy replay contract conflicts with its symbol cohort')

    cost_assumptions = _maybe_dict(replay_contract.get('cost_assumptions'))
    fee_bps = _promotion_decimal(
        cost_assumptions.get('fee_bps'),
        field='candidate.rule_bundle.replay_contract.cost_assumptions.fee_bps',
    )
    slippage_bps = _promotion_decimal(
        cost_assumptions.get('slippage_bps'),
        field='candidate.rule_bundle.replay_contract.cost_assumptions.slippage_bps',
    )
    notional_krw = _promotion_decimal(
        cost_assumptions.get('notional_krw'),
        field='candidate.rule_bundle.replay_contract.cost_assumptions.notional_krw',
    )
    if fee_bps < MIN_PROMOTION_FEE_BPS or slippage_bps < MIN_PROMOTION_SLIPPAGE_BPS:
        raise ValueError('candidate policy replay contract cost assumptions are below safety minimums')
    if notional_krw <= 0:
        raise ValueError('candidate policy replay contract notional_krw must be positive')
    top_examples_limit = replay_contract.get('top_examples_limit')
    if isinstance(top_examples_limit, bool) or not isinstance(top_examples_limit, int):
        raise ValueError('candidate policy replay contract top_examples_limit must be an integer')
    if top_examples_limit < 0:
        raise ValueError('candidate policy replay contract top_examples_limit must be non-negative')

    return {
        'market_date_from': market_date_from.isoformat(),
        'market_date_to': market_date_to.isoformat(),
        'agent_name': SIGNAL_DECIDER_AGENT_NAME,
        'symbols': symbols,
        'policy_versions': [base_policy_version],
        'horizon_days': horizon_days,
        'rule_config': expected_rule_config,
        'fee_bps': fee_bps,
        'slippage_bps': slippage_bps,
        'notional_krw': notional_krw,
        'top_examples_limit': top_examples_limit,
    }


def _validate_policy_promotion_evidence(
    *,
    policy_version: str,
    target: dict[str, Any],
    replay_evidence: dict[str, Any] | None,
    replay_contract: dict[str, Any],
    server_replay_artifact: dict[str, Any],
    validated_at: datetime,
) -> dict[str, Any]:
    if not isinstance(replay_evidence, dict):
        raise ValueError('candidate policy activation requires replay_evidence')
    if replay_evidence.get('schema_version') != SIGNAL_DECIDER_POLICY_ACTIVATION_EVIDENCE_SCHEMA_VERSION:
        raise ValueError(
            'replay_evidence.schema_version must be '
            f'{SIGNAL_DECIDER_POLICY_ACTIVATION_EVIDENCE_SCHEMA_VERSION}'
        )
    if replay_evidence.get('candidate_policy_version') != policy_version:
        raise ValueError('replay_evidence candidate_policy_version must match the target policy')
    source_candidate_version = target.get('source_candidate_version')
    if source_candidate_version and source_candidate_version != policy_version:
        raise ValueError('candidate policy source version does not match the target policy')

    replay_artifact = replay_evidence.get('replay_artifact')
    if not isinstance(replay_artifact, dict):
        raise ValueError('replay_evidence.replay_artifact must be an object')
    if replay_artifact.get('schema_version') != SIGNAL_DECIDER_REPLAY_SCHEMA_VERSION:
        raise ValueError(
            f'replay artifact schema_version must be {SIGNAL_DECIDER_REPLAY_SCHEMA_VERSION}'
        )

    replay_request = replay_artifact.get('request')
    replay_metadata = replay_artifact.get('metadata')
    replay_summary = replay_artifact.get('summary')
    if not isinstance(replay_request, dict):
        raise ValueError('replay artifact request must be an object')
    if not isinstance(replay_metadata, dict):
        raise ValueError('replay artifact metadata must be an object')
    if not isinstance(replay_summary, dict):
        raise ValueError('replay artifact summary must be an object')

    for field in ('market_date_from', 'market_date_to'):
        if str(replay_request.get(field) or '') != replay_contract[field]:
            raise ValueError(f'replay artifact {field} does not match candidate replay contract')
    if _promotion_decimal(
        replay_request.get('horizon_days'),
        field='replay_artifact.request.horizon_days',
    ) != Decimal(replay_contract['horizon_days']):
        raise ValueError('replay artifact horizon_days does not match candidate replay contract')
    if replay_request.get('agent_name') != replay_contract['agent_name']:
        raise ValueError('replay artifact agent_name does not match candidate replay contract')
    if not isinstance(replay_request.get('symbols'), list):
        raise ValueError('replay artifact request.symbols must be a list')
    if _normalize_symbols(replay_request['symbols']) != replay_contract['symbols']:
        raise ValueError('replay artifact symbols do not match candidate replay contract')
    if not isinstance(replay_request.get('policy_versions'), list):
        raise ValueError('replay artifact request.policy_versions must be a list')
    if replay_request['policy_versions'] != replay_contract['policy_versions']:
        raise ValueError('replay artifact policy versions do not match candidate replay contract')
    if replay_request.get('top_examples_limit') != replay_contract['top_examples_limit']:
        raise ValueError('replay artifact top_examples_limit does not match candidate replay contract')

    rule_config = replay_request.get('rule_config')
    if _canonical_fingerprint_value(rule_config) != _canonical_fingerprint_value(
        replay_contract['rule_config']
    ):
        raise ValueError('replay artifact rule_config does not match candidate replay contract')

    cost_assumptions = replay_request.get('cost_assumptions')
    if not isinstance(cost_assumptions, dict):
        raise ValueError('replay artifact cost_assumptions must be an object')
    fee_bps = _promotion_decimal(
        cost_assumptions.get('fee_bps'),
        field='replay_artifact.request.cost_assumptions.fee_bps',
    )
    slippage_bps = _promotion_decimal(
        cost_assumptions.get('slippage_bps'),
        field='replay_artifact.request.cost_assumptions.slippage_bps',
    )
    notional_krw = _promotion_decimal(
        cost_assumptions.get('notional_krw'),
        field='replay_artifact.request.cost_assumptions.notional_krw',
    )
    if (
        fee_bps != replay_contract['fee_bps']
        or slippage_bps != replay_contract['slippage_bps']
        or notional_krw != replay_contract['notional_krw']
    ):
        raise ValueError('replay artifact costs do not match candidate replay contract')

    if not isinstance(server_replay_artifact, dict):
        raise ValueError('server replay did not produce an artifact')
    if _canonical_fingerprint_value(replay_artifact) != _canonical_fingerprint_value(
        server_replay_artifact
    ):
        raise ValueError('replay artifact does not match the server-recomputed artifact')

    promotion_cost_gate = replay_metadata.get('promotion_cost_gate')
    if not isinstance(promotion_cost_gate, dict):
        raise ValueError('replay artifact promotion_cost_gate must be an object')
    if promotion_cost_gate.get('eligible') is not True or promotion_cost_gate.get('status') != 'passed':
        raise ValueError('replay artifact promotion cost gate did not pass')
    minimum_assumptions = promotion_cost_gate.get('minimum_assumptions')
    effective_assumptions = promotion_cost_gate.get('effective_assumptions')
    if not isinstance(minimum_assumptions, dict) or not isinstance(effective_assumptions, dict):
        raise ValueError('replay artifact promotion cost gate must disclose minimum and effective assumptions')
    if (
        _promotion_decimal(
            minimum_assumptions.get('fee_bps'),
            field='replay_artifact.metadata.promotion_cost_gate.minimum_assumptions.fee_bps',
        )
        != MIN_PROMOTION_FEE_BPS
        or _promotion_decimal(
            minimum_assumptions.get('slippage_bps'),
            field=(
                'replay_artifact.metadata.promotion_cost_gate.minimum_assumptions.'
                'slippage_bps'
            ),
        )
        != MIN_PROMOTION_SLIPPAGE_BPS
    ):
        raise ValueError('replay artifact promotion cost minimums do not match the active safety gate')
    if (
        _promotion_decimal(
            effective_assumptions.get('fee_bps'),
            field='replay_artifact.metadata.promotion_cost_gate.effective_assumptions.fee_bps',
        )
        != fee_bps
        or _promotion_decimal(
            effective_assumptions.get('slippage_bps'),
            field=(
                'replay_artifact.metadata.promotion_cost_gate.effective_assumptions.'
                'slippage_bps'
            ),
        )
        != slippage_bps
    ):
        raise ValueError('replay artifact promotion cost gate conflicts with its request assumptions')
    if replay_metadata.get('profitability_basis') != 'estimated_net':
        raise ValueError('replay artifact profitability_basis must be estimated_net')
    if replay_metadata.get('promotion_metrics_basis') != 'estimated_net':
        raise ValueError('replay artifact promotion_metrics_basis must be estimated_net')
    if replay_metadata.get('promotion_cohort_basis') != SIGNAL_DECIDER_PROMOTION_COHORT_BASIS:
        raise ValueError('replay artifact promotion cohort must be fixed-horizon counterfactual')

    coverage = replay_summary.get('coverage')
    if not isinstance(coverage, dict):
        raise ValueError('replay artifact summary.coverage must be an object')
    if coverage.get('cohort_basis') != SIGNAL_DECIDER_PROMOTION_COHORT_BASIS:
        raise ValueError('replay artifact coverage cohort must be fixed-horizon counterfactual')
    economic_cohort_count = _promotion_decimal(
        coverage.get('economic_cohort_count'),
        field='replay_artifact.summary.coverage.economic_cohort_count',
    )
    source_decision_count = _promotion_decimal(
        coverage.get('source_decision_count'),
        field='replay_artifact.summary.coverage.source_decision_count',
    )
    baseline_trade_count = _promotion_decimal(
        replay_summary.get('baseline_trade_count'),
        field='replay_artifact.summary.baseline_trade_count',
    )
    candidate_trade_count = _promotion_decimal(
        replay_summary.get('candidate_trade_count'),
        field='replay_artifact.summary.candidate_trade_count',
    )
    censored_or_excluded_count = _promotion_decimal(
        coverage.get('censored_or_excluded_count'),
        field='replay_artifact.summary.coverage.censored_or_excluded_count',
    )
    count_values = (
        economic_cohort_count,
        source_decision_count,
        baseline_trade_count,
        candidate_trade_count,
        censored_or_excluded_count,
    )
    if any(value != value.to_integral_value() for value in count_values):
        raise ValueError('replay artifact cohort and trade counts must be integers')
    if economic_cohort_count <= 0 or source_decision_count < economic_cohort_count:
        raise ValueError('replay artifact must contain a non-empty, internally valid economic cohort')
    if censored_or_excluded_count != source_decision_count - economic_cohort_count:
        raise ValueError('replay artifact censored count conflicts with its cohort counts')
    if baseline_trade_count != economic_cohort_count:
        raise ValueError('replay artifact baseline count must equal its economic cohort count')
    if candidate_trade_count < 0 or candidate_trade_count > baseline_trade_count:
        raise ValueError('replay artifact candidate trade count is invalid')
    skipped_buys = _promotion_decimal(
        replay_summary.get('skipped_buys'),
        field='replay_artifact.summary.skipped_buys',
    )
    if skipped_buys != skipped_buys.to_integral_value() or skipped_buys < 0:
        raise ValueError('replay artifact skipped_buys must be a non-negative integer')
    if skipped_buys != baseline_trade_count - candidate_trade_count:
        raise ValueError('replay artifact skipped count conflicts with its trade counts')

    promotion_metrics = replay_summary.get('promotion_metrics')
    baseline_metrics = replay_summary.get('baseline')
    candidate_metrics = replay_summary.get('candidate')
    if not isinstance(promotion_metrics, dict) or promotion_metrics.get('basis') != 'estimated_net':
        raise ValueError('replay artifact promotion_metrics must use estimated_net')
    if not isinstance(baseline_metrics, dict) or not isinstance(candidate_metrics, dict):
        raise ValueError('replay artifact baseline and candidate metrics must be objects')
    promotion_net_delta = _promotion_decimal(
        promotion_metrics.get('estimated_net_pnl_delta_krw'),
        field='replay_artifact.summary.promotion_metrics.estimated_net_pnl_delta_krw',
    )
    headline_net_delta = _promotion_decimal(
        replay_summary.get('estimated_net_pnl_delta_krw'),
        field='replay_artifact.summary.estimated_net_pnl_delta_krw',
    )
    baseline_net_pnl = _promotion_decimal(
        baseline_metrics.get('estimated_net_pnl_krw'),
        field='replay_artifact.summary.baseline.estimated_net_pnl_krw',
    )
    candidate_net_pnl = _promotion_decimal(
        candidate_metrics.get('estimated_net_pnl_krw'),
        field='replay_artifact.summary.candidate.estimated_net_pnl_krw',
    )
    if promotion_net_delta != headline_net_delta:
        raise ValueError('replay artifact net promotion delta conflicts with its headline delta')
    if candidate_net_pnl - baseline_net_pnl != promotion_net_delta:
        raise ValueError('replay artifact net promotion delta conflicts with its metric totals')
    if promotion_net_delta <= 0:
        raise ValueError('candidate policy activation requires a positive estimated-net replay delta')

    artifact_sha256 = hashlib.sha256(
        json.dumps(
            _canonical_fingerprint_value(replay_artifact),
            ensure_ascii=False,
            separators=(',', ':'),
            sort_keys=True,
        ).encode('utf-8')
    ).hexdigest()
    declared_sha256 = replay_evidence.get('replay_artifact_sha256')
    if declared_sha256 is not None and declared_sha256 != artifact_sha256:
        raise ValueError('replay_evidence replay_artifact_sha256 does not match the artifact')

    return {
        'schema_version': SIGNAL_DECIDER_POLICY_ACTIVATION_EVIDENCE_SCHEMA_VERSION,
        'validation_status': 'passed',
        'validation_source': 'server_recomputed_replay',
        'validated_at': validated_at.isoformat(),
        'candidate_policy_version': policy_version,
        'replay_artifact_sha256': artifact_sha256,
        'replay_schema_version': SIGNAL_DECIDER_REPLAY_SCHEMA_VERSION,
        'replay_request': {
            'market_date_from': replay_request['market_date_from'],
            'market_date_to': replay_request['market_date_to'],
            'agent_name': replay_request['agent_name'],
            'symbols': list(replay_request['symbols']),
            'policy_versions': list(replay_request['policy_versions']),
            'horizon_days': replay_request['horizon_days'],
            'rule_config': dict(rule_config),
            'cost_assumptions': dict(cost_assumptions),
            'top_examples_limit': replay_request['top_examples_limit'],
        },
        'cohort_basis': SIGNAL_DECIDER_PROMOTION_COHORT_BASIS,
        'coverage': dict(coverage),
        'promotion_metrics': dict(promotion_metrics),
    }


def _signal_score_bucket(score: float | None) -> str | None:
    if score is None:
        return None
    if score >= 70:
        return 'high'
    if score >= 40:
        return 'medium'
    if score <= -70:
        return 'strong_negative'
    if score <= -40:
        return 'negative'
    return 'low'


def _signal_count_bucket(count: int | None) -> str | None:
    if count is None:
        return None
    if count >= 3:
        return '3plus'
    if count >= 2:
        return '2'
    if count >= 1:
        return '1'
    return '0'


def build_signal_decider_feature_snapshot(
    *,
    symbol_day_context: dict[str, Any] | None,
    feedback_payload: dict[str, Any] | None = None,
    score_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    context = _maybe_dict(symbol_day_context)
    feedback = _maybe_dict(feedback_payload)
    technical = _maybe_dict(context.get('technical_snapshot'))
    action_summary = _maybe_dict(context.get('action_summary'))
    signal_features = _maybe_dict(context.get('signal_features'))
    price_context = _maybe_dict(context.get('price_context'))
    scores = _maybe_dict(score_context) or _maybe_dict(context.get('scores'))
    decision_support = _maybe_dict(_maybe_dict(feedback.get('details')).get('decision_support'))
    signal_score = _to_float(action_summary.get('signal_score'))
    signal_count = _to_int(signal_features.get('signal_count'))
    supporting_evidence = _normalize_text_list(
        feedback.get('supporting_evidence') or decision_support.get('supporting_evidence')
    )
    decision_risks = _normalize_text_list(
        feedback.get('decision_risks') or decision_support.get('decision_risks')
    )
    data_warnings = _normalize_text_list(
        feedback.get('data_quality_warnings') or decision_support.get('data_quality_warnings')
    )
    disagreement = _normalize_text_list(
        feedback.get('specialist_disagreement') or decision_support.get('specialist_disagreement')
    )
    return {
        'technical': {
            'trend_state': technical.get('trend_state'),
            'ma_alignment': technical.get('ma_alignment'),
            'breakout_20d': bool(technical.get('breakout_20d')) if technical.get('breakout_20d') is not None else None,
            'breakdown_20d': bool(technical.get('breakdown_20d')) if technical.get('breakdown_20d') is not None else None,
            'return_5d': _to_float(technical.get('return_5d')),
            'return_20d': _to_float(technical.get('return_20d')),
            'volume_ratio_20d': _to_float(technical.get('volume_ratio_20d')),
            'atr_pct_14': _to_float(technical.get('atr_pct_14')),
        },
        'action_summary': {
            'action_label': action_summary.get('action_label'),
            'bias_direction': action_summary.get('bias_direction'),
            'signal_score': signal_score,
            'signal_score_bucket': _signal_score_bucket(signal_score),
            'confidence_tier': action_summary.get('confidence_tier'),
            'risk_tier': action_summary.get('risk_tier'),
        },
        'signal_features': {
            'signal_count': signal_count,
            'signal_count_bucket': _signal_count_bucket(signal_count),
            'volume_power_rank': _to_int(signal_features.get('volume_power_rank')),
            'overtime_volume_rank': _to_int(signal_features.get('overtime_volume_rank')),
            'overtime_fluctuation_rank': _to_int(signal_features.get('overtime_fluctuation_rank')),
            'row_kind': _normalize_optional_text(signal_features.get('row_kind')),
            'has_owned_fallback_features': bool(
                _maybe_dict(signal_features.get('provenance')).get('fallback_groups_present')
            ),
        },
        'price_context': {
            'close_location_ratio': _to_float(price_context.get('close_location_ratio')),
            'gap_vs_prev_close_pct': _to_float(price_context.get('gap_vs_prev_close_pct')),
            'range_pct': _to_float(price_context.get('range_pct')),
        },
        'scores': scores,
        'meta': {
            'supporting_evidence_count': len(supporting_evidence),
            'decision_risk_count': len(decision_risks),
            'data_warning_count': len(data_warnings),
            'disagreement_count': len(disagreement),
            'has_data_warnings': bool(data_warnings),
            'has_disagreement': bool(disagreement),
            'has_score_context': bool(scores),
        },
    }


def _build_feature_flags(feature_snapshot: dict[str, Any]) -> list[tuple[str, str]]:
    technical = _maybe_dict(feature_snapshot.get('technical'))
    action_summary = _maybe_dict(feature_snapshot.get('action_summary'))
    signal_features = _maybe_dict(feature_snapshot.get('signal_features'))
    meta = _maybe_dict(feature_snapshot.get('meta'))
    flags: list[tuple[str, str]] = []
    for key in ('trend_state', 'ma_alignment'):
        value = _normalize_optional_text(technical.get(key))
        if value:
            flags.append((f'technical.{key}', value))
    if technical.get('breakout_20d') is True:
        flags.append(('technical.breakout_20d', 'true'))
    if technical.get('breakdown_20d') is True:
        flags.append(('technical.breakdown_20d', 'true'))
    for key in ('action_label', 'confidence_tier', 'risk_tier', 'signal_score_bucket'):
        value = _normalize_optional_text(action_summary.get(key))
        if value:
            flags.append((f'action_summary.{key}', value))
    signal_count_bucket = _normalize_optional_text(signal_features.get('signal_count_bucket'))
    if signal_count_bucket:
        flags.append(('signal_features.signal_count_bucket', signal_count_bucket))
    if meta.get('has_data_warnings') is True:
        flags.append(('meta.has_data_warnings', 'true'))
    if meta.get('has_disagreement') is True:
        flags.append(('meta.has_disagreement', 'true'))
    return flags


def _policy_version_from_payloads(
    *,
    summary_payload: dict[str, Any],
    feedback_payload: dict[str, Any],
    context_payload: dict[str, Any] | None,
    default_policy_version: str | None = None,
) -> str:
    context = _maybe_dict(context_payload)
    policy_info = _maybe_dict(context.get('signal_decider_policy'))
    trace_info = _maybe_dict(context.get('signal_decider_trace'))
    return (
        _normalize_optional_text(feedback_payload.get('policy_version'))
        or _normalize_optional_text(summary_payload.get('policy_version'))
        or _normalize_optional_text(policy_info.get('current_version'))
        or _normalize_optional_text(trace_info.get('policy_version'))
        or default_policy_version
        or DEFAULT_SIGNAL_DECIDER_POLICY_VERSION
    )


def build_signal_decider_traceability_snapshot(
    *,
    agent_name: str,
    agent_version: str | None,
    feedback_id: int | None,
    decision_run_id: str | None,
    market_date: date,
    symbol: str,
    policy_version: str,
    decision_action: str,
    thesis_summary: str,
    wait_reason: dict[str, Any] | None,
    summary_payload: dict[str, Any],
    feedback_payload: dict[str, Any],
    context_payload: dict[str, Any] | None,
    feature_snapshot: dict[str, Any],
) -> dict[str, Any]:
    context = _maybe_dict(context_payload)
    raw_traceability = _maybe_dict(feedback_payload.get('traceability'))
    decision_support = _maybe_dict(_maybe_dict(feedback_payload.get('details')).get('decision_support'))
    policy_payload = _maybe_dict(context.get('signal_decider_policy'))
    orchestration = _maybe_dict(context.get('orchestration'))
    decision_support_constraints = _maybe_dict(context.get('decision_support_constraints'))
    upstream_traceability = _maybe_dict(context.get('upstream_traceability'))
    upstream_summaries = _maybe_dict(context.get('upstream_summaries'))
    supporting_evidence = _normalize_text_list(
        feedback_payload.get('supporting_evidence') or decision_support.get('supporting_evidence')
    )
    decision_risks = _normalize_text_list(
        feedback_payload.get('decision_risks') or decision_support.get('decision_risks')
    )
    invalidation_conditions = _normalize_text_list(
        feedback_payload.get('invalidation_conditions') or decision_support.get('invalidation_conditions')
    )
    data_quality_warnings = _normalize_text_list(
        feedback_payload.get('data_quality_warnings') or decision_support.get('data_quality_warnings')
    )
    specialist_disagreement = _normalize_text_list(
        feedback_payload.get('specialist_disagreement') or decision_support.get('specialist_disagreement')
    )
    required_upstream_roles = [
        str(role).strip()
        for role in orchestration.get('required_upstream_roles', [])
        if str(role).strip()
    ]
    if not required_upstream_roles:
        required_upstream_roles = sorted(
            {
                *[
                    str(role).strip()
                    for role in upstream_traceability.keys()
                    if str(role).strip()
                ],
                *[
                    str(role).strip()
                    for role in upstream_summaries.keys()
                    if str(role).strip()
                ],
            }
        )
    available_upstream_roles = sorted(
        {
            *[
                str(role).strip()
                for role in upstream_traceability.keys()
                if str(role).strip()
            ],
            *[
                str(role).strip()
                for role in upstream_summaries.keys()
                if str(role).strip()
            ],
        }
    )
    factor_flags = [{'key': key, 'value': value} for key, value in _build_feature_flags(feature_snapshot)]
    traceability_symbol = _normalize_optional_text(
        str(raw_traceability.get('symbol')) if raw_traceability.get('symbol') is not None else None
    )
    traceability_market_date = _normalize_optional_text(
        str(raw_traceability.get('market_date')) if raw_traceability.get('market_date') is not None else None
    )
    traceability_agent_name = _normalize_optional_text(
        str(raw_traceability.get('agent_name')) if raw_traceability.get('agent_name') is not None else None
    )
    upstream_references: dict[str, dict[str, Any]] = {}
    for role in available_upstream_roles:
        trace_info = _maybe_dict(upstream_traceability.get(role))
        upstream_references[role] = {
            'feedback_id': trace_info.get('feedback_id'),
            'run_id': trace_info.get('run_id'),
            'market_date': trace_info.get('market_date'),
            'received_at': trace_info.get('received_at'),
            'source': trace_info.get('source'),
        }
    return {
        'schema_version': 'signal_decider_trace_v2',
        'agent': {
            'agent_name': agent_name,
            'agent_version': agent_version,
            'model': summary_payload.get('model'),
            'feedback_id': feedback_id,
            'decision_run_id': decision_run_id,
        },
        'policy': {
            'version': policy_version,
            'activation_mode': policy_payload.get('activation_mode', 'manual_only'),
            'candidate_activation_required': bool(policy_payload.get('candidate_activation_required', True)),
        },
        'orchestration': orchestration,
        'upstream_references': upstream_references,
        'gate_checks': {
            'required_upstream_roles': required_upstream_roles,
            'available_upstream_roles': available_upstream_roles,
            'missing_upstream_roles': [
                role for role in required_upstream_roles if role not in set(available_upstream_roles)
            ],
            'decision_support_only': bool(decision_support_constraints.get('decision_support_only')),
            'allow_execution_logic': bool(decision_support_constraints.get('allow_execution_logic', False)),
            'has_data_warnings': bool(data_quality_warnings),
            'has_specialist_disagreement': bool(specialist_disagreement),
            'traceability_symbol_matches': traceability_symbol in {None, symbol},
            'traceability_market_date_matches': traceability_market_date in {None, market_date.isoformat()},
            'traceability_agent_name_matches': traceability_agent_name in {None, agent_name},
        },
        'factor_contributions': {
            'supporting_evidence': supporting_evidence,
            'decision_risks': decision_risks,
            'invalidation_conditions': invalidation_conditions,
            'data_quality_warnings': data_quality_warnings,
            'specialist_disagreement': specialist_disagreement,
            'feature_flags': factor_flags,
            'feature_snapshot_meta': _maybe_dict(feature_snapshot.get('meta')),
        },
        'final_action_rationale': {
            'decision_action': decision_action,
            'summary': thesis_summary,
            'wait_reason': wait_reason,
            'confidence_score_10': _to_float(
                feedback_payload.get('confidence_score_10') or decision_support.get('confidence_score_10')
            ),
            'conviction_score_10': _to_float(
                feedback_payload.get('conviction_score_10') or decision_support.get('conviction_score_10')
            ),
            'expected_return_pct': _to_float(
                feedback_payload.get('expected_return_pct') or decision_support.get('expected_return_pct')
            ),
            'target_price': _to_int(feedback_payload.get('target_price') or decision_support.get('target_price')),
            'stop_loss_price': _to_int(
                feedback_payload.get('stop_loss_price') or decision_support.get('stop_loss_price')
            ),
        },
        'raw_traceability': raw_traceability,
    }


def build_short_term_decider_traceability_snapshot(
    *,
    agent_name: str,
    agent_version: str | None,
    feedback_id: int | None,
    decision_run_id: str | None,
    market_date: date,
    symbol: str,
    policy_version: str,
    tactical_action: str,
    thesis_summary: str,
    wait_reason: dict[str, Any] | None,
    summary_payload: dict[str, Any],
    feedback_payload: dict[str, Any],
    context_payload: dict[str, Any] | None,
) -> dict[str, Any]:
    context = _maybe_dict(context_payload)
    raw_traceability = _maybe_dict(feedback_payload.get('traceability'))
    tactical_support = _maybe_dict(_maybe_dict(feedback_payload.get('details')).get('tactical_decision_support'))
    orchestration = _maybe_dict(context.get('orchestration'))
    decision_support_constraints = _maybe_dict(context.get('decision_support_constraints'))
    upstream_traceability = _maybe_dict(context.get('upstream_traceability'))
    upstream_summaries = _maybe_dict(context.get('upstream_summaries'))
    trigger_conditions = _normalize_text_list(
        feedback_payload.get('trigger_conditions') or tactical_support.get('trigger_conditions')
    )
    supporting_evidence = _normalize_text_list(
        feedback_payload.get('supporting_evidence') or tactical_support.get('supporting_evidence')
    )
    tactical_risks = _normalize_text_list(
        feedback_payload.get('tactical_risks')
        or tactical_support.get('tactical_risks')
        or feedback_payload.get('decision_risks')
    )
    invalidation_conditions = _normalize_text_list(
        feedback_payload.get('invalidation_conditions') or tactical_support.get('invalidation_conditions')
    )
    data_quality_warnings = _normalize_text_list(
        feedback_payload.get('data_quality_warnings') or tactical_support.get('data_quality_warnings')
    )
    required_upstream_roles = [
        str(role).strip()
        for role in orchestration.get('required_upstream_roles', [])
        if str(role).strip()
    ]
    if not required_upstream_roles:
        required_upstream_roles = sorted(
            {
                *[str(role).strip() for role in upstream_traceability.keys() if str(role).strip()],
                *[str(role).strip() for role in upstream_summaries.keys() if str(role).strip()],
            }
        )
    available_upstream_roles = sorted(
        {
            *[str(role).strip() for role in upstream_traceability.keys() if str(role).strip()],
            *[str(role).strip() for role in upstream_summaries.keys() if str(role).strip()],
        }
    )
    traceability_symbol = _normalize_optional_text(
        str(raw_traceability.get('symbol')) if raw_traceability.get('symbol') is not None else None
    )
    traceability_market_date = _normalize_optional_text(
        str(raw_traceability.get('market_date')) if raw_traceability.get('market_date') is not None else None
    )
    traceability_agent_name = _normalize_optional_text(
        str(raw_traceability.get('agent_name')) if raw_traceability.get('agent_name') is not None else None
    )
    upstream_references: dict[str, dict[str, Any]] = {}
    for role in available_upstream_roles:
        trace_info = _maybe_dict(upstream_traceability.get(role))
        upstream_references[role] = {
            'feedback_id': trace_info.get('feedback_id'),
            'run_id': trace_info.get('run_id'),
            'market_date': trace_info.get('market_date'),
            'received_at': trace_info.get('received_at'),
            'source': trace_info.get('source'),
        }
    return {
        'schema_version': 'short_term_decider_trace_v1',
        'agent': {
            'agent_name': agent_name,
            'agent_version': agent_version,
            'model': summary_payload.get('model'),
            'feedback_id': feedback_id,
            'decision_run_id': decision_run_id,
        },
        'policy': {
            'version': policy_version,
            'activation_mode': 'external_contract',
            'candidate_activation_required': False,
        },
        'orchestration': orchestration,
        'upstream_references': upstream_references,
        'gate_checks': {
            'required_upstream_roles': required_upstream_roles,
            'available_upstream_roles': available_upstream_roles,
            'missing_upstream_roles': [
                role for role in required_upstream_roles if role not in set(available_upstream_roles)
            ],
            'decision_support_only': bool(decision_support_constraints.get('decision_support_only')),
            'allow_execution_logic': bool(decision_support_constraints.get('allow_execution_logic', False)),
            'has_data_warnings': bool(data_quality_warnings),
            'has_specialist_disagreement': False,
            'traceability_symbol_matches': traceability_symbol in {None, symbol},
            'traceability_market_date_matches': traceability_market_date in {None, market_date.isoformat()},
            'traceability_agent_name_matches': traceability_agent_name in {None, agent_name},
        },
        'tactical_context': {
            'tactical_action': tactical_action,
            'trigger_price': _to_int(feedback_payload.get('trigger_price') or tactical_support.get('trigger_price')),
            'chase_limit_price': _to_int(
                feedback_payload.get('chase_limit_price') or tactical_support.get('chase_limit_price')
            ),
            'target_price': _to_int(feedback_payload.get('target_price') or tactical_support.get('target_price')),
            'stop_loss_price': _to_int(
                feedback_payload.get('stop_loss_price') or tactical_support.get('stop_loss_price')
            ),
            'expected_holding_period': _normalize_optional_text(
                str(
                    feedback_payload.get('expected_holding_period')
                    or tactical_support.get('expected_holding_period')
                )
                if (
                    feedback_payload.get('expected_holding_period') is not None
                    or tactical_support.get('expected_holding_period') is not None
                )
                else None
            ),
            'trigger_conditions': trigger_conditions,
        },
        'final_action_rationale': {
            'decision_action': tactical_action,
            'summary': thesis_summary,
            'wait_reason': wait_reason,
            'confidence_score_10': _to_float(
                feedback_payload.get('confidence_score_10') or tactical_support.get('confidence_score_10')
            ),
            'conviction_score_10': _to_float(
                feedback_payload.get('conviction_score_10') or tactical_support.get('conviction_score_10')
            ),
            'target_price': _to_int(feedback_payload.get('target_price') or tactical_support.get('target_price')),
            'stop_loss_price': _to_int(
                feedback_payload.get('stop_loss_price') or tactical_support.get('stop_loss_price')
            ),
            'supporting_evidence': supporting_evidence,
            'tactical_risks': tactical_risks,
            'invalidation_conditions': invalidation_conditions,
            'data_quality_warnings': data_quality_warnings,
        },
        'raw_traceability': raw_traceability,
    }


def _serialize_outcome_row(row: SignalDeciderRealizedOutcome) -> dict[str, Any]:
    diagnostics = _maybe_dict(row.diagnostics_payload)
    coverage = _maybe_dict(diagnostics.get('coverage'))
    return {
        'id': row.id,
        'decision_snapshot_id': row.decision_snapshot_id,
        'feedback_id': row.feedback_id,
        'market_date': row.market_date.isoformat(),
        'symbol': row.symbol,
        'policy_version': row.policy_version,
        'decision_action': row.decision_action,
        'horizon_days': row.horizon_days,
        'outcome_status': row.outcome_status,
        'entry_trade_date': row.entry_trade_date.isoformat() if row.entry_trade_date else None,
        'exit_trade_date': row.exit_trade_date.isoformat() if row.exit_trade_date else None,
        'bars_observed': row.bars_observed,
        'entry_price': row.entry_price,
        'exit_price': row.exit_price,
        'max_high_price': row.max_high_price,
        'min_low_price': row.min_low_price,
        'close_return_pct': _to_float(row.close_return_pct),
        'max_upside_return_pct': _to_float(row.max_upside_return_pct),
        'max_drawdown_return_pct': _to_float(row.max_drawdown_return_pct),
        'target_price': row.target_price,
        'stop_loss_price': row.stop_loss_price,
        'expected_return_pct': _to_float(row.expected_return_pct),
        'target_hit': bool(row.target_hit),
        'stop_loss_hit': bool(row.stop_loss_hit),
        'target_stop_collision': bool(row.target_stop_collision),
        'best_exit_trade_date': diagnostics.get('best_exit_trade_date'),
        'worst_drawdown_trade_date': diagnostics.get('worst_drawdown_trade_date'),
        'first_target_hit_trade_date': diagnostics.get('first_target_hit_trade_date'),
        'first_stop_loss_hit_trade_date': diagnostics.get('first_stop_loss_hit_trade_date'),
        'price_path': row.price_path_payload,
        'coverage': coverage,
        'status_reason': coverage.get('status_reason'),
        'diagnostics': diagnostics,
        'computed_at': row.computed_at.isoformat() if row.computed_at else None,
    }


def _serialize_decision_snapshot_row(
    row: SignalDeciderDecisionSnapshot,
) -> SignalDeciderDecisionSnapshotRecord:
    return SignalDeciderDecisionSnapshotRecord(
        id=row.id,
        feedback_id=row.feedback_id,
        market_date=row.market_date,
        symbol=row.symbol,
        agent_name=row.agent_name,
        agent_version=row.agent_version,
        decision_run_id=row.decision_run_id,
        feedback_received_at=row.feedback_received_at,
        policy_version=row.policy_version,
        decision_action=row.decision_action,
        preferred_action=row.preferred_action,
        next_day_open_action=row.next_day_open_action,
        entry_price_basis=row.entry_price_basis,
        target_price=row.target_price,
        expected_return_pct=row.expected_return_pct,
        stop_loss_price=row.stop_loss_price,
        suggested_holding_period=row.suggested_holding_period,
        confidence_score_10=row.confidence_score_10,
        conviction_score_10=row.conviction_score_10,
        thesis_summary=row.thesis_summary,
        supporting_evidence_payload=row.supporting_evidence_payload,
        decision_risks_payload=row.decision_risks_payload,
        invalidation_conditions_payload=row.invalidation_conditions_payload,
        data_quality_warnings_payload=row.data_quality_warnings_payload,
        specialist_disagreement_payload=row.specialist_disagreement_payload,
        traceability_payload=row.traceability_payload,
        input_feature_snapshot_payload=row.input_feature_snapshot_payload,
        request_payload=row.request_payload,
        response_payload=row.response_payload,
        response_summary_payload=row.response_summary_payload,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _serialize_evaluation_row(row: SignalDeciderEvaluation) -> dict[str, Any]:
    rationale = _maybe_dict(row.rationale_payload)
    diagnostics = _maybe_dict(row.diagnostics_payload)
    coverage = _maybe_dict(rationale.get('coverage')) or _maybe_dict(diagnostics.get('coverage'))
    return {
        'id': row.id,
        'decision_snapshot_id': row.decision_snapshot_id,
        'feedback_id': row.feedback_id,
        'realized_outcome_id': row.realized_outcome_id,
        'market_date': row.market_date.isoformat(),
        'symbol': row.symbol,
        'policy_version': row.policy_version,
        'decision_action': row.decision_action,
        'horizon_days': row.horizon_days,
        'evaluation_version': row.evaluation_version,
        'evaluation_status': row.evaluation_status,
        'grade_label': row.grade_label,
        'grade_score': _to_float(row.grade_score),
        'missed_opportunity': row.missed_opportunity,
        'counterfactual_action': row.counterfactual_action,
        'status_reason': coverage.get('status_reason'),
        'coverage': coverage,
        'rationale': rationale,
        'diagnostics': diagnostics,
        'evaluated_at': row.evaluated_at.isoformat() if row.evaluated_at else None,
    }


def _serialize_policy_candidate_row(row: SignalDeciderPolicyCandidate) -> dict[str, Any]:
    return {
        'id': row.id,
        'candidate_version': row.candidate_version,
        'base_policy_version': row.base_policy_version,
        'evaluation_version': row.evaluation_version,
        'market_date_from': row.market_date_from.isoformat(),
        'market_date_to': row.market_date_to.isoformat(),
        'horizon_days': row.horizon_days,
        'focus_action': row.focus_action,
        'candidate_kind': row.candidate_kind,
        'feature_key': row.feature_key,
        'feature_value': row.feature_value,
        'affected_decisions_count': row.affected_decisions_count,
        'support_count': row.support_count,
        'contradiction_count': row.contradiction_count,
        'support_ratio': _to_float(row.support_ratio),
        'status': row.status,
        'activation_mode': row.activation_mode,
        'summary': row.summary,
        'hypothesis': row.hypothesis,
        'evidence': row.evidence_payload,
        'recommendation': row.recommendation_payload,
        'generated_at': row.generated_at.isoformat() if row.generated_at else None,
        'activated_at': row.activated_at.isoformat() if row.activated_at else None,
    }


def _serialize_policy_version_row(row: SignalDeciderPolicyVersion) -> dict[str, Any]:
    return {
        'id': row.id,
        'policy_version': row.policy_version,
        'status': row.status,
        'parent_policy_version': row.parent_policy_version,
        'source_candidate_version': row.source_candidate_version,
        'change_summary': row.change_summary,
        'rule_bundle': row.rule_bundle_payload,
        'metadata': row.metadata_payload,
        'created_by': row.created_by,
        'activated_by': row.activated_by,
        'created_at': row.created_at.isoformat() if row.created_at else None,
        'activated_at': row.activated_at.isoformat() if row.activated_at else None,
        'retired_at': row.retired_at.isoformat() if row.retired_at else None,
    }


class SignalDeciderLoopRepository:
    def insert_decision_snapshots(
        self,
        *,
        session,
        items: Sequence[dict[str, Any]],
    ) -> list[SignalDeciderDecisionSnapshot]:
        if not items:
            return []
        return_order: list[str] = []
        fingerprint_items: list[tuple[str, dict[str, Any]]] = []
        seen_fingerprints: set[str] = set()

        for item in items:
            feedback_id = item.get('feedback_id')
            normalized_item = dict(item)
            if feedback_id is not None:
                normalized_item['feedback_id'] = int(feedback_id)
            content_fingerprint = _decision_snapshot_content_fingerprint(normalized_item)
            normalized_item['content_fingerprint'] = content_fingerprint
            return_order.append(content_fingerprint)
            if content_fingerprint in seen_fingerprints:
                continue
            seen_fingerprints.add(content_fingerprint)
            fingerprint_items.append((content_fingerprint, normalized_item))

        rows_by_fingerprint: dict[str, SignalDeciderDecisionSnapshot] = {}
        if fingerprint_items:
            if session.bind is not None and session.bind.dialect.name == 'postgresql':
                stmt = insert(SignalDeciderDecisionSnapshot).values(
                    [item for _, item in fingerprint_items]
                )
                stmt = stmt.on_conflict_do_nothing(
                    index_elements=[SignalDeciderDecisionSnapshot.content_fingerprint],
                    index_where=SignalDeciderDecisionSnapshot.content_fingerprint.is_not(None),
                )
                session.execute(stmt)
                rows = session.execute(
                    select(SignalDeciderDecisionSnapshot)
                    .where(
                        SignalDeciderDecisionSnapshot.content_fingerprint.in_(
                            [fingerprint for fingerprint, _ in fingerprint_items]
                        )
                    )
                    .order_by(SignalDeciderDecisionSnapshot.id.asc())
                ).scalars().all()
                rows_by_fingerprint = {
                    str(row.content_fingerprint): row
                    for row in rows
                    if row.content_fingerprint is not None
                }
            else:
                for content_fingerprint, item in fingerprint_items:
                    row = session.execute(
                        select(SignalDeciderDecisionSnapshot).where(
                            SignalDeciderDecisionSnapshot.content_fingerprint == content_fingerprint
                        )
                    ).scalar_one_or_none()
                    if row is None:
                        row = SignalDeciderDecisionSnapshot(**item)
                        session.add(row)
                    session.flush()
                    rows_by_fingerprint[content_fingerprint] = row

        return [rows_by_fingerprint[content_fingerprint] for content_fingerprint in return_order]

    def daily_decision_counts(self, market_date: date) -> list[dict[str, Any]]:
        snapshot = SignalDeciderDecisionSnapshot
        recent_days = (
            select(snapshot.market_date)
            .where(snapshot.agent_name == SIGNAL_DECIDER_AGENT_NAME, snapshot.market_date <= market_date)
            .distinct().order_by(snapshot.market_date.desc()).limit(15)
        )
        stmt = (
            select(snapshot.feedback_id, snapshot.market_date, snapshot.symbol, snapshot.agent_name, snapshot.decision_action)
            .where(snapshot.agent_name == SIGNAL_DECIDER_AGENT_NAME, snapshot.market_date.in_(recent_days))
            .order_by(snapshot.market_date.desc(), snapshot.created_at.desc(), snapshot.id.desc())
        )
        with session_scope() as session:
            rows = _dedupe_decision_snapshot_rows(session.execute(stmt).all())
        counts = {}
        for row in rows:
            actions = counts.setdefault(row.market_date, {'buy': 0, 'wait': 0, 'reject': 0})
            actions[_normalize_action(row.decision_action)] += 1
        return [
            {'market_date': day.isoformat(), 'decision_count': sum(actions.values()), 'decision_actions': actions}
            for day, actions in sorted(counts.items())
        ]

    def list_decision_snapshots(
        self,
        *,
        market_date: date | None = None,
        market_date_from: date | None = None,
        market_date_to: date | None = None,
        symbols: Sequence[str] | None = None,
        decision_actions: Sequence[str] | None = None,
        policy_versions: Sequence[str] | None = None,
        dedupe_feedback_results: bool = False,
        lightweight_results: bool = False,
        limit: int | None = None,
        offset: int = 0,
    ) -> list[SignalDeciderDecisionSnapshotRecord]:
        normalized_symbols = _normalize_symbols(symbols)
        normalized_actions = [_normalize_optional_action_filter(value) for value in decision_actions or []]
        normalized_actions = [value for value in normalized_actions if value]
        normalized_policy_versions = [
            value
            for value in (
                _normalize_optional_text(str(raw_value)) if raw_value is not None else None
                for raw_value in (policy_versions or [])
            )
            if value
        ]
        with session_scope() as session:
            if dedupe_feedback_results:
                id_stmt = select(
                    SignalDeciderDecisionSnapshot.id,
                    SignalDeciderDecisionSnapshot.feedback_id,
                    SignalDeciderDecisionSnapshot.market_date,
                    SignalDeciderDecisionSnapshot.symbol,
                    SignalDeciderDecisionSnapshot.agent_name,
                ).where(
                    SignalDeciderDecisionSnapshot.agent_name == SIGNAL_DECIDER_AGENT_NAME
                )
                if market_date is not None:
                    id_stmt = id_stmt.where(SignalDeciderDecisionSnapshot.market_date == market_date)
                if market_date_from is not None:
                    id_stmt = id_stmt.where(SignalDeciderDecisionSnapshot.market_date >= market_date_from)
                if market_date_to is not None:
                    id_stmt = id_stmt.where(SignalDeciderDecisionSnapshot.market_date <= market_date_to)
                if normalized_symbols:
                    id_stmt = id_stmt.where(SignalDeciderDecisionSnapshot.symbol.in_(normalized_symbols))
                if normalized_actions:
                    id_stmt = id_stmt.where(SignalDeciderDecisionSnapshot.decision_action.in_(normalized_actions))
                if normalized_policy_versions:
                    id_stmt = id_stmt.where(SignalDeciderDecisionSnapshot.policy_version.in_(normalized_policy_versions))
                id_rows = session.execute(
                    id_stmt.order_by(
                        SignalDeciderDecisionSnapshot.market_date.desc(),
                        SignalDeciderDecisionSnapshot.created_at.desc(),
                        SignalDeciderDecisionSnapshot.id.desc(),
                    )
                ).all()
                deduped_id_rows = _dedupe_decision_snapshot_rows(
                    [
                        SimpleNamespace(
                            id=row.id,
                            feedback_id=row.feedback_id,
                            market_date=row.market_date,
                            symbol=row.symbol,
                            agent_name=row.agent_name,
                        )
                        for row in id_rows
                    ]
                )
                if offset > 0:
                    deduped_id_rows = deduped_id_rows[offset:]
                if limit is not None:
                    deduped_id_rows = deduped_id_rows[:limit]
                selected_ids = [int(row.id) for row in deduped_id_rows]
                if not selected_ids:
                    return []
                order_by_id = {snapshot_id: index for index, snapshot_id in enumerate(selected_ids)}
                if lightweight_results:
                    lightweight_rows = []
                    for index in range(0, len(selected_ids), 200):
                        id_chunk = selected_ids[index:index + 200]
                        lightweight_rows.extend(
                            session.execute(
                                select(
                                    SignalDeciderDecisionSnapshot.id,
                                    SignalDeciderDecisionSnapshot.feedback_id,
                                    SignalDeciderDecisionSnapshot.market_date,
                                    SignalDeciderDecisionSnapshot.symbol,
                                    SignalDeciderDecisionSnapshot.agent_name,
                                    SignalDeciderDecisionSnapshot.agent_version,
                                    SignalDeciderDecisionSnapshot.decision_run_id,
                                    SignalDeciderDecisionSnapshot.feedback_received_at,
                                    SignalDeciderDecisionSnapshot.policy_version,
                                    SignalDeciderDecisionSnapshot.decision_action,
                                    SignalDeciderDecisionSnapshot.preferred_action,
                                    SignalDeciderDecisionSnapshot.next_day_open_action,
                                    SignalDeciderDecisionSnapshot.entry_price_basis,
                                    SignalDeciderDecisionSnapshot.target_price,
                                    SignalDeciderDecisionSnapshot.expected_return_pct,
                                    SignalDeciderDecisionSnapshot.stop_loss_price,
                                    SignalDeciderDecisionSnapshot.suggested_holding_period,
                                    SignalDeciderDecisionSnapshot.confidence_score_10,
                                    SignalDeciderDecisionSnapshot.conviction_score_10,
                                    SignalDeciderDecisionSnapshot.thesis_summary,
                                    SignalDeciderDecisionSnapshot.created_at,
                                    SignalDeciderDecisionSnapshot.updated_at,
                                )
                                .where(SignalDeciderDecisionSnapshot.id.in_(id_chunk))
                            ).all()
                        )
                    lightweight_rows.sort(key=lambda row: order_by_id.get(int(row.id), len(order_by_id)))
                    return [
                        SignalDeciderDecisionSnapshotRecord(
                            id=row.id,
                            feedback_id=row.feedback_id,
                            market_date=row.market_date,
                            symbol=row.symbol,
                            agent_name=row.agent_name,
                            agent_version=row.agent_version,
                            decision_run_id=row.decision_run_id,
                            feedback_received_at=row.feedback_received_at,
                            policy_version=row.policy_version,
                            decision_action=row.decision_action,
                            preferred_action=row.preferred_action,
                            next_day_open_action=row.next_day_open_action,
                            entry_price_basis=row.entry_price_basis,
                            target_price=row.target_price,
                            expected_return_pct=row.expected_return_pct,
                            stop_loss_price=row.stop_loss_price,
                            suggested_holding_period=row.suggested_holding_period,
                            confidence_score_10=row.confidence_score_10,
                            conviction_score_10=row.conviction_score_10,
                            thesis_summary=row.thesis_summary,
                            supporting_evidence_payload=[],
                            decision_risks_payload=[],
                            invalidation_conditions_payload=[],
                            data_quality_warnings_payload=[],
                            specialist_disagreement_payload=[],
                            traceability_payload={},
                            input_feature_snapshot_payload={},
                            request_payload={},
                            response_payload={},
                            response_summary_payload={},
                            created_at=row.created_at,
                            updated_at=row.updated_at,
                        )
                        for row in lightweight_rows
                    ]
                rows = []
                for index in range(0, len(selected_ids), 50):
                    id_chunk = selected_ids[index:index + 50]
                    rows.extend(
                        session.execute(
                            select(SignalDeciderDecisionSnapshot)
                            .where(SignalDeciderDecisionSnapshot.id.in_(id_chunk))
                        ).scalars().all()
                    )
                rows.sort(key=lambda row: order_by_id.get(int(row.id), len(order_by_id)))
                return [_serialize_decision_snapshot_row(row) for row in rows]

            stmt = select(SignalDeciderDecisionSnapshot).where(
                SignalDeciderDecisionSnapshot.agent_name == SIGNAL_DECIDER_AGENT_NAME
            )
            if market_date is not None:
                stmt = stmt.where(SignalDeciderDecisionSnapshot.market_date == market_date)
            if market_date_from is not None:
                stmt = stmt.where(SignalDeciderDecisionSnapshot.market_date >= market_date_from)
            if market_date_to is not None:
                stmt = stmt.where(SignalDeciderDecisionSnapshot.market_date <= market_date_to)
            if normalized_symbols:
                stmt = stmt.where(SignalDeciderDecisionSnapshot.symbol.in_(normalized_symbols))
            if normalized_actions:
                stmt = stmt.where(SignalDeciderDecisionSnapshot.decision_action.in_(normalized_actions))
            if normalized_policy_versions:
                stmt = stmt.where(SignalDeciderDecisionSnapshot.policy_version.in_(normalized_policy_versions))
            stmt = stmt.order_by(
                SignalDeciderDecisionSnapshot.market_date.desc(),
                SignalDeciderDecisionSnapshot.created_at.desc(),
                SignalDeciderDecisionSnapshot.id.desc(),
            )
            if not dedupe_feedback_results:
                if offset > 0:
                    stmt = stmt.offset(offset)
                if limit is not None:
                    stmt = stmt.limit(limit)
            rows = session.execute(stmt).scalars().all()
            return [_serialize_decision_snapshot_row(row) for row in rows]

    def get_decision_snapshot(self, *, snapshot_id: int) -> SignalDeciderDecisionSnapshotRecord | None:
        with session_scope() as session:
            stmt = select(SignalDeciderDecisionSnapshot).where(
                SignalDeciderDecisionSnapshot.id == int(snapshot_id),
                SignalDeciderDecisionSnapshot.agent_name == SIGNAL_DECIDER_AGENT_NAME,
            )
            row = session.execute(stmt).scalar_one_or_none()
            if row is None:
                return None
            return _serialize_decision_snapshot_row(row)

    def list_realized_outcomes(
        self,
        *,
        decision_snapshot_ids: Sequence[int],
        horizons: Sequence[int] | None = None,
    ) -> list[dict[str, Any]]:
        if not decision_snapshot_ids:
            return []
        normalized_horizons = _normalize_horizons(horizons)
        with session_scope() as session:
            stmt = select(SignalDeciderRealizedOutcome).where(
                SignalDeciderRealizedOutcome.decision_snapshot_id.in_(decision_snapshot_ids)
            )
            if normalized_horizons:
                stmt = stmt.where(SignalDeciderRealizedOutcome.horizon_days.in_(normalized_horizons))
            rows = session.execute(stmt.order_by(SignalDeciderRealizedOutcome.horizon_days.asc())).scalars().all()
            return [_serialize_outcome_row(row) for row in rows]

    def list_evaluations(
        self,
        *,
        decision_snapshot_ids: Sequence[int],
        horizons: Sequence[int] | None = None,
        evaluation_version: str | None = None,
    ) -> list[dict[str, Any]]:
        if not decision_snapshot_ids:
            return []
        normalized_horizons = _normalize_horizons(horizons)
        with session_scope() as session:
            stmt = select(SignalDeciderEvaluation).where(
                SignalDeciderEvaluation.decision_snapshot_id.in_(decision_snapshot_ids)
            )
            if normalized_horizons:
                stmt = stmt.where(SignalDeciderEvaluation.horizon_days.in_(normalized_horizons))
            if evaluation_version:
                stmt = stmt.where(SignalDeciderEvaluation.evaluation_version == evaluation_version)
            rows = session.execute(stmt.order_by(SignalDeciderEvaluation.horizon_days.asc())).scalars().all()
            return [_serialize_evaluation_row(row) for row in rows]

    def list_evaluations_by_range(
        self,
        *,
        market_date_from: date,
        market_date_to: date,
        symbols: Sequence[str] | None = None,
        horizons: Sequence[int] | None = None,
        evaluation_version: str | None = None,
    ) -> list[dict[str, Any]]:
        normalized_symbols = _normalize_symbols(symbols)
        normalized_horizons = _normalize_horizons(horizons)
        with session_scope() as session:
            stmt = select(SignalDeciderEvaluation).where(
                SignalDeciderEvaluation.market_date >= market_date_from,
                SignalDeciderEvaluation.market_date <= market_date_to,
            )
            if normalized_symbols:
                stmt = stmt.where(SignalDeciderEvaluation.symbol.in_(normalized_symbols))
            if normalized_horizons:
                stmt = stmt.where(SignalDeciderEvaluation.horizon_days.in_(normalized_horizons))
            if evaluation_version:
                stmt = stmt.where(SignalDeciderEvaluation.evaluation_version == evaluation_version)
            rows = session.execute(
                stmt.order_by(
                    SignalDeciderEvaluation.market_date.desc(),
                    SignalDeciderEvaluation.symbol.asc(),
                    SignalDeciderEvaluation.horizon_days.asc(),
                )
            ).scalars().all()
            return [_serialize_evaluation_row(row) for row in rows]

    def list_policy_candidates(
        self,
        *,
        status: str | None = None,
        evaluation_version: str | None = None,
        base_policy_version: str | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        with session_scope() as session:
            stmt = select(SignalDeciderPolicyCandidate)
            if status:
                stmt = stmt.where(SignalDeciderPolicyCandidate.status == status)
            if evaluation_version:
                stmt = stmt.where(SignalDeciderPolicyCandidate.evaluation_version == evaluation_version)
            if base_policy_version:
                stmt = stmt.where(SignalDeciderPolicyCandidate.base_policy_version == base_policy_version)
            rows = session.execute(
                stmt.order_by(
                    SignalDeciderPolicyCandidate.generated_at.desc(),
                    SignalDeciderPolicyCandidate.id.desc(),
                ).limit(limit)
            ).scalars().all()
            return [_serialize_policy_candidate_row(row) for row in rows]

    def get_policy_candidate(self, *, candidate_version: str) -> dict[str, Any] | None:
        normalized_candidate_version = _normalize_optional_text(candidate_version)
        if not normalized_candidate_version:
            return None
        with session_scope() as session:
            stmt = select(SignalDeciderPolicyCandidate).where(
                SignalDeciderPolicyCandidate.candidate_version == normalized_candidate_version
            )
            row = session.execute(stmt).scalar_one_or_none()
            return _serialize_policy_candidate_row(row) if row is not None else None

    def list_policy_versions(
        self,
        *,
        status: str | None = None,
        policy_versions: Sequence[str] | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        normalized_status = _normalize_optional_policy_status(status)
        normalized_policy_versions = [
            value
            for value in (
                _normalize_optional_text(str(raw_value)) if raw_value is not None else None
                for raw_value in (policy_versions or [])
            )
            if value
        ]
        with session_scope() as session:
            stmt = select(SignalDeciderPolicyVersion)
            if normalized_status:
                stmt = stmt.where(SignalDeciderPolicyVersion.status == normalized_status)
            if normalized_policy_versions:
                stmt = stmt.where(SignalDeciderPolicyVersion.policy_version.in_(normalized_policy_versions))
            rows = session.execute(
                stmt.order_by(
                    case((SignalDeciderPolicyVersion.status == 'active', 0), else_=1),
                    SignalDeciderPolicyVersion.activated_at.desc().nullslast(),
                    SignalDeciderPolicyVersion.created_at.desc(),
                    SignalDeciderPolicyVersion.id.desc(),
                ).limit(limit)
            ).scalars().all()
            return [_serialize_policy_version_row(row) for row in rows]

    def get_policy_version(self, *, policy_version: str) -> dict[str, Any] | None:
        normalized_policy_version = _normalize_optional_text(policy_version)
        if not normalized_policy_version:
            return None
        with session_scope() as session:
            stmt = select(SignalDeciderPolicyVersion).where(
                SignalDeciderPolicyVersion.policy_version == normalized_policy_version
            )
            row = session.execute(stmt).scalar_one_or_none()
            return _serialize_policy_version_row(row) if row is not None else None

    def get_active_policy_version(self) -> dict[str, Any] | None:
        with session_scope() as session:
            stmt = (
                select(SignalDeciderPolicyVersion)
                .where(SignalDeciderPolicyVersion.status == 'active')
                .order_by(
                    SignalDeciderPolicyVersion.activated_at.desc().nullslast(),
                    SignalDeciderPolicyVersion.created_at.desc(),
                    SignalDeciderPolicyVersion.id.desc(),
                )
                .limit(2)
            )
            rows = list(session.execute(stmt).scalars().all())
            if len(rows) > 1:
                raise RuntimeError(
                    'Signal-decider policy registry invariant violated: multiple active policies exist.'
                )
            return _serialize_policy_version_row(rows[0]) if rows else None

    def bulk_upsert_realized_outcomes(self, *, items: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
        if not items:
            return []
        item_list = list(items)
        if len(item_list) > SIGNAL_DECIDER_BULK_UPSERT_CHUNK_SIZE:
            results: list[dict[str, Any]] = []
            for chunk in _iter_snapshot_atomic_bulk_upsert_chunks(item_list):
                results.extend(self.bulk_upsert_realized_outcomes(items=chunk))
            return results
        with session_scope() as session:
            stmt = insert(SignalDeciderRealizedOutcome).values(item_list)
            excluded = stmt.excluded
            stmt = stmt.on_conflict_do_update(
                constraint='uq_signal_decider_realized_outcomes_snapshot_horizon',
                set_={
                    'feedback_id': excluded.feedback_id,
                    'market_date': excluded.market_date,
                    'symbol': excluded.symbol,
                    'policy_version': excluded.policy_version,
                    'decision_action': excluded.decision_action,
                    'outcome_status': excluded.outcome_status,
                    'entry_trade_date': excluded.entry_trade_date,
                    'exit_trade_date': excluded.exit_trade_date,
                    'bars_observed': excluded.bars_observed,
                    'entry_price': excluded.entry_price,
                    'exit_price': excluded.exit_price,
                    'max_high_price': excluded.max_high_price,
                    'min_low_price': excluded.min_low_price,
                    'close_return_pct': excluded.close_return_pct,
                    'max_upside_return_pct': excluded.max_upside_return_pct,
                    'max_drawdown_return_pct': excluded.max_drawdown_return_pct,
                    'target_price': excluded.target_price,
                    'stop_loss_price': excluded.stop_loss_price,
                    'expected_return_pct': excluded.expected_return_pct,
                    'target_hit': excluded.target_hit,
                    'stop_loss_hit': excluded.stop_loss_hit,
                    'target_stop_collision': excluded.target_stop_collision,
                    'price_path_payload': excluded.price_path_payload,
                    'diagnostics_payload': excluded.diagnostics_payload,
                    'computed_at': excluded.computed_at,
                    'updated_at': excluded.updated_at,
                },
            ).returning(SignalDeciderRealizedOutcome.id)
            ids = session.execute(stmt).scalars().all()
            rows = session.execute(
                select(SignalDeciderRealizedOutcome)
                .where(SignalDeciderRealizedOutcome.id.in_(ids))
                .order_by(SignalDeciderRealizedOutcome.id.asc())
            ).scalars().all()
            by_key = {
                (row.decision_snapshot_id, row.horizon_days): _serialize_outcome_row(row)
                for row in rows
            }
            return [by_key[(item['decision_snapshot_id'], item['horizon_days'])] for item in item_list]

    def bulk_upsert_evaluations(self, *, items: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
        if not items:
            return []
        item_list = list(items)
        if len(item_list) > SIGNAL_DECIDER_BULK_UPSERT_CHUNK_SIZE:
            results: list[dict[str, Any]] = []
            for chunk in _iter_snapshot_atomic_bulk_upsert_chunks(item_list):
                results.extend(self.bulk_upsert_evaluations(items=chunk))
            return results
        with session_scope() as session:
            stmt = insert(SignalDeciderEvaluation).values(item_list)
            excluded = stmt.excluded
            stmt = stmt.on_conflict_do_update(
                constraint='uq_signal_decider_evaluations_snapshot_horizon_version',
                set_={
                    'realized_outcome_id': excluded.realized_outcome_id,
                    'feedback_id': excluded.feedback_id,
                    'market_date': excluded.market_date,
                    'symbol': excluded.symbol,
                    'policy_version': excluded.policy_version,
                    'decision_action': excluded.decision_action,
                    'evaluation_status': excluded.evaluation_status,
                    'grade_label': excluded.grade_label,
                    'grade_score': excluded.grade_score,
                    'missed_opportunity': excluded.missed_opportunity,
                    'counterfactual_action': excluded.counterfactual_action,
                    'rationale_payload': excluded.rationale_payload,
                    'diagnostics_payload': excluded.diagnostics_payload,
                    'evaluated_at': excluded.evaluated_at,
                    'updated_at': excluded.updated_at,
                },
            ).returning(SignalDeciderEvaluation.id)
            ids = session.execute(stmt).scalars().all()
            rows = session.execute(
                select(SignalDeciderEvaluation)
                .where(SignalDeciderEvaluation.id.in_(ids))
                .order_by(SignalDeciderEvaluation.id.asc())
            ).scalars().all()
            by_key = {
                (row.decision_snapshot_id, row.horizon_days, row.evaluation_version): _serialize_evaluation_row(row)
                for row in rows
            }
            return [
                by_key[(item['decision_snapshot_id'], item['horizon_days'], item['evaluation_version'])]
                for item in item_list
            ]

    def bulk_upsert_policy_candidates(self, *, items: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
        if not items:
            return []
        with session_scope() as session:
            stmt = insert(SignalDeciderPolicyCandidate).values(list(items))
            excluded = stmt.excluded
            stmt = stmt.on_conflict_do_update(
                constraint='uq_signal_decider_policy_candidates_version',
                set_={
                    'base_policy_version': excluded.base_policy_version,
                    'evaluation_version': excluded.evaluation_version,
                    'market_date_from': excluded.market_date_from,
                    'market_date_to': excluded.market_date_to,
                    'horizon_days': excluded.horizon_days,
                    'focus_action': excluded.focus_action,
                    'candidate_kind': excluded.candidate_kind,
                    'feature_key': excluded.feature_key,
                    'feature_value': excluded.feature_value,
                    'affected_decisions_count': excluded.affected_decisions_count,
                    'support_count': excluded.support_count,
                    'contradiction_count': excluded.contradiction_count,
                    'support_ratio': excluded.support_ratio,
                    'status': case(
                        (SignalDeciderPolicyCandidate.activated_at.is_not(None), SignalDeciderPolicyCandidate.status),
                        else_=excluded.status,
                    ),
                    'activation_mode': excluded.activation_mode,
                    'summary': excluded.summary,
                    'hypothesis': excluded.hypothesis,
                    'evidence_payload': excluded.evidence_payload,
                    'recommendation_payload': excluded.recommendation_payload,
                    'generated_at': excluded.generated_at,
                    'activated_at': case(
                        (SignalDeciderPolicyCandidate.activated_at.is_not(None), SignalDeciderPolicyCandidate.activated_at),
                        else_=excluded.activated_at,
                    ),
                    'updated_at': excluded.updated_at,
                },
            ).returning(SignalDeciderPolicyCandidate.id)
            ids = session.execute(stmt).scalars().all()
            rows = session.execute(
                select(SignalDeciderPolicyCandidate)
                .where(SignalDeciderPolicyCandidate.id.in_(ids))
                .order_by(SignalDeciderPolicyCandidate.id.asc())
            ).scalars().all()
            by_key = {row.candidate_version: _serialize_policy_candidate_row(row) for row in rows}
            return [by_key[item['candidate_version']] for item in items]

    def bulk_upsert_policy_versions(self, *, items: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
        if not items:
            return []
        input_items = [dict(item) for item in items]
        with session_scope() as session:
            policy_versions = sorted(
                {
                    value
                    for value in (
                        _normalize_optional_text(str(item.get('policy_version')))
                        for item in input_items
                    )
                    if value
                }
            )
            existing_rows = {}
            if policy_versions:
                rows = session.execute(
                    select(SignalDeciderPolicyVersion).where(
                        SignalDeciderPolicyVersion.policy_version.in_(policy_versions)
                    )
                ).scalars().all()
                existing_rows = {row.policy_version: row for row in rows}

            upsert_items: list[dict[str, Any]] = []
            for item in input_items:
                merged_item = dict(item)
                existing_row = existing_rows.get(str(merged_item['policy_version']))
                if existing_row is not None and existing_row.status in {'active', 'retired'}:
                    merged_item['metadata_payload'] = _merge_policy_metadata_preserving_audit(
                        metadata_payload=merged_item.get('metadata_payload'),
                        existing_metadata_payload=existing_row.metadata_payload,
                    )
                upsert_items.append(merged_item)

            stmt = insert(SignalDeciderPolicyVersion).values(upsert_items)
            excluded = stmt.excluded
            stmt = stmt.on_conflict_do_update(
                constraint='uq_signal_decider_policy_versions_version',
                set_={
                    'status': case(
                        (
                            SignalDeciderPolicyVersion.status.in_(('active', 'retired')),
                            SignalDeciderPolicyVersion.status,
                        ),
                        else_=excluded.status,
                    ),
                    'parent_policy_version': case(
                        (
                            SignalDeciderPolicyVersion.status.in_(('active', 'retired')),
                            SignalDeciderPolicyVersion.parent_policy_version,
                        ),
                        else_=excluded.parent_policy_version,
                    ),
                    'source_candidate_version': case(
                        (
                            SignalDeciderPolicyVersion.status.in_(('active', 'retired')),
                            SignalDeciderPolicyVersion.source_candidate_version,
                        ),
                        else_=excluded.source_candidate_version,
                    ),
                    'change_summary': case(
                        (
                            SignalDeciderPolicyVersion.status.in_(('active', 'retired')),
                            SignalDeciderPolicyVersion.change_summary,
                        ),
                        else_=excluded.change_summary,
                    ),
                    'rule_bundle_payload': case(
                        (
                            SignalDeciderPolicyVersion.status.in_(('active', 'retired')),
                            SignalDeciderPolicyVersion.rule_bundle_payload,
                        ),
                        else_=excluded.rule_bundle_payload,
                    ),
                    'metadata_payload': case(
                        (
                            SignalDeciderPolicyVersion.status.in_(('active', 'retired')),
                            SignalDeciderPolicyVersion.metadata_payload,
                        ),
                        else_=excluded.metadata_payload,
                    ),
                    'activated_by': case(
                        (
                            SignalDeciderPolicyVersion.status.in_(('active', 'retired')),
                            SignalDeciderPolicyVersion.activated_by,
                        ),
                        else_=excluded.activated_by,
                    ),
                    'activated_at': case(
                        (
                            SignalDeciderPolicyVersion.status.in_(('active', 'retired')),
                            SignalDeciderPolicyVersion.activated_at,
                        ),
                        else_=excluded.activated_at,
                    ),
                    'retired_at': case(
                        (SignalDeciderPolicyVersion.status == 'retired', SignalDeciderPolicyVersion.retired_at),
                        else_=excluded.retired_at,
                    ),
                    'updated_at': excluded.updated_at,
                },
            ).returning(SignalDeciderPolicyVersion.id)
            ids = session.execute(stmt).scalars().all()
            rows = session.execute(
                select(SignalDeciderPolicyVersion)
                .where(SignalDeciderPolicyVersion.id.in_(ids))
                .order_by(SignalDeciderPolicyVersion.id.asc())
            ).scalars().all()
            by_key = {row.policy_version: _serialize_policy_version_row(row) for row in rows}
            return [by_key[item['policy_version']] for item in upsert_items]

    def activate_policy_version(
        self,
        *,
        policy_version: str,
        activated_by: str,
        activation_note: str | None,
        promotion_evidence: dict[str, Any],
        activated_at: datetime,
    ) -> dict[str, Any] | None:
        with session_scope() as session:
            locked_policy_rows = list(
                session.execute(
                    select(SignalDeciderPolicyVersion)
                    .order_by(SignalDeciderPolicyVersion.id.asc())
                    .with_for_update()
                ).scalars().all()
            )
            target = next(
                (
                    row
                    for row in locked_policy_rows
                    if row.policy_version == policy_version
                ),
                None,
            )
            if target is None:
                return None
            if target.status == 'retired':
                raise ValueError('retired policy versions cannot be re-activated')

            previously_active_rows = [
                row
                for row in locked_policy_rows
                if row.status == 'active' and row.policy_version != policy_version
            ]
            for row in previously_active_rows:
                metadata = dict(row.metadata_payload or {})
                activation_history = list(metadata.get('activation_history') or [])
                activation_history.append(
                    {
                        'event': 'retired',
                        'retired_at': activated_at.isoformat(),
                        'retired_by_activation_of': policy_version,
                    }
                )
                metadata['activation_history'] = activation_history[-10:]
                metadata['retired_by_activation_of'] = policy_version
                row.metadata_payload = metadata
                row.status = 'retired'
                row.retired_at = activated_at
                row.updated_at = activated_at

            if previously_active_rows:
                session.flush()

            target_metadata = dict(target.metadata_payload or {})
            activation_history = list(target_metadata.get('activation_history') or [])
            activation_history.append(
                {
                    'event': 'activated',
                    'activated_at': activated_at.isoformat(),
                    'activated_by': activated_by,
                    'activation_note': activation_note,
                    'previous_status': target.status,
                    'replay_artifact_sha256': promotion_evidence.get('replay_artifact_sha256'),
                }
            )
            target_metadata['activation_history'] = activation_history[-10:]
            target_metadata['promotion_evidence'] = dict(promotion_evidence)
            if activation_note:
                target_metadata['last_activation_note'] = activation_note
            target.metadata_payload = target_metadata
            target.status = 'active'
            target.activated_by = activated_by
            target.activated_at = activated_at
            target.retired_at = None
            target.updated_at = activated_at

            candidate_version = target.source_candidate_version or target.policy_version
            candidate_row = session.execute(
                select(SignalDeciderPolicyCandidate).where(
                    SignalDeciderPolicyCandidate.candidate_version == candidate_version
                )
            ).scalar_one_or_none()
            if candidate_row is not None:
                candidate_evidence = dict(candidate_row.evidence_payload or {})
                candidate_evidence['promotion_evidence'] = dict(promotion_evidence)
                candidate_row.evidence_payload = candidate_evidence
                candidate_row.status = 'activated'
                candidate_row.activated_at = activated_at
                candidate_row.updated_at = activated_at

            session.flush()
            session.refresh(target)
            return _serialize_policy_version_row(target)


class SignalDeciderLoopService:
    def __init__(
        self,
        *,
        repository: SignalDeciderLoopRepository | None = None,
        replay_service: DeciderReplayService | None = None,
    ) -> None:
        self.repository = repository or SignalDeciderLoopRepository()
        self.replay_service = replay_service or DeciderReplayService()

    def get_active_policy_context(self) -> dict[str, Any]:
        try:
            policy_record = self.repository.get_active_policy_version()
            if policy_record is None:
                existing_policy_records = self.repository.list_policy_versions(limit=1)
                if existing_policy_records:
                    raise RuntimeError(
                        'Signal-decider policy registry invariant violated: no active policy exists.'
                    )
                self._ensure_default_policy_version_registered()
                policy_record = self.repository.get_active_policy_version()
            if policy_record is None:
                raise RuntimeError(
                    'Signal-decider policy bootstrap did not persist exactly one active policy.'
                )
            return self._policy_prompt_context(policy_record=policy_record)
        except SQLAlchemyError as exc:
            raise RuntimeError(
                'Signal-decider active policy registry is unavailable; refusing an implicit baseline fallback.'
            ) from exc

    def get_policy_prompt_context(self, *, policy_version: str | None = None) -> dict[str, Any]:
        normalized_policy_version = _normalize_optional_text(policy_version)
        if normalized_policy_version is None:
            return self.get_active_policy_context()
        try:
            self._ensure_policy_versions_registered([normalized_policy_version])
            policy_record = self.repository.get_policy_version(policy_version=normalized_policy_version)
            if policy_record is None:
                return self._fallback_policy_prompt_context(
                    policy_version=normalized_policy_version,
                    status='draft',
                    change_summary='Unregistered signal-decider policy version observed in runtime payload.',
                )
            return self._policy_prompt_context(policy_record=policy_record)
        except SQLAlchemyError:
            return self._fallback_policy_prompt_context(
                policy_version=normalized_policy_version,
                status='draft',
                change_summary='Signal-decider policy registry unavailable; using observed runtime version context.',
            )

    def list_policy_versions(
        self,
        *,
        status: str | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        self._ensure_default_policy_version_registered()
        resolved_status = _normalize_optional_policy_status(status)
        items = [
            self._enrich_policy_version_item(item)
            for item in self.repository.list_policy_versions(
                status=resolved_status,
                limit=_normalize_limit(limit, default=50),
            )
        ]
        status_counts = Counter(str(item.get('status') or '') for item in items if item.get('status'))
        active_policy = self.repository.get_active_policy_version()
        active_policy_version = (
            active_policy.get('policy_version')
            if active_policy is not None
            else next((item['policy_version'] for item in items if item.get('status') == 'active'), None)
        )
        return {
            'request': {
                'status': resolved_status,
                'limit': limit,
            },
            'summary': {
                'count': len(items),
                'status_counts': dict(sorted(status_counts.items())),
                'active_policy_version': active_policy_version,
                'manual_activation_required': True,
            },
            'items': items,
        }

    def get_policy_version_detail(self, *, policy_version: str) -> dict[str, Any]:
        normalized_policy_version = _normalize_optional_text(policy_version)
        if not normalized_policy_version:
            raise ValueError('policy_version is required')
        self._ensure_policy_versions_registered([normalized_policy_version])
        item = self.repository.get_policy_version(policy_version=normalized_policy_version)
        if item is None:
            raise ValueError(f'signal-decider policy version {normalized_policy_version} was not found')
        candidate = self.repository.get_policy_candidate(
            candidate_version=item.get('source_candidate_version') or normalized_policy_version
        )
        enriched_item = self._enrich_policy_version_item(item, candidate=candidate)
        return {
            'request': {
                'policy_version': normalized_policy_version,
            },
            'summary': {
                'is_active': enriched_item.get('status') == 'active',
                'manual_activation_required': True,
            },
            'item': enriched_item,
        }

    def activate_policy_version(
        self,
        *,
        policy_version: str,
        activated_by: str,
        activation_note: str | None = None,
        replay_evidence: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        normalized_policy_version = _normalize_optional_text(policy_version)
        if not normalized_policy_version:
            raise ValueError('policy_version is required')
        normalized_activated_by = _normalize_optional_text(activated_by)
        if not normalized_activated_by:
            raise ValueError('activated_by is required')
        normalized_activation_note = _normalize_optional_text(activation_note)

        self._ensure_default_policy_version_registered()
        self._ensure_policy_versions_registered([normalized_policy_version])
        target = self.repository.get_policy_version(policy_version=normalized_policy_version)
        if target is None:
            raise ValueError(f'signal-decider policy version {normalized_policy_version} was not found')
        if target.get('status') == 'retired':
            raise ValueError('retired policy versions cannot be re-activated')
        if target.get('status') == 'active':
            candidate = self.repository.get_policy_candidate(
                candidate_version=target.get('source_candidate_version') or normalized_policy_version
            )
            return {
                'request': {
                    'policy_version': normalized_policy_version,
                    'activated_by': normalized_activated_by,
                    'activation_note': normalized_activation_note,
                },
                'summary': {
                    'activated': False,
                    'already_active': True,
                    'state_changed': False,
                    'promotion_evidence_validation': 'not_run_already_active',
                    'previous_active_policy_version': normalized_policy_version,
                    'manual_activation_required': True,
                },
                'item': self._enrich_policy_version_item(target, candidate=candidate),
            }

        replay_contract = _policy_promotion_replay_contract(
            policy_version=normalized_policy_version,
            target=target,
        )
        if not isinstance(replay_evidence, dict) or not isinstance(
            replay_evidence.get('replay_artifact'),
            dict,
        ):
            raise ValueError('candidate policy activation requires replay_evidence')
        server_replay_artifact = self.replay_service.replay(**replay_contract)
        activated_at = self._utcnow()
        promotion_evidence = _validate_policy_promotion_evidence(
            policy_version=normalized_policy_version,
            target=target,
            replay_evidence=replay_evidence,
            replay_contract=replay_contract,
            server_replay_artifact=server_replay_artifact,
            validated_at=activated_at,
        )
        previous_active = self.repository.get_active_policy_version()
        activated_record = self.repository.activate_policy_version(
            policy_version=normalized_policy_version,
            activated_by=normalized_activated_by,
            activation_note=normalized_activation_note,
            promotion_evidence=promotion_evidence,
            activated_at=activated_at,
        )
        if activated_record is None:
            raise ValueError(f'signal-decider policy version {normalized_policy_version} was not found')
        candidate = self.repository.get_policy_candidate(
            candidate_version=activated_record.get('source_candidate_version') or normalized_policy_version
        )
        return {
            'request': {
                'policy_version': normalized_policy_version,
                'activated_by': normalized_activated_by,
                'activation_note': normalized_activation_note,
                'replay_artifact_sha256': promotion_evidence['replay_artifact_sha256'],
            },
            'summary': {
                'activated': True,
                'already_active': False,
                'state_changed': True,
                'promotion_evidence_validation': 'passed',
                'previous_active_policy_version': (
                    previous_active.get('policy_version')
                    if previous_active is not None and previous_active.get('policy_version') != normalized_policy_version
                    else None
                ),
                'manual_activation_required': True,
            },
            'item': self._enrich_policy_version_item(activated_record, candidate=candidate),
        }

    def _default_policy_version_record(self, *, status: str) -> dict[str, Any]:
        now = self._utcnow()
        item = self._default_policy_version_item(status=status, now=now)
        return {
            'id': None,
            'policy_version': item['policy_version'],
            'status': item['status'],
            'parent_policy_version': item['parent_policy_version'],
            'source_candidate_version': item['source_candidate_version'],
            'change_summary': item['change_summary'],
            'rule_bundle': item['rule_bundle_payload'],
            'metadata': item['metadata_payload'],
            'created_by': item['created_by'],
            'activated_by': item['activated_by'],
            'created_at': now.isoformat(),
            'activated_at': item['activated_at'].isoformat() if item['activated_at'] else None,
            'retired_at': item['retired_at'].isoformat() if item['retired_at'] else None,
        }

    def _ensure_default_policy_version_registered(self) -> dict[str, Any]:
        existing_default = self.repository.get_policy_version(policy_version=DEFAULT_SIGNAL_DECIDER_POLICY_VERSION)
        if existing_default is not None:
            return existing_default
        current_active = self.repository.get_active_policy_version()
        default_status = 'active' if current_active is None else 'retired'
        default_row = self.repository.bulk_upsert_policy_versions(
            items=[self._default_policy_version_item(status=default_status, now=self._utcnow())]
        )[0]
        return default_row

    def _ensure_policy_versions_registered(self, policy_versions: Sequence[str]) -> dict[str, dict[str, Any]]:
        normalized_policy_versions = sorted(
            {
                value
                for value in (
                    _normalize_optional_text(policy_version)
                    for policy_version in policy_versions
                )
                if value
            }
        )
        if not normalized_policy_versions:
            return {}
        self._ensure_default_policy_version_registered()
        existing_rows = {
            item['policy_version']: item
            for item in self.repository.list_policy_versions(
                policy_versions=normalized_policy_versions,
                limit=max(50, len(normalized_policy_versions) * 2),
            )
        }
        missing_versions = [value for value in normalized_policy_versions if value not in existing_rows]
        if missing_versions:
            current_active = self.repository.get_active_policy_version()
            current_active_version = current_active.get('policy_version') if current_active is not None else None
            observed_rows = []
            for policy_version in missing_versions:
                if policy_version == DEFAULT_SIGNAL_DECIDER_POLICY_VERSION:
                    observed_rows.append(
                        self._observed_policy_version_item(
                            policy_version=policy_version,
                            status='active' if policy_version == current_active_version else 'draft',
                            now=self._utcnow(),
                        )
                    )
                    continue
                snapshot_rows = self.repository.list_decision_snapshots(
                    policy_versions=[policy_version],
                    limit=1,
                )
                if not snapshot_rows:
                    continue
                observed_rows.append(
                    self._observed_policy_version_item(
                        policy_version=policy_version,
                        status='active' if policy_version == current_active_version else 'draft',
                        now=self._utcnow(),
                    )
                )
            if observed_rows:
                created_rows = self.repository.bulk_upsert_policy_versions(items=observed_rows)
                existing_rows.update({item['policy_version']: item for item in created_rows})
        return existing_rows

    def _policy_prompt_context(self, *, policy_record: dict[str, Any]) -> dict[str, Any]:
        metadata = _maybe_dict(policy_record.get('metadata'))
        return {
            'current_version': policy_record.get('policy_version') or DEFAULT_SIGNAL_DECIDER_POLICY_VERSION,
            'status': policy_record.get('status') or 'draft',
            'parent_policy_version': policy_record.get('parent_policy_version'),
            'activation_mode': metadata.get('activation_mode', DEFAULT_SIGNAL_DECIDER_POLICY_ACTIVATION_MODE),
            'candidate_activation_required': bool(metadata.get('candidate_activation_required', True)),
            'change_summary': policy_record.get('change_summary'),
            'rule_bundle': _maybe_dict(policy_record.get('rule_bundle')),
            'activated_at': policy_record.get('activated_at'),
            'activated_by': policy_record.get('activated_by'),
        }

    def _enrich_policy_version_item(
        self,
        policy_record: dict[str, Any],
        *,
        candidate: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        prompt_context = self._policy_prompt_context(policy_record=policy_record)
        return {
            **policy_record,
            'activation_mode': prompt_context['activation_mode'],
            'candidate_activation_required': prompt_context['candidate_activation_required'],
            'candidate': candidate,
        }

    def _default_policy_version_item(
        self,
        *,
        status: str,
        now: datetime,
    ) -> dict[str, Any]:
        activated_at = now if status == 'active' else None
        retired_at = now if status == 'retired' else None
        metadata_payload = {
            'schema_version': 'signal_decider_policy_metadata_v1',
            'policy_origin': 'bootstrap',
            'activation_mode': DEFAULT_SIGNAL_DECIDER_POLICY_ACTIVATION_MODE,
            'candidate_activation_required': True,
            'notes': ['Baseline signal-decider policy registry entry.'],
        }
        if activated_at is not None:
            metadata_payload['activation_history'] = [
                {
                    'event': 'activated',
                    'activated_at': activated_at.isoformat(),
                    'activated_by': DEFAULT_SIGNAL_DECIDER_POLICY_CREATED_BY,
                    'activation_note': 'Baseline policy registry bootstrap.',
                    'previous_status': 'draft',
                }
            ]
        return {
            'policy_version': DEFAULT_SIGNAL_DECIDER_POLICY_VERSION,
            'status': status,
            'parent_policy_version': None,
            'source_candidate_version': None,
            'change_summary': 'Baseline manual-only signal-decider policy.',
            'rule_bundle_payload': self._baseline_rule_bundle(DEFAULT_SIGNAL_DECIDER_POLICY_VERSION),
            'metadata_payload': metadata_payload,
            'created_by': DEFAULT_SIGNAL_DECIDER_POLICY_CREATED_BY,
            'activated_by': DEFAULT_SIGNAL_DECIDER_POLICY_CREATED_BY if activated_at is not None else None,
            'activated_at': activated_at,
            'retired_at': retired_at,
            'created_at': now,
            'updated_at': now,
        }

    def _observed_policy_version_item(
        self,
        *,
        policy_version: str,
        status: str,
        now: datetime,
    ) -> dict[str, Any]:
        activated_at = now if status == 'active' else None
        metadata_payload = {
            'schema_version': 'signal_decider_policy_metadata_v1',
            'policy_origin': 'observed_snapshot_backfill',
            'activation_mode': DEFAULT_SIGNAL_DECIDER_POLICY_ACTIVATION_MODE,
            'candidate_activation_required': True,
            'notes': ['Observed legacy signal-decider policy version registered for queryability.'],
        }
        return {
            'policy_version': policy_version,
            'status': status,
            'parent_policy_version': None,
            'source_candidate_version': None,
            'change_summary': 'Observed legacy signal-decider policy version registered from persisted history.',
            'rule_bundle_payload': self._baseline_rule_bundle(policy_version),
            'metadata_payload': metadata_payload,
            'created_by': 'system:observed_snapshot_backfill',
            'activated_by': 'system:observed_snapshot_backfill' if activated_at is not None else None,
            'activated_at': activated_at,
            'retired_at': None,
            'created_at': now,
            'updated_at': now,
        }

    def _baseline_rule_bundle(self, policy_version: str) -> dict[str, Any]:
        return {
            'schema_version': 'signal_decider_policy_bundle_v1',
            'policy_version': policy_version,
            'review_mode': DEFAULT_SIGNAL_DECIDER_POLICY_ACTIVATION_MODE,
            'human_activation_required': True,
            'policy_constraints': {
                'decision_support_only': True,
                'allow_execution_logic': False,
                'allow_position_sizing': False,
                'allow_leverage_guidance': False,
                'avoid_fake_precision': True,
            },
            'change_set': [],
        }

    def _fallback_policy_prompt_context(
        self,
        *,
        policy_version: str,
        status: str,
        change_summary: str,
    ) -> dict[str, Any]:
        return {
            'current_version': policy_version,
            'status': status,
            'parent_policy_version': None,
            'activation_mode': DEFAULT_SIGNAL_DECIDER_POLICY_ACTIVATION_MODE,
            'candidate_activation_required': True,
            'change_summary': change_summary,
            'rule_bundle': self._baseline_rule_bundle(policy_version),
            'activated_at': None,
            'activated_by': None,
        }

    def prepare_feedback_persistence(
        self,
        *,
        agent_name: str,
        summary_payload: dict[str, Any],
        feedback_payload: dict[str, Any],
        context_payload: dict[str, Any] | None,
    ) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any] | None]:
        if agent_name not in {SIGNAL_DECIDER_AGENT_NAME, SHORT_TERM_DECIDER_AGENT_NAME}:
            return summary_payload, feedback_payload, context_payload

        context = dict(context_payload or {})
        feature_snapshot = build_signal_decider_feature_snapshot(
            symbol_day_context=_maybe_dict(context.get('symbol_day_context')),
            feedback_payload=feedback_payload,
            score_context=_maybe_dict(context.get('scores')),
        )
        enriched_summary = dict(summary_payload)
        enriched_feedback = dict(feedback_payload)
        if agent_name == SIGNAL_DECIDER_AGENT_NAME:
            dispatched_policy_context = _maybe_dict(context.get('signal_decider_policy'))
            dispatched_policy_version = _normalize_optional_text(
                dispatched_policy_context.get('current_version')
            )
            if dispatched_policy_version:
                policy_version = dispatched_policy_version
                policy_context = dispatched_policy_context
                enriched_summary['policy_version'] = policy_version
                enriched_feedback['policy_version'] = policy_version
            else:
                default_policy_context = self.get_active_policy_context()
                policy_version = _policy_version_from_payloads(
                    summary_payload=summary_payload,
                    feedback_payload=feedback_payload,
                    context_payload=context,
                    default_policy_version=default_policy_context.get('current_version'),
                )
                policy_context = self.get_policy_prompt_context(policy_version=policy_version)
                enriched_summary.setdefault('policy_version', policy_version)
                enriched_feedback.setdefault('policy_version', policy_version)
            context['signal_decider_policy'] = policy_context
            context['signal_decider_trace'] = {
                'policy_version': policy_version,
                'decision_action': _normalize_action(
                    feedback_payload.get('next_day_open_action') or feedback_payload.get('preferred_action')
                ),
                'feature_snapshot': feature_snapshot,
                'traceability': _maybe_dict(feedback_payload.get('traceability')),
            }

        decision_delta = build_decision_delta(
            role=agent_name,
            payload=enriched_feedback,
            market_date=(
                feedback_payload.get('market_date')
                or summary_payload.get('market_date')
                or context.get('market_date')
            ),
            symbol=(
                feedback_payload.get('symbol')
                or summary_payload.get('symbol')
                or _maybe_dict(context.get('symbol_day_context')).get('symbol')
            ),
            previous_decision_context=_maybe_dict(context.get('previous_decision_context')) or None,
        )
        enriched_feedback = _attach_decision_delta_to_payload(
            agent_name=agent_name,
            payload=enriched_feedback,
            decision_delta=decision_delta,
        )
        return enriched_summary, enriched_feedback, context

    def prepare_snapshot_persistence_item(
        self,
        *,
        feedback_id: int | None,
        market_date: str | date,
        symbol: str,
        agent_name: str,
        agent_version: str | None,
        run_id: str | None,
        summary_payload: dict[str, Any],
        feedback_payload: dict[str, Any],
        normalized_feedback_payload: dict[str, Any] | None = None,
        context_payload: dict[str, Any] | None,
        received_at: str | datetime | None,
    ) -> dict[str, Any] | None:
        if agent_name == SIGNAL_DECIDER_AGENT_NAME:
            normalized_market_date = _normalize_market_date(market_date)
            response_payload = _maybe_dict(normalized_feedback_payload) or _maybe_dict(feedback_payload)
            request_payload = dict(_maybe_dict(context_payload))
            filtered_data_quality_warnings, resolved_data_quality_warnings = (
                _filter_pre_decider_resolved_data_quality_warnings(
                    response_payload.get('data_quality_warnings'),
                    request_payload,
                )
            )
            if resolved_data_quality_warnings:
                response_payload = {
                    **response_payload,
                    'data_quality_warnings': filtered_data_quality_warnings,
                }
                request_payload = _attach_pre_decider_warning_resolution(
                    request_payload=request_payload,
                    resolved_warnings=resolved_data_quality_warnings,
                )
            default_policy_context = self.get_policy_prompt_context(
                policy_version=_maybe_dict(request_payload.get('signal_decider_policy')).get('current_version')
            )
            policy_version = _policy_version_from_payloads(
                summary_payload=summary_payload,
                feedback_payload=response_payload,
                context_payload=request_payload,
                default_policy_version=default_policy_context.get('current_version'),
            )
            request_payload.setdefault('signal_decider_policy', self.get_policy_prompt_context(policy_version=policy_version))
            feature_snapshot = _maybe_dict(
                _maybe_dict(request_payload.get('signal_decider_trace')).get('feature_snapshot')
            )
            if not feature_snapshot:
                feature_snapshot = build_signal_decider_feature_snapshot(
                    symbol_day_context=_maybe_dict(request_payload.get('symbol_day_context')),
                    feedback_payload=response_payload,
                    score_context=(
                        _maybe_dict(request_payload.get('scores'))
                        or _maybe_dict(_maybe_dict(request_payload.get('symbol_day_context')).get('scores'))
                    ),
                )
            decision_action = _normalize_action(
                response_payload.get('next_day_open_action') or response_payload.get('preferred_action')
            )
            thesis_summary = str(
                response_payload.get('thesis_summary')
                or response_payload.get('summary')
                or summary_payload.get('summary')
                or ''
            ).strip()
            wait_reason, _wait_reason_issues = derive_wait_reason(
                role=agent_name,
                action=decision_action,
                payload=response_payload,
            )
            if wait_reason is not None:
                response_payload = {
                    **response_payload,
                    'wait_reason': wait_reason,
                }
            decision_delta = build_decision_delta(
                role=agent_name,
                payload=response_payload,
                market_date=normalized_market_date,
                symbol=symbol,
                previous_decision_context=_maybe_dict(request_payload.get('previous_decision_context')) or None,
                feedback_id=feedback_id,
                received_at=received_at.isoformat() if isinstance(received_at, datetime) else received_at,
            )
            response_payload = _attach_decision_delta_to_payload(
                agent_name=agent_name,
                payload=response_payload,
                decision_delta=decision_delta,
            )
            traceability_payload = _maybe_dict(request_payload.get('signal_decider_trace')).get('traceability')
            if not isinstance(traceability_payload, dict) or not traceability_payload.get('schema_version'):
                traceability_payload = build_signal_decider_traceability_snapshot(
                    agent_name=agent_name,
                    agent_version=agent_version,
                    feedback_id=feedback_id,
                    decision_run_id=run_id,
                    market_date=normalized_market_date,
                    symbol=symbol,
                    policy_version=policy_version,
                    decision_action=decision_action,
                    thesis_summary=thesis_summary,
                    wait_reason=wait_reason,
                    summary_payload=summary_payload,
                    feedback_payload=response_payload,
                    context_payload=request_payload,
                    feature_snapshot=feature_snapshot,
                )
            traceability_payload = {
                **_maybe_dict(traceability_payload),
                'final_action_rationale': {
                    **_maybe_dict(_maybe_dict(traceability_payload).get('final_action_rationale')),
                    'decision_delta': decision_delta,
                },
            }
            return {
                'feedback_id': feedback_id,
                'market_date': normalized_market_date,
                'symbol': symbol,
                'agent_name': agent_name,
                'agent_version': agent_version,
                'decision_run_id': run_id,
                'feedback_received_at': _normalize_optional_datetime(received_at),
                'policy_version': policy_version,
                'decision_action': decision_action,
                'preferred_action': _normalize_action(response_payload.get('preferred_action')),
                'next_day_open_action': _normalize_action(response_payload.get('next_day_open_action')),
                'entry_price_basis': _normalize_optional_text(
                    str(response_payload.get('entry_price_basis'))
                    if response_payload.get('entry_price_basis') is not None
                    else None,
                    default='next_open',
                )
                or 'next_open',
                'target_price': _to_int(response_payload.get('target_price')),
                'expected_return_pct': _to_float(response_payload.get('expected_return_pct')),
                'stop_loss_price': _to_int(response_payload.get('stop_loss_price')),
                'suggested_holding_period': _normalize_optional_text(
                    str(response_payload.get('suggested_holding_period'))
                    if response_payload.get('suggested_holding_period') is not None
                    else None,
                    max_length=64,
                ),
                'confidence_score_10': _to_float(response_payload.get('confidence_score_10')),
                'conviction_score_10': _to_float(response_payload.get('conviction_score_10')),
                'thesis_summary': thesis_summary,
                'supporting_evidence_payload': _normalize_text_list(response_payload.get('supporting_evidence')),
                'decision_risks_payload': _normalize_text_list(response_payload.get('decision_risks')),
                'invalidation_conditions_payload': _normalize_text_list(
                    response_payload.get('invalidation_conditions')
                ),
                'data_quality_warnings_payload': _normalize_text_list(
                    response_payload.get('data_quality_warnings')
                ),
                'specialist_disagreement_payload': _normalize_text_list(
                    response_payload.get('specialist_disagreement')
                ),
                'traceability_payload': traceability_payload,
                'input_feature_snapshot_payload': feature_snapshot,
                'request_payload': request_payload,
                'response_payload': response_payload,
                'response_summary_payload': _maybe_dict(summary_payload),
            }

        if agent_name == SHORT_TERM_DECIDER_AGENT_NAME:
            normalized_market_date = _normalize_market_date(market_date)
            response_payload = _maybe_dict(normalized_feedback_payload) or _maybe_dict(feedback_payload)
            request_payload = dict(_maybe_dict(context_payload))
            filtered_data_quality_warnings, resolved_data_quality_warnings = (
                _filter_pre_decider_resolved_data_quality_warnings(
                    response_payload.get('data_quality_warnings'),
                    request_payload,
                )
            )
            if resolved_data_quality_warnings:
                response_payload = {
                    **response_payload,
                    'data_quality_warnings': filtered_data_quality_warnings,
                }
                request_payload = _attach_pre_decider_warning_resolution(
                    request_payload=request_payload,
                    resolved_warnings=resolved_data_quality_warnings,
                )
            tactical_action = _normalize_short_term_action(
                response_payload.get('tactical_action') or response_payload.get('preferred_action')
            )
            generic_action = _short_term_generic_action(tactical_action)
            policy_version = (
                _normalize_optional_text(response_payload.get('policy_version'))
                or _normalize_optional_text(summary_payload.get('policy_version'))
                or DEFAULT_SHORT_TERM_DECIDER_POLICY_VERSION
            )
            thesis_summary = str(
                response_payload.get('thesis_summary')
                or response_payload.get('summary')
                or summary_payload.get('summary')
                or ''
            ).strip()
            wait_reason, _wait_reason_issues = derive_wait_reason(
                role=agent_name,
                action=tactical_action,
                payload=response_payload,
            )
            if wait_reason is not None:
                response_payload = {
                    **response_payload,
                    'wait_reason': wait_reason,
                }
            decision_delta = build_decision_delta(
                role=agent_name,
                payload=response_payload,
                market_date=normalized_market_date,
                symbol=symbol,
                previous_decision_context=_maybe_dict(request_payload.get('previous_decision_context')) or None,
                feedback_id=feedback_id,
                received_at=received_at.isoformat() if isinstance(received_at, datetime) else received_at,
            )
            response_payload = _attach_decision_delta_to_payload(
                agent_name=agent_name,
                payload=response_payload,
                decision_delta=decision_delta,
            )
            traceability_payload = _maybe_dict(response_payload.get('traceability'))
            if not isinstance(traceability_payload, dict) or not traceability_payload.get('schema_version'):
                traceability_payload = build_short_term_decider_traceability_snapshot(
                    agent_name=agent_name,
                    agent_version=agent_version,
                    feedback_id=feedback_id,
                    decision_run_id=run_id,
                    market_date=normalized_market_date,
                    symbol=symbol,
                    policy_version=policy_version,
                    tactical_action=tactical_action,
                    thesis_summary=thesis_summary,
                    wait_reason=wait_reason,
                    summary_payload=summary_payload,
                    feedback_payload=response_payload,
                    context_payload=request_payload,
                )
            traceability_payload = {
                **_maybe_dict(traceability_payload),
                'final_action_rationale': {
                    **_maybe_dict(_maybe_dict(traceability_payload).get('final_action_rationale')),
                    'decision_delta': decision_delta,
                },
            }
            feature_snapshot = {
                'symbol_day_context': _maybe_dict(request_payload.get('symbol_day_context')),
                'scores': _maybe_dict(request_payload.get('scores')),
                'market_context': _maybe_dict(request_payload.get('market_context')),
                'meta': {
                    'source_agent_name': agent_name,
                    'tactical_action': tactical_action,
                    'has_trigger_price': response_payload.get('trigger_price') is not None,
                    'has_chase_limit_price': response_payload.get('chase_limit_price') is not None,
                    'has_target_price': response_payload.get('target_price') is not None,
                    'has_stop_loss_price': response_payload.get('stop_loss_price') is not None,
                },
            }
            return {
                'feedback_id': feedback_id,
                'market_date': normalized_market_date,
                'symbol': symbol,
                'agent_name': agent_name,
                'agent_version': agent_version,
                'decision_run_id': run_id,
                'feedback_received_at': _normalize_optional_datetime(received_at),
                'policy_version': policy_version,
                'decision_action': generic_action,
                'preferred_action': generic_action,
                'next_day_open_action': generic_action,
                'entry_price_basis': 'trigger_limit',
                'target_price': _to_int(response_payload.get('target_price')),
                'expected_return_pct': None,
                'stop_loss_price': _to_int(response_payload.get('stop_loss_price')),
                'suggested_holding_period': _normalize_optional_text(
                    str(response_payload.get('expected_holding_period'))
                    if response_payload.get('expected_holding_period') is not None
                    else None,
                    max_length=64,
                ),
                'confidence_score_10': _to_float(response_payload.get('confidence_score_10')),
                'conviction_score_10': _to_float(response_payload.get('conviction_score_10')),
                'thesis_summary': thesis_summary,
                'supporting_evidence_payload': _normalize_text_list(response_payload.get('supporting_evidence')),
                'decision_risks_payload': _normalize_text_list(
                    response_payload.get('tactical_risks') or response_payload.get('decision_risks')
                ),
                'invalidation_conditions_payload': _normalize_text_list(
                    response_payload.get('invalidation_conditions')
                ),
                'data_quality_warnings_payload': _normalize_text_list(
                    response_payload.get('data_quality_warnings')
                ),
                'specialist_disagreement_payload': [],
                'traceability_payload': traceability_payload,
                'input_feature_snapshot_payload': feature_snapshot,
                'request_payload': request_payload,
                'response_payload': response_payload,
                'response_summary_payload': _maybe_dict(summary_payload),
            }

        return None

    def list_decisions(
        self,
        *,
        market_date: str | date | None = None,
        market_date_from: str | date | None = None,
        market_date_to: str | date | None = None,
        symbol: str | None = None,
        action: str | None = None,
        policy_version: str | None = None,
        verdict: str | None = None,
        has_missed_opportunity: bool | None = None,
        horizons: Sequence[int] | None = None,
        evaluation_version: str | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        normalized_from, normalized_to = _resolve_market_date_window(
            market_date=market_date,
            market_date_from=market_date_from,
            market_date_to=market_date_to,
        )
        normalized_symbol = _normalize_optional_symbol(symbol)
        normalized_action = _normalize_optional_action_filter(action)
        normalized_policy_version = _normalize_optional_text(policy_version)
        normalized_verdict = _normalize_optional_verdict(verdict)
        normalized_horizons = _normalize_horizons(horizons)
        resolved_limit = _normalize_limit(limit, default=50)
        resolved_evaluation_version = (
            _normalize_optional_text(evaluation_version, default=DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION)
            or DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION
        )
        action_counts: Counter[str] = Counter()
        verdict_counts: Counter[str] = Counter()
        items: list[dict[str, Any]] = []
        snapshot_offset = 0
        while len(items) < resolved_limit:
            batch_limit = resolved_limit - len(items)
            rows = self.repository.list_decision_snapshots(
                market_date_from=normalized_from,
                market_date_to=normalized_to,
                symbols=[normalized_symbol] if normalized_symbol else None,
                decision_actions=[normalized_action] if normalized_action else None,
                policy_versions=[normalized_policy_version] if normalized_policy_version else None,
                limit=batch_limit,
                offset=snapshot_offset,
            )
            if not rows:
                break
            snapshot_offset += len(rows)
            evaluations_by_snapshot = self._group_by_snapshot_id(
                self.repository.list_evaluations(
                    decision_snapshot_ids=[row.id for row in rows],
                    horizons=normalized_horizons,
                    evaluation_version=resolved_evaluation_version,
                )
            )
            for row in rows:
                evaluations = evaluations_by_snapshot.get(row.id, [])
                if not self._decision_matches_evaluation_filters(
                    evaluations=evaluations,
                    verdict=normalized_verdict,
                    has_missed_opportunity=has_missed_opportunity,
                ):
                    continue
                decision = self._build_decision_snapshot(row)
                evaluation_summary = self._build_evaluation_summary(
                    evaluations=evaluations,
                    evaluation_version=resolved_evaluation_version,
                )
                item = {
                    **decision,
                    'explanation': self._build_decision_explanation(
                        decision=decision,
                        evaluations=evaluations,
                    ),
                    'evaluation_summary': evaluation_summary,
                }
                items.append(item)
                action_counts[decision['decision']['action']] += 1
                verdict_counts.update(evaluation_summary.get('verdict_counts') or {})
                if len(items) >= resolved_limit:
                    break
            if len(rows) < batch_limit:
                break
        return {
            'request': {
                'market_date': normalized_from.isoformat() if normalized_from == normalized_to else None,
                'market_date_from': normalized_from.isoformat(),
                'market_date_to': normalized_to.isoformat(),
                'symbol': normalized_symbol,
                'action': normalized_action,
                'policy_version': normalized_policy_version,
                'verdict': normalized_verdict,
                'has_missed_opportunity': has_missed_opportunity,
                'horizons': normalized_horizons,
                'evaluation_version': resolved_evaluation_version,
                'limit': limit,
            },
            'summary': {
                'count': len(items),
                'evaluated_count': sum(
                    1 for item in items if _maybe_dict(item.get('evaluation_summary')).get('evaluated')
                ),
                'decision_actions': dict(sorted(action_counts.items())),
                'policy_versions': sorted({item['policy_version'] for item in items}),
                'verdict_counts': dict(sorted(verdict_counts.items())),
            },
            'items': items,
        }

    def get_decision_detail(
        self,
        *,
        snapshot_id: int,
        horizons: Sequence[int] | None = None,
        evaluation_version: str | None = None,
    ) -> dict[str, Any]:
        normalized_snapshot_id = int(snapshot_id)
        normalized_horizons = _normalize_horizons(horizons)
        resolved_evaluation_version = (
            _normalize_optional_text(evaluation_version, default=DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION)
            or DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION
        )
        row = self.repository.get_decision_snapshot(snapshot_id=normalized_snapshot_id)
        if row is None:
            raise ValueError(f'signal-decider decision snapshot {normalized_snapshot_id} was not found')
        detail_item = self._build_decision_detail_items(
            rows=[row],
            horizons=normalized_horizons,
            evaluation_version=resolved_evaluation_version,
            refresh_actual_execution_outcomes=True,
        )[0]
        return {
            'request': {
                'snapshot_id': normalized_snapshot_id,
                'horizons': normalized_horizons,
                'evaluation_version': resolved_evaluation_version,
            },
            'summary': {
                'evaluated_count': int(_maybe_dict(detail_item.get('coverage_summary')).get('computed_count') or 0),
                'outcome_count': len(detail_item['outcomes']),
                'actual_execution_outcome_count': len(detail_item['actual_execution_outcomes']),
                'coverage': detail_item.get('coverage_summary'),
            },
            'item': detail_item,
        }

    def get_review_calendar(
        self,
        *,
        month: str,
        horizons: Sequence[int] | None = None,
        primary_horizon_days: int = DEFAULT_SIGNAL_DECIDER_REVIEW_PRIMARY_HORIZON,
        evaluation_version: str | None = None,
    ) -> dict[str, Any]:
        normalized_month, market_date_from, market_date_to = _resolve_calendar_month_window(month)
        resolved_horizons, resolved_primary_horizon = _resolve_review_horizons(
            horizons,
            primary_horizon_days=primary_horizon_days,
        )
        resolved_evaluation_version = (
            _normalize_optional_text(evaluation_version, default=DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION)
            or DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION
        )
        rows = self.repository.list_decision_snapshots(
            market_date_from=market_date_from,
            market_date_to=market_date_to,
            dedupe_feedback_results=True,
        )
        items, summary = self._build_calendar_summary_items(
            rows=rows,
            horizons=resolved_horizons,
            primary_horizon_days=resolved_primary_horizon,
            evaluation_version=resolved_evaluation_version,
        )
        return {
            'request': {
                'month': normalized_month,
                'market_date_from': market_date_from.isoformat(),
                'market_date_to': market_date_to.isoformat(),
                'horizons': resolved_horizons,
                'primary_horizon_days': resolved_primary_horizon,
                'evaluation_version': resolved_evaluation_version,
            },
            'read_model': self._build_replay_read_model_descriptor(),
            'taxonomy': self._build_replay_review_taxonomy(),
            'summary': summary,
            'items': items,
        }

    def get_review_date(
        self,
        *,
        market_date: str | date,
        horizons: Sequence[int] | None = None,
        primary_horizon_days: int = DEFAULT_SIGNAL_DECIDER_REVIEW_PRIMARY_HORIZON,
        evaluation_version: str | None = None,
    ) -> dict[str, Any]:
        normalized_market_date = _normalize_market_date(market_date)
        resolved_horizons, resolved_primary_horizon = _resolve_review_horizons(
            horizons,
            primary_horizon_days=primary_horizon_days,
        )
        resolved_evaluation_version = (
            _normalize_optional_text(evaluation_version, default=DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION)
            or DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION
        )
        rows = self.repository.list_decision_snapshots(
            market_date=normalized_market_date,
            dedupe_feedback_results=True,
        )
        items = self._build_review_items(
            rows=rows,
            horizons=resolved_horizons,
            primary_horizon_days=resolved_primary_horizon,
            evaluation_version=resolved_evaluation_version,
            include_detail_payloads=False,
        )
        return {
            'request': {
                'market_date': normalized_market_date.isoformat(),
                'horizons': resolved_horizons,
                'primary_horizon_days': resolved_primary_horizon,
                'evaluation_version': resolved_evaluation_version,
            },
            'read_model': self._build_replay_read_model_descriptor(),
            'taxonomy': self._build_replay_review_taxonomy(),
            'summary': self._build_review_items_summary(
                items=items,
                horizons=resolved_horizons,
                primary_horizon_days=resolved_primary_horizon,
                evaluation_version=resolved_evaluation_version,
            ),
            'items': items,
        }

    def get_review_detail(
        self,
        *,
        market_date: str | date,
        snapshot_id: int,
        horizons: Sequence[int] | None = None,
        primary_horizon_days: int = DEFAULT_SIGNAL_DECIDER_REVIEW_PRIMARY_HORIZON,
        evaluation_version: str | None = None,
    ) -> dict[str, Any]:
        normalized_market_date = _normalize_market_date(market_date)
        normalized_snapshot_id = int(snapshot_id)
        resolved_horizons, resolved_primary_horizon = _resolve_review_horizons(
            horizons,
            primary_horizon_days=primary_horizon_days,
        )
        resolved_evaluation_version = (
            _normalize_optional_text(evaluation_version, default=DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION)
            or DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION
        )
        row = self.repository.get_decision_snapshot(snapshot_id=normalized_snapshot_id)
        if row is None:
            raise ValueError(f'signal-decider decision snapshot {normalized_snapshot_id} was not found')
        if row.market_date != normalized_market_date:
            raise ValueError(
                f'signal-decider decision snapshot {normalized_snapshot_id} does not belong to market date '
                f'{normalized_market_date.isoformat()}'
            )
        items = self._build_review_items(
            rows=[row],
            horizons=resolved_horizons,
            primary_horizon_days=resolved_primary_horizon,
            evaluation_version=resolved_evaluation_version,
            include_detail_payloads=True,
        )
        detail_item = items[0]
        return {
            'request': {
                'market_date': normalized_market_date.isoformat(),
                'snapshot_id': normalized_snapshot_id,
                'horizons': resolved_horizons,
                'primary_horizon_days': resolved_primary_horizon,
                'evaluation_version': resolved_evaluation_version,
            },
            'read_model': self._build_replay_read_model_descriptor(),
            'taxonomy': self._build_replay_review_taxonomy(),
            'summary': {
                'market_date': normalized_market_date.isoformat(),
                'symbol': detail_item['symbol'],
                'review_status': detail_item['review']['status'],
                'status_reason': detail_item['review'].get('status_reason'),
                'insight_code': detail_item['review']['insight']['code'],
                'insight_priority': detail_item['review']['narrative']['insight_priority'],
                'headline': detail_item['review']['narrative']['headline'],
                'primary_path_marker': detail_item['review']['path_analysis']['path_marker'],
            },
            'item': detail_item,
        }

    def get_diagnostics(
        self,
        *,
        market_date: str | date,
        symbol: str | None = None,
        evaluation_version: str | None = None,
        limit: int = 20,
    ) -> dict[str, Any]:
        normalized_market_date = _normalize_market_date(market_date)
        normalized_symbol = _normalize_optional_symbol(symbol)
        resolved_evaluation_version = (
            _normalize_optional_text(evaluation_version, default=DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION)
            or DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION
        )
        rows = self.repository.list_decision_snapshots(
            market_date=normalized_market_date,
            symbols=[normalized_symbol] if normalized_symbol else None,
            limit=_normalize_limit(limit, default=20),
        )
        items = self._build_decision_detail_items(
            rows=rows,
            horizons=None,
            evaluation_version=resolved_evaluation_version,
            refresh_actual_execution_outcomes=True,
        )
        return {
            'request': {
                'market_date': normalized_market_date.isoformat(),
                'symbol': normalized_symbol,
                'evaluation_version': resolved_evaluation_version,
                'limit': limit,
            },
            'summary': {
                'count': len(items),
                'evaluated_count': sum(
                    int(_maybe_dict(item.get('coverage_summary')).get('computed_count') or 0) > 0
                    for item in items
                ),
                'actual_execution_outcome_count': sum(len(item['actual_execution_outcomes']) for item in items),
                'coverage': self._build_coverage_summary(
                    coverage_items=[
                        coverage
                        for item in items
                        for coverage in list(item.get('coverage') or [])
                        if isinstance(coverage, dict)
                    ]
                ),
            },
            'items': items,
        }

    def get_aggregate_diagnostics(
        self,
        *,
        market_date: str | date | None = None,
        market_date_from: str | date | None = None,
        market_date_to: str | date | None = None,
        symbols: Sequence[str] | None = None,
        action: str | None = None,
        policy_version: str | None = None,
        horizons: Sequence[int] | None = None,
        evaluation_version: str | None = None,
        contributor_limit: int = 20,
    ) -> dict[str, Any]:
        normalized_from, normalized_to = _resolve_market_date_window(
            market_date=market_date,
            market_date_from=market_date_from,
            market_date_to=market_date_to,
        )
        normalized_symbols = _normalize_symbols(symbols)
        normalized_action = _normalize_optional_action_filter(action)
        normalized_policy_version = _normalize_optional_text(policy_version)
        normalized_horizons = _normalize_horizons(horizons)
        resolved_evaluation_version = (
            _normalize_optional_text(evaluation_version, default=DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION)
            or DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION
        )
        rows = self.repository.list_decision_snapshots(
            market_date_from=normalized_from,
            market_date_to=normalized_to,
            symbols=normalized_symbols or None,
            decision_actions=[normalized_action] if normalized_action else None,
            policy_versions=[normalized_policy_version] if normalized_policy_version else None,
            dedupe_feedback_results=True,
        )
        snapshot_ids = [row.id for row in rows]
        evaluations = self.repository.list_evaluations(
            decision_snapshot_ids=snapshot_ids,
            horizons=normalized_horizons,
            evaluation_version=resolved_evaluation_version,
        )
        evaluations_by_snapshot = self._group_by_snapshot_id(evaluations)
        return {
            'request': {
                'market_date': normalized_from.isoformat() if normalized_from == normalized_to else None,
                'market_date_from': normalized_from.isoformat(),
                'market_date_to': normalized_to.isoformat(),
                'symbols': normalized_symbols,
                'action': normalized_action,
                'policy_version': normalized_policy_version,
                'horizons': normalized_horizons,
                'evaluation_version': resolved_evaluation_version,
                'contributor_limit': _normalize_limit(contributor_limit, default=20),
            },
            'summary': self._build_aggregate_summary(rows=rows, evaluations=evaluations),
            'aggregates': {
                'by_horizon': self._build_aggregate_groups(
                    evaluations=evaluations,
                    group_key='horizon_days',
                ),
                'by_policy_version': self._build_aggregate_groups(
                    evaluations=evaluations,
                    group_key='policy_version',
                ),
            },
            'contributors': self._build_contributor_report(
                rows=rows,
                evaluations_by_snapshot=evaluations_by_snapshot,
                limit=_normalize_limit(contributor_limit, default=20),
            ),
        }

    @staticmethod
    def _build_failed_decision_snapshot_identity(
        row: SignalDeciderDecisionSnapshotRow,
    ) -> dict[str, Any]:
        """Keep malformed input visible without parsing the failing payload."""

        return {
            'snapshot_id': int(row.id),
            'feedback_id': row.feedback_id,
            'decision_run_id': row.decision_run_id,
            'agent_name': row.agent_name,
            'market_date': row.market_date.isoformat(),
            'symbol': row.symbol,
            'policy_version': row.policy_version,
            'decision_provenance': {},
            'decision': {},
            'summary': '',
            'wait_reason': None,
            'decision_delta': {},
            'supporting_evidence': [],
            'decision_risks': [],
            'invalidation_conditions': [],
            'data_quality_warnings': [],
            'specialist_disagreement': [],
            'traceability': {},
            'feature_snapshot': {},
            'received_at': (
                row.feedback_received_at.isoformat()
                if row.feedback_received_at
                else None
            ),
            'created_at': row.created_at.isoformat() if row.created_at else None,
        }

    @staticmethod
    def _evaluation_failure_evidence(
        *,
        snapshot_row: SignalDeciderDecisionSnapshotRow,
        horizons: Sequence[int],
        reason: str,
        exc: Exception,
    ) -> dict[str, Any]:
        normalized_horizons = sorted({int(horizon) for horizon in horizons})
        return {
            'decision_snapshot_id': int(snapshot_row.id),
            'feedback_id': snapshot_row.feedback_id,
            'market_date': snapshot_row.market_date.isoformat(),
            'symbol': snapshot_row.symbol,
            'horizon_days': normalized_horizons,
            'failed_evaluation_count': len(normalized_horizons),
            'reason': reason,
            'failure_reason': reason,
            'error_type': type(exc).__name__,
            'error_message': str(exc)[:500],
            'retryable': True,
        }

    def _bulk_upsert_evaluations_with_snapshot_isolation(
        self,
        *,
        snapshot_groups: Sequence[
            tuple[SignalDeciderDecisionSnapshotRow, Sequence[dict[str, Any]]]
        ],
        horizons: Sequence[int],
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        if not snapshot_groups:
            return [], []
        all_items = [
            item
            for _snapshot_row, snapshot_items in snapshot_groups
            for item in snapshot_items
        ]
        snapshot_rows_by_id = {
            int(snapshot_row.id): snapshot_row
            for snapshot_row, _snapshot_items in snapshot_groups
        }
        snapshot_items_by_id = {
            int(snapshot_row.id): snapshot_items
            for snapshot_row, snapshot_items in snapshot_groups
        }
        persisted: list[dict[str, Any]] = []
        failures: list[dict[str, Any]] = []
        for chunk_items in _iter_snapshot_atomic_bulk_upsert_chunks(all_items):
            try:
                persisted.extend(
                    self.repository.bulk_upsert_evaluations(
                        items=chunk_items,
                    )
                )
                continue
            except Exception:
                pass
            chunk_snapshot_ids = list(
                dict.fromkeys(
                    int(item['decision_snapshot_id'])
                    for item in chunk_items
                )
            )
            for snapshot_id in chunk_snapshot_ids:
                snapshot_row = snapshot_rows_by_id[snapshot_id]
                snapshot_items = snapshot_items_by_id[snapshot_id]
                try:
                    persisted.extend(
                        self.repository.bulk_upsert_evaluations(
                            items=snapshot_items,
                        )
                    )
                except Exception as exc:
                    failures.append(
                        self._evaluation_failure_evidence(
                            snapshot_row=snapshot_row,
                            horizons=horizons,
                            reason=(
                                'signal_decider_evaluation_row_persistence_failed'
                            ),
                            exc=exc,
                        )
                    )
        return persisted, failures

    def _bulk_upsert_realized_outcomes_with_snapshot_isolation(
        self,
        *,
        snapshot_groups: Sequence[
            tuple[SignalDeciderDecisionSnapshotRow, Sequence[dict[str, Any]]]
        ],
        horizons: Sequence[int],
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        if not snapshot_groups:
            return [], []
        all_items = [
            item
            for _snapshot_row, snapshot_items in snapshot_groups
            for item in snapshot_items
        ]
        snapshot_rows_by_id = {
            int(snapshot_row.id): snapshot_row
            for snapshot_row, _snapshot_items in snapshot_groups
        }
        snapshot_items_by_id = {
            int(snapshot_row.id): snapshot_items
            for snapshot_row, snapshot_items in snapshot_groups
        }
        persisted: list[dict[str, Any]] = []
        failures: list[dict[str, Any]] = []
        for chunk_items in _iter_snapshot_atomic_bulk_upsert_chunks(all_items):
            try:
                persisted.extend(
                    self.repository.bulk_upsert_realized_outcomes(
                        items=chunk_items,
                    )
                )
                continue
            except Exception:
                pass
            chunk_snapshot_ids = list(
                dict.fromkeys(
                    int(item['decision_snapshot_id'])
                    for item in chunk_items
                )
            )
            for snapshot_id in chunk_snapshot_ids:
                snapshot_row = snapshot_rows_by_id[snapshot_id]
                snapshot_items = snapshot_items_by_id[snapshot_id]
                try:
                    persisted.extend(
                        self.repository.bulk_upsert_realized_outcomes(
                            items=snapshot_items,
                        )
                    )
                except Exception as exc:
                    failures.append(
                        self._evaluation_failure_evidence(
                            snapshot_row=snapshot_row,
                            horizons=horizons,
                            reason=(
                                'signal_decider_outcome_row_persistence_failed'
                            ),
                            exc=exc,
                        )
                    )
        return persisted, failures

    def compute_evaluations(
        self,
        *,
        market_date_from: str | date,
        market_date_to: str | date,
        symbols: Sequence[str] | None = None,
        horizons: Sequence[int] | None = None,
        evaluation_version: str | None = None,
        force_recompute: bool = False,
    ) -> dict[str, Any]:
        normalized_from = _normalize_market_date(market_date_from)
        normalized_to = _normalize_market_date(market_date_to)
        if normalized_from > normalized_to:
            raise ValueError('market_date_from must be on or before market_date_to')
        normalized_symbols = _normalize_symbols(symbols)
        normalized_horizons = _normalize_horizons(horizons)
        resolved_version = (
            _normalize_optional_text(evaluation_version, default=DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION)
            or DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION
        )
        evaluation_profile = self._resolve_evaluation_profile(resolved_version)

        def build_summary(
            *,
            decisions_considered: int,
            outcomes_upserted: int,
            evaluations_upserted: int,
            graded_count: int,
            pending_count: int,
            coverage_summary: dict[str, Any],
            evaluation_failures: Sequence[dict[str, Any]] = (),
        ) -> dict[str, Any]:
            not_computed_count = int(coverage_summary.get('not_computed_count') or 0)
            retry_debt_snapshot_ids = sorted(
                {
                    int(failure['decision_snapshot_id'])
                    for failure in evaluation_failures
                }
            )
            failed_count = sum(
                int(failure.get('failed_evaluation_count') or 0)
                for failure in evaluation_failures
            )
            warnings: list[str] = []
            status = 'completed'
            reason: str | None = None
            if failed_count > 0:
                status = 'partial' if evaluations_upserted > 0 else 'failed'
                reason = (
                    'signal_decider_evaluation_partial_failure'
                    if evaluations_upserted > 0
                    else 'signal_decider_evaluation_all_failed'
                )
                warnings.append(
                    f'{failed_count} signal-decider evaluation horizon(s) remain '
                    'retry debt after snapshot-isolated persistence.'
                )
            uncovered_not_computed_count = max(
                not_computed_count - failed_count,
                0,
            )
            if uncovered_not_computed_count > 0:
                warnings.append(
                    f'{uncovered_not_computed_count} mature signal-decider horizon(s) remain '
                    'not_computed after evaluation refresh.'
                )
            if force_recompute and not_computed_count > 0:
                status = 'failed'
                reason = reason or 'signal_decider_evaluation_coverage_incomplete'
            return {
                'status': status,
                'reason': reason,
                'failure_reason': reason,
                'decisions_considered': decisions_considered,
                'outcomes_upserted': outcomes_upserted,
                'evaluations_upserted': evaluations_upserted,
                'graded_count': graded_count,
                'pending_count': pending_count,
                'failed_count': failed_count,
                'failed_items': failed_count,
                'failed_snapshot_count': len(retry_debt_snapshot_ids),
                'retry_debt_count': failed_count,
                'retry_debt_snapshot_ids': retry_debt_snapshot_ids,
                'coverage': coverage_summary,
                'computed_count': int(coverage_summary.get('computed_count') or 0),
                'pending_maturity_count': int(coverage_summary.get('pending_maturity_count') or 0),
                'insufficient_price_data_count': int(
                    coverage_summary.get('insufficient_price_data_count') or 0
                ),
                'not_computed_count': not_computed_count,
                'warning_count': len(warnings),
                'warnings': warnings,
            }

        rows = self.repository.list_decision_snapshots(
            market_date_from=normalized_from,
            market_date_to=normalized_to,
            symbols=normalized_symbols or None,
            dedupe_feedback_results=True,
            lightweight_results=True,
        )
        rows = [
            row
            for row in rows
            if is_decision_snapshot_valid_for_source_date(row)
        ]
        if not rows:
            summary = build_summary(
                decisions_considered=0,
                outcomes_upserted=0,
                evaluations_upserted=0,
                graded_count=0,
                pending_count=0,
                coverage_summary=self._build_coverage_summary(
                    coverage_items=[]
                ),
            )
            return {
                'status': summary['status'],
                'request': {
                    'market_date_from': normalized_from.isoformat(),
                    'market_date_to': normalized_to.isoformat(),
                    'symbols': normalized_symbols,
                    'horizons': normalized_horizons,
                    'evaluation_version': resolved_version,
                    'evaluation_rule_set_version': evaluation_profile.rule_set_version,
                    'force_recompute': force_recompute,
                },
                'summary': summary,
                'evaluation_failures': [],
                'evaluation_failure_evidence': {},
                'retry_debt_count': 0,
                'retry_debt_snapshot_ids': [],
                'items': [],
            }

        max_horizon = max(normalized_horizons)
        outcome_groups: list[
            tuple[SignalDeciderDecisionSnapshotRow, list[dict[str, Any]]]
        ] = []
        decision_snapshots: dict[int, dict[str, Any]] = {}
        evaluation_failures: list[dict[str, Any]] = []
        for row in rows:
            snapshot_items: list[dict[str, Any]] = []
            try:
                decision = self._build_decision_snapshot(row)
                decision_snapshots[row.id] = decision
                future_bars = self._load_future_price_bars(
                    symbol=row.symbol,
                    market_date=row.market_date,
                    max_horizon=max_horizon,
                )
                latest_available_trade_date = self._load_latest_available_trade_date(
                    symbol=row.symbol,
                    market_date=row.market_date,
                )
                for horizon_days in normalized_horizons:
                    snapshot_items.append(
                        self._build_realized_outcome_item(
                            snapshot_row=row,
                            decision=decision,
                            future_bars=future_bars,
                            latest_available_trade_date=latest_available_trade_date,
                            horizon_days=horizon_days,
                        )
                    )
            except Exception as exc:
                evaluation_failures.append(
                    self._evaluation_failure_evidence(
                        snapshot_row=row,
                        horizons=normalized_horizons,
                        reason=(
                            'signal_decider_outcome_row_construction_failed'
                        ),
                        exc=exc,
                    )
                )
                continue
            outcome_groups.append((row, snapshot_items))

        (
            persisted_outcomes,
            outcome_persistence_failures,
        ) = self._bulk_upsert_realized_outcomes_with_snapshot_isolation(
            snapshot_groups=outcome_groups,
            horizons=normalized_horizons,
        )
        evaluation_failures.extend(outcome_persistence_failures)
        outcomes_by_key = {
            (item['decision_snapshot_id'], item['horizon_days']): item
            for item in persisted_outcomes
        }
        evaluation_groups: list[
            tuple[SignalDeciderDecisionSnapshotRow, list[dict[str, Any]]]
        ] = []
        failed_snapshot_ids = {
            int(failure['decision_snapshot_id'])
            for failure in evaluation_failures
        }
        for row in rows:
            if int(row.id) in failed_snapshot_ids:
                continue
            decision = decision_snapshots[row.id]
            snapshot_items: list[dict[str, Any]] = []
            try:
                for horizon_days in normalized_horizons:
                    outcome = outcomes_by_key[(row.id, horizon_days)]
                    snapshot_items.append(
                        self._build_evaluation_item(
                            snapshot_row=row,
                            decision=decision,
                            outcome=outcome,
                            horizon_days=horizon_days,
                            evaluation_version=resolved_version,
                            evaluation_profile=evaluation_profile,
                        )
                    )
            except Exception as exc:
                evaluation_failures.append(
                    self._evaluation_failure_evidence(
                        snapshot_row=row,
                        horizons=normalized_horizons,
                        reason=(
                            'signal_decider_evaluation_row_construction_failed'
                        ),
                        exc=exc,
                    )
                )
                continue
            evaluation_groups.append((row, snapshot_items))
        (
            persisted_evaluations,
            persistence_failures,
        ) = self._bulk_upsert_evaluations_with_snapshot_isolation(
            snapshot_groups=evaluation_groups,
            horizons=normalized_horizons,
        )
        evaluation_failures.extend(persistence_failures)
        evaluation_failures.sort(
            key=lambda failure: int(failure['decision_snapshot_id'])
        )
        evaluation_failure_by_snapshot = {
            int(failure['decision_snapshot_id']): failure
            for failure in evaluation_failures
        }
        outcomes_by_snapshot = self._group_by_snapshot_id(persisted_outcomes)
        evaluations_by_snapshot = self._group_by_snapshot_id(persisted_evaluations)
        items: list[dict[str, Any]] = []
        for row in rows:
            decision_snapshot = decision_snapshots.get(row.id)
            if decision_snapshot is None:
                decision_snapshot = self._build_failed_decision_snapshot_identity(
                    row
                )
            item = {
                **decision_snapshot,
                'outcomes': outcomes_by_snapshot.get(row.id, []),
                'evaluations': evaluations_by_snapshot.get(row.id, []),
            }
            failure = evaluation_failure_by_snapshot.get(row.id)
            if failure is not None:
                item['evaluation_failure'] = failure
            items.append(item)
        graded_count = sum(
            1 for item in persisted_evaluations if item.get('evaluation_status') == 'graded'
        )
        pending_count = sum(
            1 for item in persisted_evaluations if item.get('evaluation_status') != 'graded'
        )
        coverage_items = [
            _maybe_dict(item.get('coverage'))
            for item in persisted_evaluations
            if isinstance(item, dict)
        ]
        coverage_items.extend(
            {'status_reason': 'not_computed'}
            for failure in evaluation_failures
            for _horizon in failure['horizon_days']
        )
        coverage_summary = self._build_coverage_summary(coverage_items=coverage_items)
        summary = build_summary(
            decisions_considered=len(rows),
            outcomes_upserted=len(persisted_outcomes),
            evaluations_upserted=len(persisted_evaluations),
            graded_count=graded_count,
            pending_count=pending_count,
            coverage_summary=coverage_summary,
            evaluation_failures=evaluation_failures,
        )
        result = {
            'status': summary['status'],
            'request': {
                'market_date_from': normalized_from.isoformat(),
                'market_date_to': normalized_to.isoformat(),
                'symbols': normalized_symbols,
                'horizons': normalized_horizons,
                'evaluation_version': resolved_version,
                'evaluation_rule_set_version': evaluation_profile.rule_set_version,
                'force_recompute': force_recompute,
            },
            'summary': summary,
            'evaluation_failures': evaluation_failures,
            'evaluation_failure_evidence': {
                str(failure['decision_snapshot_id']): failure
                for failure in evaluation_failures
            },
            'retry_debt_count': summary['retry_debt_count'],
            'retry_debt_snapshot_ids': summary['retry_debt_snapshot_ids'],
            'items': items,
        }
        if summary['reason'] is not None:
            result['reason'] = summary['reason']
            result['failure_reason'] = summary['failure_reason']
        return result

    def compute_recent_evaluations(
        self,
        *,
        as_of_market_date: str | date,
        lookback_days: int = DEFAULT_SIGNAL_DECIDER_EVALUATION_LOOKBACK_DAYS,
        symbols: Sequence[str] | None = None,
        horizons: Sequence[int] | None = None,
        evaluation_version: str | None = None,
        force_recompute: bool = False,
    ) -> dict[str, Any]:
        normalized_market_date = _normalize_market_date(as_of_market_date)
        resolved_lookback_days = max(1, int(lookback_days))
        market_date_from = normalized_market_date - timedelta(days=resolved_lookback_days)
        result = self.compute_evaluations(
            market_date_from=market_date_from,
            market_date_to=normalized_market_date,
            symbols=symbols,
            horizons=horizons,
            evaluation_version=evaluation_version,
            force_recompute=force_recompute,
        )
        request_payload = dict(result.get('request') or {})
        request_payload['as_of_market_date'] = normalized_market_date.isoformat()
        request_payload['lookback_days'] = resolved_lookback_days
        result['request'] = request_payload
        return result

    def list_evaluations(
        self,
        *,
        market_date: str | date,
        symbol: str | None = None,
        horizons: Sequence[int] | None = None,
        evaluation_version: str | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        normalized_market_date = _normalize_market_date(market_date)
        normalized_symbol = _normalize_optional_symbol(symbol)
        normalized_horizons = _normalize_horizons(horizons)
        resolved_version = (
            _normalize_optional_text(evaluation_version, default=DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION)
            or DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION
        )
        rows = self.repository.list_decision_snapshots(
            market_date=normalized_market_date,
            symbols=[normalized_symbol] if normalized_symbol else None,
            dedupe_feedback_results=True,
            limit=_normalize_limit(limit, default=50),
        )
        snapshot_ids = [row.id for row in rows]
        outcomes_by_snapshot = self._group_by_snapshot_id(
            self.repository.list_realized_outcomes(
                decision_snapshot_ids=snapshot_ids,
                horizons=normalized_horizons,
            )
        )
        evaluations_by_snapshot = self._group_by_snapshot_id(
            self.repository.list_evaluations(
                decision_snapshot_ids=snapshot_ids,
                horizons=normalized_horizons,
                evaluation_version=resolved_version,
            )
        )
        items = []
        all_coverage_items: list[dict[str, Any]] = []
        for row in rows:
            resolved_outcomes = outcomes_by_snapshot.get(row.id, [])
            resolved_evaluations = evaluations_by_snapshot.get(row.id, [])
            future_bars = self._load_future_price_bars(
                symbol=row.symbol,
                market_date=row.market_date,
                max_horizon=max(normalized_horizons),
            )
            latest_available_trade_date = self._load_latest_available_trade_date(
                symbol=row.symbol,
                market_date=row.market_date,
            )
            outcomes_by_horizon = {
                int(item.get('horizon_days') or 0): item
                for item in resolved_outcomes
            }
            evaluations_by_horizon = {
                int(item.get('horizon_days') or 0): item
                for item in resolved_evaluations
            }
            coverage = [
                self._build_horizon_coverage(
                    snapshot_row=row,
                    future_bars=future_bars,
                    latest_available_trade_date=latest_available_trade_date,
                    horizon_days=horizon_days,
                    outcome=outcomes_by_horizon.get(horizon_days),
                    evaluation=evaluations_by_horizon.get(horizon_days),
                )
                for horizon_days in normalized_horizons
            ]
            all_coverage_items.extend(coverage)
            items.append(
                {
                    **self._build_decision_snapshot(row),
                    'outcomes': resolved_outcomes,
                    'evaluations': resolved_evaluations,
                    'coverage': coverage,
                    'coverage_summary': self._build_coverage_summary(coverage_items=coverage),
                }
            )
        return {
            'request': {
                'market_date': normalized_market_date.isoformat(),
                'symbol': normalized_symbol,
                'horizons': normalized_horizons,
                'evaluation_version': resolved_version,
                'limit': limit,
            },
            'summary': {
                'count': len(items),
                'evaluated_count': sum(
                    1
                    for item in items
                    if any(
                        str(coverage.get('status_reason') or '') == 'computed'
                        for coverage in list(item.get('coverage') or [])
                    )
                ),
                'stored_evaluation_count': sum(len(list(item.get('evaluations') or [])) for item in items),
                'coverage': self._build_coverage_summary(coverage_items=all_coverage_items),
            },
            'items': items,
        }

    def generate_policy_candidates(
        self,
        *,
        market_date_from: str | date,
        market_date_to: str | date,
        symbols: Sequence[str] | None = None,
        horizons: Sequence[int] | None = None,
        primary_horizon_days: int = 5,
        evaluation_version: str | None = None,
        min_sample_size: int = 3,
        force_recompute: bool = False,
    ) -> dict[str, Any]:
        normalized_from = _normalize_market_date(market_date_from)
        normalized_to = _normalize_market_date(market_date_to)
        normalized_symbols = sorted(_normalize_symbols(symbols))
        normalized_horizons = _normalize_horizons(horizons)
        if primary_horizon_days not in normalized_horizons:
            raise ValueError('primary_horizon_days must be included in horizons')
        resolved_version = (
            _normalize_optional_text(evaluation_version, default=DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION)
            or DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION
        )
        self.compute_evaluations(
            market_date_from=normalized_from,
            market_date_to=normalized_to,
            symbols=normalized_symbols,
            horizons=normalized_horizons,
            evaluation_version=resolved_version,
            force_recompute=force_recompute,
        )
        snapshot_rows = self.repository.list_decision_snapshots(
            market_date_from=normalized_from,
            market_date_to=normalized_to,
            symbols=normalized_symbols or None,
            dedupe_feedback_results=True,
        )
        snapshot_rows = [
            row
            for row in snapshot_rows
            if is_decision_snapshot_valid_for_source_date(row)
        ]
        (
            snapshot_rows,
            model_identity_exclusions,
            model_identity_cohort,
        ) = select_model_identity_cohort_rows(
            snapshot_rows,
            role=SIGNAL_DECIDER_AGENT_NAME,
            expected_model=expected_decider_model(
                SIGNAL_DECIDER_AGENT_NAME,
                settings_obj=settings,
            ),
        )
        snapshots_by_id = {row.id: row for row in snapshot_rows}
        evaluations = self.repository.list_evaluations_by_range(
            market_date_from=normalized_from,
            market_date_to=normalized_to,
            symbols=normalized_symbols or None,
            horizons=[primary_horizon_days],
            evaluation_version=resolved_version,
        )
        candidate_groups: dict[tuple[str, str, str, str, str], dict[str, Any]] = {}
        for evaluation in evaluations:
            if evaluation.get('evaluation_status') != 'graded':
                continue
            snapshot_id = int(evaluation['decision_snapshot_id'])
            snapshot_row = snapshots_by_id.get(snapshot_id)
            if snapshot_row is None:
                continue
            decision = self._build_decision_snapshot(snapshot_row)
            feature_flags = self._build_feature_flags(decision['feature_snapshot'])
            if not feature_flags:
                continue
            decision_action = str(evaluation.get('decision_action') or decision['decision']['action'])
            grade_label = str(evaluation.get('grade_label') or '')
            support_flag = self._candidate_support_flag(
                decision_action=decision_action,
                grade_label=grade_label,
            )
            if support_flag is None:
                continue
            for feature_key, feature_value in feature_flags:
                base_policy_version = decision['policy_version']
                group_key = (
                    base_policy_version,
                    decision_action,
                    support_flag['candidate_kind'],
                    feature_key,
                    feature_value,
                )
                group = candidate_groups.setdefault(
                    group_key,
                    {
                        'base_policy_version': base_policy_version,
                        'decision_action': decision_action,
                        'candidate_kind': support_flag['candidate_kind'],
                        'feature_key': feature_key,
                        'feature_value': feature_value,
                        'total_count': 0,
                        'support_count': 0,
                        'counterexamples': 0,
                        'samples': [],
                    },
                )
                group['total_count'] += 1
                if support_flag['supports_candidate']:
                    group['support_count'] += 1
                    if len(group['samples']) < 10:
                        group['samples'].append(
                            {
                                'snapshot_id': snapshot_id,
                                'feedback_id': evaluation.get('feedback_id'),
                                'symbol': decision['symbol'],
                                'market_date': decision['market_date'],
                                'grade_label': grade_label,
                                'summary': decision['summary'],
                                'close_return_pct': evaluation.get('diagnostics', {}).get('close_return_pct'),
                                'max_upside_return_pct': evaluation.get('diagnostics', {}).get('max_upside_return_pct'),
                            }
                        )

        candidate_items: list[dict[str, Any]] = []
        for group in candidate_groups.values():
            support_count = int(group['support_count'])
            total_count = int(group['total_count'])
            if total_count < min_sample_size or support_count < min_sample_size:
                continue
            support_ratio = support_count / total_count if total_count else 0.0
            if support_ratio < 0.60:
                continue
            contradiction_count = total_count - support_count
            candidate_version = self._candidate_version(
                base_policy_version=group['base_policy_version'],
                evaluation_version=resolved_version,
                horizon_days=primary_horizon_days,
                candidate_kind=group['candidate_kind'],
                feature_key=group['feature_key'],
                feature_value=group['feature_value'],
                market_date_from=normalized_from,
                market_date_to=normalized_to,
                symbols=normalized_symbols,
                model_identity_cohort=model_identity_cohort,
            )
            summary = self._candidate_summary(
                decision_action=group['decision_action'],
                candidate_kind=group['candidate_kind'],
                feature_key=group['feature_key'],
                feature_value=group['feature_value'],
                support_ratio=support_ratio,
                support_count=support_count,
                total_count=total_count,
                horizon_days=primary_horizon_days,
            )
            hypothesis = self._candidate_hypothesis(
                decision_action=group['decision_action'],
                candidate_kind=group['candidate_kind'],
                feature_key=group['feature_key'],
                feature_value=group['feature_value'],
                horizon_days=primary_horizon_days,
            )
            candidate_items.append(
                {
                    'candidate_version': candidate_version,
                    'base_policy_version': group['base_policy_version'],
                    'evaluation_version': resolved_version,
                    'market_date_from': normalized_from,
                    'market_date_to': normalized_to,
                    'horizon_days': primary_horizon_days,
                    'focus_action': group['decision_action'],
                    'candidate_kind': group['candidate_kind'],
                    'feature_key': group['feature_key'],
                    'feature_value': group['feature_value'],
                    'affected_decisions_count': total_count,
                    'support_count': support_count,
                    'contradiction_count': contradiction_count,
                    'support_ratio': round(support_ratio, 6),
                    'status': DEFAULT_POLICY_CANDIDATE_STATUS,
                    'activation_mode': 'manual_only',
                    'summary': summary,
                    'hypothesis': hypothesis,
                    'evidence_payload': {
                        'support_ratio': round(support_ratio, 6),
                        'support_count': support_count,
                        'contradiction_count': contradiction_count,
                        'sample_decisions': group['samples'],
                        'market_date_from': normalized_from.isoformat(),
                        'market_date_to': normalized_to.isoformat(),
                        'symbols': normalized_symbols,
                        'model_identity_cohort': model_identity_cohort,
                    },
                    'recommendation_payload': {
                        'proposed_policy_version': candidate_version,
                        'base_policy_version': group['base_policy_version'],
                        'activation_mode': 'manual_only',
                        'candidate_kind': group['candidate_kind'],
                        'feature_gate': {
                            'key': group['feature_key'],
                            'value': group['feature_value'],
                        },
                        'review_note': 'Candidate generation is automatic; activation must remain manual.',
                    },
                    'generated_at': self._utcnow(),
                    'created_at': self._utcnow(),
                    'updated_at': self._utcnow(),
                    'activated_at': None,
                }
            )

        self._ensure_policy_versions_registered(
            [item['base_policy_version'] for item in candidate_items]
        )
        persisted_candidates = self.repository.bulk_upsert_policy_candidates(items=candidate_items)
        persisted_policy_versions = self.repository.bulk_upsert_policy_versions(
            items=[
                self._policy_version_item_from_candidate(candidate_item)
                for candidate_item in candidate_items
            ]
        )
        policy_versions_by_version = {
            item['policy_version']: self._enrich_policy_version_item(item)
            for item in persisted_policy_versions
        }
        enriched_candidates = [
            {
                **candidate,
                'policy_version': candidate['candidate_version'],
                'policy_status': policy_versions_by_version.get(candidate['candidate_version'], {}).get('status'),
                'policy_version_record': policy_versions_by_version.get(candidate['candidate_version']),
            }
            for candidate in persisted_candidates
        ]
        return {
            'request': {
                'market_date_from': normalized_from.isoformat(),
                'market_date_to': normalized_to.isoformat(),
                'symbols': normalized_symbols,
                'horizons': normalized_horizons,
                'primary_horizon_days': primary_horizon_days,
                'evaluation_version': resolved_version,
                'min_sample_size': min_sample_size,
                'force_recompute': force_recompute,
                'model_identity_cohort': model_identity_cohort,
            },
            'summary': {
                'evaluations_considered': sum(
                    1
                    for evaluation in evaluations
                    if int(evaluation['decision_snapshot_id']) in snapshots_by_id
                ),
                'model_identity_excluded_count': len(model_identity_exclusions),
                'candidates_generated': len(enriched_candidates),
                'policy_versions_registered': len(persisted_policy_versions),
                'manual_activation_required': True,
            },
            'items': enriched_candidates,
        }

    def list_policy_candidates(
        self,
        *,
        status: str | None = None,
        evaluation_version: str | None = None,
        base_policy_version: str | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        resolved_version = _normalize_optional_text(evaluation_version)
        resolved_status = _normalize_optional_text(status)
        resolved_policy_version = _normalize_optional_text(base_policy_version)
        items = self.repository.list_policy_candidates(
            status=resolved_status,
            evaluation_version=resolved_version,
            base_policy_version=resolved_policy_version,
            limit=_normalize_limit(limit, default=50),
        )
        policy_versions_by_version = {
            item['policy_version']: self._enrich_policy_version_item(item)
            for item in self.repository.list_policy_versions(
                policy_versions=[candidate['candidate_version'] for candidate in items],
                limit=max(50, len(items) * 2),
            )
        }
        enriched_items = [
            {
                **candidate,
                'policy_version': candidate['candidate_version'],
                'policy_status': policy_versions_by_version.get(candidate['candidate_version'], {}).get('status'),
                'policy_version_record': policy_versions_by_version.get(candidate['candidate_version']),
            }
            for candidate in items
        ]
        return {
            'request': {
                'status': resolved_status,
                'evaluation_version': resolved_version,
                'base_policy_version': resolved_policy_version,
                'limit': limit,
            },
            'summary': {
                'count': len(enriched_items),
                'manual_activation_required': True,
            },
            'items': enriched_items,
        }

    def _build_decision_detail_items(
        self,
        *,
        rows: Sequence[SignalDeciderDecisionSnapshotRow],
        horizons: Sequence[int] | None,
        evaluation_version: str,
        refresh_actual_execution_outcomes: bool = False,
    ) -> list[dict[str, Any]]:
        snapshot_ids = [row.id for row in rows]
        if not snapshot_ids:
            return []
        outcomes_by_snapshot = self._group_by_snapshot_id(
            self.repository.list_realized_outcomes(
                decision_snapshot_ids=snapshot_ids,
                horizons=horizons,
            )
        )
        evaluations_by_snapshot = self._group_by_snapshot_id(
            self.repository.list_evaluations(
                decision_snapshot_ids=snapshot_ids,
                horizons=horizons,
                evaluation_version=evaluation_version,
            )
        )
        actual_execution_by_snapshot = self._group_execution_outcomes_by_snapshot_id(
            signal_decider_execution_outcome_service.list_snapshot_outcomes(
                decision_snapshot_ids=snapshot_ids,
                refresh=refresh_actual_execution_outcomes,
            )
        )
        return [
            self._build_decision_detail_item(
                row=row,
                horizons=horizons,
                evaluation_version=evaluation_version,
                outcomes=outcomes_by_snapshot.get(row.id, []),
                evaluations=evaluations_by_snapshot.get(row.id, []),
                actual_execution_outcomes=actual_execution_by_snapshot.get(row.id, []),
            )
            for row in rows
        ]

    def _build_decision_detail_item(
        self,
        *,
        row: SignalDeciderDecisionSnapshotRow,
        horizons: Sequence[int] | None,
        evaluation_version: str,
        outcomes: Sequence[dict[str, Any]] | None = None,
        evaluations: Sequence[dict[str, Any]] | None = None,
        actual_execution_outcomes: Sequence[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        resolved_outcomes = list(outcomes) if outcomes is not None else self.repository.list_realized_outcomes(
            decision_snapshot_ids=[row.id],
            horizons=horizons,
        )
        resolved_evaluations = (
            list(evaluations)
            if evaluations is not None
            else self.repository.list_evaluations(
                decision_snapshot_ids=[row.id],
                horizons=horizons,
                evaluation_version=evaluation_version,
            )
        )
        resolved_actual_execution_outcomes = (
            list(actual_execution_outcomes)
            if actual_execution_outcomes is not None
            else signal_decider_execution_outcome_service.list_snapshot_outcomes(
                decision_snapshot_ids=[row.id],
                refresh=False,
            )
        )
        decision = self._build_decision_snapshot(row)
        request_payload = _maybe_dict(row.request_payload)
        resolved_horizons = _normalize_horizons(horizons)
        future_bars = self._load_future_price_bars(
            symbol=row.symbol,
            market_date=row.market_date,
            max_horizon=max(resolved_horizons),
        )
        latest_available_trade_date = self._load_latest_available_trade_date(
            symbol=row.symbol,
            market_date=row.market_date,
        )
        outcomes_by_horizon = {
            int(item.get('horizon_days') or 0): item
            for item in resolved_outcomes
        }
        evaluations_by_horizon = {
            int(item.get('horizon_days') or 0): item
            for item in resolved_evaluations
        }
        coverage = [
            self._build_horizon_coverage(
                snapshot_row=row,
                future_bars=future_bars,
                latest_available_trade_date=latest_available_trade_date,
                horizon_days=horizon_days,
                outcome=outcomes_by_horizon.get(horizon_days),
                evaluation=evaluations_by_horizon.get(horizon_days),
            )
            for horizon_days in resolved_horizons
        ]
        return {
            **decision,
            'explanation': self._build_decision_explanation(
                decision=decision,
                evaluations=resolved_evaluations,
            ),
            'evaluation_summary': self._build_evaluation_summary(
                evaluations=resolved_evaluations,
                evaluation_version=evaluation_version,
            ),
            'market_context': request_payload.get('market_context'),
            'request_payload': request_payload,
            'response_payload': _maybe_dict(row.response_payload),
            'response_summary': _maybe_dict(row.response_summary_payload),
            'upstream_summaries': request_payload.get('upstream_summaries'),
            'upstream_traceability': request_payload.get('upstream_traceability'),
            'outcomes': resolved_outcomes,
            'evaluations': resolved_evaluations,
            'coverage': coverage,
            'coverage_summary': self._build_coverage_summary(coverage_items=coverage),
            'actual_execution_summary': signal_decider_execution_outcome_service.build_summary(
                items=resolved_actual_execution_outcomes,
            ),
            'actual_execution_outcomes': resolved_actual_execution_outcomes,
        }

    def _decision_matches_evaluation_filters(
        self,
        *,
        evaluations: Sequence[dict[str, Any]],
        verdict: str | None,
        has_missed_opportunity: bool | None,
    ) -> bool:
        if verdict is not None and not any(item.get('grade_label') == verdict for item in evaluations):
            return False
        if has_missed_opportunity is not None:
            resolved_has_missed = any(item.get('missed_opportunity') is True for item in evaluations)
            if resolved_has_missed != has_missed_opportunity:
                return False
        return True

    def _build_decision_explanation(
        self,
        *,
        decision: dict[str, Any],
        evaluations: Sequence[dict[str, Any]],
    ) -> dict[str, Any]:
        traceability = _maybe_dict(decision.get('traceability'))
        factor_contributions = _maybe_dict(traceability.get('factor_contributions'))
        gate_checks = _maybe_dict(traceability.get('gate_checks'))
        evaluation_summary = self._build_evaluation_summary(
            evaluations=evaluations,
            evaluation_version=None,
        )
        return {
            'decision_action': _maybe_dict(decision.get('decision')).get('action'),
            'summary': decision.get('summary'),
            'wait_reason': _maybe_dict(decision.get('wait_reason')) or None,
            'decision_delta': _maybe_dict(decision.get('decision_delta')) or None,
            'supporting_evidence': list(decision.get('supporting_evidence') or []),
            'decision_risks': list(decision.get('decision_risks') or []),
            'invalidation_conditions': list(decision.get('invalidation_conditions') or []),
            'feature_flags': list(factor_contributions.get('feature_flags') or []),
            'data_quality_warnings': list(
                factor_contributions.get('data_quality_warnings') or decision.get('data_quality_warnings') or []
            ),
            'specialist_disagreement': list(
                factor_contributions.get('specialist_disagreement') or decision.get('specialist_disagreement') or []
            ),
            'gate_checks': {
                'required_upstream_roles': list(gate_checks.get('required_upstream_roles') or []),
                'available_upstream_roles': list(gate_checks.get('available_upstream_roles') or []),
                'missing_upstream_roles': list(gate_checks.get('missing_upstream_roles') or []),
                'decision_support_only': bool(gate_checks.get('decision_support_only')),
                'allow_execution_logic': bool(gate_checks.get('allow_execution_logic')),
                'has_data_warnings': bool(gate_checks.get('has_data_warnings')),
                'has_specialist_disagreement': bool(gate_checks.get('has_specialist_disagreement')),
                'traceability_symbol_matches': bool(gate_checks.get('traceability_symbol_matches', True)),
                'traceability_market_date_matches': bool(gate_checks.get('traceability_market_date_matches', True)),
                'traceability_agent_name_matches': bool(gate_checks.get('traceability_agent_name_matches', True)),
            },
            'upstream_references': _maybe_dict(traceability.get('upstream_references')),
            'latest_evaluation': evaluation_summary.get('latest_graded'),
        }

    def _build_evaluation_summary(
        self,
        *,
        evaluations: Sequence[dict[str, Any]],
        evaluation_version: str | None,
    ) -> dict[str, Any]:
        sorted_evaluations = sorted(evaluations, key=lambda item: int(item.get('horizon_days') or 0))
        verdict_counts: Counter[str] = Counter()
        status_reason_counts: Counter[str] = Counter()
        graded_count = 0
        pending_count = 0
        latest_graded: dict[str, Any] | None = None
        horizons: list[dict[str, Any]] = []
        for evaluation in sorted_evaluations:
            evaluation_status = str(evaluation.get('evaluation_status') or '')
            grade_label = str(evaluation.get('grade_label') or '')
            horizon_days = int(evaluation.get('horizon_days') or 0)
            status_reason = _normalize_optional_text(
                str(evaluation.get('status_reason')) if evaluation.get('status_reason') is not None else None
            )
            projection = {
                'horizon_days': horizon_days,
                'evaluation_status': evaluation_status,
                'status_reason': status_reason,
                'grade_label': grade_label,
                'missed_opportunity': evaluation.get('missed_opportunity'),
                'grade_score': _to_float(evaluation.get('grade_score')),
            }
            horizons.append(projection)
            if status_reason:
                status_reason_counts[status_reason] += 1
            if evaluation_status == 'graded':
                graded_count += 1
                if grade_label:
                    verdict_counts[grade_label] += 1
                latest_graded = projection
            else:
                pending_count += 1
        return {
            'evaluation_version': evaluation_version,
            'evaluated': graded_count > 0,
            'stored_horizon_count': len(sorted_evaluations),
            'graded_horizon_count': graded_count,
            'pending_horizon_count': pending_count,
            'status_reason_counts': dict(sorted(status_reason_counts.items())),
            'has_missed_opportunity': any(item.get('missed_opportunity') is True for item in sorted_evaluations),
            'verdict_counts': dict(sorted(verdict_counts.items())),
            'latest_graded': latest_graded,
            'horizons': horizons,
        }

    def _build_aggregate_summary(
        self,
        *,
        rows: Sequence[SignalDeciderDecisionSnapshotRow],
        evaluations: Sequence[dict[str, Any]],
    ) -> dict[str, Any]:
        verdict_counts: Counter[str] = Counter(
            str(item.get('grade_label'))
            for item in evaluations
            if item.get('evaluation_status') == 'graded' and item.get('grade_label')
        )
        return {
            'decision_count': len(rows),
            'symbol_count': len({row.symbol for row in rows}),
            'policy_versions': sorted({row.policy_version for row in rows if row.policy_version}),
            'decision_actions': dict(
                sorted(Counter(row.decision_action for row in rows if row.decision_action).items())
            ),
            'evaluation_count': len(evaluations),
            'graded_count': sum(1 for item in evaluations if item.get('evaluation_status') == 'graded'),
            'pending_count': sum(1 for item in evaluations if item.get('evaluation_status') != 'graded'),
            'verdict_counts': dict(sorted(verdict_counts.items())),
        }

    def _build_aggregate_groups(
        self,
        *,
        evaluations: Sequence[dict[str, Any]],
        group_key: str,
    ) -> list[dict[str, Any]]:
        grouped: dict[Any, list[dict[str, Any]]] = {}
        for evaluation in evaluations:
            grouped.setdefault(evaluation.get(group_key), []).append(evaluation)
        items: list[dict[str, Any]] = []
        for group_value, group_evaluations in grouped.items():
            payload = self._aggregate_metric_payload(group_evaluations)
            payload[group_key] = group_value
            items.append(payload)
        if group_key == 'horizon_days':
            items.sort(key=lambda item: int(item.get('horizon_days') or 0))
        else:
            items.sort(key=lambda item: str(item.get(group_key) or ''))
        return items

    def _aggregate_metric_payload(self, evaluations: Sequence[dict[str, Any]]) -> dict[str, Any]:
        graded = [item for item in evaluations if item.get('evaluation_status') == 'graded']
        verdict_counts: Counter[str] = Counter(
            str(item.get('grade_label')) for item in graded if item.get('grade_label')
        )
        action_counts: Counter[str] = Counter(
            str(item.get('decision_action')) for item in evaluations if item.get('decision_action')
        )
        buy_items = [item for item in graded if item.get('decision_action') == 'buy']
        wait_items = [item for item in graded if item.get('decision_action') == 'wait']
        reject_items = [item for item in graded if item.get('decision_action') == 'reject']
        close_returns = self._collect_diagnostic_metric(graded, 'close_return_pct')
        max_upside_returns = self._collect_diagnostic_metric(graded, 'max_upside_return_pct')
        max_drawdown_returns = self._collect_diagnostic_metric(graded, 'max_drawdown_return_pct')
        grade_scores = [_to_float(item.get('grade_score')) for item in graded if _to_float(item.get('grade_score')) is not None]
        return {
            'evaluation_count': len(evaluations),
            'graded_count': len(graded),
            'pending_count': len(evaluations) - len(graded),
            'decision_action_counts': dict(sorted(action_counts.items())),
            'verdict_counts': dict(sorted(verdict_counts.items())),
            'buy_precision': self._rate(
                numerator=sum(1 for item in buy_items if item.get('grade_label') == 'good_buy'),
                denominator=len(buy_items),
            ),
            'avg_close_return_pct': self._average(close_returns),
            'avg_max_upside_return_pct': self._average(max_upside_returns),
            'avg_max_drawdown_return_pct': self._average(max_drawdown_returns),
            'avg_grade_score': self._average(grade_scores),
            'stop_hit_rate': self._diagnostic_bool_rate(buy_items, 'stop_hit'),
            'target_hit_rate': self._diagnostic_bool_rate(buy_items, 'target_hit'),
            'severe_drawdown_before_target_rate': self._diagnostic_bool_rate(
                buy_items,
                'severe_drawdown_before_target',
            ),
            'wait_missed_opportunity_rate': self._rate(
                numerator=sum(1 for item in wait_items if item.get('missed_opportunity') is True),
                denominator=len(wait_items),
            ),
            'reject_missed_opportunity_rate': self._rate(
                numerator=sum(1 for item in reject_items if item.get('missed_opportunity') is True),
                denominator=len(reject_items),
            ),
        }

    def _build_contributor_report(
        self,
        *,
        rows: Sequence[SignalDeciderDecisionSnapshotRow],
        evaluations_by_snapshot: dict[int, list[dict[str, Any]]],
        limit: int,
    ) -> dict[str, Any]:
        factor_buckets: dict[tuple[str, str], dict[str, Any]] = {}
        gate_buckets: dict[tuple[str, str], dict[str, Any]] = {}
        for row in rows:
            evaluations = [
                item
                for item in evaluations_by_snapshot.get(row.id, [])
                if item.get('evaluation_status') == 'graded'
            ]
            if not evaluations:
                continue
            decision = self._build_decision_snapshot(row)
            factor_tokens, gate_tokens = self._build_contributor_tokens(
                _maybe_dict(decision.get('traceability'))
            )
            for evaluation in evaluations:
                self._update_contributor_buckets(
                    buckets=factor_buckets,
                    tokens=factor_tokens,
                    row=row,
                    evaluation=evaluation,
                )
                self._update_contributor_buckets(
                    buckets=gate_buckets,
                    tokens=gate_tokens,
                    row=row,
                    evaluation=evaluation,
                )
        return {
            'factors': self._finalize_contributor_buckets(factor_buckets, limit=limit),
            'gates': self._finalize_contributor_buckets(gate_buckets, limit=limit),
        }

    def _build_contributor_tokens(
        self,
        traceability: dict[str, Any],
    ) -> tuple[list[tuple[str, str]], list[tuple[str, str]]]:
        factor_tokens: list[tuple[str, str]] = []
        gate_tokens: list[tuple[str, str]] = []
        factor_contributions = _maybe_dict(traceability.get('factor_contributions'))
        gate_checks = _maybe_dict(traceability.get('gate_checks'))
        seen_factors: set[tuple[str, str]] = set()
        for raw_item in factor_contributions.get('feature_flags') or []:
            item = _maybe_dict(raw_item)
            key = _normalize_optional_text(
                str(item.get('key')) if item.get('key') is not None else None
            )
            value = _normalize_optional_text(
                str(item.get('value')) if item.get('value') is not None else None
            )
            if not key or not value:
                continue
            token = (key, value)
            if token in seen_factors:
                continue
            seen_factors.add(token)
            factor_tokens.append(token)
        seen_gates: set[tuple[str, str]] = set()
        for gate_key in (
            'decision_support_only',
            'allow_execution_logic',
            'has_data_warnings',
            'has_specialist_disagreement',
        ):
            if gate_checks.get(gate_key) is True:
                token = (gate_key, 'true')
                if token not in seen_gates:
                    seen_gates.add(token)
                    gate_tokens.append(token)
        for gate_key in (
            'traceability_symbol_matches',
            'traceability_market_date_matches',
            'traceability_agent_name_matches',
        ):
            if gate_checks.get(gate_key) is False:
                token = (gate_key, 'false')
                if token not in seen_gates:
                    seen_gates.add(token)
                    gate_tokens.append(token)
        for raw_role in gate_checks.get('missing_upstream_roles') or []:
            role = _normalize_optional_text(str(raw_role) if raw_role is not None else None)
            if not role:
                continue
            token = ('missing_upstream_role', role)
            if token in seen_gates:
                continue
            seen_gates.add(token)
            gate_tokens.append(token)
        return factor_tokens, gate_tokens

    def _update_contributor_buckets(
        self,
        *,
        buckets: dict[tuple[str, str], dict[str, Any]],
        tokens: Sequence[tuple[str, str]],
        row: SignalDeciderDecisionSnapshotRow,
        evaluation: dict[str, Any],
    ) -> None:
        for key, value in tokens:
            bucket = buckets.setdefault(
                (key, value),
                {
                    'key': key,
                    'value': value,
                    'sample_count': 0,
                    'decision_action_counts': Counter(),
                    'verdict_counts': Counter(),
                    'negative_outcome_count': 0,
                    'buy_sample_count': 0,
                    'buy_bad_count': 0,
                    'wait_reject_sample_count': 0,
                    'missed_opportunity_count': 0,
                    'close_return_sum': 0.0,
                    'close_return_count': 0,
                    'max_upside_sum': 0.0,
                    'max_upside_count': 0,
                    'grade_score_sum': 0.0,
                    'grade_score_count': 0,
                    'examples': [],
                },
            )
            decision_action = str(evaluation.get('decision_action') or '')
            grade_label = str(evaluation.get('grade_label') or '')
            bucket['sample_count'] += 1
            if decision_action:
                bucket['decision_action_counts'][decision_action] += 1
            if grade_label:
                bucket['verdict_counts'][grade_label] += 1
            if grade_label in NEGATIVE_SIGNAL_DECIDER_GRADE_LABELS:
                bucket['negative_outcome_count'] += 1
            if decision_action == 'buy':
                bucket['buy_sample_count'] += 1
                if grade_label == 'bad_buy':
                    bucket['buy_bad_count'] += 1
            if decision_action in {'wait', 'reject'}:
                bucket['wait_reject_sample_count'] += 1
                if evaluation.get('missed_opportunity') is True:
                    bucket['missed_opportunity_count'] += 1
            diagnostics = _maybe_dict(evaluation.get('diagnostics'))
            close_return_pct = _to_float(diagnostics.get('close_return_pct'))
            if close_return_pct is not None:
                bucket['close_return_sum'] += close_return_pct
                bucket['close_return_count'] += 1
            max_upside_return_pct = _to_float(diagnostics.get('max_upside_return_pct'))
            if max_upside_return_pct is not None:
                bucket['max_upside_sum'] += max_upside_return_pct
                bucket['max_upside_count'] += 1
            grade_score = _to_float(evaluation.get('grade_score'))
            if grade_score is not None:
                bucket['grade_score_sum'] += grade_score
                bucket['grade_score_count'] += 1
            examples: list[dict[str, Any]] = bucket['examples']
            if len(examples) < 3:
                examples.append(
                    {
                        'snapshot_id': row.id,
                        'symbol': row.symbol,
                        'market_date': row.market_date.isoformat(),
                        'decision_action': decision_action,
                        'horizon_days': evaluation.get('horizon_days'),
                        'grade_label': grade_label,
                    }
                )

    def _finalize_contributor_buckets(
        self,
        buckets: dict[tuple[str, str], dict[str, Any]],
        *,
        limit: int,
    ) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        for bucket in buckets.values():
            items.append(
                {
                    'key': bucket['key'],
                    'value': bucket['value'],
                    'sample_count': bucket['sample_count'],
                    'decision_action_counts': dict(sorted(bucket['decision_action_counts'].items())),
                    'verdict_counts': dict(sorted(bucket['verdict_counts'].items())),
                    'negative_outcome_count': bucket['negative_outcome_count'],
                    'negative_outcome_rate': self._rate(
                        numerator=bucket['negative_outcome_count'],
                        denominator=bucket['sample_count'],
                    ),
                    'bad_buy_rate': self._rate(
                        numerator=bucket['buy_bad_count'],
                        denominator=bucket['buy_sample_count'],
                    ),
                    'missed_opportunity_rate': self._rate(
                        numerator=bucket['missed_opportunity_count'],
                        denominator=bucket['wait_reject_sample_count'],
                    ),
                    'avg_close_return_pct': self._ratio_from_sums(
                        total=bucket['close_return_sum'],
                        count=bucket['close_return_count'],
                    ),
                    'avg_max_upside_return_pct': self._ratio_from_sums(
                        total=bucket['max_upside_sum'],
                        count=bucket['max_upside_count'],
                    ),
                    'avg_grade_score': self._ratio_from_sums(
                        total=bucket['grade_score_sum'],
                        count=bucket['grade_score_count'],
                    ),
                    'examples': list(bucket['examples']),
                }
            )
        items.sort(
            key=lambda item: (
                -int(item.get('negative_outcome_count') or 0),
                -int(item.get('sample_count') or 0),
                str(item.get('key') or ''),
                str(item.get('value') or ''),
            )
        )
        return items[:limit]

    def _collect_diagnostic_metric(
        self,
        evaluations: Sequence[dict[str, Any]],
        key: str,
    ) -> list[float]:
        values: list[float] = []
        for evaluation in evaluations:
            metric = _to_float(_maybe_dict(evaluation.get('diagnostics')).get(key))
            if metric is not None:
                values.append(metric)
        return values

    def _diagnostic_bool_rate(
        self,
        evaluations: Sequence[dict[str, Any]],
        key: str,
    ) -> float | None:
        values = [
            bool(_maybe_dict(item.get('diagnostics')).get(key))
            for item in evaluations
            if _maybe_dict(item.get('diagnostics')).get(key) is not None
        ]
        if not values:
            return None
        return round(sum(1 for value in values if value) / len(values), 6)

    def _average(self, values: Sequence[float]) -> float | None:
        if not values:
            return None
        return round(sum(values) / len(values), 6)

    def _rate(self, *, numerator: int, denominator: int) -> float | None:
        if denominator <= 0:
            return None
        return round(numerator / denominator, 6)

    def _ratio_from_sums(self, *, total: float, count: int) -> float | None:
        if count <= 0:
            return None
        return round(total / count, 6)

    def _build_decision_snapshot(self, row: SignalDeciderDecisionSnapshotRow) -> dict[str, Any]:
        summary_payload = _maybe_dict(row.response_summary_payload)
        decision_provenance = _maybe_dict(summary_payload.get('decision_provenance'))
        feedback_payload = _maybe_dict(row.response_payload)
        request_payload = _maybe_dict(row.request_payload)
        feature_snapshot = _maybe_dict(row.input_feature_snapshot_payload)
        if not feature_snapshot:
            feature_snapshot = build_signal_decider_feature_snapshot(
                symbol_day_context=_maybe_dict(request_payload.get('symbol_day_context')),
                feedback_payload=feedback_payload,
                score_context=(
                    _maybe_dict(request_payload.get('scores'))
                    or _maybe_dict(_maybe_dict(request_payload.get('symbol_day_context')).get('scores'))
                ),
            )
        policy_version = _normalize_optional_text(row.policy_version, default=DEFAULT_SIGNAL_DECIDER_POLICY_VERSION)
        decision_action = _normalize_action(row.decision_action or feedback_payload.get('next_day_open_action'))
        canonical_action = canonical_evaluation_action(
            agent_name=row.agent_name,
            persisted_action=row.decision_action,
            response_payload=feedback_payload,
        )
        if canonical_action is not None:
            decision_action = canonical_action
        thesis_summary = str(
            row.thesis_summary
            or feedback_payload.get('thesis_summary')
            or feedback_payload.get('summary')
            or summary_payload.get('summary')
            or ''
        ).strip()
        wait_reason, _wait_reason_issues = derive_wait_reason(
            role=row.agent_name,
            action=decision_action,
            payload=feedback_payload,
        )
        decision_delta = build_decision_delta(
            role=row.agent_name,
            payload=feedback_payload,
            market_date=row.market_date,
            symbol=row.symbol,
            previous_decision_context=_maybe_dict(request_payload.get('previous_decision_context')) or None,
            feedback_id=row.feedback_id,
            received_at=row.feedback_received_at.isoformat() if row.feedback_received_at else None,
        )
        traceability = _maybe_dict(row.traceability_payload)
        if not traceability.get('schema_version'):
            traceability = build_signal_decider_traceability_snapshot(
                agent_name=row.agent_name,
                agent_version=row.agent_version,
                feedback_id=row.feedback_id,
                decision_run_id=row.decision_run_id,
                market_date=row.market_date,
                symbol=row.symbol,
                policy_version=policy_version or DEFAULT_SIGNAL_DECIDER_POLICY_VERSION,
                decision_action=decision_action,
                thesis_summary=thesis_summary,
                wait_reason=wait_reason,
                summary_payload=summary_payload,
                feedback_payload=feedback_payload,
                context_payload=request_payload,
                feature_snapshot=feature_snapshot,
            )
        traceability = {
            **traceability,
            'final_action_rationale': {
                **_maybe_dict(traceability.get('final_action_rationale')),
                'decision_delta': decision_delta,
            },
        }
        entry_selection = resolve_snapshot_entry_selection(row)
        return {
            'snapshot_id': row.id,
            'feedback_id': row.feedback_id,
            'decision_run_id': row.decision_run_id,
            'agent_name': row.agent_name,
            'market_date': row.market_date.isoformat(),
            'symbol': row.symbol,
            'policy_version': policy_version,
            'decision_provenance': decision_provenance,
            'decision': {
                'action': decision_action,
                'preferred_action': _normalize_action(row.preferred_action or feedback_payload.get('preferred_action')),
                'next_day_open_action': _normalize_action(
                    row.next_day_open_action or feedback_payload.get('next_day_open_action')
                ),
                'wait_reason': wait_reason,
                'entry_price_basis': row.entry_price_basis,
                'target_price': _to_int(row.target_price),
                'expected_return_pct': _to_float(row.expected_return_pct),
                'stop_loss_price': _to_int(row.stop_loss_price),
                'suggested_holding_period': row.suggested_holding_period,
                'confidence_score_10': _to_float(row.confidence_score_10),
                'model_confidence_score_10': _to_float(row.confidence_score_10),
                'entry_score_10': entry_selection['entry_score_10'],
                'conviction_score_10': _to_float(row.conviction_score_10),
            },
            'summary': thesis_summary,
            'wait_reason': wait_reason,
            'decision_delta': decision_delta,
            'entry_selection': entry_selection,
            'supporting_evidence': _normalize_text_list(row.supporting_evidence_payload),
            'decision_risks': _normalize_text_list(row.decision_risks_payload),
            'invalidation_conditions': _normalize_text_list(row.invalidation_conditions_payload),
            'data_quality_warnings': _normalize_text_list(row.data_quality_warnings_payload),
            'specialist_disagreement': _normalize_text_list(row.specialist_disagreement_payload),
            'traceability': traceability,
            'feature_snapshot': feature_snapshot,
            'received_at': row.feedback_received_at.isoformat() if row.feedback_received_at else None,
            'created_at': row.created_at.isoformat() if row.created_at else None,
        }

    def _build_replay_read_model_descriptor(self) -> dict[str, Any]:
        return {
            'name': 'signal_decider_replay_review',
            'version': SIGNAL_DECIDER_REPLAY_REVIEW_VERSION,
            'source_tables': [
                'signal_decider_decision_snapshots',
                'signal_decider_realized_outcomes',
                'signal_decider_evaluations',
            ],
            'separate_from_actual_execution_outcomes': True,
            'actual_execution_outcomes_endpoint': '/agent-context/signal-decider/execution-outcomes',
        }

    def _build_replay_review_taxonomy(self) -> dict[str, Any]:
        return {
            'version': SIGNAL_DECIDER_REPLAY_REVIEW_VERSION,
            'default_horizons': list(DEFAULT_SIGNAL_DECIDER_REVIEW_HORIZONS),
            'default_primary_horizon_days': DEFAULT_SIGNAL_DECIDER_REVIEW_PRIMARY_HORIZON,
            'priority_levels': [
                {
                    'code': 'high',
                    'label': 'High',
                    'label_key': 'signal_decider.review.priority.high',
                    'description': 'Needs prominent review because the replay was negative or ambiguous.',
                },
                {
                    'code': 'medium',
                    'label': 'Medium',
                    'label_key': 'signal_decider.review.priority.medium',
                    'description': 'Useful review signal, but not the most urgent replay outcome.',
                },
                {
                    'code': 'low',
                    'label': 'Low',
                    'label_key': 'signal_decider.review.priority.low',
                    'description': 'Replay mostly confirmed the original call.',
                },
            ],
            'insights': [dict(SIGNAL_DECIDER_REPLAY_INSIGHT_TAXONOMY[key]) for key in SIGNAL_DECIDER_REPLAY_INSIGHT_TAXONOMY],
            'path_markers': [
                {
                    'code': 'pending',
                    'label': 'Pending',
                    'label_key': 'signal_decider.review.path.pending',
                    'description': 'Replay coverage is incomplete for the requested horizon.',
                },
                {
                    'code': 'target_hit',
                    'label': 'Target hit',
                    'label_key': 'signal_decider.review.path.target_hit',
                    'description': 'The replay path touched the configured target before the review window ended.',
                },
                {
                    'code': 'stop_hit',
                    'label': 'Stop hit',
                    'label_key': 'signal_decider.review.path.stop_hit',
                    'description': 'The replay path touched the configured stop before the review window ended.',
                },
                {
                    'code': 'collision',
                    'label': 'Collision',
                    'label_key': 'signal_decider.review.path.collision',
                    'description': 'Target and stop were both touchable on the same observed session.',
                },
                {
                    'code': 'neither',
                    'label': 'Neither',
                    'label_key': 'signal_decider.review.path.neither',
                    'description': 'Neither target nor stop was touched inside the replay window.',
                },
            ],
        }

    def build_replay_read_model_descriptor(self) -> dict[str, Any]:
        return self._build_replay_read_model_descriptor()

    def build_replay_review_taxonomy(self) -> dict[str, Any]:
        return self._build_replay_review_taxonomy()

    def build_review_items(
        self,
        *,
        rows: Sequence[SignalDeciderDecisionSnapshotRow],
        horizons: Sequence[int],
        primary_horizon_days: int,
        evaluation_version: str,
        include_detail_payloads: bool,
    ) -> list[dict[str, Any]]:
        return self._build_review_items(
            rows=rows,
            horizons=horizons,
            primary_horizon_days=primary_horizon_days,
            evaluation_version=evaluation_version,
            include_detail_payloads=include_detail_payloads,
        )

    def summarize_review_items(
        self,
        *,
        items: Sequence[dict[str, Any]],
        horizons: Sequence[int],
        primary_horizon_days: int,
        evaluation_version: str,
    ) -> dict[str, Any]:
        return self._build_review_items_summary(
            items=items,
            horizons=horizons,
            primary_horizon_days=primary_horizon_days,
            evaluation_version=evaluation_version,
        )

    def build_review_scorecard(self, items: Sequence[dict[str, Any]]) -> dict[str, Any]:
        return self._build_review_scorecard(items)

    def build_calendar_day_status(
        self,
        *,
        decision_count: int,
        reviewed_count: int,
    ) -> str:
        if decision_count <= 0:
            return 'empty'
        if reviewed_count >= decision_count:
            return 'reviewed'
        if reviewed_count > 0:
            return 'partial'
        return 'stored'

    def _build_calendar_summary_items(
        self,
        *,
        rows: Sequence[SignalDeciderDecisionSnapshotRow],
        horizons: Sequence[int],
        primary_horizon_days: int,
        evaluation_version: str,
    ) -> tuple[list[dict[str, Any]], dict[str, Any]]:
        review_items = self._build_review_items(
            rows=rows,
            horizons=horizons,
            primary_horizon_days=primary_horizon_days,
            evaluation_version=evaluation_version,
            include_detail_payloads=False,
        )
        grouped: dict[str, list[dict[str, Any]]] = {}
        for item in review_items:
            grouped.setdefault(str(item['market_date']), []).append(item)
        items: list[dict[str, Any]] = []
        for market_date in sorted(grouped):
            day_items = grouped[market_date]
            day_summary = self._build_review_items_summary(
                items=day_items,
                horizons=horizons,
                primary_horizon_days=primary_horizon_days,
                evaluation_version=evaluation_version,
            )
            reviewed_count = int(_maybe_dict(day_summary.get('evaluation_coverage')).get('complete_count') or 0)
            decision_count = int(day_summary.get('count') or 0)
            items.append(
                {
                    'market_date': market_date,
                    'calendar_status': self.build_calendar_day_status(
                        decision_count=decision_count,
                        reviewed_count=reviewed_count,
                    ),
                    'decision_count': decision_count,
                    'stored_decision_count': decision_count,
                    'reviewed_decision_count': reviewed_count,
                    'pending_review_count': int(
                        _maybe_dict(day_summary.get('evaluation_coverage')).get('pending_count') or 0
                    ),
                    'symbol_count': day_summary['symbol_count'],
                    'decision_actions': day_summary['decision_actions'],
                    'review_status_counts': day_summary['review_status_counts'],
                    'evaluation_coverage': day_summary['evaluation_coverage'],
                    'scorecard': self._build_review_scorecard(day_items),
                }
            )
        overall = self._build_review_items_summary(
            items=review_items,
            horizons=horizons,
            primary_horizon_days=primary_horizon_days,
            evaluation_version=evaluation_version,
        )
        reviewed_count = int(_maybe_dict(overall.get('evaluation_coverage')).get('complete_count') or 0)
        decision_count = int(overall.get('count') or 0)
        return (
            items,
            {
                'month': rows[0].market_date.strftime('%Y-%m') if rows else None,
                'day_count': len(items),
                'calendar_status': self.build_calendar_day_status(
                    decision_count=decision_count,
                    reviewed_count=reviewed_count,
                ),
                'decision_count': decision_count,
                'stored_decision_count': decision_count,
                'reviewed_decision_count': reviewed_count,
                'pending_review_count': int(
                    _maybe_dict(overall.get('evaluation_coverage')).get('pending_count') or 0
                ),
                'symbol_count': overall['symbol_count'],
                'decision_actions': overall['decision_actions'],
                'review_status_counts': overall['review_status_counts'],
                'evaluation_coverage': overall['evaluation_coverage'],
                'scorecard': self._build_review_scorecard(review_items),
            },
        )

    def _build_review_items(
        self,
        *,
        rows: Sequence[SignalDeciderDecisionSnapshotRow],
        horizons: Sequence[int],
        primary_horizon_days: int,
        evaluation_version: str,
        include_detail_payloads: bool,
    ) -> list[dict[str, Any]]:
        snapshot_ids = [row.id for row in rows]
        if not snapshot_ids:
            return []
        outcomes_by_snapshot = self._group_by_snapshot_id(
            self.repository.list_realized_outcomes(
                decision_snapshot_ids=snapshot_ids,
                horizons=horizons,
            )
        )
        evaluations_by_snapshot = self._group_by_snapshot_id(
            self.repository.list_evaluations(
                decision_snapshot_ids=snapshot_ids,
                horizons=horizons,
                evaluation_version=evaluation_version,
            )
        )
        return [
            self._build_review_item(
                row=row,
                outcomes=outcomes_by_snapshot.get(row.id, []),
                evaluations=evaluations_by_snapshot.get(row.id, []),
                horizons=horizons,
                primary_horizon_days=primary_horizon_days,
                evaluation_version=evaluation_version,
                include_detail_payloads=include_detail_payloads,
            )
            for row in rows
        ]

    def _build_review_item(
        self,
        *,
        row: SignalDeciderDecisionSnapshotRow,
        outcomes: Sequence[dict[str, Any]],
        evaluations: Sequence[dict[str, Any]],
        horizons: Sequence[int],
        primary_horizon_days: int,
        evaluation_version: str,
        include_detail_payloads: bool,
    ) -> dict[str, Any]:
        decision = self._build_decision_snapshot(row)
        outcomes_by_horizon = {int(item.get('horizon_days') or 0): item for item in outcomes}
        evaluations_by_horizon = {int(item.get('horizon_days') or 0): item for item in evaluations}
        future_bars = self._load_future_price_bars(
            symbol=row.symbol,
            market_date=row.market_date,
            max_horizon=max(horizons),
        )
        latest_available_trade_date = self._load_latest_available_trade_date(
            symbol=row.symbol,
            market_date=row.market_date,
        )
        horizon_items = [
            self._build_horizon_review_projection(
                snapshot_row=row,
                future_bars=future_bars,
                latest_available_trade_date=latest_available_trade_date,
                horizon_days=horizon_days,
                outcome=outcomes_by_horizon.get(horizon_days),
                evaluation=evaluations_by_horizon.get(horizon_days),
            )
            for horizon_days in horizons
        ]
        primary_horizon = next(
            (
                item
                for item in horizon_items
                if int(item.get('horizon_days') or 0) == int(primary_horizon_days)
            ),
            self._build_horizon_review_projection(
                snapshot_row=row,
                future_bars=future_bars,
                latest_available_trade_date=latest_available_trade_date,
                horizon_days=primary_horizon_days,
                outcome=None,
                evaluation=None,
            ),
        )
        insight = self._build_review_insight(
            decision_action=_maybe_dict(decision.get('decision')).get('action'),
            evaluation=evaluations_by_horizon.get(primary_horizon_days),
            path_analysis=_maybe_dict(primary_horizon.get('path_analysis')),
            primary_horizon_days=primary_horizon_days,
        )
        narrative = _maybe_dict(insight.get('narrative'))
        supporting_reasons = list(narrative.get('supporting_reasons') or [])
        primary_reason = _maybe_dict(supporting_reasons[0]) if supporting_reasons else {}
        path_analysis = _maybe_dict(primary_horizon.get('path_analysis'))
        review = {
            'status': insight['review_status'],
            'primary_horizon_days': primary_horizon_days,
            'evaluation_version': evaluation_version,
            'insight': {
                'code': insight['code'],
                'priority': insight['priority'],
                'label': insight['label'],
                'label_key': insight['label_key'],
                'description': insight['description'],
                'outcome_tone': insight['outcome_tone'],
            },
            'narrative': narrative,
            'narrative_text': narrative.get('summary_text'),
            'path_analysis': primary_horizon['path_analysis'],
            'rule_evaluation': insight['rule_basis'],
            'horizons': horizon_items,
            'outcome_horizons': horizon_items,
            'status_reason': primary_horizon.get('status_reason'),
            'coverage': primary_horizon.get('coverage'),
            'quality_verdict': insight['code'],
            'quality_reason_code': primary_reason.get('code') or primary_horizon.get('status_reason'),
            'quality_reason': primary_reason.get('message') or _maybe_dict(primary_horizon.get('coverage')).get('status_message'),
            'review_conclusion': narrative.get('headline'),
            'review_conclusion_text': narrative.get('summary_text'),
            'path_outcome': path_analysis.get('path_marker'),
            'intraday_path_result': path_analysis.get('trigger_sequence'),
        }
        item = {
            'snapshot_id': decision['snapshot_id'],
            'feedback_id': decision['feedback_id'],
            'decision_run_id': decision['decision_run_id'],
            'market_date': decision['market_date'],
            'symbol': decision['symbol'],
            'policy_version': decision['policy_version'],
            'decision': decision['decision'],
            'decision_delta': decision.get('decision_delta'),
            'summary': decision['summary'],
            'supporting_evidence': decision['supporting_evidence'],
            'decision_risks': decision['decision_risks'],
            'received_at': decision['received_at'],
            'created_at': decision['created_at'],
            'review': review,
        }
        if include_detail_payloads:
            request_payload = _maybe_dict(row.request_payload)
            response_payload = _maybe_dict(row.response_payload)
            primary_outcome = outcomes_by_horizon.get(primary_horizon_days)
            item.update(
                {
                    'invalidation_conditions': decision['invalidation_conditions'],
                    'data_quality_warnings': decision['data_quality_warnings'],
                    'specialist_disagreement': decision['specialist_disagreement'],
                    'traceability': decision['traceability'],
                    'feature_snapshot': decision['feature_snapshot'],
                    'market_context': request_payload.get('market_context'),
                    'request_payload': request_payload,
                    'response_payload': response_payload,
                    'response_summary': _maybe_dict(row.response_summary_payload),
                    'upstream_summaries': request_payload.get('upstream_summaries'),
                    'upstream_traceability': request_payload.get('upstream_traceability'),
                    'primary_outcome': primary_outcome,
                    'primary_evaluation': evaluations_by_horizon.get(primary_horizon_days),
                    'observed_price_path': (
                        list(primary_outcome.get('price_path') or [])
                        if isinstance(primary_outcome, dict)
                        else []
                    ),
                    'outcomes': list(outcomes),
                    'evaluations': list(evaluations),
                }
            )
        return item

    def _build_review_items_summary(
        self,
        *,
        items: Sequence[dict[str, Any]],
        horizons: Sequence[int],
        primary_horizon_days: int,
        evaluation_version: str,
    ) -> dict[str, Any]:
        decision_actions = Counter(
            str(_maybe_dict(item.get('decision')).get('action') or '')
            for item in items
            if _maybe_dict(item.get('decision')).get('action')
        )
        review_status_counts = Counter(
            str(_maybe_dict(item.get('review')).get('status') or '')
            for item in items
            if _maybe_dict(item.get('review')).get('status')
        )
        insight_counts = Counter(
            str(_maybe_dict(_maybe_dict(item.get('review')).get('insight')).get('code') or '')
            for item in items
            if _maybe_dict(_maybe_dict(item.get('review')).get('insight')).get('code')
        )
        path_marker_counts = Counter(
            str(_maybe_dict(_maybe_dict(item.get('review')).get('path_analysis')).get('path_marker') or '')
            for item in items
            if _maybe_dict(_maybe_dict(item.get('review')).get('path_analysis')).get('path_marker')
        )
        status_reason_counts = Counter(
            str(_maybe_dict(item.get('review')).get('status_reason') or '')
            for item in items
            if _maybe_dict(item.get('review')).get('status_reason')
        )
        complete_count = sum(1 for item in items if _maybe_dict(item.get('review')).get('status') == 'complete')
        total_count = len(items)
        if total_count == 0:
            coverage_status = 'empty'
        elif complete_count == total_count:
            coverage_status = 'complete'
        elif complete_count == 0:
            coverage_status = 'pending'
        else:
            coverage_status = 'partial'
        horizon_coverage: list[dict[str, Any]] = []
        for horizon_days in horizons:
            horizon_rows = [
                horizon
                for item in items
                for horizon in list(_maybe_dict(item.get('review')).get('horizons') or [])
                if int(_maybe_dict(horizon).get('horizon_days') or 0) == int(horizon_days)
            ]
            graded_count = sum(1 for horizon in horizon_rows if horizon.get('evaluation_status') == 'graded')
            pending_count = sum(1 for horizon in horizon_rows if horizon.get('evaluation_status') == 'pending')
            missing_count = sum(1 for horizon in horizon_rows if horizon.get('evaluation_status') == 'missing')
            horizon_status_reason_counts = Counter(
                str(horizon.get('status_reason') or '')
                for horizon in horizon_rows
                if horizon.get('status_reason')
            )
            horizon_coverage.append(
                {
                    'horizon_days': horizon_days,
                    'graded_count': graded_count,
                    'pending_count': pending_count,
                    'missing_count': missing_count,
                    'computed_count': int(horizon_status_reason_counts.get('computed', 0)),
                    'pending_maturity_count': int(horizon_status_reason_counts.get('pending_maturity', 0)),
                    'insufficient_price_data_count': int(horizon_status_reason_counts.get('insufficient_price_data', 0)),
                    'not_computed_count': int(horizon_status_reason_counts.get('not_computed', 0)),
                    'status_reason_counts': dict(sorted(horizon_status_reason_counts.items())),
                }
            )
        return {
            'count': total_count,
            'symbol_count': len({str(item.get('symbol')) for item in items if item.get('symbol')}),
            'decision_actions': dict(sorted(decision_actions.items())),
            'review_status_counts': dict(sorted(review_status_counts.items())),
            'insight_counts': dict(sorted(insight_counts.items())),
            'path_marker_counts': dict(sorted(path_marker_counts.items())),
            'evaluation_coverage': {
                'primary_horizon_days': primary_horizon_days,
                'evaluation_version': evaluation_version,
                'complete_count': complete_count,
                'pending_count': total_count - complete_count,
                'computed_count': complete_count,
                'pending_maturity_count': int(status_reason_counts.get('pending_maturity', 0)),
                'insufficient_price_data_count': int(status_reason_counts.get('insufficient_price_data', 0)),
                'not_computed_count': int(status_reason_counts.get('not_computed', 0)),
                'status_reason_counts': dict(sorted(status_reason_counts.items())),
                'coverage_ratio': round(complete_count / total_count, 6) if total_count else None,
                'status': coverage_status,
            },
            'horizon_coverage': horizon_coverage,
        }

    def _build_review_scorecard(self, items: Sequence[dict[str, Any]]) -> dict[str, Any]:
        insight_counts = Counter(
            str(_maybe_dict(_maybe_dict(item.get('review')).get('insight')).get('code') or '')
            for item in items
            if _maybe_dict(_maybe_dict(item.get('review')).get('insight')).get('code')
        )
        path_markers = Counter(
            str(_maybe_dict(_maybe_dict(item.get('review')).get('path_analysis')).get('path_marker') or '')
            for item in items
            if _maybe_dict(_maybe_dict(item.get('review')).get('path_analysis')).get('path_marker')
        )
        return {
            'target_hit_count': int(path_markers.get('target_hit', 0)),
            'stop_hit_count': int(path_markers.get('stop_hit', 0)),
            'collision_count': int(path_markers.get('collision', 0)),
            'neither_count': int(path_markers.get('neither', 0)),
            'pending_count': int(path_markers.get('pending', 0)),
            'insight_counts': dict(sorted(insight_counts.items())),
        }

    def _build_horizon_review_projection(
        self,
        *,
        snapshot_row: SignalDeciderDecisionSnapshotRow,
        future_bars: Sequence[dict[str, Any]],
        latest_available_trade_date: date | None,
        horizon_days: int,
        outcome: dict[str, Any] | None,
        evaluation: dict[str, Any] | None,
    ) -> dict[str, Any]:
        coverage = self._build_horizon_coverage(
            snapshot_row=snapshot_row,
            future_bars=future_bars,
            latest_available_trade_date=latest_available_trade_date,
            horizon_days=horizon_days,
            outcome=outcome,
            evaluation=evaluation,
        )
        path_analysis = self._build_path_analysis(
            outcome=outcome,
            horizon_days=horizon_days,
            coverage=coverage,
        )
        return {
            'horizon_days': horizon_days,
            'outcome_status': str((outcome or {}).get('outcome_status') or 'missing'),
            'evaluation_status': str((evaluation or {}).get('evaluation_status') or 'missing'),
            'status_reason': coverage.get('status_reason'),
            'grade_label': (evaluation or {}).get('grade_label'),
            'grade_score': _to_float((evaluation or {}).get('grade_score')),
            'missed_opportunity': (evaluation or {}).get('missed_opportunity'),
            'counterfactual_action': (evaluation or {}).get('counterfactual_action'),
            'entry_trade_date': (outcome or {}).get('entry_trade_date'),
            'exit_trade_date': (outcome or {}).get('exit_trade_date'),
            'close_return_pct': _to_float((outcome or {}).get('close_return_pct')),
            'max_upside_return_pct': _to_float((outcome or {}).get('max_upside_return_pct')),
            'max_drawdown_return_pct': _to_float((outcome or {}).get('max_drawdown_return_pct')),
            'target_hit': bool((outcome or {}).get('target_hit')),
            'stop_loss_hit': bool((outcome or {}).get('stop_loss_hit')),
            'target_stop_collision': bool((outcome or {}).get('target_stop_collision')),
            'coverage': coverage,
            'path_analysis': path_analysis,
        }

    def _build_path_analysis(
        self,
        *,
        outcome: dict[str, Any] | None,
        horizon_days: int,
        coverage: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        coverage_payload = _maybe_dict(coverage)
        if not outcome or str(outcome.get('outcome_status') or '') != 'complete':
            status_reason = str(coverage_payload.get('status_reason') or 'pending_maturity')
            target_price = _to_int((outcome or {}).get('target_price'))
            stop_loss_price = _to_int((outcome or {}).get('stop_loss_price'))
            return {
                'horizon_days': horizon_days,
                'path_marker': 'pending',
                'first_trigger': None,
                'trigger_sequence': 'pending',
                'thresholds_configured': target_price is not None and stop_loss_price is not None,
                'bars_observed': int(coverage_payload.get('observed_bars_count') or 0),
                'status_reason': status_reason,
                'coverage': coverage_payload,
                'checkpoints': {
                    'entry_trade_date': coverage_payload.get('entry_trade_date'),
                    'exit_trade_date': None,
                    'best_exit_trade_date': None,
                    'worst_drawdown_trade_date': None,
                    'first_target_hit_trade_date': None,
                    'first_stop_loss_hit_trade_date': None,
                    'observed_trade_dates': list(coverage_payload.get('observed_trade_dates') or []),
                },
                'returns': {
                    'close_return_pct': None,
                    'max_upside_return_pct': None,
                    'max_drawdown_return_pct': None,
                },
                'target_price': target_price,
                'stop_loss_price': stop_loss_price,
                'path_explanation': self._coverage_status_message(
                    status_reason=status_reason,
                    horizon_days=horizon_days,
                ),
            }
        diagnostics = _maybe_dict(outcome.get('diagnostics'))
        outcome_status = str(outcome.get('outcome_status') or '')
        target_price = _to_int(outcome.get('target_price'))
        stop_loss_price = _to_int(outcome.get('stop_loss_price'))
        thresholds_configured = target_price is not None and stop_loss_price is not None
        first_target_hit_trade_date = _normalize_optional_text(
            str(diagnostics.get('first_target_hit_trade_date'))
            if diagnostics.get('first_target_hit_trade_date') is not None
            else None
        )
        first_stop_loss_hit_trade_date = _normalize_optional_text(
            str(diagnostics.get('first_stop_loss_hit_trade_date'))
            if diagnostics.get('first_stop_loss_hit_trade_date') is not None
            else None
        )
        target_hit = bool(outcome.get('target_hit'))
        stop_hit = bool(outcome.get('stop_loss_hit'))
        target_stop_collision = bool(outcome.get('target_stop_collision'))
        path_marker = 'pending'
        first_trigger: str | None = None
        trigger_sequence = 'pending'
        if outcome_status == 'complete':
            if target_stop_collision or (
                first_target_hit_trade_date
                and first_stop_loss_hit_trade_date
                and first_target_hit_trade_date == first_stop_loss_hit_trade_date
            ):
                path_marker = 'collision'
                first_trigger = 'collision'
                trigger_sequence = 'collision'
            elif target_hit and stop_hit:
                if first_target_hit_trade_date and first_stop_loss_hit_trade_date:
                    if first_target_hit_trade_date < first_stop_loss_hit_trade_date:
                        path_marker = 'target_hit'
                        first_trigger = 'target_hit'
                        trigger_sequence = 'target_before_stop'
                    else:
                        path_marker = 'stop_hit'
                        first_trigger = 'stop_loss_hit'
                        trigger_sequence = 'stop_before_target'
                elif first_target_hit_trade_date:
                    path_marker = 'target_hit'
                    first_trigger = 'target_hit'
                    trigger_sequence = 'target_only'
                elif first_stop_loss_hit_trade_date:
                    path_marker = 'stop_hit'
                    first_trigger = 'stop_loss_hit'
                    trigger_sequence = 'stop_only'
                else:
                    path_marker = 'collision'
                    first_trigger = 'collision'
                    trigger_sequence = 'collision'
            elif target_hit:
                path_marker = 'target_hit'
                first_trigger = 'target_hit'
                trigger_sequence = 'target_only'
            elif stop_hit:
                path_marker = 'stop_hit'
                first_trigger = 'stop_loss_hit'
                trigger_sequence = 'stop_only'
            else:
                path_marker = 'neither'
                trigger_sequence = 'none'
        path_explanation = self._build_path_explanation(
            path_marker=path_marker,
            trigger_sequence=trigger_sequence,
            thresholds_configured=thresholds_configured,
            horizon_days=horizon_days,
        )
        return {
            'horizon_days': horizon_days,
            'path_marker': path_marker,
            'first_trigger': first_trigger,
            'trigger_sequence': trigger_sequence,
            'thresholds_configured': thresholds_configured,
            'bars_observed': int(outcome.get('bars_observed') or 0),
            'status_reason': str(coverage_payload.get('status_reason') or 'computed'),
            'coverage': coverage_payload,
            'checkpoints': {
                'entry_trade_date': outcome.get('entry_trade_date'),
                'exit_trade_date': outcome.get('exit_trade_date'),
                'best_exit_trade_date': diagnostics.get('best_exit_trade_date'),
                'worst_drawdown_trade_date': diagnostics.get('worst_drawdown_trade_date'),
                'first_target_hit_trade_date': first_target_hit_trade_date,
                'first_stop_loss_hit_trade_date': first_stop_loss_hit_trade_date,
                'observed_trade_dates': list(diagnostics.get('observed_trade_dates') or []),
            },
            'returns': {
                'close_return_pct': _to_float(outcome.get('close_return_pct')),
                'max_upside_return_pct': _to_float(outcome.get('max_upside_return_pct')),
                'max_drawdown_return_pct': _to_float(outcome.get('max_drawdown_return_pct')),
            },
            'target_price': target_price,
            'stop_loss_price': stop_loss_price,
            'path_explanation': path_explanation,
        }

    def _build_path_explanation(
        self,
        *,
        path_marker: str,
        trigger_sequence: str,
        thresholds_configured: bool,
        horizon_days: int,
    ) -> str:
        if path_marker == 'pending':
            return f'The {horizon_days}-day replay window is not fully observed yet.'
        if path_marker == 'collision':
            return 'Target and stop were both touchable on the same observed session.'
        if path_marker == 'target_hit':
            if trigger_sequence == 'target_before_stop':
                return 'Target was touched before the stop-loss.'
            if trigger_sequence == 'target_only':
                return 'Target was touched and the stop-loss was never touched.'
            return 'Target was touched inside the replay window.'
        if path_marker == 'stop_hit':
            if trigger_sequence == 'stop_before_target':
                return 'Stop-loss was touched before the target.'
            if trigger_sequence == 'stop_only':
                return 'Stop-loss was touched and the target was never touched.'
            return 'Stop-loss was touched inside the replay window.'
        if not thresholds_configured:
            return 'Target/stop thresholds were not both configured for this decision.'
        return 'Neither target nor stop was touched inside the replay window.'

    def _build_review_insight(
        self,
        *,
        decision_action: Any,
        evaluation: dict[str, Any] | None,
        path_analysis: dict[str, Any],
        primary_horizon_days: int,
    ) -> dict[str, Any]:
        normalized_decision_action = _normalize_action(decision_action)
        evaluation_status = str((evaluation or {}).get('evaluation_status') or '')
        grade_label = str((evaluation or {}).get('grade_label') or '')
        path_marker = str(path_analysis.get('path_marker') or 'pending')
        trigger_sequence = str(path_analysis.get('trigger_sequence') or 'pending')
        thresholds_configured = bool(path_analysis.get('thresholds_configured'))
        status_reason = str(path_analysis.get('status_reason') or 'pending_maturity')
        evaluation_diagnostics = _maybe_dict((evaluation or {}).get('diagnostics'))
        severe_drawdown_before_target = bool(evaluation_diagnostics.get('severe_drawdown_before_target'))
        review_status = 'complete'
        if evaluation_status != 'graded' or path_marker == 'pending':
            code = 'evaluation_pending'
            review_status = 'pending'
        elif path_marker == 'collision':
            code = 'ambiguous_target_stop_collision'
        elif normalized_decision_action == 'buy':
            if (
                path_marker == 'stop_hit'
                and trigger_sequence in {'stop_before_target', 'stop_only'}
            ) or severe_drawdown_before_target:
                code = 'buy_stopped_out'
            elif grade_label == 'good_buy' or (thresholds_configured and path_marker == 'target_hit'):
                code = 'buy_should_have_taken'
            elif grade_label == 'bad_buy':
                code = 'buy_no_edge'
            else:
                code = 'buy_no_edge'
        elif normalized_decision_action == 'wait':
            if thresholds_configured and path_marker == 'target_hit':
                code = 'wait_missed_opportunity'
            elif thresholds_configured and path_marker == 'stop_hit':
                code = 'wait_correct'
            elif grade_label == 'missed_opportunity_after_wait':
                code = 'wait_missed_opportunity'
            else:
                code = 'wait_correct'
        else:
            if thresholds_configured and path_marker == 'target_hit':
                code = 'reject_too_conservative'
            elif thresholds_configured and path_marker == 'stop_hit':
                code = 'reject_correct'
            elif grade_label == 'missed_opportunity_after_reject':
                code = 'reject_too_conservative'
            else:
                code = 'reject_correct'
        template = dict(SIGNAL_DECIDER_REPLAY_INSIGHT_TAXONOMY[code])
        narrative = self._build_review_narrative(
            code=code,
            decision_action=normalized_decision_action,
            evaluation=evaluation,
            path_analysis=path_analysis,
            primary_horizon_days=primary_horizon_days,
        )
        return {
            **template,
            'review_status': review_status,
            'narrative': narrative,
            'rule_basis': {
                'decision_action': normalized_decision_action,
                'evaluation_status': evaluation_status or 'missing',
                'grade_label': grade_label or None,
                'grade_score': _to_float((evaluation or {}).get('grade_score')),
                'missed_opportunity': (evaluation or {}).get('missed_opportunity'),
                'counterfactual_action': (evaluation or {}).get('counterfactual_action'),
                'path_marker': path_marker,
                'trigger_sequence': trigger_sequence,
                'thresholds_configured': thresholds_configured,
                'status_reason': status_reason,
                'review_rule': code,
                'generated_reason_codes': [
                    str(reason.get('code'))
                    for reason in list(narrative.get('supporting_reasons') or [])
                    if reason.get('code')
                ],
            },
        }

    def _build_review_narrative(
        self,
        *,
        code: str,
        decision_action: str,
        evaluation: dict[str, Any] | None,
        path_analysis: dict[str, Any],
        primary_horizon_days: int,
    ) -> dict[str, Any]:
        headline = self._build_review_headline(
            code=code,
            primary_horizon_days=primary_horizon_days,
        )
        supporting_reasons = self._build_review_supporting_reasons(
            code=code,
            evaluation=evaluation,
            path_analysis=path_analysis,
            primary_horizon_days=primary_horizon_days,
        )
        counterfactual_summary = self._build_review_counterfactual_summary(
            decision_action=decision_action,
            evaluation=evaluation,
            primary_horizon_days=primary_horizon_days,
        )
        summary_parts = [headline]
        if supporting_reasons:
            summary_parts.append(' '.join(str(reason.get('message') or '').strip() for reason in supporting_reasons))
        if counterfactual_summary:
            summary_parts.append(str(counterfactual_summary.get('summary') or '').strip())
        summary_text = ' '.join(part for part in summary_parts if part).strip()
        return {
            'version': SIGNAL_DECIDER_REPLAY_REVIEW_VERSION,
            'insight_code': code,
            'insight_priority': str(SIGNAL_DECIDER_REPLAY_INSIGHT_TAXONOMY[code]['priority']),
            'headline': headline,
            'headline_key': f'signal_decider.review.headline.{code}',
            'supporting_reasons': supporting_reasons,
            'counterfactual_summary': counterfactual_summary,
            'summary_text': summary_text,
        }

    def _build_review_headline(
        self,
        *,
        code: str,
        primary_horizon_days: int,
    ) -> str:
        if code == 'evaluation_pending':
            return f'Replay review is pending for the {primary_horizon_days}-day window.'
        if code == 'ambiguous_target_stop_collision':
            return 'Replay path is operationally ambiguous.'
        if code == 'buy_should_have_taken':
            return 'Buy held up on replay.'
        if code == 'buy_stopped_out':
            return 'Buy would have stopped out first.'
        if code == 'buy_no_edge':
            return 'Buy failed to show enough edge.'
        if code == 'wait_correct':
            return 'Wait was justified on replay.'
        if code == 'wait_missed_opportunity':
            return 'Wait missed a buyable move.'
        if code == 'reject_correct':
            return 'Reject avoided a weak setup.'
        return 'Reject was too conservative on replay.'

    def _build_review_supporting_reasons(
        self,
        *,
        code: str,
        evaluation: dict[str, Any] | None,
        path_analysis: dict[str, Any],
        primary_horizon_days: int,
    ) -> list[dict[str, Any]]:
        reasons: list[dict[str, Any]] = []
        path_marker = str(path_analysis.get('path_marker') or 'pending')
        trigger_sequence = str(path_analysis.get('trigger_sequence') or 'pending')
        thresholds_configured = bool(path_analysis.get('thresholds_configured'))
        returns = _maybe_dict(path_analysis.get('returns'))
        close_return_pct = _to_float(returns.get('close_return_pct'))
        evaluation_status = str((evaluation or {}).get('evaluation_status') or 'missing')
        status_reason = str(path_analysis.get('status_reason') or 'pending_maturity')
        evaluation_diagnostics = _maybe_dict((evaluation or {}).get('diagnostics'))
        severe_drawdown_before_target = bool(evaluation_diagnostics.get('severe_drawdown_before_target'))

        if evaluation_status != 'graded' or path_marker == 'pending':
            if status_reason == 'insufficient_price_data':
                reasons.append(
                    self._review_reason(
                        code='insufficient_price_data',
                        message=(
                            f'The requested {primary_horizon_days}-day replay window is mature, but one or more '
                            'required stored price bars are missing or incomplete.'
                        ),
                    )
                )
                return reasons
            if status_reason == 'not_computed':
                reasons.append(
                    self._review_reason(
                        code='not_computed',
                        message=(
                            f'The requested {primary_horizon_days}-day replay window is mature and price bars are '
                            'present, but evaluation rows have not been computed or stored yet.'
                        ),
                    )
                )
                return reasons
            if status_reason == 'pending_maturity':
                reasons.append(
                    self._review_reason(
                        code='pending_maturity',
                        message=(
                            f'The requested {primary_horizon_days}-day replay window is not fully observed yet, '
                            'so the review remains provisional.'
                        ),
                    )
                )
                return reasons
            reasons.append(
                self._review_reason(
                    code='pending_horizon_data',
                    message=(
                        f'The requested {primary_horizon_days}-day replay window is not fully observed yet, '
                        'so the review remains provisional.'
                    ),
                )
            )
            return reasons

        if path_marker == 'collision':
            reasons.append(
                self._review_reason(
                    code='target_stop_collision_same_session',
                    message='Target and stop were both touchable on the same observed session.',
                )
            )
        elif path_marker == 'target_hit':
            if trigger_sequence == 'target_before_stop':
                reasons.append(
                    self._review_reason(
                        code='target_hit_before_stop',
                        message='Target was touched before the stop-loss on the observed path.',
                    )
                )
            elif trigger_sequence == 'target_only':
                reasons.append(
                    self._review_reason(
                        code='target_hit_without_stop',
                        message='Target was touched and the stop-loss was never touched inside the review window.',
                    )
                )
            else:
                reasons.append(
                    self._review_reason(
                        code='target_hit_path',
                        message='Target was touched inside the replay window.',
                    )
                )
        elif path_marker == 'stop_hit':
            if trigger_sequence == 'stop_before_target':
                reasons.append(
                    self._review_reason(
                        code='stop_hit_before_target',
                        message='Stop-loss was touched before the target on the observed path.',
                    )
                )
            elif trigger_sequence == 'stop_only':
                reasons.append(
                    self._review_reason(
                        code='stop_hit_without_target',
                        message='Stop-loss was touched and the target was never touched inside the review window.',
                    )
                )
            else:
                reasons.append(
                    self._review_reason(
                        code='stop_hit_path',
                        message='Stop-loss was touched inside the replay window.',
                    )
                )
        elif thresholds_configured:
            if close_return_pct is not None and close_return_pct > 0:
                reasons.append(
                    self._review_reason(
                        code='no_threshold_hit_positive_close',
                        message='Neither threshold was hit, but the replay window still ended above the entry.',
                    )
                )
            elif close_return_pct is not None and close_return_pct < 0:
                reasons.append(
                    self._review_reason(
                        code='no_threshold_hit_negative_close',
                        message='Neither threshold was hit, but the replay window still ended below the entry.',
                    )
                )
            else:
                reasons.append(
                    self._review_reason(
                        code='no_threshold_hit_flat_close',
                        message='Neither threshold was hit and the replay window ended roughly flat versus the entry.',
                    )
                )
        else:
            reasons.append(
                self._review_reason(
                    code='thresholds_not_fully_configured',
                    message='Target and stop thresholds were not both configured, so the replay falls back to return-based grading.',
                )
            )

        if severe_drawdown_before_target and code == 'buy_stopped_out':
            reasons.append(
                self._review_reason(
                    code='severe_drawdown_before_target',
                    message='Drawdown breached the severe-loss guardrail before any clean target resolution.',
                )
            )
        return reasons

    def _build_review_counterfactual_summary(
        self,
        *,
        decision_action: str,
        evaluation: dict[str, Any] | None,
        primary_horizon_days: int,
    ) -> dict[str, Any] | None:
        raw_counterfactual_action = _normalize_optional_text(
            str((evaluation or {}).get('counterfactual_action'))
            if (evaluation or {}).get('counterfactual_action') is not None
            else None
        )
        if raw_counterfactual_action is None:
            return None
        counterfactual_action = _normalize_action(raw_counterfactual_action)
        missed_opportunity = bool((evaluation or {}).get('missed_opportunity'))
        if not missed_opportunity or counterfactual_action == decision_action:
            return None
        if counterfactual_action == 'buy':
            summary = f'A counterfactual buy would have looked justified on the {primary_horizon_days}-day replay window.'
        elif counterfactual_action == 'wait':
            summary = f'A counterfactual wait would have looked safer on the {primary_horizon_days}-day replay window.'
        else:
            summary = f'A counterfactual reject would have looked safer on the {primary_horizon_days}-day replay window.'
        return {
            'action': counterfactual_action,
            'summary': summary,
            'summary_key': f'signal_decider.review.counterfactual.{counterfactual_action}',
        }

    def _review_reason(
        self,
        *,
        code: str,
        message: str,
    ) -> dict[str, str]:
        return {
            'code': code,
            'message': message,
            'message_key': f'signal_decider.review.reason.{code}',
        }

    def _next_trading_session_after(self, *, market_date: date):
        return next_krx_trading_date(market_date)

    def _expected_horizon_trade_dates(
        self,
        *,
        market_date: date,
        horizon_days: int,
    ) -> list[date]:
        if horizon_days < 1:
            return []
        current_date = self._next_trading_session_after(market_date=market_date)
        if current_date is None:
            return []
        trade_dates = [current_date]
        while len(trade_dates) < horizon_days:
            current_date = next_krx_trading_date(current_date)
            if current_date is None:
                break
            trade_dates.append(current_date)
        return trade_dates

    def _coverage_status_message(
        self,
        *,
        status_reason: str,
        horizon_days: int,
    ) -> str:
        if status_reason == 'computed':
            return f'The {horizon_days}-day replay window was computed from stored price bars.'
        if status_reason == 'pending_maturity':
            return f'The {horizon_days}-day replay window is not mature yet.'
        if status_reason == 'insufficient_price_data':
            return (
                f'The {horizon_days}-day replay window is mature, but one or more required stored price bars '
                'are missing or incomplete.'
            )
        if status_reason == 'not_computed':
            return (
                f'The {horizon_days}-day replay window is mature and price bars are present, but the evaluation '
                'has not been computed or stored yet.'
            )
        return f'The {horizon_days}-day replay coverage is unavailable.'

    def _extract_coverage_status_reason(
        self,
        *,
        outcome: dict[str, Any] | None,
        evaluation: dict[str, Any] | None,
    ) -> str | None:
        coverage_candidates = (
            _maybe_dict(_maybe_dict(evaluation).get('coverage')),
            _maybe_dict(_maybe_dict(_maybe_dict(evaluation).get('rationale')).get('coverage')),
            _maybe_dict(_maybe_dict(_maybe_dict(evaluation).get('diagnostics')).get('coverage')),
            _maybe_dict(_maybe_dict(outcome).get('coverage')),
            _maybe_dict(_maybe_dict(_maybe_dict(outcome).get('diagnostics')).get('coverage')),
        )
        for coverage in coverage_candidates:
            status_reason = _normalize_optional_text(
                str(coverage.get('status_reason')) if coverage.get('status_reason') is not None else None
            )
            if status_reason in SIGNAL_DECIDER_EVALUATION_COVERAGE_REASONS:
                return status_reason
        return None

    def _load_latest_available_trade_date(
        self,
        *,
        symbol: str,
        market_date: date,
    ) -> date | None:
        bars = load_daily_bars_for_symbol_range(
            symbol,
            start_date=market_date,
            limit=1,
            prefer_recent_limit=True,
        )
        if not bars:
            return None
        latest_trade_date = date.fromisoformat(str(bars[-1].get('trade_date')))
        return latest_trade_date

    def _build_horizon_coverage(
        self,
        *,
        snapshot_row: SignalDeciderDecisionSnapshotRow,
        future_bars: Sequence[dict[str, Any]],
        latest_available_trade_date: date | None,
        horizon_days: int,
        outcome: dict[str, Any] | None,
        evaluation: dict[str, Any] | None,
    ) -> dict[str, Any]:
        expected_trade_dates = self._expected_horizon_trade_dates(
            market_date=snapshot_row.market_date,
            horizon_days=horizon_days,
        )
        expected_trade_date_strings = [trade_date.isoformat() for trade_date in expected_trade_dates]
        bars_by_trade_date = {
            str(bar.get('trade_date') or ''): bar
            for bar in future_bars
            if str(bar.get('trade_date') or '')
        }
        observed_trade_dates = [
            trade_date
            for trade_date in expected_trade_date_strings
            if trade_date in bars_by_trade_date
        ]
        incomplete_trade_dates = [
            trade_date
            for trade_date in observed_trade_dates
            if not _bar_has_complete_ohlc(bars_by_trade_date[trade_date])
        ]
        usable_trade_dates = [
            trade_date
            for trade_date in observed_trade_dates
            if trade_date not in set(incomplete_trade_dates)
        ]
        missing_trade_dates = [
            trade_date
            for trade_date in expected_trade_date_strings
            if trade_date not in bars_by_trade_date
        ]
        earliest_computable_date = expected_trade_date_strings[-1] if expected_trade_date_strings else None
        matured = bool(
            latest_available_trade_date is not None
            and expected_trade_dates
            and latest_available_trade_date >= expected_trade_dates[-1]
        )
        explicit_status_reason = self._extract_coverage_status_reason(
            outcome=outcome,
            evaluation=evaluation,
        )
        outcome_status = str((outcome or {}).get('outcome_status') or 'missing')
        evaluation_status = str((evaluation or {}).get('evaluation_status') or 'missing')
        if explicit_status_reason == 'computed' and (
            outcome_status != 'complete' or evaluation_status != 'graded'
        ):
            explicit_status_reason = None
        if explicit_status_reason is not None:
            status_reason = explicit_status_reason
        elif (
            outcome_status == 'complete'
            and evaluation_status == 'graded'
            and not missing_trade_dates
            and not incomplete_trade_dates
        ):
            status_reason = 'computed'
        elif not matured:
            status_reason = 'pending_maturity'
        elif missing_trade_dates or incomplete_trade_dates:
            status_reason = 'insufficient_price_data'
        else:
            status_reason = 'not_computed'
        entry_trade_date = _normalize_optional_text(
            str((outcome or {}).get('entry_trade_date'))
            if (outcome or {}).get('entry_trade_date') is not None
            else None
        )
        if entry_trade_date is None and usable_trade_dates:
            entry_trade_date = usable_trade_dates[0]
        return {
            'horizon_days': horizon_days,
            'status_reason': status_reason,
            'status_message': self._coverage_status_message(
                status_reason=status_reason,
                horizon_days=horizon_days,
            ),
            'decision_market_date': snapshot_row.market_date.isoformat(),
            'entry_trade_date': entry_trade_date,
            'expected_entry_trade_date': expected_trade_date_strings[0] if expected_trade_date_strings else None,
            'observed_bars_count': len(observed_trade_dates),
            'usable_bars_count': len(usable_trade_dates),
            'required_bars_count': horizon_days,
            'earliest_computable_date': earliest_computable_date,
            'latest_available_trade_date': (
                latest_available_trade_date.isoformat()
                if latest_available_trade_date is not None
                else None
            ),
            'matured': matured,
            'observed_trade_dates': observed_trade_dates,
            'missing_trade_dates': missing_trade_dates,
            'incomplete_trade_dates': incomplete_trade_dates,
            'stored_outcome': outcome is not None,
            'stored_evaluation': evaluation is not None,
            'outcome_status': outcome_status,
            'evaluation_status': evaluation_status,
        }

    def _build_coverage_summary(
        self,
        *,
        coverage_items: Sequence[dict[str, Any]],
    ) -> dict[str, Any]:
        status_reason_counts = Counter(
            str(item.get('status_reason') or '')
            for item in coverage_items
            if item.get('status_reason')
        )
        total_count = len(coverage_items)
        computed_count = int(status_reason_counts.get('computed', 0))
        return {
            'count': total_count,
            'computed_count': computed_count,
            'pending_maturity_count': int(status_reason_counts.get('pending_maturity', 0)),
            'insufficient_price_data_count': int(status_reason_counts.get('insufficient_price_data', 0)),
            'not_computed_count': int(status_reason_counts.get('not_computed', 0)),
            'status_reason_counts': dict(sorted(status_reason_counts.items())),
            'coverage_ratio': round(computed_count / total_count, 6) if total_count else None,
        }

    def _load_future_price_bars(
        self,
        *,
        symbol: str,
        market_date: date,
        max_horizon: int,
    ) -> list[dict[str, Any]]:
        expected_trade_dates = self._expected_horizon_trade_dates(
            market_date=market_date,
            horizon_days=max_horizon,
        )
        if not expected_trade_dates:
            return []
        bars = load_daily_bars_for_symbol_range(
            symbol,
            start_date=market_date,
            end_date=expected_trade_dates[-1],
            prefer_recent_limit=False,
        )
        return [
            bar
            for bar in bars
            if str(bar.get('trade_date') or '') > market_date.isoformat()
        ][:max_horizon]

    def _build_realized_outcome_item(
        self,
        *,
        snapshot_row: SignalDeciderDecisionSnapshotRow,
        decision: dict[str, Any],
        future_bars: list[dict[str, Any]],
        latest_available_trade_date: date | None = None,
        horizon_days: int,
    ) -> dict[str, Any]:
        now = self._utcnow()
        decision_fields = _maybe_dict(decision.get('decision'))
        expected_trade_dates = self._expected_horizon_trade_dates(
            market_date=snapshot_row.market_date,
            horizon_days=horizon_days,
        )
        expected_trade_date_strings = [trade_date.isoformat() for trade_date in expected_trade_dates]
        future_bars_by_trade_date = {
            str(bar.get('trade_date') or ''): bar
            for bar in future_bars
            if str(bar.get('trade_date') or '')
        }
        observed_trade_dates = [
            trade_date
            for trade_date in expected_trade_date_strings
            if trade_date in future_bars_by_trade_date
        ]
        observed_bars = [future_bars_by_trade_date[trade_date] for trade_date in observed_trade_dates]
        incomplete_trade_dates = [
            trade_date
            for trade_date in observed_trade_dates
            if not _bar_has_complete_ohlc(future_bars_by_trade_date[trade_date])
        ]
        usable_trade_dates = [
            trade_date
            for trade_date in observed_trade_dates
            if trade_date not in set(incomplete_trade_dates)
        ]
        usable_bars = [future_bars_by_trade_date[trade_date] for trade_date in usable_trade_dates]
        missing_trade_dates = [
            trade_date
            for trade_date in expected_trade_date_strings
            if trade_date not in future_bars_by_trade_date
        ]
        resolved_latest_available_trade_date = latest_available_trade_date or self._load_latest_available_trade_date(
            symbol=snapshot_row.symbol,
            market_date=snapshot_row.market_date,
        )
        coverage = self._build_horizon_coverage(
            snapshot_row=snapshot_row,
            future_bars=future_bars,
            latest_available_trade_date=resolved_latest_available_trade_date,
            horizon_days=horizon_days,
            outcome=None,
            evaluation=None,
        )
        if (
            coverage.get('status_reason') == 'not_computed'
            and bool(coverage.get('matured'))
            and not list(coverage.get('missing_trade_dates') or [])
            and not list(coverage.get('incomplete_trade_dates') or [])
        ):
            coverage = {
                **coverage,
                'status_reason': 'computed',
                'status_message': self._coverage_status_message(
                    status_reason='computed',
                    horizon_days=horizon_days,
                ),
                'outcome_status': 'complete',
            }
        outcome_status = 'complete' if coverage['status_reason'] == 'computed' else 'pending'
        target_price = decision_fields.get('target_price')
        stop_loss_price = decision_fields.get('stop_loss_price')
        if coverage['status_reason'] != 'computed':
            diagnostics = {
                'reason': coverage['status_reason'],
                'required_horizon_days': horizon_days,
                'observed_trade_dates': observed_trade_dates,
                'missing_trade_dates': missing_trade_dates,
                'incomplete_trade_dates': incomplete_trade_dates,
                'expected_trade_dates': expected_trade_date_strings,
                'coverage': coverage,
            }
            return {
                'decision_snapshot_id': snapshot_row.id,
                'feedback_id': snapshot_row.feedback_id,
                'market_date': snapshot_row.market_date,
                'symbol': snapshot_row.symbol,
                'policy_version': decision['policy_version'],
                'decision_action': decision_fields.get('action') or 'wait',
                'horizon_days': horizon_days,
                'outcome_status': outcome_status,
                'entry_trade_date': self._maybe_date(coverage.get('entry_trade_date')),
                'exit_trade_date': None,
                'bars_observed': int(coverage.get('observed_bars_count') or 0),
                'entry_price': None,
                'exit_price': None,
                'max_high_price': None,
                'min_low_price': None,
                'close_return_pct': None,
                'max_upside_return_pct': None,
                'max_drawdown_return_pct': None,
                'target_price': target_price,
                'stop_loss_price': stop_loss_price,
                'expected_return_pct': decision_fields.get('expected_return_pct'),
                'target_hit': False,
                'stop_loss_hit': False,
                'target_stop_collision': False,
                'price_path_payload': [
                    {
                        'trade_date': bar.get('trade_date'),
                        'open_price': _to_int(bar.get('open_price')),
                        'high_price': _to_int(bar.get('high_price')),
                        'low_price': _to_int(bar.get('low_price')),
                        'close_price': _to_int(bar.get('close_price')),
                        'volume': _to_int(bar.get('volume')),
                    }
                    for bar in observed_bars
                ],
                'diagnostics_payload': diagnostics,
                'computed_at': now,
                'created_at': now,
                'updated_at': now,
            }

        entry_bar = usable_bars[0]
        entry_price = _to_int(entry_bar.get('open_price'))
        exit_bar = usable_bars[-1]
        exit_price = _to_int(exit_bar.get('close_price'))
        max_high_price = max((_to_int(bar.get('high_price')) or 0) for bar in usable_bars)
        min_low_price = min((_to_int(bar.get('low_price')) or 0) for bar in usable_bars)
        best_exit_bar = max(
            usable_bars,
            key=lambda bar: (_to_int(bar.get('high_price')) or 0, str(bar.get('trade_date') or '')),
        )
        worst_drawdown_bar = min(
            usable_bars,
            key=lambda bar: (_to_int(bar.get('low_price')) or 10**18, str(bar.get('trade_date') or '')),
        )
        close_return_pct = self._return_pct(exit_price, entry_price)
        max_upside_return_pct = self._return_pct(max_high_price, entry_price)
        max_drawdown_return_pct = self._return_pct(min_low_price, entry_price)
        target_hits = [
            str(bar.get('trade_date'))
            for bar in usable_bars
            if target_price is not None and (_to_int(bar.get('high_price')) or 0) >= target_price
        ]
        stop_hits = [
            str(bar.get('trade_date'))
            for bar in usable_bars
            if stop_loss_price is not None and (_to_int(bar.get('low_price')) or 0) <= stop_loss_price
        ]
        target_stop_collision = bool(set(target_hits) & set(stop_hits))
        diagnostics = {
            'entry_trade_date': entry_bar.get('trade_date'),
            'exit_trade_date': exit_bar.get('trade_date'),
            'best_exit_trade_date': best_exit_bar.get('trade_date') if best_exit_bar else None,
            'worst_drawdown_trade_date': worst_drawdown_bar.get('trade_date') if worst_drawdown_bar else None,
            'first_target_hit_trade_date': target_hits[0] if target_hits else None,
            'first_stop_loss_hit_trade_date': stop_hits[0] if stop_hits else None,
            'observed_trade_dates': usable_trade_dates,
            'expected_trade_dates': expected_trade_date_strings,
            'missing_trade_dates': missing_trade_dates,
            'incomplete_trade_dates': incomplete_trade_dates,
            'target_hit_trade_dates': target_hits,
            'stop_loss_hit_trade_dates': stop_hits,
            'target_stop_collision': target_stop_collision,
            'expected_horizon_days': horizon_days,
            'bars_observed': len(usable_bars),
            'coverage': coverage,
            'model_identity': _maybe_dict(decision.get('decision_provenance')).get(
                'model_identity'
            ),
        }
        return {
            'decision_snapshot_id': snapshot_row.id,
            'feedback_id': snapshot_row.feedback_id,
            'market_date': snapshot_row.market_date,
            'symbol': snapshot_row.symbol,
            'policy_version': decision['policy_version'],
            'decision_action': decision_fields.get('action') or 'wait',
            'horizon_days': horizon_days,
            'outcome_status': outcome_status,
            'entry_trade_date': self._maybe_date(entry_bar.get('trade_date')),
            'exit_trade_date': self._maybe_date(exit_bar.get('trade_date')),
            'bars_observed': len(usable_bars),
            'entry_price': entry_price,
            'exit_price': exit_price,
            'max_high_price': max_high_price,
            'min_low_price': min_low_price,
            'close_return_pct': close_return_pct,
            'max_upside_return_pct': max_upside_return_pct,
            'max_drawdown_return_pct': max_drawdown_return_pct,
            'target_price': target_price,
            'stop_loss_price': stop_loss_price,
            'expected_return_pct': decision_fields.get('expected_return_pct'),
            'target_hit': bool(target_hits),
            'stop_loss_hit': bool(stop_hits),
            'target_stop_collision': target_stop_collision,
            'price_path_payload': [
                {
                    'trade_date': bar.get('trade_date'),
                    'open_price': _to_int(bar.get('open_price')),
                    'high_price': _to_int(bar.get('high_price')),
                    'low_price': _to_int(bar.get('low_price')),
                    'close_price': _to_int(bar.get('close_price')),
                    'volume': _to_int(bar.get('volume')),
                }
                for bar in usable_bars
            ],
            'diagnostics_payload': diagnostics,
            'computed_at': now,
            'created_at': now,
            'updated_at': now,
        }

    def _build_evaluation_item(
        self,
        *,
        snapshot_row: SignalDeciderDecisionSnapshotRow,
        decision: dict[str, Any],
        outcome: dict[str, Any],
        horizon_days: int,
        evaluation_version: str,
        evaluation_profile: SignalDeciderEvaluationProfile,
    ) -> dict[str, Any]:
        now = self._utcnow()
        decision_fields = _maybe_dict(decision.get('decision'))
        thresholds = HORIZON_THRESHOLDS[horizon_days]
        decision_action = _normalize_action(decision_fields.get('action'))
        outcome_diagnostics = _maybe_dict(outcome.get('diagnostics'))
        coverage = _maybe_dict(outcome.get('coverage')) or _maybe_dict(outcome_diagnostics.get('coverage'))
        coverage_status_reason = str(coverage.get('status_reason') or '')
        close_return_pct = _to_float(outcome.get('close_return_pct'))
        max_upside_return_pct = _to_float(outcome.get('max_upside_return_pct'))
        max_drawdown_return_pct = _to_float(outcome.get('max_drawdown_return_pct'))
        target_hit = bool(outcome.get('target_hit'))
        stop_loss_hit = bool(outcome.get('stop_loss_hit'))
        severe_drawdown_limit_pct = round(
            thresholds.loss_return_pct * evaluation_profile.buy_severe_drawdown_multiplier,
            6,
        )
        price_path = outcome.get('price_path')
        worst_drawdown_trade_date = _normalize_optional_text(
            str(outcome_diagnostics.get('worst_drawdown_trade_date'))
            if outcome_diagnostics.get('worst_drawdown_trade_date') is not None
            else None
        )
        first_target_hit_trade_date = _normalize_optional_text(
            str(outcome_diagnostics.get('first_target_hit_trade_date'))
            if outcome_diagnostics.get('first_target_hit_trade_date') is not None
            else None
        )
        first_severe_drawdown_trade_date = self._first_severe_drawdown_trade_date(
            entry_price=_to_int(outcome.get('entry_price')),
            price_path=price_path,
            severe_drawdown_limit_pct=severe_drawdown_limit_pct,
            first_target_hit_trade_date=first_target_hit_trade_date,
        )
        severe_drawdown_before_target = bool(first_severe_drawdown_trade_date)
        if not isinstance(price_path, list) or not price_path:
            severe_drawdown_before_target = bool(
                max_drawdown_return_pct is not None
                and max_drawdown_return_pct <= -severe_drawdown_limit_pct
                and (
                    first_target_hit_trade_date is None
                    or (
                        worst_drawdown_trade_date is not None
                        and worst_drawdown_trade_date <= first_target_hit_trade_date
                    )
                )
            )
        evaluation_status = 'graded'
        grade_label = 'pending_horizon'
        missed_opportunity: bool | None = None
        counterfactual_action: str | None = None
        rationale: dict[str, Any]
        grade_score: float | None = None

        if outcome.get('outcome_status') != 'complete':
            evaluation_status = 'pending'
            rationale = {
                'status': 'pending_horizon',
                'reason': coverage_status_reason or 'pending_maturity',
                'coverage': coverage,
                'evaluation_profile': self._evaluation_profile_payload(
                    evaluation_profile=evaluation_profile,
                    horizon_days=horizon_days,
                ),
            }
        elif decision_action == 'buy':
            positive_signals = int(target_hit)
            if close_return_pct is not None and close_return_pct >= thresholds.good_return_pct:
                positive_signals += 1
            if max_upside_return_pct is not None and max_upside_return_pct >= thresholds.opportunity_return_pct:
                positive_signals += 1
            negative_signals = int(stop_loss_hit)
            if close_return_pct is not None and close_return_pct <= -thresholds.loss_return_pct:
                negative_signals += 1
            if max_drawdown_return_pct is not None and max_drawdown_return_pct <= -thresholds.loss_return_pct:
                negative_signals += 1
            if severe_drawdown_before_target:
                negative_signals += 1
            if severe_drawdown_before_target:
                grade_label = 'bad_buy'
            else:
                grade_label = 'good_buy' if positive_signals >= negative_signals else 'bad_buy'
            grade_score = self._buy_grade_score(
                close_return_pct=close_return_pct,
                max_drawdown_return_pct=max_drawdown_return_pct,
                target_hit=target_hit,
                stop_loss_hit=stop_loss_hit,
                severe_drawdown_before_target=severe_drawdown_before_target,
            )
            rationale = {
                'status': 'graded',
                'target_hit': target_hit,
                'stop_loss_hit': stop_loss_hit,
                'positive_signals': positive_signals,
                'negative_signals': negative_signals,
                'severe_drawdown_before_target': severe_drawdown_before_target,
                'coverage': coverage,
                'evaluation_profile': self._evaluation_profile_payload(
                    evaluation_profile=evaluation_profile,
                    horizon_days=horizon_days,
                ),
            }
        else:
            missed = bool(
                (max_upside_return_pct is not None and max_upside_return_pct >= thresholds.opportunity_return_pct)
                or (close_return_pct is not None and close_return_pct >= thresholds.good_return_pct)
            )
            missed_opportunity = missed
            counterfactual_action = 'buy' if missed else decision_action
            grade_label = (
                f'missed_opportunity_after_{decision_action}'
                if missed
                else f'correct_{decision_action}'
            )
            grade_score = self._wait_reject_grade_score(
                close_return_pct=close_return_pct,
                max_upside_return_pct=max_upside_return_pct,
                missed_opportunity=missed,
            )
            rationale = {
                'status': 'graded',
                'missed_opportunity': missed,
                'counterfactual_action': counterfactual_action,
                'coverage': coverage,
                'evaluation_profile': self._evaluation_profile_payload(
                    evaluation_profile=evaluation_profile,
                    horizon_days=horizon_days,
                ),
            }

        diagnostics = {
            'evaluation_rule_set_version': evaluation_profile.rule_set_version,
            'close_return_pct': close_return_pct,
            'max_upside_return_pct': max_upside_return_pct,
            'max_drawdown_return_pct': max_drawdown_return_pct,
            'target_hit': target_hit,
            'stop_loss_hit': stop_loss_hit,
            'best_exit_trade_date': outcome_diagnostics.get('best_exit_trade_date'),
            'worst_drawdown_trade_date': outcome_diagnostics.get('worst_drawdown_trade_date'),
            'first_severe_drawdown_trade_date': first_severe_drawdown_trade_date,
            'first_target_hit_trade_date': outcome_diagnostics.get('first_target_hit_trade_date'),
            'first_stop_loss_hit_trade_date': outcome_diagnostics.get('first_stop_loss_hit_trade_date'),
            'severe_drawdown_before_target': severe_drawdown_before_target if decision_action == 'buy' else None,
            'expected_return_pct': decision_fields.get('expected_return_pct'),
            'feature_snapshot': decision.get('feature_snapshot'),
            'coverage': coverage,
            'model_identity': _maybe_dict(decision.get('decision_provenance')).get(
                'model_identity'
            ),
        }
        return {
            'decision_snapshot_id': snapshot_row.id,
            'feedback_id': snapshot_row.feedback_id,
            'realized_outcome_id': outcome.get('id'),
            'market_date': snapshot_row.market_date,
            'symbol': snapshot_row.symbol,
            'policy_version': decision['policy_version'],
            'decision_action': decision_action,
            'horizon_days': horizon_days,
            'evaluation_version': evaluation_version,
            'evaluation_status': evaluation_status,
            'grade_label': grade_label,
            'grade_score': grade_score,
            'missed_opportunity': missed_opportunity,
            'counterfactual_action': counterfactual_action,
            'rationale_payload': rationale,
            'diagnostics_payload': diagnostics,
            'evaluated_at': now,
            'created_at': now,
            'updated_at': now,
        }

    def _candidate_support_flag(self, *, decision_action: str, grade_label: str) -> dict[str, Any] | None:
        if decision_action == 'buy':
            return {
                'candidate_kind': 'tighten_buy_gate',
                'supports_candidate': grade_label == 'bad_buy',
            }
        if decision_action == 'wait':
            return {
                'candidate_kind': 'relax_wait_gate',
                'supports_candidate': grade_label == 'missed_opportunity_after_wait',
            }
        if decision_action == 'reject':
            return {
                'candidate_kind': 'relax_reject_gate',
                'supports_candidate': grade_label == 'missed_opportunity_after_reject',
            }
        return None

    def _build_feature_flags(self, feature_snapshot: dict[str, Any]) -> list[tuple[str, str]]:
        return _build_feature_flags(feature_snapshot)

    def _candidate_version(
        self,
        *,
        base_policy_version: str,
        evaluation_version: str,
        horizon_days: int,
        candidate_kind: str,
        feature_key: str,
        feature_value: str,
        market_date_from: date,
        market_date_to: date,
        symbols: Sequence[str],
        model_identity_cohort: str = 'legacy_unattributed',
    ) -> str:
        digest = hashlib.sha256(
            '|'.join(
                [
                    base_policy_version,
                    evaluation_version,
                    str(horizon_days),
                    candidate_kind,
                    feature_key,
                    feature_value,
                    market_date_from.isoformat(),
                    market_date_to.isoformat(),
                    ','.join(symbols) if symbols else '*',
                    model_identity_cohort,
                ]
            ).encode('utf-8')
        ).hexdigest()[:32]
        return f'signal_decider_candidate_v1_{digest}'

    def _candidate_summary(
        self,
        *,
        decision_action: str,
        candidate_kind: str,
        feature_key: str,
        feature_value: str,
        support_ratio: float,
        support_count: int,
        total_count: int,
        horizon_days: int,
    ) -> str:
        if candidate_kind == 'tighten_buy_gate':
            return (
                f'Tighten buy decisions when {feature_key}={feature_value}: '
                f'{support_count}/{total_count} buys graded bad over {horizon_days}d '
                f'({support_ratio:.0%}).'
            )
        return (
            f'Relax {decision_action} decisions when {feature_key}={feature_value}: '
            f'{support_count}/{total_count} {decision_action} calls missed upside over {horizon_days}d '
            f'({support_ratio:.0%}).'
        )

    def _candidate_hypothesis(
        self,
        *,
        decision_action: str,
        candidate_kind: str,
        feature_key: str,
        feature_value: str,
        horizon_days: int,
    ) -> str:
        if candidate_kind == 'tighten_buy_gate':
            return (
                f'When {feature_key}={feature_value}, buy decisions appear over-aggressive on the '
                f'{horizon_days}-day horizon and should face a stricter manual review gate.'
            )
        return (
            f'When {feature_key}={feature_value}, {decision_action} decisions appear too conservative on the '
            f'{horizon_days}-day horizon and should allow a looser path toward buy review.'
        )

    def _policy_version_item_from_candidate(self, candidate_item: dict[str, Any]) -> dict[str, Any]:
        now = self._utcnow()
        candidate_version = str(candidate_item['candidate_version'])
        metadata_payload = {
            'schema_version': 'signal_decider_policy_metadata_v1',
            'policy_origin': 'candidate_generation',
            'activation_mode': DEFAULT_SIGNAL_DECIDER_POLICY_ACTIVATION_MODE,
            'candidate_activation_required': True,
            'evaluation_summary': {
                'evaluation_version': candidate_item['evaluation_version'],
                'market_date_from': candidate_item['market_date_from'].isoformat(),
                'market_date_to': candidate_item['market_date_to'].isoformat(),
                'horizon_days': candidate_item['horizon_days'],
                'symbols': list(_maybe_dict(candidate_item['evidence_payload']).get('symbols') or []),
                'focus_action': candidate_item['focus_action'],
                'support_ratio': candidate_item['support_ratio'],
                'support_count': candidate_item['support_count'],
                'contradiction_count': candidate_item['contradiction_count'],
                'affected_decisions_count': candidate_item['affected_decisions_count'],
            },
            'evidence': candidate_item['evidence_payload'],
            'recommendation': candidate_item['recommendation_payload'],
        }
        return {
            'policy_version': candidate_version,
            'status': 'candidate',
            'parent_policy_version': candidate_item['base_policy_version'],
            'source_candidate_version': candidate_version,
            'change_summary': candidate_item['summary'],
            'rule_bundle_payload': self._candidate_rule_bundle(candidate_item),
            'metadata_payload': metadata_payload,
            'created_by': 'system:auto_candidate_generation',
            'activated_by': None,
            'activated_at': None,
            'retired_at': None,
            'created_at': now,
            'updated_at': now,
        }

    def _candidate_rule_bundle(self, candidate_item: dict[str, Any]) -> dict[str, Any]:
        candidate_kind = str(candidate_item['candidate_kind'])
        cohort_symbols = list(_maybe_dict(candidate_item['evidence_payload']).get('symbols') or [])
        replay_rule_config = _candidate_replay_rule_config(
            policy_version=str(candidate_item['candidate_version']),
            candidate_kind=candidate_kind,
            feature_key=candidate_item['feature_key'],
            feature_value=candidate_item['feature_value'],
        )
        bundle = {
            'schema_version': 'signal_decider_policy_bundle_v1',
            'policy_version': candidate_item['candidate_version'],
            'base_policy_version': candidate_item['base_policy_version'],
            'evaluation_version': candidate_item['evaluation_version'],
            'review_mode': DEFAULT_SIGNAL_DECIDER_POLICY_ACTIVATION_MODE,
            'human_activation_required': True,
            'market_date_window': {
                'from': candidate_item['market_date_from'].isoformat(),
                'to': candidate_item['market_date_to'].isoformat(),
            },
            'primary_horizon_days': candidate_item['horizon_days'],
            'focus_action': candidate_item['focus_action'],
            'candidate_kind': candidate_kind,
            'proposed_changes': [
                {
                    'change_type': candidate_item['candidate_kind'],
                    'feature_gate': {
                        'key': candidate_item['feature_key'],
                        'value': candidate_item['feature_value'],
                    },
                    'support_ratio': candidate_item['support_ratio'],
                    'support_count': candidate_item['support_count'],
                    'contradiction_count': candidate_item['contradiction_count'],
                    'review_note': 'Candidate generation is automatic; activation remains manual-only.',
                }
            ],
        }
        if replay_rule_config is None:
            bundle['activation_eligibility'] = {
                'eligible': False,
                'reason': 'dedicated_counterfactual_replay_not_implemented',
            }
        else:
            bundle['activation_eligibility'] = {
                'eligible': True,
                'reason': None,
            }
            bundle['replay_contract'] = {
                'market_date_from': candidate_item['market_date_from'].isoformat(),
                'market_date_to': candidate_item['market_date_to'].isoformat(),
                'agent_name': SIGNAL_DECIDER_AGENT_NAME,
                'symbols': cohort_symbols,
                'policy_versions': [candidate_item['base_policy_version']],
                'horizon_days': candidate_item['horizon_days'],
                'rule_config': replay_rule_config,
                'cost_assumptions': {
                    'fee_bps': int(MIN_PROMOTION_FEE_BPS),
                    'slippage_bps': int(MIN_PROMOTION_SLIPPAGE_BPS),
                    'notional_krw': int(DEFAULT_REPLAY_NOTIONAL_KRW),
                },
                'top_examples_limit': DEFAULT_TOP_EXAMPLES_LIMIT,
            }
        return bundle

    def _group_by_snapshot_id(self, rows: Sequence[dict[str, Any]]) -> dict[int, list[dict[str, Any]]]:
        grouped: dict[int, list[dict[str, Any]]] = {}
        for row in rows:
            snapshot_id = int(row['decision_snapshot_id'])
            grouped.setdefault(snapshot_id, []).append(row)
        for items in grouped.values():
            items.sort(key=lambda item: int(item.get('horizon_days') or 0))
        return grouped

    def _group_execution_outcomes_by_snapshot_id(
        self,
        rows: Sequence[dict[str, Any]],
    ) -> dict[int, list[dict[str, Any]]]:
        grouped: dict[int, list[dict[str, Any]]] = {}
        for row in rows:
            snapshot_id = int(row['decision_snapshot_id'])
            grouped.setdefault(snapshot_id, []).append(row)
        for items in grouped.values():
            items.sort(
                key=lambda item: (
                    str(item.get('target_trade_date') or ''),
                    str(item.get('account_reference') or ''),
                    str(item.get('symbol') or ''),
                    int(item.get('outcome_id') or 0),
                )
            )
        return grouped

    def _resolve_evaluation_profile(self, evaluation_version: str) -> SignalDeciderEvaluationProfile:
        requested_version = (
            _normalize_optional_text(evaluation_version, default=DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION)
            or DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION
        )
        return SignalDeciderEvaluationProfile(
            requested_version=requested_version,
            rule_set_version=DEFAULT_SIGNAL_DECIDER_EVALUATION_VERSION,
        )

    def _evaluation_profile_payload(
        self,
        *,
        evaluation_profile: SignalDeciderEvaluationProfile,
        horizon_days: int,
    ) -> dict[str, Any]:
        thresholds = self._threshold_payload(horizon_days)
        return {
            'requested_version': evaluation_profile.requested_version,
            'rule_set_version': evaluation_profile.rule_set_version,
            **thresholds,
            'buy_severe_drawdown_pct': round(
                thresholds['loss_return_pct'] * evaluation_profile.buy_severe_drawdown_multiplier,
                6,
            ),
        }

    def _threshold_payload(self, horizon_days: int) -> dict[str, Any]:
        thresholds = HORIZON_THRESHOLDS[horizon_days]
        return {
            'good_return_pct': thresholds.good_return_pct,
            'opportunity_return_pct': thresholds.opportunity_return_pct,
            'loss_return_pct': thresholds.loss_return_pct,
        }

    def _return_pct(self, numerator_price: int | None, denominator_price: int | None) -> float | None:
        if numerator_price is None or denominator_price is None or denominator_price <= 0:
            return None
        return round((numerator_price / denominator_price) - 1.0, 6)

    def _first_severe_drawdown_trade_date(
        self,
        *,
        entry_price: int | None,
        price_path: Any,
        severe_drawdown_limit_pct: float,
        first_target_hit_trade_date: str | None,
    ) -> str | None:
        if entry_price is None or not isinstance(price_path, list):
            return None
        for bar in price_path:
            bar_payload = _maybe_dict(bar)
            trade_date = _normalize_optional_text(
                str(bar_payload.get('trade_date')) if bar_payload.get('trade_date') is not None else None
            )
            if trade_date is None:
                continue
            if first_target_hit_trade_date is not None and trade_date > first_target_hit_trade_date:
                continue
            low_return_pct = self._return_pct(_to_int(bar_payload.get('low_price')), entry_price)
            if low_return_pct is not None and low_return_pct <= -severe_drawdown_limit_pct:
                return trade_date
        return None

    def _buy_grade_score(
        self,
        *,
        close_return_pct: float | None,
        max_drawdown_return_pct: float | None,
        target_hit: bool,
        stop_loss_hit: bool,
        severe_drawdown_before_target: bool,
    ) -> float | None:
        if close_return_pct is None and max_drawdown_return_pct is None:
            return None
        score = float(close_return_pct or 0.0) * 100.0
        score += 5.0 if target_hit else 0.0
        score -= 5.0 if stop_loss_hit else 0.0
        score -= 7.5 if severe_drawdown_before_target else 0.0
        if max_drawdown_return_pct is not None and max_drawdown_return_pct < 0:
            score += float(max_drawdown_return_pct) * 50.0
        return round(score, 6)

    def _wait_reject_grade_score(
        self,
        *,
        close_return_pct: float | None,
        max_upside_return_pct: float | None,
        missed_opportunity: bool,
    ) -> float | None:
        reference = max_upside_return_pct if max_upside_return_pct is not None else close_return_pct
        if reference is None:
            return None
        score = float(reference) * 100.0
        return round(-score if missed_opportunity else max(0.0, 10.0 - score), 6)

    def _utcnow(self):
        from datetime import datetime, timezone

        return datetime.now(timezone.utc)

    def _maybe_date(self, value: Any) -> date | None:
        if isinstance(value, date):
            return value
        if isinstance(value, str) and value.strip():
            return date.fromisoformat(value.strip())
        return None


signal_decider_loop_service = SignalDeciderLoopService()
