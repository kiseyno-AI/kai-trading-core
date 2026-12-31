from __future__ import annotations

import hashlib
import json
import logging
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from functools import wraps
import inspect
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

from sqlalchemy import JSON, and_, case, column, func, or_, select, text, true
from sqlalchemy.engine import Engine

from app.agent_context.lease_loss_evidence import (
    terminal_feedback_completed_run_evidence_error,
    terminal_feedback_lease_loss_evidence_error,
)
from app.agent_context.roles import SUMMARIZER_AGENT_NAMES
from app.db import engine, session_scope
from app.db_models import (
    AgentContextFeedbackRun,
    DailyActionSummary,
    DailyMarketRiskFilterResult,
    DailyMarketRiskSnapshot,
    DailyPipelineRun,
    DailyPipelineStageRun,
    DailyPriceBar,
    DailyPriceContext,
    DailyTechnicalSnapshot,
    DailyTrendingRank,
    EODCollectionRun,
    Symbol,
)
from app.eod.agent_chain_gates import empty_agent_scope_followup
from app.eod.daily_pipeline_outcomes import (
    ORDERING_ONLY_OPTIONAL_CONTEXT_STAGE_IDS,
    daily_pipeline_outcome_is_satisfied,
    daily_pipeline_prefix_outcome_is_satisfied,
    terminal_continuation_expired_decision_skip_evidence_is_valid,
    terminal_continuation_feedback_lease_loss_run_id,
    terminal_continuation_lease_loss_resume_lineage_is_valid,
    terminal_continuation_marker_is_valid,
    terminal_continuation_resume_is_unconsumed,
)
from app.eod.scope_outcomes import validate_exact_symbol_scope_outcome
from app.market.clock import get_market_state
from app.market.session import next_krx_trading_date
from app.eod.run_stage_support import (
    AUTO_PITR_INTRADAY_WATCH_RECOVERY_STAGE_ORDER,
    SAME_DAY_INTRADAY_WATCH_REARM_ATTEMPT_LIMIT,
    SAME_DAY_INTRADAY_WATCH_REARM_METADATA_KEY,
    is_canonical_same_day_signal_rearm_proof,
    is_exact_auto_pitr_intraday_watch_recovery_request,
    is_recoverable_same_day_intraday_watch_expiration,
    pending_same_day_intraday_watch_rearm_marker,
    validated_nonblocking_partial_progression_marker,
)
from app.eod.summary_cutoff_contract import (
    is_resumable_summary_cutoff_contract_repair,
    is_summary_cutoff_contract_repair_candidate,
    summary_cutoff_proof_from_stage,
)


logger = logging.getLogger(__name__)


KIS_FINAL_BAR_REPAIR_SOURCE = 'kis_final_bar_repair'

_CURRENT_TERMINAL_CONTINUATION_SUFFIX = (
    'agent_feedback_summaries',
    'signal_decider',
    'next_open_execution_plan',
)
_LEGACY_TERMINAL_CONTINUATION_SUFFIX = (
    *_CURRENT_TERMINAL_CONTINUATION_SUFFIX,
    'signal_decider_evaluations',
)


def _resolved_terminal_continuation_suffix(
    resolved_stages: Sequence[str],
) -> tuple[str, ...] | None:
    normalized = tuple(
        str(stage_id or '').strip() for stage_id in resolved_stages
    )
    if not normalized or any(not stage_id for stage_id in normalized):
        return None
    for suffix in (
        _LEGACY_TERMINAL_CONTINUATION_SUFFIX,
        _CURRENT_TERMINAL_CONTINUATION_SUFFIX,
    ):
        if normalized[-len(suffix) :] == suffix:
            return suffix
    return None


def _automatic_terminal_continuation_resume_stage(
    continuation_suffix: Sequence[str],
    *,
    satisfied_prefix_count: int,
) -> str | None:
    if not 0 <= satisfied_prefix_count < len(continuation_suffix):
        return None
    stage_id = str(
        continuation_suffix[satisfied_prefix_count] or ''
    ).strip()
    if stage_id == 'signal_decider_evaluations':
        return None
    return stage_id or None


def daily_price_bar_has_current_eod_run_provenance(
    run_id: int,
    *,
    original_source: str | None = None,
):
    """Match direct or indexed repair-origin ownership by an EOD run."""

    direct_conditions = [DailyPriceBar.eod_run_id == run_id]
    repaired_conditions = [
        DailyPriceBar.source == KIS_FINAL_BAR_REPAIR_SOURCE,
        DailyPriceBar.repair_origin_eod_run_id == run_id,
    ]
    if original_source is not None:
        direct_conditions.append(DailyPriceBar.source == original_source)
        repaired_conditions.append(
            DailyPriceBar.repair_origin_source == original_source
        )

    return or_(
        and_(*direct_conditions),
        and_(*repaired_conditions),
    )

_EOD_COLLECTION_LOCK_SOURCE_KEYS = {
    ('KRX', 'pykrx'): 10_001,
    ('KRX', 'kis'): 10_002,
    ('KRX', 'daily_price_bars'): 10_003,
    ('KRX', 'dart_share_issuance'): 10_004,
}
_DAILY_PRICE_BAR_LOCK_IDENTITY = ('KRX', 'daily_price_bars')
_GLOBAL_EOD_COLLECTION_ADMISSION_TRADE_KEY = 0
_HELD_EOD_COLLECTION_LOCKS: ContextVar[
    frozenset[tuple[str, str, str]]
] = ContextVar(
    'held_eod_collection_locks',
    default=frozenset(),
)
_AUTO_DAILY_PIPELINE_ENTRYPOINT = (
    'PYKRX_BACKFILL_SERVICE.run_daily_pipeline_if_due'
)
_AUTO_DAILY_LEGACY_EOD_TRIGGERS = {
    'auto_close',
    'auto_close_scheduler',
}
_AUTO_DAILY_RECOVERY_TRIGGER = 'auto_eod_followup_resume'
_PYKRX_REPAIR_CHECKPOINT_TRIGGERS = {
    'internal_ops_cli',
    'manual_api',
}
_REQUIRED_PYKRX_REPAIR_CATEGORIES = {
    'sector_classification',
    'investor_flow_symbol',
    'short_selling',
    'valuation_snapshot',
}
_MAX_AUTO_PRICE_RECOVERY_RUNS_PER_TRADE_DATE = 5
# Mirrors the service admission limit without introducing a repository/service cycle.
_MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD = 5
_CONVERGENCE_ELIGIBLE_RECOVERY_STATUSES = {
    'completed',
    'interrupted',
    'partial',
    'running',
    'skipped',
}
_RECOVERABLE_DAILY_PIPELINE_STATUSES = {
    'running',
    'partial',
    'failed',
    'interrupted',
    'abandoned',
    'blocked',
    'waiting',
}


@dataclass
class _EODRecoveryCandidate:
    id: int
    trade_date: date
    trigger: str
    status: str
    symbols_total: int
    symbols_succeeded: int
    symbols_failed: int
    started_at: datetime
    run_metadata: dict[str, Any]


@dataclass(frozen=True)
class AutoEODRecoveryTarget:
    trade_date: str
    eod_run_id: int


@dataclass(frozen=True)
class AutoEODRecoveryAdmission:
    target: AutoEODRecoveryTarget | None
    historical_classifications: tuple[dict[str, Any], ...] = ()
    current_source_terminal_ready: bool | None = None


@dataclass
class _PipelineRecoveryCandidate:
    id: int
    market_date: date
    trigger: str
    status: str
    current_stage: str | None
    started_at: datetime
    activity_at: datetime
    completed_at: datetime | None
    error_message: str | None
    run_metadata: dict[str, Any]


def _parse_trade_date(value: str) -> date:
    return date.fromisoformat(value)


def _normalize_trade_date(value: str | date) -> date:
    if isinstance(value, date):
        return value
    return _parse_trade_date(value)


def eod_collection_advisory_lock_keys(
    *,
    market: str,
    trade_date: str | date,
    source: str,
) -> tuple[int, int]:
    normalized_trade_date = _normalize_trade_date(trade_date)
    source_key = _EOD_COLLECTION_LOCK_SOURCE_KEYS.get(
        (market, source),
        19_999,
    )
    return source_key, int(normalized_trade_date.strftime('%Y%m%d'))


def eod_collection_admission_advisory_lock_keys(
    *,
    market: str,
    source: str,
) -> tuple[int, int] | None:
    """Return the global admission key shared by all price-bar writers."""

    if (market, source) != _DAILY_PRICE_BAR_LOCK_IDENTITY:
        return None
    return (
        _EOD_COLLECTION_LOCK_SOURCE_KEYS[_DAILY_PRICE_BAR_LOCK_IDENTITY],
        _GLOBAL_EOD_COLLECTION_ADMISSION_TRADE_KEY,
    )


def _eod_collection_lock_identity(
    *,
    market: str,
    trade_date: str | date,
    source: str,
) -> tuple[str, str, str]:
    return (
        str(market).strip().upper(),
        str(source).strip(),
        _normalize_trade_date(trade_date).isoformat(),
    )


def eod_collection_advisory_lock_is_held(
    *,
    market: str,
    trade_date: str | date,
    source: str,
) -> bool:
    """Return whether this execution context already owns the date fence.

    The database lock is session-scoped, while pipeline stages use separate
    SQLAlchemy sessions for their atomic publications.  Tracking ownership in
    a context variable makes those nested calls re-entrant without weakening
    admission for concurrent API/CLI writers in other threads or tasks.
    """

    return _eod_collection_lock_identity(
        market=market,
        trade_date=trade_date,
        source=source,
    ) in _HELD_EOD_COLLECTION_LOCKS.get()


@contextmanager
def daily_price_bar_writer_admission_lock(
    *,
    market_date: str | date,
):
    """Hold the date fence for one complete price-dependent write."""

    normalized = _normalize_trade_date(market_date).isoformat()
    with advisory_eod_collection_lock(
        market='KRX',
        trade_date=normalized,
        source='daily_price_bars',
    ) as acquired:
        if not acquired:
            raise RuntimeError(
                'daily price-dependent writer lock is already held for '
                f'{normalized}'
            )
        yield


def daily_price_bar_writer_admission(func):
    """Serialize a complete same-date derived-data computation and publish.

    Mutating services decorated with this helper join the same date-scoped
    fence as the official pipeline and exact repair tools.  Existing owners
    are re-entrant through :func:`eod_collection_advisory_lock_is_held`.
    """

    async def _async_call(*args: Any, **kwargs: Any):
        market_date = kwargs.get('market_date')
        if market_date is None:
            raise ValueError('market_date is required for writer admission')
        with daily_price_bar_writer_admission_lock(
            market_date=market_date,
        ):
            return await func(*args, **kwargs)

    def _sync_call(*args: Any, **kwargs: Any):
        market_date = kwargs.get('market_date')
        if market_date is None:
            raise ValueError('market_date is required for writer admission')
        with daily_price_bar_writer_admission_lock(
            market_date=market_date,
        ):
            return func(*args, **kwargs)

    wrapper = _async_call if inspect.iscoroutinefunction(func) else _sync_call
    return wraps(func)(wrapper)


def _invalidate_advisory_lock_connection(connection: Any) -> None:
    """Discard a pooled session whose advisory-lock cleanup failed."""

    try:
        connection.invalidate()
    except Exception:
        logger.warning(
            'Failed to invalidate the EOD advisory-lock connection after '
            'unlock cleanup failed.',
            exc_info=True,
        )


@contextmanager
def advisory_eod_collection_locks(
    *,
    market: str,
    trade_dates: Sequence[str | date],
    source: str,
    exclusive_admission: bool = False,
):
    """Hold admission plus a sorted set of EOD date locks.

    Daily-price writers take a shared global admission lock before their
    exact-date locks. Broad repairs can request the exclusive form to close
    the race with a writer for a date that has no persisted price row yet.
    """

    normalized_dates = tuple(
        sorted({_normalize_trade_date(item) for item in trade_dates})
    )
    if not normalized_dates:
        raise ValueError('at least one EOD advisory-lock date is required')
    lock_identities = frozenset(
        _eod_collection_lock_identity(
            market=market,
            trade_date=item,
            source=source,
        )
        for item in normalized_dates
    )
    held_identities = _HELD_EOD_COLLECTION_LOCKS.get()
    if lock_identities.issubset(held_identities):
        yield True, None
        return
    source_key = _EOD_COLLECTION_LOCK_SOURCE_KEYS.get(
        (market, source),
        19_999,
    )
    uses_global_admission = (market, source) == _DAILY_PRICE_BAR_LOCK_IDENTITY
    admission_acquired = False
    admission_shared = uses_global_admission and not exclusive_admission
    acquired_trade_keys: list[int] = []
    blocked_date: date | None = None
    cleanup_failed = False
    ownership_token = None
    with engine.connect() as raw_connection:
        connection = raw_connection.execution_options(isolation_level='AUTOCOMMIT')
        try:
            if uses_global_admission:
                admission_function = (
                    'pg_try_advisory_lock_shared'
                    if admission_shared
                    else 'pg_try_advisory_lock'
                )
                admission_acquired = bool(
                    connection.execute(
                        text(
                            f'SELECT {admission_function}('
                            ':source_key, :trade_key)'
                        ),
                        {
                            'source_key': source_key,
                            'trade_key': (
                                _GLOBAL_EOD_COLLECTION_ADMISSION_TRADE_KEY
                            ),
                        },
                    ).scalar()
                )
                if not admission_acquired:
                    yield False, 'all_dates'
                    return
            for trade_date in normalized_dates:
                trade_key = int(trade_date.strftime('%Y%m%d'))
                acquired = bool(
                    connection.execute(
                        text(
                            'SELECT pg_try_advisory_lock('
                            ':source_key, :trade_key)'
                        ),
                        {
                            'source_key': source_key,
                            'trade_key': trade_key,
                        },
                    ).scalar()
                )
                if not acquired:
                    blocked_date = trade_date
                    break
                acquired_trade_keys.append(trade_key)
            if blocked_date is None:
                ownership_token = _HELD_EOD_COLLECTION_LOCKS.set(
                    held_identities.union(lock_identities)
                )
            yield (
                blocked_date is None,
                blocked_date.isoformat() if blocked_date is not None else None,
            )
        finally:
            if ownership_token is not None:
                _HELD_EOD_COLLECTION_LOCKS.reset(ownership_token)
            for trade_key in reversed(acquired_trade_keys):
                try:
                    connection.execute(
                        text(
                            'SELECT pg_advisory_unlock('
                            ':source_key, :trade_key)'
                        ),
                        {
                            'source_key': source_key,
                            'trade_key': trade_key,
                        },
                    )
                except Exception:
                    # SQLAlchemy close normally returns this session to the
                    # pool, where session-level locks would remain held.
                    # Invalidating it closes the PostgreSQL session and
                    # releases this lock plus any remaining locks in the set.
                    _invalidate_advisory_lock_connection(connection)
                    cleanup_failed = True
                    logger.warning(
                        'Failed to explicitly release EOD advisory locks; '
                        'discarded the dedicated connection.',
                        exc_info=True,
                    )
                    break
            if admission_acquired and not cleanup_failed:
                admission_unlock_function = (
                    'pg_advisory_unlock_shared'
                    if admission_shared
                    else 'pg_advisory_unlock'
                )
                try:
                    connection.execute(
                        text(
                            f'SELECT {admission_unlock_function}('
                            ':source_key, :trade_key)'
                        ),
                        {
                            'source_key': source_key,
                            'trade_key': (
                                _GLOBAL_EOD_COLLECTION_ADMISSION_TRADE_KEY
                            ),
                        },
                    )
                except Exception:
                    _invalidate_advisory_lock_connection(connection)
                    logger.warning(
                        'Failed to explicitly release the EOD admission '
                        'lock; discarded the dedicated connection.',
                        exc_info=True,
                    )


def load_unpaired_turnover_volumes(
    session: Any, *, day: date, run_ids: set[int],
) -> dict[tuple[int, str], int]:
    """Identify unpaired quantities or all-hours totals only under the originating run."""
    if not run_ids:
        return {}
    rows = session.execute(select(
        EODCollectionRun.id, EODCollectionRun.run_metadata['turnover_unpaired_by_date'][day.isoformat()],
    ).where(EODCollectionRun.id.in_(run_ids), EODCollectionRun.source == 'pykrx'))
    return {
        (run_id, symbol): volume
        for run_id, evidence in rows if isinstance(evidence, dict)
        for symbol, volume in evidence.items() if type(volume) is int and volume > 0
    }


def _serialize_eod_collection_run(row: EODCollectionRun) -> dict[str, Any]:
    return {
        'id': row.id,
        'market': row.market,
        'trade_date': row.trade_date.isoformat(),
        'source': row.source,
        'trigger': row.trigger,
        'status': row.status,
        'symbols_total': row.symbols_total,
        'symbols_succeeded': row.symbols_succeeded,
        'symbols_failed': row.symbols_failed,
        'error_message': row.error_message,
        'started_at': row.started_at.isoformat() if row.started_at else None,
        'completed_at': row.completed_at.isoformat() if row.completed_at else None,
        'run_metadata': row.run_metadata,
    }


def create_eod_collection_run(
    *,
    market: str,
    trade_date: str,
    symbols_total: int,
    trigger: str,
    source: str = 'kis',
    run_metadata: dict | None = None,
) -> int:
    with session_scope() as session:
        run = EODCollectionRun(
            market=market,
            trade_date=_parse_trade_date(trade_date),
            source=source,
            trigger=trigger,
            status='running',
            symbols_total=symbols_total,
            run_metadata=run_metadata,
        )
        session.add(run)
        session.flush()
        return run.id


def load_latest_eod_collection_run(
    *,
    market: str,
    trade_date: str,
    source: str | None = None,
    statuses: Sequence[str] | None = None,
    statement_timeout_ms: int | None = None,
    automatic_only: bool = False,
) -> dict | None:
    automatic_options = {'automatic_only': True} if automatic_only else {}
    rows = list_eod_collection_runs(
        market=market,
        trade_date=trade_date,
        source=source,
        statuses=statuses,
        limit=1,
        statement_timeout_ms=statement_timeout_ms,
        **automatic_options,
    )
    if not rows:
        return None
    return rows[0]


def list_eod_collection_runs(
    *,
    market: str,
    trade_date: str,
    source: str | None = None,
    statuses: Sequence[str] | None = None,
    excluded_run_metadata_modes: Sequence[str] | None = None,
    limit: int = 10,
    statement_timeout_ms: int | None = None,
    automatic_only: bool = False,
) -> list[dict[str, Any]]:
    session_options = (
        {'statement_timeout_ms': statement_timeout_ms}
        if statement_timeout_ms is not None
        else {}
    )
    with session_scope(**session_options) as session:
        stmt = select(EODCollectionRun).where(
            EODCollectionRun.market == market,
            EODCollectionRun.trade_date == _parse_trade_date(trade_date),
        )
        if source:
            stmt = stmt.where(EODCollectionRun.source == source)
        if statuses:
            stmt = stmt.where(EODCollectionRun.status.in_(statuses))
        if automatic_only:
            normalized_trigger = func.trim(
                func.coalesce(EODCollectionRun.trigger, '')
            )
            metadata_mode = func.trim(
                func.coalesce(EODCollectionRun.run_metadata['mode'].as_string(), '')
            )
            stmt = stmt.where(
                or_(
                    and_(
                        metadata_mode == 'daily_auto',
                        normalized_trigger.like(r'auto\_%', escape='\\'),
                    ),
                    and_(
                        metadata_mode == '',
                        normalized_trigger.in_(_AUTO_DAILY_LEGACY_EOD_TRIGGERS),
                    ),
                )
            )
        if excluded_run_metadata_modes:
            metadata_mode = func.coalesce(
                EODCollectionRun.run_metadata['mode'].as_string(),
                '',
            )
            stmt = stmt.where(metadata_mode.not_in(excluded_run_metadata_modes))
        rows = session.execute(
            stmt.order_by(EODCollectionRun.started_at.desc(), EODCollectionRun.id.desc()).limit(limit)
        ).scalars()
        return [_serialize_eod_collection_run(row) for row in rows]


def load_most_complete_eod_collection_run(
    *,
    market: str,
    trade_date: str,
    source: str | None = None,
    statuses: Sequence[str] | None = None,
    min_symbols_succeeded: int = 1,
) -> dict[str, Any] | None:
    with session_scope() as session:
        stmt = (
            select(EODCollectionRun)
            .where(EODCollectionRun.market == market)
            .where(EODCollectionRun.trade_date == _parse_trade_date(trade_date))
            .where(EODCollectionRun.symbols_succeeded >= min_symbols_succeeded)
        )
        if source:
            stmt = stmt.where(EODCollectionRun.source == source)
        if statuses:
            stmt = stmt.where(EODCollectionRun.status.in_(statuses))
        row = session.execute(
            stmt.order_by(
                EODCollectionRun.symbols_succeeded.desc(),
                EODCollectionRun.symbols_total.desc(),
                EODCollectionRun.started_at.desc(),
                EODCollectionRun.id.desc(),
            ).limit(1)
        ).scalar_one_or_none()
        if row is None:
            return None
        return _serialize_eod_collection_run(row)


def _metadata_list(metadata: dict[str, Any], key: str) -> list[Any]:
    value = metadata.get(key)
    return list(value) if isinstance(value, (list, tuple, set)) else []


def _metadata_positive_int(metadata: dict[str, Any], key: str) -> bool:
    try:
        return int(metadata.get(key) or 0) > 0
    except (TypeError, ValueError):
        return False


def _is_automatic_daily_eod_run(row: EODCollectionRun) -> bool:
    trigger = str(row.trigger or '').strip()
    metadata = row.run_metadata if isinstance(row.run_metadata, dict) else {}
    mode = str(metadata.get('mode') or '').strip()
    if mode:
        return trigger.startswith('auto_') and mode == 'daily_auto'
    return trigger in _AUTO_DAILY_LEGACY_EOD_TRIGGERS


def _failed_eod_has_exact_complete_price_scope(row: EODCollectionRun) -> bool:
    if str(row.status or '').strip().lower() != 'failed':
        return False
    metadata = row.run_metadata if isinstance(row.run_metadata, dict) else {}
    requested_symbols = {
        str(symbol).strip()
        for symbol in _metadata_list(metadata, 'requested_symbols')
        if str(symbol).strip()
    }
    try:
        symbols_total = max(int(row.symbols_total or 0), 0)
        symbols_succeeded = max(int(row.symbols_succeeded or 0), 0)
        symbols_failed = max(int(row.symbols_failed or 0), 0)
        persisted_count = int(metadata.get('collection_persisted_symbols_count'))
        expected_count = int(metadata.get('collection_expected_symbols_count'))
    except (TypeError, ValueError):
        return False
    return bool(
        symbols_total > 0
        and len(requested_symbols) == symbols_total
        and symbols_succeeded == symbols_total
        and symbols_failed == 0
        and persisted_count == symbols_total
        and expected_count == symbols_total
        and metadata.get('collection_coverage_checked_at')
        and metadata.get('collection_coverage_inconsistent') is False
        and not _metadata_list(metadata, 'unexpected_persisted_symbols')
        and not _metadata_list(metadata, 'failed_symbols')
        and not _metadata_list(metadata, 'unattempted_symbols')
    )


def _eod_has_price_recovery_scope(row: EODCollectionRun) -> bool:
    status = str(row.status or '').strip().lower()
    metadata = row.run_metadata if isinstance(row.run_metadata, dict) else {}
    if status == 'running':
        return True
    if status == 'failed':
        return not _failed_eod_has_exact_complete_price_scope(row)
    if status != 'completed_with_errors':
        return False
    return bool(
        int(row.symbols_failed or 0) > 0
        or _metadata_list(metadata, 'failed_symbols')
        or _metadata_list(metadata, 'unattempted_symbols')
        or _metadata_positive_int(metadata, 'failed_symbols_count')
        or _metadata_positive_int(metadata, 'unattempted_symbols_count')
    )


def _eod_has_followup_recovery_scope(row: EODCollectionRun) -> bool:
    metadata = row.run_metadata if isinstance(row.run_metadata, dict) else {}
    return bool(
        _metadata_list(metadata, 'downstream_retry_symbols')
        or _metadata_positive_int(metadata, 'downstream_retry_symbols_count')
        or metadata.get('followup_recovery_required') is True
    )


def _is_automatic_daily_pipeline_run(row: DailyPipelineRun | _PipelineRecoveryCandidate) -> bool:
    trigger = str(row.trigger or '').strip()
    if not trigger.startswith('auto_'):
        return False
    metadata = row.run_metadata if isinstance(row.run_metadata, dict) else {}
    return bool(
        trigger == _AUTO_DAILY_RECOVERY_TRIGGER
        or str(metadata.get('entrypoint') or '').strip()
        == _AUTO_DAILY_PIPELINE_ENTRYPOINT
    )


def _pipeline_run_links_to_eod(
    pipeline_run: DailyPipelineRun | _PipelineRecoveryCandidate,
    eod_run: EODCollectionRun | _EODRecoveryCandidate,
) -> bool:
    pipeline_metadata = (
        pipeline_run.run_metadata
        if isinstance(pipeline_run.run_metadata, dict)
        else {}
    )
    explicit_eod_ids: list[int] = []
    for key in ('eod_collection_run_id', 'reused_eod_collection_run_id'):
        raw_value = pipeline_metadata.get(key)
        if raw_value is None:
            continue
        try:
            explicit_eod_ids.append(int(raw_value))
        except (TypeError, ValueError):
            return False
    if explicit_eod_ids:
        return set(explicit_eod_ids) == {int(eod_run.id)}

    eod_metadata = eod_run.run_metadata if isinstance(eod_run.run_metadata, dict) else {}
    try:
        return int(eod_metadata.get('daily_pipeline_run_id')) == int(
            pipeline_run.id
        )
    except (TypeError, ValueError):
        return False


def _pipeline_has_non_price_metadata_checkpoint(
    pipeline_run: DailyPipelineRun,
) -> bool:
    current_stage = str(pipeline_run.current_stage or '').strip()
    if current_stage and current_stage != 'price_collection':
        return True

    metadata = (
        pipeline_run.run_metadata
        if isinstance(pipeline_run.run_metadata, dict)
        else {}
    )
    for key in ('stage_statuses', 'stage_progress'):
        checkpoints = metadata.get(key)
        if not isinstance(checkpoints, dict):
            continue
        if any(
            str(stage_id or '').strip()
            and str(stage_id or '').strip() != 'price_collection'
            for stage_id in checkpoints
        ):
            return True
    return False


def _eod_recovery_candidate_statement(
    *,
    lower_bound: date,
    cutoff: date,
):
    normalized_trigger = func.trim(
        func.coalesce(EODCollectionRun.trigger, '')
    )
    return (
        select(
            EODCollectionRun.id.label('id'),
            EODCollectionRun.trade_date.label('trade_date'),
            EODCollectionRun.trigger.label('trigger'),
            EODCollectionRun.status.label('status'),
            EODCollectionRun.symbols_total.label('symbols_total'),
            EODCollectionRun.symbols_succeeded.label('symbols_succeeded'),
            EODCollectionRun.symbols_failed.label('symbols_failed'),
            EODCollectionRun.started_at.label('started_at'),
        )
        .where(
            EODCollectionRun.market == 'KRX',
            EODCollectionRun.source == 'pykrx',
            normalized_trigger.like(r'auto\_%', escape='\\'),
            EODCollectionRun.trade_date >= lower_bound,
            EODCollectionRun.trade_date <= cutoff,
        )
        .order_by(
            EODCollectionRun.trade_date.asc(),
            EODCollectionRun.started_at.desc(),
            EODCollectionRun.id.desc(),
        )
    )


def _build_eod_recovery_candidate(row: Any) -> _EODRecoveryCandidate:
    return _EODRecoveryCandidate(
        id=int(row.id),
        trade_date=row.trade_date,
        trigger=str(row.trigger or ''),
        status=str(row.status or ''),
        symbols_total=int(row.symbols_total or 0),
        symbols_succeeded=int(row.symbols_succeeded or 0),
        symbols_failed=int(row.symbols_failed or 0),
        started_at=row.started_at,
        run_metadata={},
    )


def _load_eod_recovery_modes(
    session: Any,
    *,
    candidates: Sequence[_EODRecoveryCandidate],
) -> None:
    candidate_by_id = {int(row.id): row for row in candidates}
    if not candidate_by_id:
        return
    metadata = EODCollectionRun.run_metadata
    rows = session.execute(
        select(
            EODCollectionRun.id,
            metadata['mode'].as_string().label('metadata_mode'),
        ).where(EODCollectionRun.id.in_(tuple(candidate_by_id)))
    )
    for row in rows:
        candidate_by_id[int(row.id)].run_metadata['mode'] = row.metadata_mode


def load_exact_automatic_daily_eod_collection_run(
    *,
    eod_run_id: int,
    trade_date: str | date,
) -> dict[str, Any] | None:
    """Reload one still-current automatic daily EOD lineage exactly."""

    normalized_trade_date = _normalize_trade_date(trade_date)
    normalized_run_id = int(eod_run_id)
    with session_scope() as session:
        candidates = [
            _build_eod_recovery_candidate(row)
            for row in session.execute(
                _eod_recovery_candidate_statement(
                    lower_bound=normalized_trade_date,
                    cutoff=normalized_trade_date,
                )
            )
        ]
        _load_eod_recovery_modes(session, candidates=candidates)
        latest_automatic = next(
            (row for row in candidates if _is_automatic_daily_eod_run(row)),
            None,
        )
        if (
            latest_automatic is None
            or latest_automatic.id != normalized_run_id
        ):
            return None

        row = session.execute(
            select(EODCollectionRun).where(
                EODCollectionRun.id == normalized_run_id,
                EODCollectionRun.market == 'KRX',
                EODCollectionRun.source == 'pykrx',
                EODCollectionRun.trade_date == normalized_trade_date,
            )
        ).scalar_one_or_none()
        if row is None or not _is_automatic_daily_eod_run(row):
            return None
        return _serialize_eod_collection_run(row)


def load_automatic_daily_eod_collection_run_by_id(
    *,
    eod_run_id: int,
    trade_date: str | date,
) -> dict[str, Any] | None:
    """Load one automatic daily EOD ancestor without requiring it to be latest."""

    normalized_trade_date = _normalize_trade_date(trade_date)
    normalized_run_id = int(eod_run_id)
    with session_scope() as session:
        row = session.execute(
            select(EODCollectionRun).where(
                EODCollectionRun.id == normalized_run_id,
                EODCollectionRun.market == 'KRX',
                EODCollectionRun.source == 'pykrx',
                EODCollectionRun.trade_date == normalized_trade_date,
            )
        ).scalar_one_or_none()
        if row is None or not _is_automatic_daily_eod_run(row):
            return None
        return _serialize_eod_collection_run(row)


def _recovery_fields(session: Any, keys: Sequence[str], *, summary_only: bool = False) -> Any:
    """Project the selected fields in one pass over a potentially large PostgreSQL JSON value."""
    metadata = EODCollectionRun.run_metadata
    statement = select(EODCollectionRun.id)
    fields: Any = metadata
    if session.get_bind().dialect.name == 'postgresql':
        record = func.json_to_record(
            case((func.json_typeof(metadata) == 'object', metadata))
        ).table_valued(*(column(key, JSON) for key in keys)).render_derived(with_types=True)
        statement = statement.join_from(EODCollectionRun, record, true())
        fields = record.c
    for key in keys:
        value = fields[key]
        if summary_only and key == 'stage_progress':
            value = value['agent_feedback_summaries']
            key = 'feedback_summary_stage'
        elif summary_only and key == 'followup_stage_debt':
            value = value['pending_by_stage']
            key = 'pending_by_stage'
        elif key == 'stage_progress':
            value = case((fields['followup_stage_debt']['interrupted_primary_id'].as_string().is_not(None), value))
        elif fields is metadata and key in ('followup_recovery_required', 'limited_run'):
            value = value.as_boolean()
        statement = statement.add_columns(value.label(key))
    return statement


def _load_eod_recovery_metadata(
    session: Any,
    *,
    candidates: Sequence[_EODRecoveryCandidate],
) -> None:
    candidate_by_id = {int(row.id): row for row in candidates}
    if not candidate_by_id:
        return
    keys = (
        'failed_symbols', 'unattempted_symbols', 'failed_symbols_count', 'unattempted_symbols_count',
        'turnover_invalid_symbols',
        'downstream_retry_symbols', 'downstream_retry_symbols_count', 'followup_recovery_required',
        'inherited_downstream_retry_symbols', 'inherited_downstream_retry_symbols_count', 'followup_stage_debt',
        'daily_pipeline_run_id', 'markets', 'stage_progress',
        'same_day_intraday_watch_rearm', 'nonblocking_partial_progression', 'nonblocking_feedback_retry_debt',
    )
    query = _recovery_fields(session, keys, summary_only=True)
    for row in session.execute(query.where(EODCollectionRun.id.in_(tuple(candidate_by_id)))).mappings():
        values = dict(row)
        candidate_by_id[values.pop('id')].run_metadata.update(values)


def _failed_eod_needs_exact_complete_scope_check(
    row: _EODRecoveryCandidate,
) -> bool:
    return bool(
        str(row.status or '').strip().lower() == 'failed'
        and int(row.symbols_total or 0) > 0
        and int(row.symbols_succeeded or 0) == int(row.symbols_total or 0)
        and int(row.symbols_failed or 0) == 0
    )


def _load_failed_eod_exact_scope_metadata(
    session: Any,
    *,
    candidates: Sequence[_EODRecoveryCandidate],
) -> None:
    candidate_by_id = {int(row.id): row for row in candidates}
    if not candidate_by_id:
        return
    metadata = EODCollectionRun.run_metadata
    rows = session.execute(
        select(
            EODCollectionRun.id,
            metadata['requested_symbols'].label('requested_symbols'),
            metadata['collection_persisted_symbols_count'].as_integer().label(
                'collection_persisted_symbols_count'
            ),
            metadata['collection_expected_symbols_count'].as_integer().label(
                'collection_expected_symbols_count'
            ),
            metadata['collection_coverage_checked_at'].as_string().label(
                'collection_coverage_checked_at'
            ),
            metadata['collection_coverage_inconsistent'].as_boolean().label(
                'collection_coverage_inconsistent'
            ),
            metadata['unexpected_persisted_symbols'].label(
                'unexpected_persisted_symbols'
            ),
        ).where(EODCollectionRun.id.in_(tuple(candidate_by_id)))
    )
    for row in rows:
        candidate = candidate_by_id[int(row.id)]
        candidate.run_metadata.update(
            {
                'requested_symbols': row.requested_symbols,
                'collection_persisted_symbols_count': (
                    row.collection_persisted_symbols_count
                ),
                'collection_expected_symbols_count': (
                    row.collection_expected_symbols_count
                ),
                'collection_coverage_checked_at': (
                    row.collection_coverage_checked_at
                ),
                'collection_coverage_inconsistent': (
                    row.collection_coverage_inconsistent
                ),
                'unexpected_persisted_symbols': (
                    row.unexpected_persisted_symbols
                ),
            }
        )


def _load_pipeline_recovery_candidates(
    session: Any,
    *,
    market_dates: Sequence[date],
) -> list[_PipelineRecoveryCandidate]:
    if not market_dates:
        return []
    metadata = DailyPipelineRun.run_metadata
    rows = session.execute(
        select(
            DailyPipelineRun.id,
            DailyPipelineRun.market_date,
            DailyPipelineRun.trigger,
            DailyPipelineRun.status,
            DailyPipelineRun.current_stage,
            DailyPipelineRun.started_at,
            DailyPipelineRun.completed_at,
            DailyPipelineRun.error_message,
            func.coalesce(
                DailyPipelineRun.completed_at,
                DailyPipelineRun.updated_at,
                DailyPipelineRun.started_at,
            ).label('activity_at'),
            metadata['entrypoint'].as_string().label('entrypoint'),
            metadata['eod_collection_run_id'].as_integer().label(
                'eod_collection_run_id'
            ),
            metadata['reused_eod_collection_run_id'].as_integer().label(
                'reused_eod_collection_run_id'
            ),
            metadata['resumable'].as_boolean().label('resumable'),
            metadata['resolved_stages'].label('resolved_stages'),
            metadata['terminal_continuation_count']
            .as_integer()
            .label('terminal_continuation_count'),
            metadata['terminal_continuation_version']
            .as_integer()
            .label('terminal_continuation_version'),
            metadata['terminal_continuation_reason']
            .as_string()
            .label('terminal_continuation_reason'),
            metadata['terminal_continuation_claimed_at']
            .as_string()
            .label('terminal_continuation_claimed_at'),
            metadata['terminal_continuation_evidence'].label(
                'terminal_continuation_evidence'
            ),
            metadata['terminal_continuation_resume_count']
            .label('terminal_continuation_resume_count'),
            metadata['terminal_continuation_resumed_from_status']
            .as_string()
            .label('terminal_continuation_resumed_from_status'),
            metadata['terminal_continuation_resume_stage']
            .as_string()
            .label('terminal_continuation_resume_stage'),
            metadata['terminal_continuation_completed_prefix'].label(
                'terminal_continuation_completed_prefix'
            ),
            metadata['interrupted_reason']
            .as_string()
            .label('interrupted_reason'),
            metadata['interrupted_at']
            .as_string()
            .label('interrupted_at'),
            metadata['stage_statuses'].label('stage_statuses'),
            metadata['symbols'].label('symbols'),
            metadata['fs_div'].as_string().label('fs_div'),
            metadata['reuse_existing_feedback']
            .as_boolean()
            .label('reuse_existing_feedback'),
            metadata['force'].as_boolean().label('force'),
            metadata['point_in_time_recovery']
            .as_boolean()
            .label('point_in_time_recovery'),
            metadata['allow_expired_analysis_replay']
            .as_boolean()
            .label('allow_expired_analysis_replay'),
            metadata['same_day_intraday_watch_continuation_admitted']
            .as_boolean()
            .label('same_day_intraday_watch_continuation_admitted'),
            metadata['terminal_continuation_feedback_lease_loss_run_id']
            .as_string()
            .label('terminal_continuation_feedback_lease_loss_run_id'),
            metadata['resume_from_stage']
            .as_string()
            .label('resume_from_stage'),
            metadata['feedback_knowledge_cutoff'].label(
                'feedback_knowledge_cutoff'
            ),
            metadata['synthetic_recovery_parent']
            .as_boolean()
            .label('synthetic_recovery_parent'),
            metadata['summary_cutoff_contract_repair_version']
            .label('summary_cutoff_contract_repair_version'),
            metadata['summary_cutoff_contract_repair_proof'].label(
                'summary_cutoff_contract_repair_proof'
            ),
            metadata['summary_cutoff_contract_repair_resume_count']
            .label('summary_cutoff_contract_repair_resume_count'),
            metadata['nonblocking_partial_progression'].label(
                'nonblocking_partial_progression'
            ),
        )
        .where(DailyPipelineRun.market_date.in_(tuple(market_dates)))
        .order_by(
            DailyPipelineRun.market_date.asc(),
            DailyPipelineRun.started_at.desc(),
            DailyPipelineRun.id.desc(),
        )
    )
    return [
        _PipelineRecoveryCandidate(
            id=int(row.id),
            market_date=row.market_date,
            trigger=str(row.trigger or ''),
            status=str(row.status or ''),
            current_stage=row.current_stage,
            started_at=row.started_at,
            activity_at=row.activity_at,
            completed_at=row.completed_at,
            error_message=row.error_message,
            run_metadata={
                'entrypoint': row.entrypoint,
                'eod_collection_run_id': row.eod_collection_run_id,
                'reused_eod_collection_run_id': (
                    row.reused_eod_collection_run_id
                ),
                'resumable': row.resumable,
                'resolved_stages': row.resolved_stages,
                'terminal_continuation_count': (
                    row.terminal_continuation_count
                ),
                'terminal_continuation_version': (
                    row.terminal_continuation_version
                ),
                'terminal_continuation_reason': (
                    row.terminal_continuation_reason
                ),
                'terminal_continuation_claimed_at': (
                    row.terminal_continuation_claimed_at
                ),
                'terminal_continuation_evidence': (
                    row.terminal_continuation_evidence
                ),
                'terminal_continuation_resume_count': (
                    row.terminal_continuation_resume_count
                ),
                'terminal_continuation_resumed_from_status': (
                    row.terminal_continuation_resumed_from_status
                ),
                'terminal_continuation_resume_stage': (
                    row.terminal_continuation_resume_stage
                ),
                'terminal_continuation_completed_prefix': (
                    row.terminal_continuation_completed_prefix
                ),
                'interrupted_reason': row.interrupted_reason,
                'interrupted_at': row.interrupted_at,
                'stage_statuses': row.stage_statuses,
                'symbols': row.symbols,
                'fs_div': row.fs_div,
                'reuse_existing_feedback': row.reuse_existing_feedback,
                'force': row.force,
                'point_in_time_recovery': row.point_in_time_recovery,
                'allow_expired_analysis_replay': (
                    row.allow_expired_analysis_replay
                ),
                'same_day_intraday_watch_continuation_admitted': (
                    row.same_day_intraday_watch_continuation_admitted
                ),
                'terminal_continuation_feedback_lease_loss_run_id': (
                    row.terminal_continuation_feedback_lease_loss_run_id
                ),
                'resume_from_stage': row.resume_from_stage,
                'feedback_knowledge_cutoff': (
                    row.feedback_knowledge_cutoff
                ),
                'synthetic_recovery_parent': (
                    row.synthetic_recovery_parent
                ),
                'summary_cutoff_contract_repair_version': (
                    row.summary_cutoff_contract_repair_version
                ),
                'summary_cutoff_contract_repair_proof': (
                    row.summary_cutoff_contract_repair_proof
                ),
                'summary_cutoff_contract_repair_resume_count': (
                    row.summary_cutoff_contract_repair_resume_count
                ),
                'nonblocking_partial_progression': (
                    row.nonblocking_partial_progression
                ),
            },
        )
        for row in rows
    ]


def _load_pipeline_checkpoint_metadata(
    session: Any,
    *,
    pipeline_run: _PipelineRecoveryCandidate,
) -> None:
    metadata = DailyPipelineRun.run_metadata
    row = session.execute(
        select(
            metadata['stage_statuses'].label('stage_statuses'),
            metadata['stage_progress'].label('stage_progress'),
        ).where(DailyPipelineRun.id == int(pipeline_run.id))
    ).one()
    pipeline_run.run_metadata.update(
        {
            'stage_statuses': row.stage_statuses,
            'stage_progress': row.stage_progress,
        }
    )


def _count_auto_followup_recovery_attempts(
    *,
    candidates: Sequence[_PipelineRecoveryCandidate],
    eod_run: _EODRecoveryCandidate,
) -> int:
    # A conflicting primary link disqualifies proof, but the reused ID
    # still consumes an attempt. The candidate query projects the same integer.
    return sum(
        1 for row in candidates
        if row.market_date == eod_run.trade_date
        and row.trigger == _AUTO_DAILY_RECOVERY_TRIGGER
        and row.run_metadata.get('reused_eod_collection_run_id') == eod_run.id
    )


def _load_validated_followup_stage_debt(
    session: Any, eod_run: _EODRecoveryCandidate,
) -> dict[str, Any] | None:
    from app.eod.pykrx_backfill import (
        _validated_followup_admission_partition,
        _validated_followup_stage_debt_state,
    )

    keys = (
        'followup_admission_scope_outcome', 'followup_stage_debt', 'daily_pipeline_run_id',
        'limited_run', 'expected_daily_pipeline_stages', 'stage_progress',
    )
    proof = session.execute(
        _recovery_fields(session, keys).where(EODCollectionRun.id == eod_run.id)
    ).mappings().one_or_none()
    if not proof or not proof['followup_stage_debt']:
        return None
    admission = _validated_followup_admission_partition(proof)
    if not admission or not admission['successful_stock_codes']:
        return None
    return _validated_followup_stage_debt_state(
        proof['followup_stage_debt'], market_date=eod_run.trade_date.isoformat(),
        eod_collection_run_id=eod_run.id, parent_symbols=admission['successful_stock_codes'],
        publication_symbols=admission['selected_stock_codes'], require_pending=False, eod_metadata=proof,
    )


def _only_deferred_audit_remains(
    session: Any, eod: _EODRecoveryCandidate, pipeline: _PipelineRecoveryCandidate,
) -> bool:
    from app.eod.pykrx_backfill import _repeated_ambiguous_audit

    # Fetch the full ledger only for a single failed DART recheck without other retry work.
    stage = 'fundamentals_daily_refresh'
    symbols = pipeline.run_metadata.get('symbols')
    if (
        pipeline.status != 'failed' or pipeline.completed_at is None
        or pipeline.run_metadata.get('resolved_stages') != [stage]
        or not isinstance(symbols, list) or len(symbols) != 1
        or eod.run_metadata.get('pending_by_stage') != {stage: symbols}
        or eod.symbols_failed or eod.symbols_total != eod.symbols_succeeded
        or any(eod.run_metadata.get(key) for key in (
            'failed_symbols', 'unattempted_symbols', 'turnover_invalid_symbols',
            'failed_symbols_count', 'unattempted_symbols_count',
            'downstream_retry_symbols', 'downstream_retry_symbols_count',
            'inherited_downstream_retry_symbols', 'inherited_downstream_retry_symbols_count',
        ))
    ):
        return False
    state = _load_validated_followup_stage_debt(session, eod)
    return state is not None and _repeated_ambiguous_audit(state, vars(pipeline), eod.trade_date.isoformat())


def _ordinary_followup_budget_available(
    session: Any,
    *,
    eod_run: _EODRecoveryCandidate,
    candidates: Sequence[_PipelineRecoveryCandidate],
    attempts: int,
) -> bool:
    if attempts < _MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD:
        return True

    from app.eod.pykrx_backfill import (
        FOLLOWUP_STAGE_PROOF_RECOVERY_LINEAGE_KEY,
        _count_nonconsuming_stage_debt_progress_runs,
    )

    state = _load_validated_followup_stage_debt(session, eod_run)
    if not state or (
        attempts - _count_nonconsuming_stage_debt_progress_runs(state)
        >= _MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD
    ):
        return False

    # A valid partition cannot waive an attempt from a different run or stage.
    exact = {
        run.id: run.run_metadata
        for run in candidates
        if run.trigger == _AUTO_DAILY_RECOVERY_TRIGGER
        and run.market_date == eod_run.trade_date
        and run.status in {'completed', 'partial'} and run.completed_at is not None
        and run.run_metadata.get('reused_eod_collection_run_id') == eod_run.id
        and _pipeline_run_links_to_eod(run, eod_run)
    }
    verified = 0
    for stage, records in state['proofs_by_stage'].items():
        for record in records:
            lineage = record.get(FOLLOWUP_STAGE_PROOF_RECOVERY_LINEAGE_KEY)
            if not lineage or not (
                record.get('successful_stock_codes') or record.get('terminal_not_applicable_stock_codes')
            ):
                continue
            run_metadata = exact.get(lineage['pipeline_run_id'], {})
            symbols = run_metadata.get('symbols')
            if (
                run_metadata.get('resolved_stages') != [stage]
                or not isinstance(symbols, list)
                or not all(isinstance(code, str) for code in symbols)
                or sorted(symbols) != sorted(record['selected_stock_codes'])
            ):
                return False
            verified += 1
    return verified == _count_nonconsuming_stage_debt_progress_runs(state)


def _latest_exact_followup_recovery(
    *,
    candidates: Sequence[_PipelineRecoveryCandidate],
    eod_run: _EODRecoveryCandidate,
) -> _PipelineRecoveryCandidate | None:
    for candidate in candidates:
        if candidate.trigger != _AUTO_DAILY_RECOVERY_TRIGGER:
            continue
        metadata = (
            candidate.run_metadata
            if isinstance(candidate.run_metadata, dict)
            else {}
        )
        try:
            if int(metadata.get('reused_eod_collection_run_id')) == int(
                eod_run.id
            ) and _pipeline_run_links_to_eod(candidate, eod_run):
                return candidate
        except (TypeError, ValueError):
            continue
    return None


def _pipeline_stage_outcome(stage_row: DailyPipelineStageRun) -> dict[str, Any]:
    stage_id = str(stage_row.stage_id or '').strip()
    return {
        'stage': stage_id,
        'stage_id': stage_id,
        'status': str(stage_row.status or '').strip().lower(),
        'processed': int(stage_row.processed or 0),
        'total': int(stage_row.total or 0),
        'succeeded': int(stage_row.succeeded or 0),
        'failed': int(stage_row.failed or 0),
        'remaining': int(stage_row.remaining or 0),
        'current_step': stage_row.current_step,
        'completed_at': stage_row.completed_at,
        'error_message': stage_row.error_message,
        'source_run_ids': (
            stage_row.source_run_ids
            if isinstance(stage_row.source_run_ids, dict)
            else {}
        ),
        'details': (
            stage_row.details if isinstance(stage_row.details, dict) else {}
        ),
    }


def _validated_nonblocking_partial_recovery(
    session: Any,
    *,
    pipeline_run: _PipelineRecoveryCandidate,
    eod_run: _EODRecoveryCandidate,
    require_eod_reconciled: bool,
) -> dict[str, Any] | None:
    """Rebuild and validate a partial-success recovery from durable rows."""

    metadata = (
        pipeline_run.run_metadata
        if isinstance(pipeline_run.run_metadata, dict)
        else {}
    )
    raw_resolved_stages = metadata.get('resolved_stages')
    if not isinstance(raw_resolved_stages, list):
        return None
    resolved_stages = [
        str(stage_id or '').strip() for stage_id in raw_resolved_stages
    ]
    if not (
        resolved_stages
        and all(resolved_stages)
        and len(resolved_stages) == len(set(resolved_stages))
    ):
        return None
    stage_rows = list(
        session.execute(
            select(DailyPipelineStageRun).where(
                DailyPipelineStageRun.pipeline_run_id
                == int(pipeline_run.id),
                DailyPipelineStageRun.market_date
                == pipeline_run.market_date,
                DailyPipelineStageRun.stage_id.in_(resolved_stages),
            )
        ).scalars()
    )
    stages = {
        str(stage_row.stage_id or '').strip(): _pipeline_stage_outcome(
            stage_row
        )
        for stage_row in stage_rows
    }
    if set(stages) != set(resolved_stages):
        return None
    recovery_result = {
        'status': pipeline_run.status,
        'pipeline_run_id': int(pipeline_run.id),
        'pipeline_run': {
            'id': int(pipeline_run.id),
            'market_date': pipeline_run.market_date.isoformat(),
            'trigger': pipeline_run.trigger,
            'status': pipeline_run.status,
            'current_stage': pipeline_run.current_stage,
            'completed_at': pipeline_run.completed_at,
            'error_message': pipeline_run.error_message,
            'run_metadata': metadata,
        },
        'market_date': pipeline_run.market_date.isoformat(),
        'resolved_stages': resolved_stages,
        'stages': stages,
    }
    marker = validated_nonblocking_partial_progression_marker(
        recovery_result,
        expected_eod_collection_run_id=int(eod_run.id),
    )
    if marker is None:
        return None
    if not require_eod_reconciled:
        return marker

    eod_metadata = (
        eod_run.run_metadata
        if isinstance(eod_run.run_metadata, dict)
        else {}
    )
    if not (
        eod_metadata.get('nonblocking_partial_progression') == marker
        and eod_metadata.get('nonblocking_feedback_retry_debt')
        == marker.get('retry_debt')
        and not _eod_has_followup_recovery_scope(eod_run)
        and not _eod_has_price_recovery_scope(eod_run)
    ):
        return None
    return marker


def _followup_recovery_is_recoverable_same_day_expiration(
    session: Any,
    *,
    pipeline_run: _PipelineRecoveryCandidate,
    current_market_date: date,
) -> bool:
    """Keep one exact OPEN PITR false-skip from consuming recovery debt."""

    metadata = (
        pipeline_run.run_metadata
        if isinstance(pipeline_run.run_metadata, dict)
        else {}
    )
    raw_resolved_stages = metadata.get('resolved_stages')
    if not isinstance(raw_resolved_stages, list):
        return False
    resolved_stages = tuple(
        str(stage_id or '').strip()
        for stage_id in raw_resolved_stages
        if str(stage_id or '').strip()
    )
    if len(resolved_stages) != len(raw_resolved_stages):
        return False
    stage_rows = list(
        session.execute(
            select(DailyPipelineStageRun).where(
                DailyPipelineStageRun.pipeline_run_id
                == int(pipeline_run.id),
                DailyPipelineStageRun.market_date
                == pipeline_run.market_date,
                DailyPipelineStageRun.stage_id.in_(resolved_stages),
            )
        ).scalars()
    )
    stages = {
        str(stage_row.stage_id or '').strip(): _pipeline_stage_outcome(
            stage_row
        )
        for stage_row in stage_rows
    }
    if set(stages) != set(resolved_stages):
        return False
    return is_recoverable_same_day_intraday_watch_expiration(
        {
            'id': pipeline_run.id,
            'market_date': pipeline_run.market_date,
            'trigger': pipeline_run.trigger,
            'status': pipeline_run.status,
            'current_stage': pipeline_run.current_stage,
            'started_at': pipeline_run.started_at,
            'updated_at': pipeline_run.activity_at,
            'completed_at': pipeline_run.completed_at,
            'error_message': pipeline_run.error_message,
            'run_metadata': metadata,
            'stages': stages,
        },
        current_market_date=current_market_date,
    )


def _followup_candidate_is_exact_intraday_watch_recovery(
    pipeline_run: _PipelineRecoveryCandidate,
    *,
    eod_run_id: int,
) -> bool:
    metadata = (
        pipeline_run.run_metadata
        if isinstance(pipeline_run.run_metadata, Mapping)
        else {}
    )
    resolved_stages = metadata.get('resolved_stages')
    return bool(
        metadata.get('entrypoint') == 'daily_pipeline_stage_service.run'
        and metadata.get('allow_expired_analysis_replay') is False
        and isinstance(resolved_stages, (list, tuple))
        and is_exact_auto_pitr_intraday_watch_recovery_request(
            trigger=pipeline_run.trigger,
            point_in_time_recovery=metadata.get('point_in_time_recovery'),
            reused_eod_collection_run_id=metadata.get(
                'reused_eod_collection_run_id'
            ),
            force=metadata.get('force'),
            reuse_existing_feedback=metadata.get('reuse_existing_feedback'),
            resume_from_stage=metadata.get('resume_from_stage'),
            resolved_stages=resolved_stages,
        )
        and metadata.get('reused_eod_collection_run_id') == eod_run_id
    )


def _followup_recovery_is_canonical_signal_rearm_proof(
    session: Any,
    *,
    pipeline_run: _PipelineRecoveryCandidate,
    eod_run_id: int,
) -> bool:
    """Verify the immutable signal retry evidence named by a rearm marker."""

    stage_rows = list(
        session.execute(
            select(DailyPipelineStageRun).where(
                DailyPipelineStageRun.pipeline_run_id
                == int(pipeline_run.id),
                DailyPipelineStageRun.market_date
                == pipeline_run.market_date,
                DailyPipelineStageRun.stage_id.in_(
                    AUTO_PITR_INTRADAY_WATCH_RECOVERY_STAGE_ORDER
                ),
            )
        ).scalars()
    )
    stages = {
        str(stage_row.stage_id or '').strip(): _pipeline_stage_outcome(
            stage_row
        )
        for stage_row in stage_rows
    }
    return is_canonical_same_day_signal_rearm_proof(
        {
            'id': int(pipeline_run.id),
            'market_date': pipeline_run.market_date,
            'trigger': pipeline_run.trigger,
            'status': pipeline_run.status,
            'current_stage': pipeline_run.current_stage,
            'run_metadata': pipeline_run.run_metadata,
            'stages': stages,
        },
        expected_eod_collection_run_id=eod_run_id,
    )


def _followup_recovery_has_valid_same_day_rearm_marker(
    session: Any,
    *,
    eod_run: _EODRecoveryCandidate,
    pipeline_candidates: Sequence[_PipelineRecoveryCandidate],
    latest_recovery: _PipelineRecoveryCandidate | None,
    current_market_date: date,
    followup_attempts: int,
    allow_stale_target_for_terminal_block: bool = False,
) -> bool:
    """Validate the narrow marker that extends one false-skip lineage.

    This is deliberately separate from the generic follow-up retry budget. The
    marker can surface only the exact same-day OPEN false-skip it names, and it
    cannot authorize work after its bounded eighth recovery observation.
    """

    within_rearm_attempt_budget = bool(
        _MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD < followup_attempts
        <= SAME_DAY_INTRADAY_WATCH_REARM_ATTEMPT_LIMIT
    )
    stale_pre_run_crash = bool(
        allow_stale_target_for_terminal_block
        and followup_attempts == _MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD
    )
    if not (
        (within_rearm_attempt_budget or stale_pre_run_crash)
        and latest_recovery is not None
        and str(latest_recovery.status or '').strip().lower()
        in (
            _RECOVERABLE_DAILY_PIPELINE_STATUSES
            | _CONVERGENCE_ELIGIBLE_RECOVERY_STATUSES
        )
        and _followup_candidate_is_exact_intraday_watch_recovery(
            latest_recovery,
            eod_run_id=eod_run.id,
        )
    ):
        return False

    marker = pending_same_day_intraday_watch_rearm_marker(
        eod_run.run_metadata.get(
            SAME_DAY_INTRADAY_WATCH_REARM_METADATA_KEY
        ),
        target_trade_date=(
            None
            if allow_stale_target_for_terminal_block
            else current_market_date
        ),
    )
    if marker is None:
        return False
    marker_target_trade_date = date.fromisoformat(
        str(marker['target_trade_date'])
    )
    if allow_stale_target_for_terminal_block and not (
        marker_target_trade_date < current_market_date
    ):
        return False
    marker_started_at = _normalized_datetime(marker.get('started_at'))
    if marker_started_at is None:
        return False
    source_false_skip_run_id = marker.get('source_false_skip_run_id')
    proof_pipeline_run_id = marker.get('proof_pipeline_run_id')

    candidates_by_id = {
        candidate.id: candidate for candidate in pipeline_candidates
    }
    source_false_skip = candidates_by_id.get(source_false_skip_run_id)
    proof_pipeline_run = candidates_by_id.get(proof_pipeline_run_id)
    if source_false_skip is None or proof_pipeline_run is None:
        return False

    def _reuses_exact_eod(candidate: _PipelineRecoveryCandidate) -> bool:
        metadata = (
            candidate.run_metadata
            if isinstance(candidate.run_metadata, Mapping)
            else {}
        )
        try:
            return int(metadata.get('reused_eod_collection_run_id')) == int(
                eod_run.id
            )
        except (TypeError, ValueError):
            return False

    if not (
        source_false_skip.market_date == eod_run.trade_date
        and proof_pipeline_run.market_date == eod_run.trade_date
        and source_false_skip.trigger == _AUTO_DAILY_RECOVERY_TRIGGER
        and proof_pipeline_run.trigger == _AUTO_DAILY_RECOVERY_TRIGGER
        and _reuses_exact_eod(source_false_skip)
        and _reuses_exact_eod(proof_pipeline_run)
        and proof_pipeline_run.started_at <= source_false_skip.started_at
        and (
            latest_recovery.id > source_false_skip.id
            or (
                stale_pre_run_crash
                and latest_recovery.id == source_false_skip.id
            )
        )
        and _reuses_exact_eod(latest_recovery)
    ):
        return False

    source_completed_at = _normalized_datetime(source_false_skip.completed_at)
    if source_completed_at is None or marker_started_at < source_completed_at:
        return False
    post_source_attempts = sorted(
        (
            candidate
            for candidate in pipeline_candidates
            if candidate.id > source_false_skip.id
            and candidate.market_date == eod_run.trade_date
            and candidate.trigger == _AUTO_DAILY_RECOVERY_TRIGGER
            and _reuses_exact_eod(candidate)
        ),
        key=lambda candidate: (
            _normalized_datetime(candidate.started_at)
            or datetime.min.replace(tzinfo=timezone.utc),
            candidate.id,
        ),
    )
    earliest_attempt_at = (
        _normalized_datetime(post_source_attempts[0].started_at)
        if post_source_attempts
        else None
    )
    marker_precedes_recovery_attempt = bool(
        (
            earliest_attempt_at is not None
            and marker_started_at <= earliest_attempt_at
        )
        or (stale_pre_run_crash and not post_source_attempts)
    )
    return bool(
        marker_precedes_recovery_attempt
        and _followup_recovery_is_recoverable_same_day_expiration(
            session,
            pipeline_run=source_false_skip,
            current_market_date=marker_target_trade_date,
        )
        and _followup_recovery_is_canonical_signal_rearm_proof(
            session,
            pipeline_run=proof_pipeline_run,
            eod_run_id=eod_run.id,
        )
    )


def _terminal_continuation_lease_loss_child_is_valid(
    session: Any,
    *,
    pipeline_run: _PipelineRecoveryCandidate,
    child_run_id: str,
    completed_summary_source_run_id: str | None = None,
) -> bool:
    metadata = pipeline_run.run_metadata
    evidence = metadata.get('terminal_continuation_evidence')
    summary_proof = (
        evidence.get('summary_proof')
        if isinstance(evidence, Mapping)
        and isinstance(evidence.get('summary_proof'), Mapping)
        else {}
    )
    knowledge_cutoff_at = _normalized_datetime(
        summary_proof.get('knowledge_cutoff_at')
    )
    completed_prefix_summary_proof = (
        evidence.get('completed_prefix_summary_proof')
        if isinstance(evidence, Mapping)
        and isinstance(
            evidence.get('completed_prefix_summary_proof'),
            Mapping,
        )
        else None
    )
    if knowledge_cutoff_at is None:
        return False
    child_run = session.execute(
        select(AgentContextFeedbackRun).where(
            AgentContextFeedbackRun.run_id == child_run_id
        )
    ).scalar_one_or_none()
    return terminal_feedback_lease_loss_evidence_error(
        child_run=child_run,
        child_run_id=child_run_id,
        market_date=pipeline_run.market_date,
        metadata=metadata,
        knowledge_cutoff_at=knowledge_cutoff_at,
        completed_summary_proof=completed_prefix_summary_proof,
        expected_summary_source_run_id=(
            completed_summary_source_run_id
        ),
    ) is None


def _terminal_continuation_satisfied_prefix_evidence_is_valid(
    session: Any,
    *,
    pipeline_run: _PipelineRecoveryCandidate,
    satisfied_prefix: Sequence[str],
    stage_rows_by_id: Mapping[str, DailyPipelineStageRun],
) -> bool:
    metadata = pipeline_run.run_metadata
    evidence = metadata.get('terminal_continuation_evidence')
    summary_proof = (
        evidence.get('summary_proof')
        if isinstance(evidence, Mapping)
        and isinstance(evidence.get('summary_proof'), Mapping)
        else {}
    )
    knowledge_cutoff_at = _normalized_datetime(
        summary_proof.get('knowledge_cutoff_at')
    )
    feedback_stage_ids = {
        'agent_feedback_summaries',
        'signal_decider',
    }
    completed_prefix_summary_proof = (
        evidence.get('completed_prefix_summary_proof')
        if isinstance(evidence, Mapping)
        and isinstance(
            evidence.get('completed_prefix_summary_proof'),
            Mapping,
        )
        else None
    )
    completed_summary_source_run_id: str | None = None
    for stage_id in satisfied_prefix:
        stage_row = stage_rows_by_id[stage_id]
        stage_status = str(stage_row.status or '').strip().lower()
        if stage_status == 'skipped':
            if not terminal_continuation_expired_decision_skip_evidence_is_valid(
                stage_row=stage_row,
                stage_id=stage_id,
                market_date=pipeline_run.market_date,
            ):
                return False
            continue
        if stage_id not in feedback_stage_ids:
            continue
        if stage_status != 'completed' or knowledge_cutoff_at is None:
            return False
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
            return False
        child_run_id = next(iter(child_source_ids))
        child_run = session.execute(
            select(AgentContextFeedbackRun).where(
                AgentContextFeedbackRun.run_id == child_run_id
            )
        ).scalar_one_or_none()
        if (
            terminal_feedback_completed_run_evidence_error(
                child_run=child_run,
                child_run_id=child_run_id,
                stage_id=stage_id,
                market_date=pipeline_run.market_date,
                metadata=metadata,
                knowledge_cutoff_at=knowledge_cutoff_at,
                completed_summary_proof=(
                    completed_prefix_summary_proof
                    if stage_id == 'signal_decider'
                    else None
                ),
                expected_summary_source_run_id=(
                    completed_summary_source_run_id
                    if stage_id == 'signal_decider'
                    else None
                ),
            )
            is not None
        ):
            return False
        if stage_id == 'agent_feedback_summaries':
            completed_summary_source_run_id = child_run_id
    return True


def _followup_recovery_is_reclaimable_feedback_lease_loss(
    session: Any,
    *,
    pipeline_run: _PipelineRecoveryCandidate,
) -> bool:
    """Surface only the exact failed sixth continuation the runtime can reclaim."""

    metadata = (
        pipeline_run.run_metadata
        if isinstance(pipeline_run.run_metadata, dict)
        else {}
    )
    if not terminal_continuation_marker_is_valid(metadata):
        return False
    if not terminal_continuation_resume_is_unconsumed(metadata):
        return False
    evidence = metadata.get('terminal_continuation_evidence')
    lineage = (
        evidence.get('lineage')
        if isinstance(evidence, Mapping)
        and isinstance(evidence.get('lineage'), Mapping)
        else {}
    )
    ordered_run_ids = lineage.get('ordered_pipeline_run_ids')
    expected_run_count = _MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD + 1
    if not (
        lineage.get('expected_run_count') == expected_run_count
        and lineage.get('observed_run_count') == expected_run_count
        and lineage.get('target_ordinal') == expected_run_count
        and lineage.get('latest_pipeline_run_id') == pipeline_run.id
        and lineage.get('reused_eod_collection_run_id')
        == metadata.get('reused_eod_collection_run_id')
        and isinstance(ordered_run_ids, list)
        and len(ordered_run_ids) == expected_run_count
        and ordered_run_ids[-1] == pipeline_run.id
    ):
        return False

    raw_resolved_stages = metadata.get('resolved_stages')
    if not isinstance(raw_resolved_stages, list):
        return False
    resolved_stages = [
        str(stage_id or '').strip()
        for stage_id in raw_resolved_stages
        if str(stage_id or '').strip()
    ]
    continuation_suffix = _resolved_terminal_continuation_suffix(
        resolved_stages
    )
    if (
        len(resolved_stages) != len(raw_resolved_stages)
        or len(resolved_stages) != len(set(resolved_stages))
        or continuation_suffix is None
    ):
        return False

    stage_rows = list(
        session.execute(
            select(DailyPipelineStageRun).where(
                DailyPipelineStageRun.pipeline_run_id == pipeline_run.id,
                DailyPipelineStageRun.market_date == pipeline_run.market_date,
                DailyPipelineStageRun.stage_id.in_(tuple(resolved_stages)),
            )
        ).scalars()
    )
    stage_rows_by_id = {
        str(stage_row.stage_id or '').strip(): stage_row
        for stage_row in stage_rows
    }
    if set(stage_rows_by_id) != set(resolved_stages):
        return False
    suffix_start_index = len(resolved_stages) - len(continuation_suffix)
    if any(
        not daily_pipeline_prefix_outcome_is_satisfied(
            _pipeline_stage_outcome(stage_rows_by_id[stage_id])
        )
        for stage_id in resolved_stages[:suffix_start_index]
    ):
        return False

    summary = stage_rows_by_id['agent_feedback_summaries']
    if not (
        daily_pipeline_outcome_is_satisfied(_pipeline_stage_outcome(summary))
        and summary.completed_at is not None
        and not str(summary.error_message or '').strip()
    ):
        return False
    summary_source_run_ids = (
        summary.source_run_ids
        if isinstance(summary.source_run_ids, Mapping)
        else {}
    )
    completed_summary_source_ids = {
        str(summary_source_run_ids.get(key) or '').strip()
        for key in ('agent_feedback_run_id', 'run_id')
        if str(summary_source_run_ids.get(key) or '').strip()
    }
    if len(completed_summary_source_ids) != 1:
        return False
    completed_summary_source_run_id = next(
        iter(completed_summary_source_ids)
    )
    decider = stage_rows_by_id['signal_decider']
    child_run_id = terminal_continuation_feedback_lease_loss_run_id(
        pipeline_run={
            'status': pipeline_run.status,
            'current_stage': pipeline_run.current_stage,
            'market_date': pipeline_run.market_date,
            'completed_at': pipeline_run.completed_at,
            'error_message': pipeline_run.error_message,
            'run_metadata': metadata,
        },
        stage=_pipeline_stage_outcome(decider),
    )
    if not child_run_id or not _terminal_continuation_lease_loss_child_is_valid(
        session,
        pipeline_run=pipeline_run,
        child_run_id=child_run_id,
        completed_summary_source_run_id=completed_summary_source_run_id,
    ):
        return False

    return all(
        str(stage.status or '').strip().lower() == 'pending'
        and str(stage.current_step or '').strip()
        == 'terminal_continuation_pending'
        and int(stage.processed or 0) == 0
        and int(stage.total or 0) == 0
        and int(stage.succeeded or 0) == 0
        and int(stage.failed or 0) == 0
        and int(stage.remaining or 0) == 0
        and stage.completed_at is None
        and not str(stage.error_message or '').strip()
        and not (stage.source_run_ids or {})
        and not (stage.details or {})
        for stage in (
            stage_rows_by_id[stage_id]
            for stage_id in continuation_suffix[2:]
        )
    )


def _followup_recovery_is_resumable_terminal_continuation(
    session: Any,
    *,
    pipeline_run: _PipelineRecoveryCandidate,
) -> bool:
    """Surface a previously reclaimed continuation after restart/stall."""

    metadata = (
        pipeline_run.run_metadata
        if isinstance(pipeline_run.run_metadata, dict)
        else {}
    )
    status = str(pipeline_run.status or '').strip().lower()
    if not (
        status == 'interrupted'
        and terminal_continuation_marker_is_valid(metadata)
        and terminal_continuation_lease_loss_resume_lineage_is_valid(
            metadata
        )
    ):
        return False

    interrupted_reason = str(
        metadata.get('interrupted_reason') or ''
    ).strip()
    interrupted_at = _normalized_datetime(metadata.get('interrupted_at'))
    completed_at = _normalized_datetime(pipeline_run.completed_at)
    if not (
        metadata.get('resumable') is True
        and interrupted_reason
        and interrupted_at is not None
        and interrupted_at == completed_at
        and interrupted_reason
        == str(pipeline_run.error_message or '').strip()
    ):
        return False

    lease_loss_child_run_id = str(
        metadata.get(
            'terminal_continuation_feedback_lease_loss_run_id'
        )
        or ''
    ).strip()
    if not (
        lease_loss_child_run_id
        and _terminal_continuation_lease_loss_child_is_valid(
            session,
            pipeline_run=pipeline_run,
            child_run_id=lease_loss_child_run_id,
        )
    ):
        return False

    evidence = metadata.get('terminal_continuation_evidence')
    lineage = (
        evidence.get('lineage')
        if isinstance(evidence, Mapping)
        and isinstance(evidence.get('lineage'), Mapping)
        else {}
    )
    ordered_run_ids = lineage.get('ordered_pipeline_run_ids')
    expected_run_count = _MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD + 1
    if not (
        lineage.get('expected_run_count') == expected_run_count
        and lineage.get('observed_run_count') == expected_run_count
        and lineage.get('target_ordinal') == expected_run_count
        and lineage.get('latest_pipeline_run_id') == pipeline_run.id
        and lineage.get('reused_eod_collection_run_id')
        == metadata.get('reused_eod_collection_run_id')
        and isinstance(ordered_run_ids, list)
        and len(ordered_run_ids) == expected_run_count
        and ordered_run_ids[-1] == pipeline_run.id
    ):
        return False

    raw_resolved_stages = metadata.get('resolved_stages')
    if not isinstance(raw_resolved_stages, list):
        return False
    resolved_stages = [
        str(stage_id or '').strip()
        for stage_id in raw_resolved_stages
        if str(stage_id or '').strip()
    ]
    continuation_suffix = _resolved_terminal_continuation_suffix(
        resolved_stages
    )
    if (
        len(resolved_stages) != len(raw_resolved_stages)
        or len(resolved_stages) != len(set(resolved_stages))
        or continuation_suffix is None
    ):
        return False

    stage_rows = list(
        session.execute(
            select(DailyPipelineStageRun).where(
                DailyPipelineStageRun.pipeline_run_id == pipeline_run.id,
                DailyPipelineStageRun.market_date == pipeline_run.market_date,
                DailyPipelineStageRun.stage_id.in_(tuple(resolved_stages)),
            )
        ).scalars()
    )
    stage_rows_by_id = {
        str(stage_row.stage_id or '').strip(): stage_row
        for stage_row in stage_rows
    }
    if set(stage_rows_by_id) != set(resolved_stages):
        return False
    suffix_start_index = len(resolved_stages) - len(continuation_suffix)
    if any(
        not daily_pipeline_prefix_outcome_is_satisfied(
            _pipeline_stage_outcome(stage_rows_by_id[stage_id])
        )
        for stage_id in resolved_stages[:suffix_start_index]
    ):
        return False

    satisfied_prefix: list[str] = []
    for stage_id in continuation_suffix:
        stage = stage_rows_by_id[stage_id]
        if not (
            daily_pipeline_outcome_is_satisfied(
                _pipeline_stage_outcome(stage)
            )
            and stage.completed_at is not None
            and not str(stage.error_message or '').strip()
        ):
            break
        satisfied_prefix.append(stage_id)
    if len(satisfied_prefix) == len(continuation_suffix):
        return False

    first_unfinished_index = len(satisfied_prefix)
    first_unfinished_stage = _automatic_terminal_continuation_resume_stage(
        continuation_suffix,
        satisfied_prefix_count=first_unfinished_index,
    )
    if first_unfinished_stage is None:
        # Historical evaluation-only debt is maintenance work, not an
        # execution-readiness continuation.  Preserve the persisted row for
        # audit without scheduling or resuming it automatically.
        return False

    recorded_prefix = metadata.get('terminal_continuation_completed_prefix')
    resumed_stage = str(
        metadata.get('terminal_continuation_resume_stage') or ''
    ).strip()
    if not (
        isinstance(recorded_prefix, list)
        and recorded_prefix
        and recorded_prefix == list(
            continuation_suffix[: len(recorded_prefix)]
        )
        and len(recorded_prefix) <= len(satisfied_prefix)
        and len(recorded_prefix) < len(continuation_suffix)
        and resumed_stage == continuation_suffix[len(recorded_prefix)]
    ):
        return False

    stage_statuses = metadata.get('stage_statuses')
    if not isinstance(stage_statuses, Mapping):
        return False
    metadata_prefix_size = 0
    metadata_pending_seen = False
    for stage_id in continuation_suffix:
        persisted_status = str(
            stage_statuses.get(stage_id) or ''
        ).strip().lower()
        if persisted_status == 'pending':
            metadata_pending_seen = True
            continue
        if metadata_pending_seen:
            return False
        live_status = str(
            stage_rows_by_id[stage_id].status or ''
        ).strip().lower()
        if (
            not persisted_status
            or persisted_status != live_status
            or not daily_pipeline_outcome_is_satisfied(
                _pipeline_stage_outcome(stage_rows_by_id[stage_id])
            )
        ):
            return False
        metadata_prefix_size += 1
    if metadata_prefix_size > len(satisfied_prefix):
        return False
    if not _terminal_continuation_satisfied_prefix_evidence_is_valid(
        session,
        pipeline_run=pipeline_run,
        satisfied_prefix=satisfied_prefix,
        stage_rows_by_id=stage_rows_by_id,
    ):
        return False

    def untouched(stage: DailyPipelineStageRun) -> bool:
        return bool(
            str(stage.status or '').strip().lower() == 'pending'
            and str(stage.current_step or '').strip()
            == 'terminal_continuation_pending'
            and int(stage.processed or 0) == 0
            and int(stage.total or 0) == 0
            and int(stage.succeeded or 0) == 0
            and int(stage.failed or 0) == 0
            and int(stage.remaining or 0) == 0
            and stage.completed_at is None
            and not str(stage.error_message or '').strip()
            and not (stage.source_run_ids or {})
            and not (stage.details or {})
        )

    first_unfinished = stage_rows_by_id[first_unfinished_stage]
    first_status = str(first_unfinished.status or '').strip().lower()
    current_stage = str(pipeline_run.current_stage or '').strip()
    if first_status == 'pending':
        expected_current_stages = {first_unfinished_stage}
        if satisfied_prefix:
            expected_current_stages.add(satisfied_prefix[-1])
        first_unfinished_is_valid = bool(
            untouched(first_unfinished)
            and current_stage in expected_current_stages
        )
    elif first_status == 'running':
        first_unfinished_is_valid = bool(
            status == 'running'
            and current_stage == first_unfinished_stage
            and first_unfinished.completed_at is None
            and not str(first_unfinished.error_message or '').strip()
        )
    elif first_status == 'interrupted':
        details = (
            first_unfinished.details
            if isinstance(first_unfinished.details, Mapping)
            else {}
        )
        first_unfinished_is_valid = bool(
            status == 'interrupted'
            and current_stage == first_unfinished_stage
            and str(first_unfinished.current_step or '').strip()
            == 'core_restart_interrupted'
            and first_unfinished.completed_at is not None
            and str(first_unfinished.error_message or '').strip()
            and details.get('resumable') is True
            and str(details.get('interrupted_reason') or '').strip()
            == interrupted_reason
            and str(first_unfinished.error_message or '').strip()
            == interrupted_reason
        )
    else:
        first_unfinished_is_valid = False
    return bool(
        first_unfinished_is_valid
        and all(
            untouched(stage_rows_by_id[stage_id])
            for stage_id in continuation_suffix[
                first_unfinished_index + 1 :
            ]
        )
    )


def _followup_recovery_is_satisfied_for_convergence(
    session: Any,
    *,
    pipeline_run: _PipelineRecoveryCandidate,
) -> bool:
    if (
        str(pipeline_run.status or '').strip().lower()
        not in _CONVERGENCE_ELIGIBLE_RECOVERY_STATUSES
    ):
        return False
    metadata = (
        pipeline_run.run_metadata
        if isinstance(pipeline_run.run_metadata, dict)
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
        return False
    resolved_stages = tuple(
        dict.fromkeys(stage_id.strip() for stage_id in raw_resolved_stages)
    )
    stage_rows = list(
        session.execute(
            select(DailyPipelineStageRun).where(
                DailyPipelineStageRun.pipeline_run_id == int(pipeline_run.id),
                DailyPipelineStageRun.market_date == pipeline_run.market_date,
                DailyPipelineStageRun.stage_id.in_(resolved_stages),
            )
        ).scalars()
    )
    stage_rows_by_id = {
        str(stage_row.stage_id or '').strip(): stage_row
        for stage_row in stage_rows
    }
    if any(stage_id not in stage_rows_by_id for stage_id in resolved_stages):
        return False
    outcome_is_satisfied = (
        daily_pipeline_prefix_outcome_is_satisfied
        if terminal_continuation_marker_is_valid(metadata)
        else daily_pipeline_outcome_is_satisfied
    )
    return all(
        outcome_is_satisfied(
            _pipeline_stage_outcome(stage_rows_by_id[stage_id])
        )
        for stage_id in resolved_stages
    )


def _followup_recovery_is_legacy_cutoff_contract_repair(
    session: Any,
    *,
    pipeline_run: _PipelineRecoveryCandidate,
    eod_run: _EODRecoveryCandidate,
    has_price_recovery_scope: bool,
) -> bool:
    summary_proof = summary_cutoff_proof_from_stage(
        eod_run.run_metadata.get('feedback_summary_stage')
    )
    if summary_proof is None:
        return False
    stage_rows = list(
        session.execute(
            select(DailyPipelineStageRun).where(
                DailyPipelineStageRun.pipeline_run_id
                == int(pipeline_run.id),
                DailyPipelineStageRun.market_date
                == pipeline_run.market_date,
            )
        ).scalars()
    )
    stages = {
        str(stage_row.stage_id or '').strip(): _pipeline_stage_outcome(
            stage_row
        )
        for stage_row in stage_rows
        if str(stage_row.stage_id or '').strip()
    }
    return is_summary_cutoff_contract_repair_candidate(
        pipeline_run={
            'id': pipeline_run.id,
            'trigger': pipeline_run.trigger,
            'status': pipeline_run.status,
            'current_stage': pipeline_run.current_stage,
            'run_metadata': pipeline_run.run_metadata,
            'stages': stages,
        },
        summary_cutoff_proof=summary_proof,
        price_retry_symbols=(
            ('price_retry_scope',) if has_price_recovery_scope else ()
        ),
    )


def _followup_recovery_is_resumable_cutoff_contract_repair(
    session: Any,
    *,
    pipeline_run: _PipelineRecoveryCandidate,
    eod_run: _EODRecoveryCandidate,
) -> bool:
    current_summary_proof = summary_cutoff_proof_from_stage(
        eod_run.run_metadata.get('feedback_summary_stage')
    )
    persisted_repair_proof = pipeline_run.run_metadata.get(
        'summary_cutoff_contract_repair_proof'
    )
    if not (
        current_summary_proof is not None
        and isinstance(persisted_repair_proof, Mapping)
        and dict(persisted_repair_proof) == current_summary_proof
    ):
        return False
    stage_rows = list(
        session.execute(
            select(DailyPipelineStageRun).where(
                DailyPipelineStageRun.pipeline_run_id
                == int(pipeline_run.id),
                DailyPipelineStageRun.market_date
                == pipeline_run.market_date,
            )
        ).scalars()
    )
    stages = {
        str(stage_row.stage_id or '').strip(): _pipeline_stage_outcome(
            stage_row
        )
        for stage_row in stage_rows
        if str(stage_row.stage_id or '').strip()
    }
    return is_resumable_summary_cutoff_contract_repair(
        {
            'id': pipeline_run.id,
            'trigger': pipeline_run.trigger,
            'status': pipeline_run.status,
            'current_stage': pipeline_run.current_stage,
            'run_metadata': pipeline_run.run_metadata,
            'stages': stages,
        }
    )


def _normalized_datetime(value: str | datetime | None) -> datetime | None:
    if value is None:
        return None
    parsed = value
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
        except ValueError:
            return None
    if not isinstance(parsed, datetime):
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _normalize_market_scope(markets: Sequence[str]) -> tuple[str, ...]:
    return tuple(
        sorted(
            {
                str(market).strip().upper()
                for market in markets
                if str(market).strip()
            }
        )
    )


def _pykrx_enrichment_repair_checkpoint_payload(
    *,
    pipeline_run: DailyPipelineRun,
    stage_run: DailyPipelineStageRun,
    trade_date: date,
    markets: Sequence[str],
    completed_after: datetime | None,
) -> dict[str, Any] | None:
    if (
        str(pipeline_run.trigger or '').strip()
        not in _PYKRX_REPAIR_CHECKPOINT_TRIGGERS
        or str(pipeline_run.status or '').strip().lower() != 'completed'
        or str(stage_run.status or '').strip().lower() != 'completed'
        or pipeline_run.error_message is not None
        or stage_run.error_message is not None
        or any(
            int(value or 0) < 0
            for value in (
                stage_run.processed,
                stage_run.total,
                stage_run.succeeded,
                stage_run.failed,
                stage_run.remaining,
            )
        )
        or int(stage_run.total or 0) <= 0
        or int(stage_run.processed or 0) != int(stage_run.total or 0)
        or int(stage_run.succeeded or 0) + int(stage_run.failed or 0)
        != int(stage_run.total or 0)
        or int(stage_run.remaining or 0) != 0
    ):
        return None

    run_metadata = (
        pipeline_run.run_metadata
        if isinstance(pipeline_run.run_metadata, Mapping)
        else {}
    )
    resolved_stages = run_metadata.get('resolved_stages')
    if resolved_stages != ['pykrx_enrichment']:
        return None

    pipeline_completed_at = _normalized_datetime(pipeline_run.completed_at)
    stage_completed_at = _normalized_datetime(stage_run.completed_at)
    if (
        pipeline_completed_at is None
        or stage_completed_at is None
        or completed_after is None
        or pipeline_completed_at <= completed_after
        or stage_completed_at <= completed_after
        or stage_completed_at > pipeline_completed_at
    ):
        return None

    details = (
        stage_run.details
        if isinstance(stage_run.details, Mapping)
        else {}
    )
    result_summary = (
        details.get('result_summary')
        if isinstance(details.get('result_summary'), Mapping)
        else {}
    )
    downstream_preflight = (
        result_summary.get('downstream_preflight')
        if isinstance(
            result_summary.get('downstream_preflight'),
            Mapping,
        )
        else {}
    )
    raw_required_categories = downstream_preflight.get(
        'required_categories'
    )
    if not isinstance(raw_required_categories, list):
        return None
    required_categories = {
        str(category).strip()
        for category in raw_required_categories
        if str(category).strip()
    }
    category_row_counts = (
        downstream_preflight.get('category_row_counts')
        if isinstance(
            downstream_preflight.get('category_row_counts'),
            Mapping,
        )
        else {}
    )
    expected_markets = _normalize_market_scope(markets)
    result_markets = _normalize_market_scope(
        result_summary.get('markets')
        if isinstance(result_summary.get('markets'), list)
        else ()
    )
    metadata_markets = _normalize_market_scope(
        run_metadata.get('markets')
        if isinstance(run_metadata.get('markets'), list)
        else ()
    )
    if not expected_markets or not (
        result_markets == metadata_markets == expected_markets
    ):
        return None
    if (
        str(result_summary.get('market_date') or '').strip()
        != trade_date.isoformat()
        or str(result_summary.get('status') or '').strip().lower()
        != 'completed'
        or result_summary.get('point_in_time_recovery') is not True
        or str(result_summary.get('coverage_scope') or '').strip().lower()
        != 'full_market'
        or 'symbols_requested' not in result_summary
        or result_summary.get('symbols_requested') is not None
        or downstream_preflight.get('allowed') is not True
        or str(downstream_preflight.get('status') or '').strip().lower()
        != 'ready'
        or str(downstream_preflight.get('market_date') or '').strip()
        != trade_date.isoformat()
        or required_categories != _REQUIRED_PYKRX_REPAIR_CATEGORIES
        or any(
            not _metadata_positive_int(
                dict(category_row_counts),
                category,
            )
            for category in _REQUIRED_PYKRX_REPAIR_CATEGORIES
        )
        or downstream_preflight.get('failed_categories') != []
        or downstream_preflight.get('blocked_categories') != []
        or downstream_preflight.get('waiting_categories') != []
        or downstream_preflight.get('zero_coverage_categories') != []
    ):
        return None

    return {
        'pipeline_run_id': int(pipeline_run.id),
        'stage_run_id': int(stage_run.id),
        'market_date': trade_date.isoformat(),
        'completed_at': stage_completed_at.isoformat(),
        'markets': list(expected_markets),
        'preflight_status': 'ready',
    }


def _load_latest_pykrx_enrichment_repair_checkpoint(
    session: Any,
    *,
    trade_date: date,
    markets: Sequence[str],
    completed_after: str | datetime | None,
) -> dict[str, Any] | None:
    normalized_completed_after = _normalized_datetime(completed_after)
    if normalized_completed_after is None:
        return None
    rows = session.execute(
        select(DailyPipelineRun, DailyPipelineStageRun)
        .join(
            DailyPipelineStageRun,
            DailyPipelineStageRun.pipeline_run_id == DailyPipelineRun.id,
        )
        .where(
            DailyPipelineRun.market_date == trade_date,
            DailyPipelineRun.trigger.in_(
                sorted(_PYKRX_REPAIR_CHECKPOINT_TRIGGERS)
            ),
            DailyPipelineRun.status == 'completed',
            DailyPipelineStageRun.market_date == trade_date,
            DailyPipelineStageRun.stage_id == 'pykrx_enrichment',
            DailyPipelineStageRun.status == 'completed',
            DailyPipelineRun.completed_at > normalized_completed_after,
            DailyPipelineStageRun.completed_at > normalized_completed_after,
        )
        .order_by(
            DailyPipelineRun.completed_at.desc(),
            DailyPipelineRun.id.desc(),
        )
    ).all()
    for pipeline_run, stage_run in rows:
        payload = _pykrx_enrichment_repair_checkpoint_payload(
            pipeline_run=pipeline_run,
            stage_run=stage_run,
            trade_date=trade_date,
            markets=markets,
            completed_after=normalized_completed_after,
        )
        if payload is not None:
            return payload
    return None


def load_latest_pykrx_enrichment_repair_checkpoint(
    *,
    trade_date: str | date,
    markets: Sequence[str],
    completed_after: str | datetime | None,
) -> dict[str, Any] | None:
    """Load one fresh full-market enrichment repair witness.

    The witness only re-arms one exact automatic follow-up attempt. It is not
    collection-lineage completion evidence and never clears price retry debt.
    """

    normalized_trade_date = _normalize_trade_date(trade_date)
    with session_scope() as session:
        return _load_latest_pykrx_enrichment_repair_checkpoint(
            session,
            trade_date=normalized_trade_date,
            markets=markets,
            completed_after=completed_after,
        )


def _only_non_numeric_followups_remain(
    session: Any, eod: _EODRecoveryCandidate, pipeline: _PipelineRecoveryCandidate,
) -> bool:
    from app.eod.pykrx_pipeline_runner import (
        AUTO_DAILY_TRACKED_STAGE_ORDER,
        AUTO_NUMERIC_RECOVERY_STAGES,
        _is_canonical_point_in_time_current_only_skip,
        should_skip_point_in_time_current_only_stage,
    )

    # A terminal model gap can coexist with a separate numeric retry ledger.
    metadata = eod.run_metadata
    pending = metadata.get('pending_by_stage')
    resolved = pipeline.run_metadata.get('resolved_stages')
    if (
        pipeline.status == 'running'
        or pipeline.status not in _RECOVERABLE_DAILY_PIPELINE_STATUSES
        or not isinstance(resolved, list)
        or not all(stage in AUTO_DAILY_TRACKED_STAGE_ORDER or stage == 'signal_decider_evaluations'
                   for stage in resolved)
        or not set(resolved).difference(AUTO_NUMERIC_RECOVERY_STAGES, {'price_collection'})
        or any(metadata.get(key) for key in (
            'downstream_retry_symbols', 'downstream_retry_symbols_count',
            'inherited_downstream_retry_symbols', 'inherited_downstream_retry_symbols_count',
        ))
        or (pending is not None and (not isinstance(pending, Mapping) or any(pending.values())))
    ):
        return False

    rows = session.execute(
        select(DailyPipelineStageRun).where(
            DailyPipelineStageRun.pipeline_run_id == pipeline.id,
            DailyPipelineStageRun.market_date == eod.trade_date,
            DailyPipelineStageRun.stage_id.in_(AUTO_NUMERIC_RECOVERY_STAGES),
        )
    ).scalars()
    missing = set(resolved).intersection(AUTO_NUMERIC_RECOVERY_STAGES)
    for row in rows:
        outcome = _pipeline_stage_outcome(row)
        if not daily_pipeline_outcome_is_satisfied(outcome):
            return False
        # A historical safety skip is stored as completed but can become due before the next open.
        summary = outcome['details'].get('result_summary')
        if (
            pending is None and row.stage_id in {'fundamentals_daily_refresh', 'signal_features'}
            and isinstance(summary, Mapping)
            and _is_canonical_point_in_time_current_only_skip(
                summary, stage_id=row.stage_id, market_date=eod.trade_date.isoformat(),
            )
            and not should_skip_point_in_time_current_only_stage(
                stage_id=row.stage_id, market_date=eod.trade_date,
            )
        ):
            return False
        missing.discard(row.stage_id)
    return not missing


def load_completed_preopen_numeric_recovery_target(
    *, trade_date: date, eod_run: Mapping[str, Any],
) -> AutoEODRecoveryTarget | None:
    """Check the scheduler's immediately previous session for newly eligible PIT skips."""
    from app.eod.pykrx_backfill import _validated_followup_admitted_symbols
    from app.eod.pykrx_pipeline_runner import (
        AUTO_NUMERIC_RECOVERY_STAGES,
        PREOPEN_PREVIOUS_SESSION_CURRENT_ONLY_STAGE_IDS,
        _is_canonical_point_in_time_current_only_skip,
    )

    eod_id = eod_run.get('id')
    metadata = eod_run.get('run_metadata') or {}
    if (
        type(eod_id) is not int or eod_id <= 0 or eod_run.get('trade_date') != trade_date.isoformat()
        or not eod_run.get('completed_at') or metadata.get('followup_stage_debt') is not None
    ):
        return None
    admitted = _validated_followup_admitted_symbols(metadata)
    if not admitted or len(admitted) != eod_run.get('symbols_total'):
        return None

    with session_scope() as session:
        candidates = _load_pipeline_recovery_candidates(session, market_dates=[trade_date])
        attempts = [
            run for run in candidates
            if run.trigger == _AUTO_DAILY_RECOVERY_TRIGGER
            and run.run_metadata.get('reused_eod_collection_run_id') == eod_id
        ]
        if not attempts or len(attempts) >= _MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD:
            return None
        # Do not resurrect a skip superseded by a newer run, including a
        # successful single-stage repair linked to this EOD.
        latest = attempts[0]
        newer = candidates[:candidates.index(latest)]
        if any(
            _is_automatic_daily_pipeline_run(run)
            or run.run_metadata.get('eod_collection_run_id') == eod_id
            or run.run_metadata.get('reused_eod_collection_run_id') == eod_id
            for run in newer
        ):
            return None
        proof = latest.run_metadata
        stages, symbols = proof.get('resolved_stages'), proof.get('symbols')
        if (
            latest.status != 'completed' or latest.completed_at is None
            or proof.get('entrypoint') != 'daily_pipeline_stage_service.run'
            or proof.get('eod_collection_run_id') not in (None, eod_id)
            or proof.get('point_in_time_recovery') is not True
            or not isinstance(stages, list)
            or not all(isinstance(s, str) and s in AUTO_NUMERIC_RECOVERY_STAGES for s in stages)
            or not isinstance(symbols, list) or not all(isinstance(s, str) for s in symbols)
            or sorted(symbols) != sorted(admitted)
        ):
            return None
        eligible = PREOPEN_PREVIOUS_SESSION_CURRENT_ONLY_STAGE_IDS.intersection(stages)
        if not eligible:
            return None
        newer_ids = [run.id for run in newer]
        rows = session.execute(
            select(
                DailyPipelineStageRun.pipeline_run_id,
                DailyPipelineStageRun.stage_id,
                DailyPipelineStageRun.details['result_summary'],
            ).where(
                DailyPipelineStageRun.pipeline_run_id.in_([latest.id, *newer_ids]),
                DailyPipelineStageRun.market_date == trade_date,
                DailyPipelineStageRun.stage_id.in_(eligible),
                DailyPipelineStageRun.status == 'completed',
                DailyPipelineStageRun.failed == 0,
            )
        )
        skipped, superseded = set(), set()
        for run_id, stage_id, summary in rows:
            if run_id != latest.id:
                superseded.add(stage_id)
            elif isinstance(summary, Mapping) and _is_canonical_point_in_time_current_only_skip(
                summary, stage_id=stage_id, market_date=trade_date.isoformat(),
            ):
                skipped.add(stage_id)
        # Dispatch resumes this exact parent. A newer completed manual
        # stage, including a deliberate skip, supersedes its evidence.
        if skipped and skipped.isdisjoint(superseded):
            return AutoEODRecoveryTarget(trade_date.isoformat(), eod_id)
        return None


def load_oldest_outstanding_auto_eod_recovery_target(
    *,
    on_or_after: str | date,
    on_or_before: str | date,
    numeric_only: bool = False,
    skip_deferred_audits: bool = False,
) -> AutoEODRecoveryTarget | None:
    """Return the oldest recent automatic EOD lineage with retry evidence.

    Only the newest automatic-daily KRX/PyKRX EOD row for each date is
    considered, so unrelated manual or historical work cannot hide a recovery
    candidate. Pipeline state and retry budgets are accepted only when their
    persisted EOD lineage matches exactly. Both date bounds are inclusive.
    Only off-hours maintenance can pass over a proven deferred DART audit.
    """

    lower_bound = _normalize_trade_date(on_or_after)
    cutoff = _normalize_trade_date(on_or_before)
    with session_scope() as session:
        # Discovery only reads. Release the PostgreSQL transaction after each
        # SELECT while Python checks evidence. Preserve SET LOCAL timeouts and
        # transactions owned by callers or externally bound connections.
        bind = session.get_bind()
        if isinstance(bind, Engine) and bind.dialect.name == 'postgresql' and not session.in_transaction():
            session.connection(execution_options={'isolation_level': 'AUTOCOMMIT'})
        candidate_rows = [
            _build_eod_recovery_candidate(row)
            for row in session.execute(
                _eod_recovery_candidate_statement(
                    lower_bound=lower_bound,
                    cutoff=cutoff,
                )
            )
        ]
        _load_eod_recovery_modes(session, candidates=candidate_rows)
        possible_automatic_rows: list[_EODRecoveryCandidate] = []
        selected_trade_dates: set[date] = set()
        for row in candidate_rows:
            if row.trade_date in selected_trade_dates:
                continue
            if not _is_automatic_daily_eod_run(row):
                continue
            possible_automatic_rows.append(row)
            selected_trade_dates.add(row.trade_date)
        if not possible_automatic_rows:
            return None

        auto_attempt_counts = {
            trade_date: int(attempt_count)
            for trade_date, attempt_count in session.execute(
                select(
                    EODCollectionRun.trade_date,
                    func.count(EODCollectionRun.id),
                )
                .where(
                    EODCollectionRun.market == 'KRX',
                    EODCollectionRun.source == 'pykrx',
                    EODCollectionRun.trade_date.in_(
                        tuple(
                            row.trade_date
                            for row in possible_automatic_rows
                        )
                    ),
                    EODCollectionRun.trigger.like(
                        r'auto\_%',
                        escape='\\',
                    ),
                )
                .group_by(EODCollectionRun.trade_date)
            ).all()
        }

        for eod_row in possible_automatic_rows:
            _load_eod_recovery_metadata(
                session,
                candidates=[eod_row],
            )
            if _failed_eod_needs_exact_complete_scope_check(eod_row):
                _load_failed_eod_exact_scope_metadata(
                    session,
                    candidates=[eod_row],
                )
            # Retry caps prevent new collection attempts; they must not hide a
            # running lineage that still needs lock-protected reconciliation.
            if str(eod_row.status or '').strip().lower() == 'running':
                return AutoEODRecoveryTarget(
                    trade_date=eod_row.trade_date.isoformat(),
                    eod_run_id=eod_row.id,
                )
            eod_has_price_recovery_scope = _eod_has_price_recovery_scope(
                eod_row
            )
            auto_price_attempts = auto_attempt_counts.get(
                eod_row.trade_date, 0
            )
            price_recovery_exhausted = bool(
                eod_has_price_recovery_scope
                and auto_price_attempts
                >= _MAX_AUTO_PRICE_RECOVERY_RUNS_PER_TRADE_DATE
            )
            if (
                eod_has_price_recovery_scope
                and auto_price_attempts
                < _MAX_AUTO_PRICE_RECOVERY_RUNS_PER_TRADE_DATE
            ):
                return AutoEODRecoveryTarget(
                    trade_date=eod_row.trade_date.isoformat(),
                    eod_run_id=eod_row.id,
                )
            pipeline_candidates = _load_pipeline_recovery_candidates(
                session,
                market_dates=[eod_row.trade_date],
            )
            linked_pipeline = next(
                (
                    pipeline_row
                    for pipeline_row in pipeline_candidates
                    if _is_automatic_daily_pipeline_run(pipeline_row)
                    and _pipeline_run_links_to_eod(pipeline_row, eod_row)
                ),
                None,
            )
            if (
                numeric_only and not eod_has_price_recovery_scope
                and linked_pipeline is not None
                and _only_non_numeric_followups_remain(session, eod_row, linked_pipeline)
            ):
                continue
            latest_recovery = _latest_exact_followup_recovery(
                candidates=pipeline_candidates,
                eod_run=eod_row,
            )
            if (
                numeric_only and skip_deferred_audits and not eod_has_price_recovery_scope
                and latest_recovery is not None and latest_recovery is linked_pipeline
                and _only_deferred_audit_remains(session, eod_row, latest_recovery)
            ):
                continue
            followup_attempts = _count_auto_followup_recovery_attempts(
                candidates=pipeline_candidates,
                eod_run=eod_row,
            )
            if (
                latest_recovery is not None
                and followup_attempts
                <= _MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD
                and _followup_recovery_is_recoverable_same_day_expiration(
                    session,
                    pipeline_run=latest_recovery,
                    current_market_date=cutoff,
                )
            ):
                return AutoEODRecoveryTarget(
                    trade_date=eod_row.trade_date.isoformat(),
                    eod_run_id=eod_row.id,
                )
            if _followup_recovery_has_valid_same_day_rearm_marker(
                session,
                eod_run=eod_row,
                pipeline_candidates=pipeline_candidates,
                latest_recovery=latest_recovery,
                current_market_date=cutoff,
                followup_attempts=followup_attempts,
            ):
                return AutoEODRecoveryTarget(
                    trade_date=eod_row.trade_date.isoformat(),
                    eod_run_id=eod_row.id,
                )
            if _followup_recovery_has_valid_same_day_rearm_marker(
                session,
                eod_run=eod_row,
                pipeline_candidates=pipeline_candidates,
                latest_recovery=latest_recovery,
                current_market_date=cutoff,
                followup_attempts=followup_attempts,
                allow_stale_target_for_terminal_block=True,
            ):
                return AutoEODRecoveryTarget(
                    trade_date=eod_row.trade_date.isoformat(),
                    eod_run_id=eod_row.id,
                )
            if _eod_has_followup_recovery_scope(eod_row):
                if (
                    latest_recovery is not None
                    and _validated_nonblocking_partial_recovery(
                        session,
                        pipeline_run=latest_recovery,
                        eod_run=eod_row,
                        require_eod_reconciled=False,
                    )
                    is not None
                ):
                    # The suffix finished, but Core may have restarted before
                    # copying the proof to its EOD ancestor. Surface exactly
                    # one lineage for idempotent reconciliation regardless of
                    # the ordinary retry-attempt cap.
                    return AutoEODRecoveryTarget(
                        trade_date=eod_row.trade_date.isoformat(),
                        eod_run_id=eod_row.id,
                    )
                if _ordinary_followup_budget_available(
                    session, eod_run=eod_row, candidates=pipeline_candidates, attempts=followup_attempts,
                ):
                    return AutoEODRecoveryTarget(
                        trade_date=eod_row.trade_date.isoformat(),
                        eod_run_id=eod_row.id,
                    )
                if (
                    latest_recovery is not None
                    and _followup_recovery_is_satisfied_for_convergence(
                        session,
                        pipeline_run=latest_recovery,
                    )
                ):
                    return AutoEODRecoveryTarget(
                        trade_date=eod_row.trade_date.isoformat(),
                        eod_run_id=eod_row.id,
                    )
                if (
                    latest_recovery is not None
                    and followup_attempts
                    == _MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD
                    and _followup_recovery_is_legacy_cutoff_contract_repair(
                        session,
                        pipeline_run=latest_recovery,
                        eod_run=eod_row,
                        has_price_recovery_scope=(
                            eod_has_price_recovery_scope
                        ),
                    )
                ):
                    return AutoEODRecoveryTarget(
                        trade_date=eod_row.trade_date.isoformat(),
                        eod_run_id=eod_row.id,
                    )
                if (
                    latest_recovery is not None
                    and followup_attempts
                    == _MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD + 1
                    and (
                        _followup_recovery_is_reclaimable_feedback_lease_loss(
                            session,
                            pipeline_run=latest_recovery,
                        )
                        or _followup_recovery_is_resumable_terminal_continuation(
                            session,
                            pipeline_run=latest_recovery,
                        )
                        or _followup_recovery_is_resumable_cutoff_contract_repair(
                            session,
                            pipeline_run=latest_recovery,
                            eod_run=eod_row,
                        )
                    )
                ):
                    return AutoEODRecoveryTarget(
                        trade_date=eod_row.trade_date.isoformat(),
                        eod_run_id=eod_row.id,
                    )
                repair_markets = eod_row.run_metadata.get('markets')
                if (
                    latest_recovery is not None
                    and followup_attempts
                    == _MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD
                    and isinstance(repair_markets, list)
                    and _load_latest_pykrx_enrichment_repair_checkpoint(
                        session,
                        trade_date=eod_row.trade_date,
                        markets=repair_markets,
                        completed_after=latest_recovery.activity_at,
                    )
                    is not None
                ):
                    return AutoEODRecoveryTarget(
                        trade_date=eod_row.trade_date.isoformat(),
                        eod_run_id=eod_row.id,
                    )
                continue

            # The runtime cannot resume a primary pipeline from generic stage
            # rows once its only durable EOD authority is price retry scope and
            # that budget is exhausted. Treating those rows as fresh recovery
            # authority would repeatedly select this date while the runtime
            # returns ``auto_retry_limit_reached``, starving newer dates.
            if price_recovery_exhausted:
                continue

            pipeline_status = (
                str(linked_pipeline.status or '').strip().lower()
                if linked_pipeline is not None
                else ''
            )
            partial_pipeline_reconciled = bool(
                linked_pipeline is not None
                and pipeline_status == 'partial'
                and isinstance(linked_pipeline.run_metadata, dict)
                and linked_pipeline.run_metadata.get('resumable') is False
                and _validated_nonblocking_partial_recovery(
                    session,
                    pipeline_run=linked_pipeline,
                    eod_run=eod_row,
                    require_eod_reconciled=True,
                )
                is not None
            )
            pipeline_is_incomplete = bool(
                linked_pipeline is not None
                and pipeline_status in _RECOVERABLE_DAILY_PIPELINE_STATUSES
                and (
                    (
                        pipeline_status == 'partial'
                        and not partial_pipeline_reconciled
                    )
                    or (
                        pipeline_status != 'partial'
                        and (
                            not isinstance(
                                linked_pipeline.run_metadata,
                                dict,
                            )
                            or linked_pipeline.run_metadata.get(
                                'resumable'
                            )
                            is not False
                        )
                    )
                )
            )
            if pipeline_is_incomplete and eod_has_price_recovery_scope:
                has_non_price_stage_row = bool(
                    session.execute(
                        select(DailyPipelineStageRun.id)
                        .where(
                            DailyPipelineStageRun.pipeline_run_id
                            == int(linked_pipeline.id),
                            DailyPipelineStageRun.market_date
                            == linked_pipeline.market_date,
                            DailyPipelineStageRun.stage_id
                            != 'price_collection',
                        )
                        .limit(1)
                    ).scalar_one_or_none()
                )
                if (
                    not has_non_price_stage_row
                    and not _pipeline_has_non_price_metadata_checkpoint(
                        linked_pipeline
                    )
                ):
                    _load_pipeline_checkpoint_metadata(
                        session,
                        pipeline_run=linked_pipeline,
                    )
                    pipeline_is_incomplete = (
                        _pipeline_has_non_price_metadata_checkpoint(
                            linked_pipeline
                        )
                    )
            legacy_cutoff_repair = bool(
                pipeline_is_incomplete
                and linked_pipeline is not None
                and followup_attempts
                == _MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD
                and _followup_recovery_is_legacy_cutoff_contract_repair(
                    session,
                    pipeline_run=linked_pipeline,
                    eod_run=eod_row,
                    has_price_recovery_scope=eod_has_price_recovery_scope,
                )
            )
            resumable_cutoff_repair = bool(
                pipeline_is_incomplete
                and linked_pipeline is not None
                and followup_attempts
                == _MAX_AUTO_FOLLOWUP_RECOVERY_RUNS_PER_EOD + 1
                and _followup_recovery_is_resumable_cutoff_contract_repair(
                    session,
                    pipeline_run=linked_pipeline,
                    eod_run=eod_row,
                )
            )
            if pipeline_is_incomplete and (
                _ordinary_followup_budget_available(
                    session, eod_run=eod_row, candidates=pipeline_candidates, attempts=followup_attempts,
                )
                or legacy_cutoff_repair
                or resumable_cutoff_repair
            ):
                return AutoEODRecoveryTarget(
                    trade_date=eod_row.trade_date.isoformat(),
                    eod_run_id=eod_row.id,
                )
    return None


def _admission_price_membership(session: Any, run: EODCollectionRun) -> list[str] | None:
    from app.eod.pykrx_pipeline_runner import _build_pykrx_invocation_scope_proof

    metadata = run.run_metadata or {}
    requested = metadata.get('requested_symbols')
    if not (
        _is_automatic_daily_eod_run(run)
        and run.market == 'KRX' and run.source == 'pykrx'
        and run.status in {'completed', 'completed_with_errors'}
        and isinstance(requested, list) and requested
        and all(isinstance(s, str) and s.strip() == s and s for s in requested)
        and len(set(requested)) == len(requested)
        and run.symbols_total == run.symbols_succeeded == len(requested)
        and run.symbols_failed == 0
        and not any(metadata.get(k) for k in (
            'failed_symbols', 'unattempted_symbols', 'turnover_invalid_symbols',
            'failed_symbols_count', 'unattempted_symbols_count',
            'turnover_invalid_symbols_count', 'price_retry_symbols',
        ))
        and metadata.get('limited_run') is False
        and metadata.get('invocation_scope_manifest_version') == 'pykrx_daily_invocation_scope_v1'
        and metadata.get('invocation_scope_count') == len(requested)
        and metadata.get('invocation_scope_sha256')
        == _build_pykrx_invocation_scope_proof(requested)['invocation_scope_sha256']
    ):
        return None
    persisted = session.execute(
        select(Symbol.symbol).join(DailyPriceBar, DailyPriceBar.symbol_id == Symbol.id)
        .where(daily_price_bar_has_current_eod_run_provenance(run.id, original_source='pykrx'),
               DailyPriceBar.trade_date == run.trade_date)
    ).scalars().all()
    return sorted(requested) if len(persisted) == len(requested) and set(persisted) == set(requested) else None


def _verified_current_risk_dormancy_inputs(
    session: Any, *, market_date: date, symbols: list[str],
) -> dict[str, dict[str, Any]] | None:
    from app.core.settings import settings
    from app.market_data_store import load_symbols_without_recent_trading

    verification_time = datetime.now(timezone.utc)
    lookback = settings.market_risk_dormant_lookback_trading_days
    dates = list(session.execute(select(DailyPriceBar.trade_date)
        .where(DailyPriceBar.trade_date <= market_date).distinct()
        .order_by(DailyPriceBar.trade_date.desc()).limit(lookback)).scalars())
    if len(dates) != lookback or not dates or dates[0] != market_date:
        return None
    rows = session.execute(select(Symbol.symbol, DailyPriceBar)
        .join(DailyPriceBar, DailyPriceBar.symbol_id == Symbol.id)
        .where(Symbol.symbol.in_(symbols), DailyPriceBar.trade_date.in_(dates))
        .order_by(Symbol.symbol, DailyPriceBar.trade_date)).all()
    if len(rows) != len(symbols) * lookback:
        return None
    owner_ids = {bar.repair_origin_eod_run_id if bar.source == KIS_FINAL_BAR_REPAIR_SOURCE else bar.eod_run_id
                 for _, bar in rows}
    owner_rows = {row.id: row for row in session.execute(
        select(EODCollectionRun).where(EODCollectionRun.id.in_(owner_ids))
    ).scalars()}
    owners: dict[int, set[int]] = {}
    grouped: dict[str, list[dict[str, Any]]] = {symbol: [] for symbol in symbols}
    for symbol, bar in rows:
        owner_id = bar.repair_origin_eod_run_id if bar.source == KIS_FINAL_BAR_REPAIR_SOURCE else bar.eod_run_id
        owner = owner_rows.get(owner_id)
        captured_at = _normalized_datetime(bar.captured_at)
        if not (
            type(bar.volume) is int and bar.volume >= 0 and bar.trade_date <= market_date
            and captured_at is not None and captured_at <= verification_time
            and owner is not None and owner.market == 'KRX' and owner.source == 'pykrx'
            and owner.trade_date == bar.trade_date
            and owner.status in {'completed', 'completed_with_errors'}
        ):
            return None
        owners.setdefault(owner_id, set()).add(bar.id)
        grouped[symbol].append({
            'bar_id': bar.id, 'market_date': bar.trade_date.isoformat(), 'volume': bar.volume,
            'source': bar.source, 'eod_run_id': bar.eod_run_id,
            'repair_origin_eod_run_id': bar.repair_origin_eod_run_id,
            'repair_origin_source': bar.repair_origin_source,
            'captured_at': captured_at.isoformat(),
        })
    for owner_id, bar_ids in owners.items():
        verified_ids = set(session.execute(select(DailyPriceBar.id).where(
            DailyPriceBar.id.in_(bar_ids),
            daily_price_bar_has_current_eod_run_provenance(owner_id, original_source='pykrx'),
        )).scalars())
        if verified_ids != bar_ids:
            return None
    expected_dormant = {symbol for symbol, bars in grouped.items() if all(bar['volume'] == 0 for bar in bars)}
    native_dormant = set(load_symbols_without_recent_trading(
        market_date=market_date, symbols=symbols, lookback_trading_days=lookback,
    ))
    if native_dormant != expected_dormant:
        return None
    return {symbol: {
        'policy': 'current_native_dormancy_revalidation_not_original_setting',
        'as_of_market_date': market_date.isoformat(), 'lookback_trading_days': lookback,
        'window_basis': 'last_n_distinct_stored_trade_dates_on_or_before_source_date',
        'window_dates': [day.isoformat() for day in sorted(dates)],
        'no_recent_trading': symbol in native_dormant, 'price_bar_references': bars,
        'price_inputs_sha256': hashlib.sha256(json.dumps(bars, sort_keys=True, separators=(',', ':')).encode()).hexdigest(),
        'verified_at': verification_time.isoformat(),
    } for symbol, bars in grouped.items()}


def _verified_legacy_null_risk_snapshot_reference(
    *, symbol: str, risk: DailyMarketRiskFilterResult, snapshot: DailyMarketRiskSnapshot,
    dormancy: dict[str, Any] | None,
) -> dict[str, Any] | None:
    from app.signals.market_risk_evaluators import build_market_risk_filter_result_from_snapshot
    from app.signals.market_risk_snapshot import build_market_risk_snapshot

    payload, stored_snapshot = risk.filter_payload or {}, snapshot.snapshot_payload or {}
    if not (
        isinstance(payload, Mapping) and isinstance(stored_snapshot, Mapping)
        and dormancy is not None and 'snapshot_captured_at' in payload
        and payload['snapshot_captured_at'] is None
        and payload.get('feature_version') == risk.source == 'kis_market_risk_v1'
        and payload.get('snapshot_feature_version') == snapshot.source == 'kis_quote2_snapshot_v1'
        and snapshot.market_code == 'J' and isinstance(stored_snapshot.get('raw'), Mapping)
        and str(stored_snapshot['raw'].get('ssts_hot_yn') or '').strip() in {'', 'Y', 'N', '0', '1'}
    ):
        return None
    rebuilt_snapshot = build_market_risk_snapshot(
        symbol=symbol, market_date=snapshot.market_date, source=snapshot.source,
        market_code=snapshot.market_code, eod_run_id=snapshot.eod_run_id,
        quote_response={'output': dict(stored_snapshot['raw'])},
    )
    if rebuilt_snapshot['snapshot_payload'] != stored_snapshot:
        return None
    rebuilt = build_market_risk_filter_result_from_snapshot(
        {**rebuilt_snapshot, 'no_recent_trading': dormancy['no_recent_trading']},
        source=risk.source, eod_run_id=risk.eod_run_id,
    )
    fields = rebuilt['_snapshot_fields']
    if not (
        rebuilt['filter_payload'] == payload
        and all(getattr(snapshot, key) == value for key, value in fields.items())
        and all(getattr(risk, key) == value for key, value in fields.items())
        and all(getattr(risk, key) == rebuilt[key] for key in ('risk_state', 'passed_filter', 'watchlist_flagged'))
    ):
        return None
    return {
        'method': 'native_v1_null_capture_reference_recomputation',
        'snapshot_id': snapshot.id, 'filter_id': risk.id,
        'stored_snapshot_captured_at': None,
        'snapshot_captured_at': _normalized_datetime(snapshot.captured_at).isoformat(),
        'filter_captured_at': _normalized_datetime(risk.captured_at).isoformat(),
        'dormancy_revalidation': dormancy,
    }


def _classify_expired_current_only_debt(
    session: Any, *, historical: EODCollectionRun, current: EODCollectionRun,
    target_date: date,
) -> dict[str, Any] | None:
    # Import at the call boundary: the runner itself imports this repository.
    from app.eod.pykrx_pipeline_runner import AUTO_DAILY_TRACKED_STAGE_ORDER
    from app.signals.market_risk_snapshot import classify_vi_code

    expected = list(AUTO_DAILY_TRACKED_STAGE_ORDER)
    terminal = set(_CURRENT_TERMINAL_CONTINUATION_SUFFIX)
    old_meta, current_meta = historical.run_metadata or {}, current.run_metadata or {}
    risk_symbols = old_meta.get('downstream_retry_symbols')
    if not (
        historical.trade_date < current.trade_date < target_date
        and isinstance(risk_symbols, list) and risk_symbols
        and len(risk_symbols) == len(set(risk_symbols))
        and old_meta.get('downstream_retry_resume_from_stage') == 'market_risk_filter'
        and not any(old_meta.get(k) for k in (
            'inherited_downstream_retry_symbols', 'followup_stage_debt',
            SAME_DAY_INTRADAY_WATCH_REARM_METADATA_KEY,
        ))
    ):
        return None
    historical_target = next_krx_trading_date(historical.trade_date, allow_fallback=False)
    if historical_target is None or historical_target >= target_date:
        return None
    memberships = [_admission_price_membership(session, run) for run in (historical, current)]
    if any(m is None for m in memberships):
        return None
    old_membership, current_membership = memberships
    if not set(risk_symbols) <= set(current_membership):
        return None
    for metadata, membership, retry in (
        (old_meta, old_membership, risk_symbols), (current_meta, current_membership, []),
    ):
        admission = metadata.get('followup_admission_scope_outcome')
        progress = metadata.get('stage_progress')
        partition = validate_exact_symbol_scope_outcome(
            result=admission, invocation_symbols=membership,
            status='partial' if retry else 'completed',
        ) if isinstance(admission, Mapping) else None
        required = set(expected) - terminal - set(ORDERING_ONLY_OPTIONAL_CONTEXT_STAGE_IDS)
        if metadata is old_meta:
            required.discard('market_risk_filter')
        if not (
            metadata.get('expected_daily_pipeline_stages') == expected
            and isinstance(progress, Mapping) and partition is not None
            and partition['manifest_version'] == 'auto_eod_followup_admission_scope_outcomes_v1'
            and set(partition['retry_debt_stock_codes']) == set(retry)
            and not partition['terminal_not_applicable_stock_codes']
            and all(
                isinstance(progress.get(stage), Mapping)
                and progress[stage].get('status') == 'completed'
                and progress[stage].get('failed') == 0
                for stage in required
            )
        ):
            return None
    risk_progress = old_meta['stage_progress']['market_risk_filter']
    errors = risk_progress.get('failed_symbol_errors')
    if not (
        risk_progress.get('status') == 'partial'
        and risk_progress.get('failed') == len(risk_symbols)
        and set(risk_progress.get('failed_symbols') or []) == set(risk_symbols)
        and isinstance(errors, list) and len(errors) == len(risk_symbols)
        and all(isinstance(e, Mapping) and e.get('error') == (
            'KIS request timed out for /uapi/domestic-stock/v1/quotations/inquire-price-2'
        ) for e in errors)
        and {e.get('symbol') for e in errors} == set(risk_symbols)
    ):
        return None
    pipeline_id = old_meta.get('daily_pipeline_run_id')
    pipeline = session.get(DailyPipelineRun, pipeline_id) if type(pipeline_id) is int else None
    if not (
        pipeline is not None and pipeline.market_date == historical.trade_date
        and pipeline.status in {'partial', 'completed', 'failed', 'interrupted'}
        and pipeline.completed_at is not None and _pipeline_run_links_to_eod(pipeline, historical)
        and _normalized_datetime(pipeline.completed_at).astimezone(ZoneInfo('Asia/Seoul')).date() < historical_target
        and (pipeline.run_metadata or {}).get('allow_expired_analysis_replay') is not True
        and (pipeline.run_metadata or {}).get('resolved_stages') == expected
    ):
        return None
    rows = session.execute(select(DailyPipelineStageRun).where(
        DailyPipelineStageRun.pipeline_run_id == pipeline.id,
    )).scalars().all()
    stages = {row.stage_id: row for row in rows}
    if set(stages) != set(expected) or any(r.market_date != historical.trade_date for r in rows):
        return None
    risk_stage = stages['market_risk_filter']
    plan_summary = ((stages['next_open_execution_plan'].details or {}).get('result_summary') or {}).get('summary') or {}
    if not (
        risk_stage.status == 'partial' and risk_stage.failed == len(risk_symbols)
        and (risk_stage.source_run_ids or {}).get('eod_run_id') == historical.id
        and plan_summary.get('source_market_date') == historical.trade_date.isoformat()
        and plan_summary.get('target_trade_date') == historical_target.isoformat()
    ):
        return None
    for row in rows:
        if row.stage_id in terminal:
            if row.status not in {'completed', 'partial', 'failed', 'interrupted', 'blocked', 'skipped'} or row.completed_at is None:
                return None
            if row.stage_id != 'next_open_execution_plan' and row.status in {'partial', 'failed', 'interrupted'}:
                if not (
                    (row.source_run_ids or {}).get('agent_feedback_run_id')
                    and (row.source_run_ids or {}).get('eod_run_id') == historical.id
                ):
                    return None
                feedback = session.execute(select(AgentContextFeedbackRun).where(
                    AgentContextFeedbackRun.run_id == row.source_run_ids['agent_feedback_run_id'],
                )).scalar_one_or_none()
                if not (
                    feedback is not None and feedback.market_date == historical.trade_date
                    and feedback.status in {'completed', 'partial', 'failed', 'interrupted'}
                    and feedback.completed_at is not None
                    and _normalized_datetime(feedback.completed_at)
                    <= _normalized_datetime(row.completed_at)
                ):
                    return None
        elif row.stage_id != 'market_risk_filter':
            if row.stage_id not in ORDERING_ONLY_OPTIONAL_CONTEXT_STAGE_IDS:
                if row.status != 'completed' or row.failed != 0:
                    return None
            elif not daily_pipeline_outcome_is_satisfied(_pipeline_stage_outcome(row)):
                return None
    # Do not classify an actively running historical continuation as obsolete.
    for candidate in _load_pipeline_recovery_candidates(session, market_dates=[historical.trade_date]):
        if _pipeline_run_links_to_eod(candidate, historical) and candidate.status in {'running', 'queued', 'pending'}:
            return None
    risk_rows = session.execute(
        select(Symbol.symbol, DailyMarketRiskFilterResult, DailyMarketRiskSnapshot)
        .join(DailyMarketRiskFilterResult, DailyMarketRiskFilterResult.symbol_id == Symbol.id)
        .join(DailyMarketRiskSnapshot, and_(DailyMarketRiskSnapshot.symbol_id == Symbol.id,
                                         DailyMarketRiskSnapshot.market_date == current.trade_date))
        .where(Symbol.symbol.in_(risk_symbols), DailyMarketRiskFilterResult.market_date == current.trade_date)
    ).all()
    if len(risk_rows) != len(risk_symbols):
        return None
    legacy_symbols = [symbol for symbol, risk, _ in risk_rows
                      if isinstance(risk.filter_payload, Mapping)
                      and 'snapshot_captured_at' in risk.filter_payload
                      and risk.filter_payload['snapshot_captured_at'] is None]
    dormancy = _verified_current_risk_dormancy_inputs(
        session, market_date=current.trade_date, symbols=legacy_symbols,
    ) if legacy_symbols else None
    current_risk = []
    for symbol, risk, snapshot in risk_rows:
        payload = risk.filter_payload or {}
        snapshot_payload = snapshot.snapshot_payload or {}
        if not isinstance(payload, Mapping) or not isinstance(snapshot_payload, Mapping):
            return None
        raw = snapshot_payload.get('raw')
        snapshot_time = _normalized_datetime(snapshot.captured_at)
        filter_time = _normalized_datetime(risk.captured_at)
        expected_snapshot_time = _normalized_datetime(payload.get('snapshot_captured_at'))
        reference_evidence = None
        reference_matches = snapshot_time is not None and snapshot_time == expected_snapshot_time
        if not reference_matches and snapshot_time is not None and filter_time is not None:
            reference_evidence = _verified_legacy_null_risk_snapshot_reference(
                symbol=symbol, risk=risk, snapshot=snapshot, dormancy=(dormancy or {}).get(symbol),
            )
            reference_matches = reference_evidence is not None
        blocking = payload.get('blocking_reasons')
        watchlist = payload.get('watchlist_reasons')
        if not isinstance(blocking, list) or not isinstance(watchlist, list):
            return None
        reasons = [*blocking, *watchlist]
        if not (
            risk.eod_run_id == snapshot.eod_run_id == current.id
            and risk.source == 'kis_market_risk_v1' and snapshot.source == 'kis_quote2_snapshot_v1'
            and snapshot.source_endpoint == payload.get('snapshot_source_endpoint') == 'inquire-price-2'
            and payload.get('snapshot_source') == snapshot.source
            and payload.get('snapshot_market_date') == current.trade_date.isoformat()
            and payload.get('vi_evidence_status') in {'active', 'inactive'}
            and payload.get('vi_evidence_status') == snapshot_payload.get('vi_evidence_status')
            and risk.risk_state in {'pass', 'watchlist', 'fail'}
            and risk.risk_state == ('fail' if not risk.passed_filter else 'watchlist' if risk.watchlist_flagged else 'pass')
            and bool(blocking) == (not risk.passed_filter)
            and risk.is_management_item == snapshot.is_management_item
            and risk.is_trade_halted == snapshot.is_trade_halted
            and not ((snapshot.is_management_item or snapshot.is_trade_halted) and risk.passed_filter)
            and isinstance(raw, Mapping) and all(k in raw for k in (
                'mrkt_warn_cls_code', 'mang_issu_yn', 'invt_caful_yn', 'short_over_yn',
                'ssts_hot_yn', 'vi_cls_code', 'insn_pbnt_yn', 'trht_yn',
            ))
            and str(raw['mrkt_warn_cls_code']).strip() in {'00', '01', '02', '03'}
            and all(str(raw[key] or '').strip() in {'Y', 'N', '0', '1'} for key in (
                'mang_issu_yn', 'invt_caful_yn', 'short_over_yn', 'insn_pbnt_yn', 'trht_yn',
            ))
            and classify_vi_code(raw['vi_cls_code'])[1] == payload['vi_evidence_status']
            and snapshot.is_management_item == (str(raw['mang_issu_yn']).strip() in {'Y', '1'})
            and snapshot.is_trade_halted == (str(raw['trht_yn']).strip() in {'Y', '1'})
            and all(isinstance(reason, str) and 'unknown' not in reason.lower() for reason in reasons)
            and snapshot_time is not None and filter_time is not None
            and reference_matches and snapshot_time <= filter_time
            and snapshot_time.astimezone(ZoneInfo('Asia/Seoul')).date() == current.trade_date
            and filter_time.astimezone(ZoneInfo('Asia/Seoul')).date() == current.trade_date
        ):
            return None
        current_risk.append({'symbol': symbol, 'filter_id': risk.id, 'snapshot_id': snapshot.id,
                             'risk_state': risk.risk_state, 'passed_filter': risk.passed_filter,
                             **({'snapshot_reference_evidence': reference_evidence} if reference_evidence else {})})
    return {
        'schema_version': 'expired_current_only_debt_admission_v1',
        'classification': 'historical_failures_preserved_outside_current_admission',
        'historical_eod_run_id': historical.id, 'historical_market_date': historical.trade_date.isoformat(),
        'historical_pipeline_run_id': pipeline.id, 'historical_target_trade_date': historical_target.isoformat(),
        'target_trade_date': target_date.isoformat(), 'source_market_date': current.trade_date.isoformat(),
        'source_eod_run_id': current.id, 'risk_failure_symbols': sorted(risk_symbols),
        'current_risk_evidence': current_risk,
        'current_risk_rejected_symbols': sorted(r['symbol'] for r in current_risk if not r['passed_filter']),
        'historical_model_opportunities': {
            stage: {'status': stages[stage].status, 'failed': stages[stage].failed,
                    'remaining': stages[stage].remaining, 'source_run_ids': stages[stage].source_run_ids}
            for stage in _CURRENT_TERMINAL_CONTINUATION_SUFFIX
        },
        'historical_failures_preserved': True, 'grants_trading_authority': False,
    }


def _current_source_terminal_authority_is_ready(
    session: Any, *, current: EODCollectionRun, target_date: date,
) -> bool:
    """Read native receipts independently of automatic retry eligibility."""
    from app.eod.daily_pipeline_stages import DailyPipelineStageService
    from app.eod.pykrx_pipeline_runner import AUTO_DAILY_TRACKED_STAGE_ORDER

    metadata = current.run_metadata or {}
    run_id = metadata.get('downstream_recovery_pipeline_run_id')
    recovery_reference = type(run_id) is int
    if not recovery_reference:
        run_id = metadata.get('daily_pipeline_run_id')
    reconciled_at = _normalized_datetime(metadata.get('downstream_recovery_completed_at'))
    expected = list(AUTO_DAILY_TRACKED_STAGE_ORDER)
    required_data = set(expected) - set(_CURRENT_TERMINAL_CONTINUATION_SUFFIX) - set(ORDERING_ONLY_OPTIONAL_CONTEXT_STAGE_IDS)
    progress = metadata.get('stage_progress')
    if not (
        type(run_id) is int
        and (metadata.get('followup_recovery_required') is False if recovery_reference
             else metadata.get('followup_recovery_required') is not True)
        and (not recovery_reference or reconciled_at is not None)
        and _admission_price_membership(session, current) is not None
        and metadata.get('expected_daily_pipeline_stages') == expected
        and isinstance(progress, Mapping)
        and all(isinstance(progress.get(stage), Mapping)
                and progress[stage].get('status') == 'completed'
                and progress[stage].get('failed') == 0 for stage in required_data)
        and not any(metadata.get(k) for k in (
            'downstream_retry_symbols', 'inherited_downstream_retry_symbols',
            'followup_stage_debt', 'nonblocking_feedback_retry_debt',
        ))
    ):
        return False
    pipeline = session.get(DailyPipelineRun, run_id)
    resolved = (pipeline.run_metadata or {}).get('resolved_stages') if pipeline is not None else None
    canonical_suffix = resolved in [expected[index:] for index in range(len(expected) - 1)]
    if not (
        pipeline is not None and pipeline.market_date == current.trade_date
        and pipeline.status in {'completed', 'partial'}
        and pipeline.completed_at is not None
        and (not recovery_reference or _normalized_datetime(pipeline.completed_at) <= reconciled_at)
        and _pipeline_run_links_to_eod(pipeline, current)
        and (pipeline.run_metadata or {}).get('allow_expired_analysis_replay') is not True
        and (canonical_suffix if recovery_reference else resolved == expected)
    ):
        return False
    stages = {row.stage_id: row for row in session.execute(
        select(DailyPipelineStageRun).where(DailyPipelineStageRun.pipeline_run_id == run_id)
    ).scalars()}
    if set(stages) != set(resolved) or any(
        row.market_date != current.trade_date
        or not daily_pipeline_outcome_is_satisfied(_pipeline_stage_outcome(row))
        for row in stages.values()
    ):
        return False
    if session.execute(select(AgentContextFeedbackRun.id).where(
        AgentContextFeedbackRun.market_date == current.trade_date,
        AgentContextFeedbackRun.status.in_(['running', 'queued', 'pending']),
    ).limit(1)).first() is not None:
        return False
    if all(
        stage_id in stages and stages[stage_id].status == 'skipped'
        and stages[stage_id].completed_at is not None
        and stages[stage_id].error_message is None
        and isinstance(stages[stage_id].details, Mapping)
        and 'completion_scope_proof' not in stages[stage_id].details
        and isinstance(stages[stage_id].source_run_ids or {}, Mapping)
        and set(stages[stage_id].source_run_ids or {}) <= (
            {'eod_run_id', 'run_id', 'agent_feedback_run_id'}
            if stage_id == 'agent_feedback_summaries' else {'eod_run_id'}
        )
        and (stages[stage_id].source_run_ids or {}).get('eod_run_id', current.id) == current.id
        and empty_agent_scope_followup(
            (stages[stage_id].details or {}).get('result_summary'),
            market_date=current.trade_date.isoformat(),
        ) is not None
        and (stage_id == 'agent_feedback_summaries' or
             empty_agent_scope_followup(stages[stage_id].details['result_summary'],
                 market_date=current.trade_date.isoformat()) == stages[stage_id].details['result_summary'])
        and all(getattr(stages[stage_id], key) == 0 for key in (
            'processed', 'succeeded', 'failed',
        ))
        # Scheduled totals can retain the input universe; the child below
        # must independently prove zero role work, rather than zero inputs.
        and stages[stage_id].total in (
            {0, len(((stages[stage_id].details or {}).get('result_summary') or {}).get('requested_symbols') or [])}
            if stage_id == 'agent_feedback_summaries' else {0}
        )
        and stages[stage_id].remaining in {0, stages[stage_id].total}
        for stage_id in _CURRENT_TERMINAL_CONTINUATION_SUFFIX
    ):
        # Native empty propagation is a terminal outcome, not model publication.
        # Require its zero-task source child and real exclusion diagnostics too.
        summary = stages['agent_feedback_summaries']
        result = summary.details['result_summary']
        child_id = result.get('run_id')
        source_ids = summary.source_run_ids or {}
        child = session.execute(select(AgentContextFeedbackRun).where(
            AgentContextFeedbackRun.run_id == child_id,
        )).scalar_one_or_none() if isinstance(child_id, str) and child_id else None
        request = (child.request_payload or {}) if child is not None else {}
        if not isinstance(request, Mapping):
            return False
        scopes = request.get('role_symbol_scopes')
        diagnostics = request.get('eligibility_diagnostics') or {}
        funnel = request.get('funnel_diagnostics') or {}
        role_diagnostics = funnel.get('role_diagnostics') or {} if isinstance(funnel, Mapping) else {}
        requested = request.get('requested_symbols')
        from app.agent_context.eligibility import resolve_agent_feedback_scope

        # Automatic eligibility persists its empty selected scope on the child,
        # while the scheduled result retains the original unscoped request.
        broad = request.get('broad_symbols')
        automatic_empty = (
            'requested_symbols' in result and result['requested_symbols'] is None
            and requested == [] and request.get('symbols') == []
            and request.get('scope') == resolve_agent_feedback_scope(requested_symbols=None)
            and request.get('admission_scope_by_role') == {role: None for role in SUMMARIZER_AGENT_NAMES}
            and isinstance(broad, list) and broad
            and all(isinstance(symbol, str) for symbol in broad)
            and len(set(broad)) == len(broad)
            and request.get('broad_symbol_count') == len(broad)
            and set(broad) <= set(metadata.get('requested_symbols') or [])
        )
        omitted = (summary.details or {}).get('result_summary_omissions') or {}
        requested_matches = (
            (result['requested_symbols'] == requested or automatic_empty) if 'requested_symbols' in result
            else isinstance(requested, list) and isinstance(omitted, Mapping)
            and omitted.get('requested_symbols') == {'type': 'list', 'item_count': len(requested)}
        )
        if not isinstance(diagnostics, Mapping) or not isinstance(role_diagnostics, Mapping):
            return False
        return bool(
            child is not None and child.market_date == current.trade_date
            and child.status == 'completed' and child.completed_at is not None
            and child.symbols_total == child.completed_count == child.failed_count == 0
            and _normalized_datetime(child.completed_at) <= _normalized_datetime(summary.completed_at)
            and {source_ids[k] for k in ('run_id', 'agent_feedback_run_id') if source_ids.get(k)} == {child_id}
            and set(request.get('roles') or []) == set(SUMMARIZER_AGENT_NAMES)
            and isinstance(scopes, Mapping) and set(scopes) == set(SUMMARIZER_AGENT_NAMES)
            and all(scope == [] for scope in scopes.values())
            and requested_matches
            and (automatic_empty or (isinstance(requested, list) and requested
                 and len(set(requested)) == len(requested)
                 and set(requested) <= set(metadata.get('requested_symbols') or [])))
            and any(isinstance(d, Mapping) and d.get('entry_economics_exclusions')
                    for d in (diagnostics, *role_diagnostics.values()))
            and all(not any((stages[stage].source_run_ids or {}).get(k)
                            for k in ('run_id', 'agent_feedback_run_id'))
                    for stage in ('signal_decider', 'next_open_execution_plan'))
        )
    proofs = {}
    for stage_id in ('signal_decider', 'next_open_execution_plan'):
        row = stages.get(stage_id)
        if not (
            row is not None and row.market_date == current.trade_date
            and row.status == 'completed' and row.completed_at is not None
            and row.failed == row.remaining == 0
        ):
            return False
        proof = DailyPipelineStageService.validated_stage_completion_scope_proof(
            stage_id, (row.details or {}).get('completion_scope_proof'),
        )
        if proof is None:
            return False
        proofs[stage_id] = proof
    signal, plan = proofs['signal_decider'], proofs['next_open_execution_plan']
    signal_source_ids = stages['signal_decider'].source_run_ids or {}
    plan_summary = ((stages['next_open_execution_plan'].details or {}).get('result_summary') or {}).get('summary') or {}
    if not (
        signal['failed_items'] == 0
        and {str(signal_source_ids[k]) for k in ('run_id', 'agent_feedback_run_id') if signal_source_ids.get(k)}
        == {signal['source_run_id']}
        and plan['parent_run_id'] == signal['source_run_id']
        and plan['parent_summary_run_id'] == signal['source_summary_run_id']
        and plan['parent_admitted_symbols'] == signal['admitted_symbols']
        and plan['parent_completed_symbols'] == signal['completed_symbols']
        and plan['role_symbol_scopes'] == signal['completed_symbols_by_role']
        and plan_summary.get('source_market_date') == current.trade_date.isoformat()
        and plan_summary.get('target_trade_date') == target_date.isoformat()
        and {(d['symbol'], d['decision_agent_name'], d['decision_run_id'], d['decision_snapshot_id'])
             for d in plan['decision_partition']}
        == {(d['symbol'], d['decision_agent_name'], d['decision_run_id'], d['decision_snapshot_id'])
            for d in signal['decision_identities']}
    ):
        return False
    feedback = {}
    for stage_id, child_id, expected_count in (
        ('signal_decider', signal['source_run_id'], signal['total_items']),
        ('agent_feedback_summaries', signal['source_summary_run_id'], None),
    ):
        child = session.execute(select(AgentContextFeedbackRun).where(
            AgentContextFeedbackRun.run_id == child_id,
        )).scalar_one_or_none()
        if not (
            child is not None and child.market_date == current.trade_date
            and child.status == 'completed' and child.completed_at is not None
            and child.failed_count == 0
            and (expected_count is None or child.completed_count == expected_count)
            and _normalized_datetime((child.request_payload or {}).get('knowledge_cutoff_at'))
            == _normalized_datetime(signal['knowledge_cutoff_at'])
        ):
            return False
        if stage_id == 'signal_decider' and (
            _normalized_datetime(child.completed_at) > _normalized_datetime(stages[stage_id].completed_at)
        ):
            return False
        feedback[stage_id] = child
    summary_child = feedback['agent_feedback_summaries']
    summary_rows = session.execute(select(DailyPipelineStageRun, DailyPipelineRun)
        .join(DailyPipelineRun, DailyPipelineRun.id == DailyPipelineStageRun.pipeline_run_id)
        .where(DailyPipelineStageRun.market_date == current.trade_date,
               DailyPipelineStageRun.stage_id == 'agent_feedback_summaries',
               DailyPipelineStageRun.status == 'completed')).all()
    summary_proof = None
    for row, owner in summary_rows:
        summary_source = summary_cutoff_proof_from_stage(_pipeline_stage_outcome(row))
        proof = DailyPipelineStageService.validated_stage_completion_scope_proof(
            'agent_feedback_summaries', (row.details or {}).get('completion_scope_proof'),
        )
        if ((owner.status == 'completed' or owner.id == pipeline.id)
            and owner.market_date == current.trade_date
            and _pipeline_run_links_to_eod(owner, current)
            and row.failed == row.remaining == 0 and row.completed_at is not None
            and proof is not None and proof['source_run_id'] == summary_child.run_id
            and summary_source is not None and summary_source['source_run_id'] == summary_child.run_id
            and proof['knowledge_cutoff_at'] == signal['knowledge_cutoff_at']
            and _normalized_datetime(summary_child.completed_at) <= _normalized_datetime(row.completed_at)):
            summary_proof = proof
            break
    if summary_proof is None:
        return False
    scopes = summary_proof['role_symbol_scopes']
    request = summary_child.request_payload or {}
    requested_scopes = request.get('role_symbol_scopes')
    if not (
        set(summary_proof['requested_symbols']) <= set(metadata.get('requested_symbols') or [])
        and set(summary_proof['requested_symbols']) == set(request.get('requested_symbols') or [])
        and isinstance(requested_scopes, Mapping) and set(requested_scopes) == set(scopes)
        and all(isinstance(requested_scopes[role], list)
                and len(requested_scopes[role]) == len(scopes[role])
                and set(requested_scopes[role]) == set(scopes[role]) for role in scopes)
        and sorted(set.intersection(*(set(scope) for scope in scopes.values()))) == signal['admitted_symbols']
        and summary_child.completed_count == summary_proof['total_item_count']
    ):
        return False
    return True


def load_active_auto_eod_recovery_admission(
    *, on_or_after: str | date, on_or_before: str | date,
    allow_expired_current_only_debt: bool = False,
    numeric_only: bool = False,
    target_trade_date: str | date | None = None,
    source_market_date: str | date | None = None,
    source_eod_run_id: int | None = None,
) -> AutoEODRecoveryAdmission:
    """Read current-session admission separately from unchanged historical debt.

    Opt-in classification requires an explicit current KRX target, its exact
    prior-session automatic EOD, and authoritative same-source risk rows. This
    neither repairs historical data nor admits a current plan or order.
    """
    lower, upper = _normalize_trade_date(on_or_after), _normalize_trade_date(on_or_before)
    target = load_oldest_outstanding_auto_eod_recovery_target(
        on_or_after=lower, on_or_before=upper, numeric_only=numeric_only,
    )
    if allow_expired_current_only_debt is not True:
        return AutoEODRecoveryAdmission(target)
    if target_trade_date is None or source_market_date is None or type(source_eod_run_id) is not int:
        return AutoEODRecoveryAdmission(target, current_source_terminal_ready=False)
    target_date, source_date = _normalize_trade_date(target_trade_date), _normalize_trade_date(source_market_date)
    market = get_market_state()
    if not (
        market.state in {'PREOPEN', 'OPEN'} and market.is_trading_day is True
        and str(market.server_time)[:10] == target_date.isoformat()
        and next_krx_trading_date(source_date, allow_fallback=False) == target_date
    ):
        return AutoEODRecoveryAdmission(target, current_source_terminal_ready=False)
    source = load_exact_automatic_daily_eod_collection_run(eod_run_id=source_eod_run_id, trade_date=source_date)
    if source is None:
        return AutoEODRecoveryAdmission(target, current_source_terminal_ready=False)
    original_target = target
    with session_scope() as session:
        current = session.get(EODCollectionRun, source_eod_run_id)
        current_ready = current is not None and _current_source_terminal_authority_is_ready(
            session, current=current, target_date=target_date,
        )
    classifications = []
    while target is not None:
        if (current_ready and target.eod_run_id == source_eod_run_id
            and target.trade_date == source_date.isoformat()):
            # A proved native completion can outlive a coarse partial parent.
            # Preserve that history without scheduling its work again.
            lower = source_date + timedelta(days=1)
            target = load_oldest_outstanding_auto_eod_recovery_target(
                on_or_after=lower, on_or_before=upper, numeric_only=numeric_only,
            )
            continue
        with session_scope() as session:
            historical = session.get(EODCollectionRun, target.eod_run_id)
            current = session.get(EODCollectionRun, source_eod_run_id)
            proof = _classify_expired_current_only_debt(
                session, historical=historical, current=current, target_date=target_date,
            ) if historical is not None and current is not None else None
        if proof is None:
            return AutoEODRecoveryAdmission(target, tuple(classifications), current_ready)
        classifications.append(proof)
        lower = date.fromisoformat(target.trade_date) + timedelta(days=1)
        target = load_oldest_outstanding_auto_eod_recovery_target(
            on_or_after=lower, on_or_before=upper, numeric_only=numeric_only,
        )
    # Retry caps mean "no automatic retry available", not current completion.
    # Keep the original historical blocker rather than inventing a new retry.
    return AutoEODRecoveryAdmission(
        None if current_ready else original_target, tuple(classifications), current_ready,
    )


def load_oldest_outstanding_auto_eod_recovery_date(
    *,
    on_or_after: str | date,
    on_or_before: str | date,
) -> str | None:
    """Backward-compatible date-only view of the automatic recovery target."""

    target = load_oldest_outstanding_auto_eod_recovery_target(
        on_or_after=on_or_after,
        on_or_before=on_or_before,
    )
    return target.trade_date if target is not None else None


def count_eod_collection_runs(
    *,
    market: str,
    trade_date: str,
    source: str | None = None,
    trigger_prefix: str | None = None,
) -> int:
    with session_scope() as session:
        stmt = select(func.count(EODCollectionRun.id)).where(
            EODCollectionRun.market == market,
            EODCollectionRun.trade_date == _parse_trade_date(trade_date),
        )
        if source:
            stmt = stmt.where(EODCollectionRun.source == source)
        if trigger_prefix:
            escaped_prefix = trigger_prefix.replace('\\', '\\\\')
            escaped_prefix = escaped_prefix.replace('%', '\\%').replace('_', '\\_')
            stmt = stmt.where(EODCollectionRun.trigger.like(f'{escaped_prefix}%', escape='\\'))
        return int(session.execute(stmt).scalar_one())


def complete_eod_collection_run(
    run_id: int,
    *,
    status: str,
    symbols_succeeded: int,
    symbols_failed: int,
    error_message: str | None = None,
    run_metadata: dict | None = None,
) -> None:
    with session_scope() as session:
        run = session.get(EODCollectionRun, run_id)
        if run is None:
            return
        run.status = status
        run.symbols_succeeded = symbols_succeeded
        run.symbols_failed = symbols_failed
        run.error_message = error_message
        run.completed_at = datetime.now(timezone.utc)
        if run_metadata is not None:
            run.run_metadata = run_metadata


def update_eod_collection_run_progress(
    run_id: int,
    *,
    symbols_succeeded: int,
    symbols_failed: int,
    run_metadata: dict | None = None,
) -> None:
    with session_scope() as session:
        run = session.get(EODCollectionRun, run_id)
        if run is None:
            return
        run.symbols_succeeded = symbols_succeeded
        run.symbols_failed = symbols_failed
        if run_metadata is not None:
            run.run_metadata = run_metadata


def count_eod_run_persisted_symbols(
    run_id: int,
    *,
    trade_date: str | date | None = None,
) -> int:
    with session_scope() as session:
        statement = (
            select(func.count(func.distinct(DailyPriceBar.symbol_id)))
            .select_from(DailyPriceBar)
            .where(daily_price_bar_has_current_eod_run_provenance(run_id))
        )
        if trade_date is not None:
            statement = statement.where(
                DailyPriceBar.trade_date == _normalize_trade_date(trade_date)
            )
        return int(
            session.execute(statement).scalar_one()
        )


def load_eod_run_persisted_symbols(
    run_id: int,
    *,
    trade_date: str | date | None = None,
    statement_timeout_ms: int | None = None,
) -> list[str]:
    session_options = (
        {'statement_timeout_ms': statement_timeout_ms}
        if statement_timeout_ms is not None
        else {}
    )
    with session_scope(**session_options) as session:
        statement = (
            select(Symbol.symbol)
            .join(DailyPriceBar, DailyPriceBar.symbol_id == Symbol.id)
            .where(daily_price_bar_has_current_eod_run_provenance(run_id))
            .group_by(Symbol.symbol)
            .order_by(Symbol.symbol.asc())
        )
        if trade_date is not None:
            statement = statement.where(
                DailyPriceBar.trade_date == _normalize_trade_date(trade_date)
            )
        rows = session.execute(statement).all()
        return [row[0] for row in rows]


def has_early_derived_rows(market_date: str | date) -> bool:
    # Historical membership can include delisted symbols and rows from other runs.
    day = _normalize_trade_date(market_date)
    with session_scope() as session:
        return bool(session.scalar(select(
            select(DailyTechnicalSnapshot.id).where(DailyTechnicalSnapshot.market_date == day).exists()
            | select(DailyActionSummary.id).where(DailyActionSummary.market_date == day).exists()
        )))


def load_eod_run_stage_counts(run_id: int) -> dict[str, dict]:
    with session_scope() as session:
        price_persisted, price_updated_at = session.execute(
            select(
                func.count(DailyPriceBar.id),
                func.max(DailyPriceBar.captured_at),
            )
            .select_from(DailyPriceBar)
            .where(daily_price_bar_has_current_eod_run_provenance(run_id))
        ).one()
        technical_persisted, technical_updated_at = session.execute(
            select(
                func.count(DailyTechnicalSnapshot.id),
                func.max(DailyTechnicalSnapshot.captured_at),
            )
            .select_from(DailyTechnicalSnapshot)
            .where(DailyTechnicalSnapshot.eod_run_id == run_id)
        ).one()
        action_persisted, action_updated_at = session.execute(
            select(
                func.count(DailyActionSummary.id),
                func.max(DailyActionSummary.captured_at),
            )
            .select_from(DailyActionSummary)
            .where(DailyActionSummary.eod_run_id == run_id)
        ).one()
        trending_rows, trending_updated_at = session.execute(
            select(
                func.count(DailyTrendingRank.id),
                func.max(DailyTrendingRank.captured_at),
            )
            .select_from(DailyTrendingRank)
            .where(DailyTrendingRank.eod_run_id == run_id)
        ).one()
        trending_periods = session.execute(
            select(func.count())
            .select_from(
                select(DailyTrendingRank.period)
                .where(DailyTrendingRank.eod_run_id == run_id)
                .group_by(DailyTrendingRank.period)
                .subquery()
            )
        ).scalar_one()

    return {
        'price_collection': {
            'persisted': int(price_persisted or 0),
            'updated_at': price_updated_at.isoformat() if price_updated_at else None,
        },
        'technical_snapshots': {
            'persisted': int(technical_persisted or 0),
            'updated_at': technical_updated_at.isoformat() if technical_updated_at else None,
        },
        'action_summaries': {
            'persisted': int(action_persisted or 0),
            'updated_at': action_updated_at.isoformat() if action_updated_at else None,
        },
        'trending_ranks': {
            'persisted': int(trending_rows or 0),
            'periods_persisted': int(trending_periods or 0),
            'updated_at': trending_updated_at.isoformat() if trending_updated_at else None,
        },
    }


@contextmanager
def advisory_eod_collection_lock(*, market: str, trade_date: str, source: str):
    identity = _eod_collection_lock_identity(
        market=market,
        trade_date=trade_date,
        source=source,
    )
    held_identities = _HELD_EOD_COLLECTION_LOCKS.get()
    if identity in held_identities:
        yield True
        return
    source_key, trade_key = eod_collection_advisory_lock_keys(
        market=market,
        trade_date=trade_date,
        source=source,
    )

    # PostgreSQL session-level advisory locks survive transaction boundaries.
    # Run the lock statements in AUTOCOMMIT so this dedicated connection does
    # not sit idle in a transaction while the (potentially multi-hour) EOD job
    # is doing work on other connections. Otherwise PostgreSQL can terminate
    # it via idle_in_transaction_session_timeout before the unlock statement.
    with engine.connect() as raw_connection:
        connection = raw_connection.execution_options(isolation_level='AUTOCOMMIT')
        uses_global_admission = (
            market,
            source,
        ) == _DAILY_PRICE_BAR_LOCK_IDENTITY
        admission_acquired = False
        acquired = False
        cleanup_failed = False
        ownership_token = None
        try:
            if uses_global_admission:
                admission_acquired = bool(
                    connection.execute(
                        text(
                            'SELECT pg_try_advisory_lock_shared('
                            ':source_key, :trade_key)'
                        ),
                        {
                            'source_key': source_key,
                            'trade_key': (
                                _GLOBAL_EOD_COLLECTION_ADMISSION_TRADE_KEY
                            ),
                        },
                    ).scalar()
                )
                if not admission_acquired:
                    yield False
                    return
            acquired = bool(
                connection.execute(
                    text(
                        'SELECT pg_try_advisory_lock('
                        ':source_key, :trade_key)'
                    ),
                    {
                        'source_key': source_key,
                        'trade_key': trade_key,
                    },
                ).scalar()
            )
            if acquired:
                ownership_token = _HELD_EOD_COLLECTION_LOCKS.set(
                    held_identities.union({identity})
                )
            yield acquired
        finally:
            if ownership_token is not None:
                _HELD_EOD_COLLECTION_LOCKS.reset(ownership_token)
            if acquired:
                try:
                    connection.execute(
                        text('SELECT pg_advisory_unlock(:source_key, :trade_key)'),
                        {
                            'source_key': source_key,
                            'trade_key': trade_key,
                        },
                    )
                except Exception:
                    # Connection.close() normally returns the PostgreSQL
                    # session to SQLAlchemy's pool, so it does not release a
                    # session-level lock after a failed unlock. Invalidate the
                    # connection without replacing a pipeline result/error.
                    _invalidate_advisory_lock_connection(connection)
                    cleanup_failed = True
                    logger.warning(
                        'Failed to explicitly release EOD advisory lock; '
                        'discarded the dedicated connection.',
                        exc_info=True,
                    )
            if admission_acquired and not cleanup_failed:
                try:
                    connection.execute(
                        text(
                            'SELECT pg_advisory_unlock_shared('
                            ':source_key, :trade_key)'
                        ),
                        {
                            'source_key': source_key,
                            'trade_key': (
                                _GLOBAL_EOD_COLLECTION_ADMISSION_TRADE_KEY
                            ),
                        },
                    )
                except Exception:
                    _invalidate_advisory_lock_connection(connection)
                    logger.warning(
                        'Failed to explicitly release the EOD admission '
                        'lock; discarded the dedicated connection.',
                        exc_info=True,
                    )


def load_recent_daily_price_trade_dates(
    *,
    end_date: str | date,
    limit: int,
) -> list[str]:
    if limit <= 0:
        return []

    normalized_end_date = _normalize_trade_date(end_date)
    with session_scope() as session:
        rows = session.execute(
            select(DailyPriceBar.trade_date)
            .where(DailyPriceBar.trade_date <= normalized_end_date)
            .group_by(DailyPriceBar.trade_date)
            .order_by(DailyPriceBar.trade_date.desc())
            .limit(limit)
        ).all()

    return [row.trade_date.isoformat() for row in reversed(rows)]


def count_daily_price_bars_for_date(trade_date: str | date) -> int:
    with session_scope() as session:
        return int(
            session.execute(
                select(func.count())
                .select_from(DailyPriceBar)
                .where(DailyPriceBar.trade_date == _normalize_trade_date(trade_date))
            ).scalar_one()
        )


def load_latest_available_daily_price_trade_date() -> str | None:
    with session_scope() as session:
        value = session.execute(select(func.max(DailyPriceBar.trade_date))).scalar_one()
        return value.isoformat() if value else None


def load_latest_available_daily_technical_snapshot_date() -> str | None:
    with session_scope() as session:
        value = session.execute(select(func.max(DailyTechnicalSnapshot.market_date))).scalar_one()
        return value.isoformat() if value else None


def load_latest_available_daily_action_summary_date() -> str | None:
    with session_scope() as session:
        value = session.execute(select(func.max(DailyActionSummary.market_date))).scalar_one()
        return value.isoformat() if value else None


def count_live_symbols() -> int:
    with session_scope() as session:
        return int(
            session.execute(
                select(func.count(Symbol.id))
                .select_from(Symbol)
                .where(Symbol.is_active.is_(True))
            ).scalar_one()
        )


def count_daily_price_bars_for_live_symbols(trade_date: str | date) -> int:
    with session_scope() as session:
        return int(
            session.execute(
                select(func.count(func.distinct(DailyPriceBar.symbol_id)))
                .select_from(DailyPriceBar)
                .join(Symbol, Symbol.id == DailyPriceBar.symbol_id)
                .where(DailyPriceBar.trade_date == _normalize_trade_date(trade_date))
                .where(Symbol.is_active.is_(True))
            ).scalar_one()
        )


def count_daily_price_contexts_for_live_symbols(market_date: str | date) -> int:
    with session_scope() as session:
        return int(
            session.execute(
                select(func.count(func.distinct(DailyPriceContext.symbol_id)))
                .select_from(DailyPriceContext)
                .join(Symbol, Symbol.id == DailyPriceContext.symbol_id)
                .where(DailyPriceContext.market_date == _normalize_trade_date(market_date))
                .where(Symbol.is_active.is_(True))
            ).scalar_one()
        )


def count_daily_technical_snapshots_for_live_symbols(market_date: str | date) -> int:
    with session_scope() as session:
        return int(
            session.execute(
                select(func.count(func.distinct(DailyTechnicalSnapshot.symbol_id)))
                .select_from(DailyTechnicalSnapshot)
                .join(Symbol, Symbol.id == DailyTechnicalSnapshot.symbol_id)
                .where(DailyTechnicalSnapshot.market_date == _normalize_trade_date(market_date))
                .where(Symbol.is_active.is_(True))
            ).scalar_one()
        )


def count_daily_action_summaries_for_live_symbols(market_date: str | date) -> int:
    with session_scope() as session:
        return int(
            session.execute(
                select(func.count(func.distinct(DailyActionSummary.symbol_id)))
                .select_from(DailyActionSummary)
                .join(Symbol, Symbol.id == DailyActionSummary.symbol_id)
                .where(DailyActionSummary.market_date == _normalize_trade_date(market_date))
                .where(Symbol.is_active.is_(True))
            ).scalar_one()
        )
