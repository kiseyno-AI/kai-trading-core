from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from enum import StrEnum
from time import monotonic

from app.core.settings import settings
from app.eod.daily_pipeline_outcomes import daily_pipeline_outcome_is_satisfied
from app.eod.pykrx_backfill import DEFAULT_MARKETS, PYKRX_BACKFILL_SERVICE
from app.eod.pykrx_pipeline_support import (
    build_daily_skip_result,
    compact_daily_pipeline_result,
)
from app.market.clock import KST, async_get_market_state
from app.market.session import async_previous_krx_trading_date
from app.repositories.eod_run_repository import (
    load_active_auto_eod_recovery_admission,
    load_completed_preopen_numeric_recovery_target,
    load_latest_eod_collection_run,
    load_oldest_outstanding_auto_eod_recovery_target,
)

logger = logging.getLogger(__name__)

_INCOMPLETE_UNIVERSE_ERROR_PREFIX = (
    'PyKRX universe snapshot is incomplete for requested markets:'
)
_INCOMPLETE_UNIVERSE_RETRY_BASE_MINUTES = 30
_INCOMPLETE_UNIVERSE_RETRY_MAX_MINUTES = 240
_RECOVERY_WINDOW_SESSION_COUNT = 5
_HISTORICAL_RECOVERY_RETRY_SECONDS = 30 * 60
_RECOVERY_IN_PROGRESS_REASONS = frozenset(
    {
        'already_running',
        'followup_recovery_already_running',
        'overlapping_run_already_active',
        'pipeline_run_ownership_lost',
        'stale_run_requires_explicit_reconciliation',
    }
)


class RecoveryOnlyScheduleDisposition(StrEnum):
    """Recovery scheduling outcome, independent of execution authority."""

    NO_DEBT = 'no_debt'
    DUE_STARTED = 'due_started'
    DUE_BLOCKED = 'due_blocked'
    UNKNOWN = 'unknown'


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


def _scheduled_pipeline_result_status(result: dict) -> str:
    raw_status = str(result.get('status') or '').strip().lower()
    normalized_status = {
        'completed_with_errors': 'partial',
        'warning': 'partial',
        'recovered': 'completed',
        'ok': 'completed',
    }.get(raw_status, raw_status)
    if normalized_status in {
        'completed',
        'partial',
        'failed',
        'blocked',
        'waiting',
        'interrupted',
        'abandoned',
    }:
        return normalized_status
    existing_run = result.get('existing_run')
    if (
        result.get('reason') == 'already_completed'
        and isinstance(existing_run, dict)
        and str(existing_run.get('status') or '').strip().lower()
        == 'completed'
    ):
        return 'completed'
    return 'completed' if result.get('triggered') else 'skipped'


def _historical_recovery_stalled(result: dict) -> bool:
    if (
        result.get('status') in {'running', 'queued'}
        or result.get('reason') in _RECOVERY_IN_PROGRESS_REASONS
    ):
        return False
    # Idempotent success can still leave the same historical candidate at the
    # head of the queue. Give the latest session a turn before checking again.
    if result.get('triggered') is False or not daily_pipeline_outcome_is_satisfied(result):
        return True

    recovery = result.get('followup_recovery') or {}
    convergence = recovery.get('state_convergence') or {}
    if convergence.get('updated') is False:
        return True

    # A full run's top-level status can describe only price collection.
    for key in (
        'fundamentals_followup',
        'piotroski_filter_followup',
        'factor_scoring_followup',
        'signal_feature_followup',
        'feedback_followup',
        'signal_decider_followup',
        'next_open_execution_plan_followup',
    ):
        followup = result.get(key) or {}
        if followup.get('status') in {
            'blocked', 'failed', 'waiting', 'interrupted', 'abandoned',
            'partial', 'completed_with_errors',
        } and not daily_pipeline_outcome_is_satisfied(followup):
            return True
    return False


def _parse_markets(raw: str | None) -> tuple[str, ...]:
    if not raw:
        return DEFAULT_MARKETS
    markets = tuple(item.strip().upper() for item in raw.split(',') if item.strip())
    return markets or DEFAULT_MARKETS


def _terminal_run_skip_reason(run: dict | None) -> str | None:
    if not isinstance(run, dict) or int(run.get('symbols_failed') or 0) != 0:
        return None
    status = str(run.get('status') or '').strip().lower()
    if status == 'completed':
        return 'already_completed'
    if status != 'completed_with_errors':
        return None
    metadata = (
        run.get('run_metadata')
        if isinstance(run.get('run_metadata'), dict)
        else {}
    )
    retry_symbols = {
        str(symbol).strip()
        for key in (
            'failed_symbols',
            'unattempted_symbols',
            'price_retry_symbols',
            'downstream_retry_symbols',
            'inherited_downstream_retry_symbols',
        )
        for symbol in (metadata.get(key) or [])
        if str(symbol).strip()
    }
    return 'already_completed_with_errors' if not retry_symbols else None


async def _oldest_recovery_window_date(latest_session_date: str) -> str:
    oldest_session_date = date.fromisoformat(latest_session_date)
    for _ in range(_RECOVERY_WINDOW_SESSION_COUNT - 1):
        previous_session_date = await async_previous_krx_trading_date(
            oldest_session_date,
            allow_fallback=True,
        )
        if previous_session_date is None:
            break
        oldest_session_date = previous_session_date
    return oldest_session_date.isoformat()


@dataclass
class AutoPykrxEODState:
    enabled: bool = settings.eod_auto_pykrx_enabled
    active_task: bool = False
    last_market_state: str | None = None
    last_market_date: str | None = None
    last_checked_at: str | None = None
    last_started_at: str | None = None
    last_completed_at: str | None = None
    last_status: str = 'idle'
    last_reason: str | None = None
    last_result: dict | None = None
    preflight_failure_market_date: str | None = None
    preflight_failure_markets: tuple[str, ...] = ()
    preflight_failure_count: int = 0
    preflight_retry_not_before: datetime | None = None

    def snapshot(self) -> dict:
        return {
            'enabled': self.enabled,
            'active_task': self.active_task,
            'last_market_state': self.last_market_state,
            'last_market_date': self.last_market_date,
            'last_checked_at': self.last_checked_at,
            'last_started_at': self.last_started_at,
            'last_completed_at': self.last_completed_at,
            'last_status': self.last_status,
            'last_reason': self.last_reason,
            'last_result': compact_daily_pipeline_result(self.last_result),
            'preflight_failure_market_date': self.preflight_failure_market_date,
            'preflight_failure_markets': list(self.preflight_failure_markets),
            'preflight_failure_count': self.preflight_failure_count,
            'preflight_retry_not_before': (
                self.preflight_retry_not_before.isoformat()
                if self.preflight_retry_not_before is not None
                else None
            ),
        }


class AutoPykrxEODScheduler:
    def __init__(self) -> None:
        self._task: asyncio.Task | None = None
        self._state = AutoPykrxEODState()
        self._historical_deferral: tuple[str, float] | None = None

    @property
    def state(self) -> AutoPykrxEODState:
        return self._state

    def snapshot(self) -> dict:
        self._state.enabled = settings.eod_auto_pykrx_enabled
        return self._state.snapshot()

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        self._state.active_task = False

    async def schedule_daily_pipeline_if_due(
        self,
        *,
        expected_market_state: str | None = None,
    ) -> None:
        await self._schedule_pipeline_if_due(
            expected_market_state=expected_market_state,
            recovery_only=False,
        )

    async def schedule_recovery_if_due(
        self,
        *,
        expected_market_state: str,
    ) -> RecoveryOnlyScheduleDisposition:
        """Inspect older debt without starting pipeline work during live sessions."""

        disposition = await self._schedule_pipeline_if_due(
            expected_market_state=expected_market_state,
            recovery_only=True,
        )
        return (
            disposition
            if isinstance(
                disposition,
                RecoveryOnlyScheduleDisposition,
            )
            else RecoveryOnlyScheduleDisposition.UNKNOWN
        )

    async def _schedule_pipeline_if_due(
        self,
        *,
        expected_market_state: str | None,
        recovery_only: bool,
    ) -> RecoveryOnlyScheduleDisposition | None:
        self._state.enabled = settings.eod_auto_pykrx_enabled
        market = await async_get_market_state()
        self._state.last_checked_at = _utcnow()
        self._state.last_market_state = market.state
        current_market_date = market.server_time[:10]
        self._state.last_market_date = current_market_date

        if expected_market_state is not None and market.state != expected_market_state:
            self._state.last_status = 'idle'
            self._state.last_reason = (
                f'market_state_changed:{expected_market_state}->{market.state}'
            )
            return (
                RecoveryOnlyScheduleDisposition.UNKNOWN
                if recovery_only
                else None
            )

        if not settings.eod_auto_pykrx_enabled and not recovery_only:
            self._state.last_status = 'disabled'
            self._state.last_reason = 'disabled_by_config'
            return None

        if self._task and not self._task.done():
            self._state.active_task = True
            self._state.last_status = 'running'
            return (
                RecoveryOnlyScheduleDisposition.DUE_BLOCKED
                if recovery_only
                else None
            )

        if self._task and self._task.done():
            try:
                self._task.result()
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                logger.exception('Automatic pykrx EOD task finished with error: %s', exc)
            self._task = None
            self._state.active_task = False

        previous_session_date = None
        uncollected_previous_session = None
        historical_classifications = ()
        current_source_terminal_ready = None
        try:
            recovery_window_latest_date = (
                current_market_date
                if market.is_trading_day
                else market.latest_valid_trading_date or current_market_date
            )
            defer_history = (
                not recovery_only
                and market.state in {'CLOSED', 'WEEKEND', 'HOLIDAY'}
                and self._historical_deferral is not None
                and self._historical_deferral[0] == recovery_window_latest_date
                and monotonic() < self._historical_deferral[1]
            )
            if defer_history:
                recovery_window_start_date = recovery_window_latest_date
            else:
                recovery_window_start_date = await _oldest_recovery_window_date(
                    recovery_window_latest_date
                )
            recovery_target = await asyncio.to_thread(
                load_oldest_outstanding_auto_eod_recovery_target,
                on_or_after=recovery_window_start_date,
                on_or_before=recovery_window_latest_date,
                numeric_only=True,
            )
            if (
                recovery_only and market.state in {'PREOPEN', 'OPEN'}
                and settings.eod_auto_pykrx_expired_current_only_admission_enabled
            ):
                source_date = await async_previous_krx_trading_date(
                    date.fromisoformat(current_market_date), allow_fallback=False,
                )
                source_run = await asyncio.to_thread(
                    load_latest_eod_collection_run, market='KRX',
                    trade_date=source_date.isoformat(), source='pykrx',
                    automatic_only=True,
                ) if source_date is not None else None
                admission = await asyncio.to_thread(
                    load_active_auto_eod_recovery_admission,
                    on_or_after=recovery_window_start_date, on_or_before=current_market_date,
                    numeric_only=True,
                    allow_expired_current_only_debt=True, target_trade_date=current_market_date,
                    source_market_date=source_date, source_eod_run_id=(source_run or {}).get('id'),
                )
                recovery_target = admission.target
                historical_classifications = admission.historical_classifications
                current_source_terminal_ready = admission.current_source_terminal_ready
                self._state.last_result = {
                    'triggered': False,
                    'reason': 'current_session_recovery_admission_inspected',
                    'historical_debt_admission': {
                        'classification_count': len(admission.historical_classifications),
                        'classifications': list(admission.historical_classifications),
                        'current_source_terminal_ready': current_source_terminal_ready,
                    },
                }
            if recovery_only and market.state == 'PREOPEN':
                previous_session_date = await async_previous_krx_trading_date(
                    date.fromisoformat(current_market_date),
                    allow_fallback=True,
                )
                if previous_session_date is None:
                    self._state.last_status = 'blocked'
                    self._state.last_reason = 'previous_session_calendar_unavailable'
                    return RecoveryOnlyScheduleDisposition.UNKNOWN
                if (
                    recovery_target is None
                    or recovery_target.trade_date != previous_session_date.isoformat()
                ):
                    previous_date = previous_session_date.isoformat()
                    previous_target = await asyncio.to_thread(
                        load_oldest_outstanding_auto_eod_recovery_target,
                        on_or_after=previous_date,
                        on_or_before=previous_date,
                        numeric_only=True,
                    )
                    if previous_target is not None:
                        recovery_target = previous_target
                    else:
                        previous_run = await asyncio.to_thread(
                            load_latest_eod_collection_run,
                            market='KRX',
                            trade_date=previous_date,
                            source='pykrx',
                            **(
                                {'automatic_only': True}
                                if settings.eod_auto_pykrx_expired_current_only_admission_enabled else {}
                            ),
                        )
                        previous_metadata = (previous_run or {}).get('run_metadata') or {}
                        previous_total = int((previous_run or {}).get('symbols_total') or 0)
                        previous_complete = (
                            previous_metadata.get('mode') == 'daily_auto'
                            and str(previous_run.get('trigger') or '').startswith('auto_')
                            and previous_total > 0
                            and int(previous_run.get('symbols_succeeded') or 0) == previous_total
                            and _terminal_run_skip_reason(previous_run) is not None
                        )
                        if not previous_complete:
                            recovery_target = None
                            uncollected_previous_session = previous_date
                        elif (
                            market.is_trading_day and previous_date < current_market_date
                            and getattr(market, 'is_open', None) is not True
                        ):
                            preopen_target = await asyncio.to_thread(
                                load_completed_preopen_numeric_recovery_target,
                                trade_date=previous_session_date,
                                eod_run=previous_run,
                            )
                            if preopen_target is not None:
                                recovery_target = preopen_target
        except Exception as exc:
            logger.exception('Could not inspect automatic EOD recovery state: %s', exc)
            self._state.last_status = 'blocked'
            self._state.last_reason = 'recovery_state_unavailable'
            return (
                RecoveryOnlyScheduleDisposition.UNKNOWN
                if recovery_only
                else None
            )

        recovery_market_date = (
            recovery_target.trade_date
            if recovery_target is not None
            else uncollected_previous_session
        )
        older_recovery_due = (
            recovery_market_date is not None
            and recovery_market_date < current_market_date
        )
        previous_session_preopen_recovery_due = False
        if recovery_only:
            if not older_recovery_due:
                if current_source_terminal_ready is False:
                    self._state.last_status = 'blocked'
                    self._state.last_reason = 'current_source_terminal_authority_unavailable'
                    return RecoveryOnlyScheduleDisposition.DUE_BLOCKED
                self._clear_preflight_backoff()
                self._state.last_status = 'idle'
                self._state.last_reason = (
                    'no_active_recovery_debt' if historical_classifications
                    else 'no_older_recovery_debt'
                )
                return RecoveryOnlyScheduleDisposition.NO_DEBT
            if market.state == 'PREOPEN':
                previous_session_preopen_recovery_due = bool(
                    previous_session_date is not None
                    and recovery_market_date
                    == previous_session_date.isoformat()
                )
            if not previous_session_preopen_recovery_due:
                self._state.last_market_date = recovery_market_date
                self._state.last_status = 'blocked'
                self._state.last_reason = 'older_recovery_debt_pending'
                return RecoveryOnlyScheduleDisposition.DUE_BLOCKED
        if market.state in {'PREOPEN', 'OPEN'} and not (
            recovery_only and previous_session_preopen_recovery_due
        ):
            self._state.last_status = 'idle'
            self._state.last_reason = f'market_not_closed:{market.state}'
            return None
        if recovery_market_date is not None:
            target_market_date = recovery_market_date
        elif market.state == 'CLOSED':
            target_market_date = current_market_date
        elif market.state in {'WEEKEND', 'HOLIDAY'}:
            target_market_date = market.latest_valid_trading_date
        else:
            target_market_date = None
        self._state.last_market_date = target_market_date or current_market_date

        if (
            recovery_target is None
            and target_market_date is not None
            and market.state in {'WEEKEND', 'HOLIDAY'}
        ):
            try:
                latest_terminal_run = await asyncio.to_thread(
                    load_latest_eod_collection_run,
                    market='KRX',
                    trade_date=target_market_date,
                    source='pykrx',
                )
            except Exception as exc:
                logger.exception(
                    'Could not inspect terminal EOD proof for %s: %s',
                    target_market_date,
                    exc,
                )
                self._state.last_status = 'blocked'
                self._state.last_reason = 'terminal_state_unavailable'
                return None
            terminal_skip_reason = _terminal_run_skip_reason(
                latest_terminal_run
            )
            if terminal_skip_reason is not None:
                result = build_daily_skip_result(
                    reason=terminal_skip_reason,
                    market_date=target_market_date,
                    latest_available_trade_date=target_market_date,
                    existing_run=latest_terminal_run,
                )
                self._clear_preflight_backoff()
                self._state.last_result = compact_daily_pipeline_result(result)
                self._state.last_status = (
                    'completed'
                    if terminal_skip_reason == 'already_completed'
                    else 'partial'
                )
                self._state.last_reason = terminal_skip_reason
                return None
            if defer_history:
                # A stalled older target does not authorize a fresh whole-day
                # collection or agent run for an unproven weekend fallback.
                self._state.last_status = 'idle'
                self._state.last_reason = 'no_latest_recovery_target'
                return None

        configured_markets = _parse_markets(settings.eod_auto_pykrx_markets)
        same_preflight_failure = (
            self._state.preflight_failure_market_date == target_market_date
            and self._state.preflight_failure_markets == configured_markets
        )
        if (
            same_preflight_failure
            and self._state.preflight_retry_not_before is not None
            and datetime.now(timezone.utc) < self._state.preflight_retry_not_before
        ):
            self._state.last_status = 'blocked'
            self._state.last_reason = 'incomplete_universe_preflight_backoff'
            return (
                RecoveryOnlyScheduleDisposition.DUE_BLOCKED
                if recovery_only
                else None
            )
        if self._state.preflight_failure_market_date is not None and not same_preflight_failure:
            self._clear_preflight_backoff()

        if not older_recovery_due and market.state not in {'CLOSED', 'WEEKEND', 'HOLIDAY'}:
            self._state.last_status = 'idle'
            self._state.last_reason = f'market_not_closed:{market.state}'
            return None

        if target_market_date is None:
            self._state.last_status = 'idle'
            self._state.last_reason = 'missing_latest_valid_trading_date'
            return None

        if market.state == 'CLOSED' and not market.session_close_at:
            self._state.last_status = 'idle'
            self._state.last_reason = 'missing_session_close'
            return None

        if market.state == 'CLOSED':
            close_at = datetime.fromisoformat(market.session_close_at)
            eligible_at = close_at + timedelta(
                minutes=settings.eod_auto_pykrx_after_close_minutes
            )
            if datetime.now(KST) < eligible_at:
                self._state.last_status = 'idle'
                self._state.last_reason = f'waiting_until:{eligible_at.isoformat()}'
                return (
                    RecoveryOnlyScheduleDisposition.DUE_BLOCKED
                    if recovery_only
                    else None
                )

        if expected_market_state is not None:
            latest_market = await async_get_market_state()
            self._state.last_market_state = latest_market.state
            self._state.last_checked_at = _utcnow()
            if latest_market.state != expected_market_state:
                self._state.last_status = 'idle'
                self._state.last_reason = (
                    f'market_state_changed:{expected_market_state}'
                    f'->{latest_market.state}'
                )
                return (
                    RecoveryOnlyScheduleDisposition.DUE_BLOCKED
                    if recovery_only
                    else None
                )

        self._state.active_task = True
        self._state.last_started_at = _utcnow()
        self._state.last_status = 'running'
        self._state.last_reason = (
            'scheduled_recovery' if recovery_market_date is not None else 'scheduled'
        )
        self._task = asyncio.create_task(
            self._run_scheduled_daily_pipeline(
                target_market_date,
                markets=configured_markets,
                **(
                    {'point_in_time_recovery': True}
                    if recovery_market_date is not None
                    and date.fromisoformat(target_market_date)
                    < date.fromisoformat(current_market_date)
                    else {}
                ),
                **(
                    {'recovery_eod_run_id': recovery_target.eod_run_id}
                    if recovery_target is not None
                    else {}
                ),
                **(
                    {'fallback_market_date': recovery_window_latest_date}
                    if older_recovery_due and not recovery_only
                    and target_market_date < recovery_window_latest_date
                    else {}
                ),
            ),
            name='auto-pykrx-eod',
        )
        return (
            RecoveryOnlyScheduleDisposition.DUE_STARTED
            if recovery_only
            else None
        )

    async def _run_scheduled_daily_pipeline(
        self,
        market_date: str,
        *,
        markets: tuple[str, ...] | None = None,
        point_in_time_recovery: bool = False,
        recovery_eod_run_id: int | None = None,
        fallback_market_date: str | None = None,
    ) -> None:
        resolved_markets = markets or _parse_markets(settings.eod_auto_pykrx_markets)
        try:
            run_kwargs = {
                'market_date': market_date,
                'markets': resolved_markets,
                'trigger': 'auto_close_scheduler',
                'refresh_universe': settings.eod_auto_pykrx_refresh_universe,
            }
            if point_in_time_recovery:
                run_kwargs['point_in_time_recovery'] = True
            if recovery_eod_run_id is not None:
                run_kwargs['recovery_eod_run_id'] = recovery_eod_run_id
            result = await asyncio.to_thread(
                PYKRX_BACKFILL_SERVICE.run_daily_pipeline_if_due,
                **run_kwargs,
            )
            self._clear_preflight_backoff()
            self._state.last_result = compact_daily_pipeline_result(result)
            self._state.last_status = _scheduled_pipeline_result_status(result)
            self._state.last_reason = result.get('reason') or result.get('status')
            if fallback_market_date is not None and _historical_recovery_stalled(result):
                self._defer_history(fallback_market_date)
        except Exception as exc:
            logger.exception('Automatic pykrx EOD scheduler failed for %s: %s', market_date, exc)
            if fallback_market_date is not None:
                self._defer_history(fallback_market_date)
            error_message = str(exc)
            if error_message.startswith(_INCOMPLETE_UNIVERSE_ERROR_PREFIX):
                same_failure_scope = (
                    self._state.preflight_failure_market_date == market_date
                    and self._state.preflight_failure_markets == resolved_markets
                )
                failure_count = self._state.preflight_failure_count + 1 if same_failure_scope else 1
                retry_minutes = min(
                    _INCOMPLETE_UNIVERSE_RETRY_BASE_MINUTES
                    * (2 ** min(max(failure_count - 1, 0), 3)),
                    _INCOMPLETE_UNIVERSE_RETRY_MAX_MINUTES,
                )
                self._state.preflight_failure_market_date = market_date
                self._state.preflight_failure_markets = resolved_markets
                self._state.preflight_failure_count = failure_count
                self._state.preflight_retry_not_before = (
                    datetime.now(timezone.utc) + timedelta(minutes=retry_minutes)
                )
                self._state.last_result = {
                    'status': 'blocked',
                    'reason': 'incomplete_universe_preflight_backoff',
                    'error': error_message,
                    'markets': list(resolved_markets),
                    'failure_count': failure_count,
                    'retry_not_before': self._state.preflight_retry_not_before.isoformat(),
                }
                self._state.last_status = 'blocked'
                self._state.last_reason = 'incomplete_universe_preflight_backoff'
            else:
                self._state.last_result = None
                self._state.last_status = 'failed'
                self._state.last_reason = error_message
        finally:
            self._state.active_task = False
            self._state.last_completed_at = _utcnow()

    def _defer_history(self, latest_session: str) -> None:
        self._historical_deferral = (
            latest_session, monotonic() + _HISTORICAL_RECOVERY_RETRY_SECONDS,
        )

    def _clear_preflight_backoff(self) -> None:
        self._state.preflight_failure_market_date = None
        self._state.preflight_failure_markets = ()
        self._state.preflight_failure_count = 0
        self._state.preflight_retry_not_before = None


auto_pykrx_eod_scheduler = AutoPykrxEODScheduler()
