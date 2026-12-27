from __future__ import annotations

import asyncio
import logging
from contextlib import suppress
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

from app.agent_context.session_cleanup_service import (
    agent_feedback_session_cleanup_service,
)
from app.core.settings import settings
from app.eod.auto_pykrx import auto_pykrx_eod_scheduler
from app.eod.data_gap_fill import market_allows_gap_fill
from app.eod.historical_recovery import run_gap_fill_worker
from app.eod.master import refresh_master_if_due
from app.market.clock import async_get_market_state
from app.market.snapshot import market_snapshot_service
from app.orders.exec_integration import signal_decider_exec_integration_service
from app.orders.intraday_auto_sell import signal_decider_intraday_auto_sell_service
from app.orders.next_open_execution import signal_decider_next_open_execution_service
from app.orders.portfolio_equity_history import capture_daily_equity
from app.orders.portfolio_summary_service import portfolio_summary_service
from app.orders.reconciliation import trading_order_reconciliation_service
from app.market_news.service import market_news_service
from app.external_news.session_capture import capture_day, capture_stock_news
from app.signals.overtime_ranking_capture import capture_overtime_rankings_if_due

logger = logging.getLogger(__name__)
PREOPEN_EXEC_DISPATCH_TIME_KST = time(8, 0)
BACKGROUND_RUNNER_STEP_TIMEOUT_SECONDS = 45
NEXT_OPEN_PLAN_REFRESH_TIMEOUT_SECONDS = 120
BACKGROUND_RUNNER_TIMEOUT_COOLDOWN_SECONDS = 600
MARKET_SNAPSHOT_OPEN_DRIVE_START_KST = time(8, 50)
MARKET_SNAPSHOT_OPEN_DRIVE_END_EXCLUSIVE_KST = time(15, 31)
NEXT_OPEN_PLAN_REFRESH_SINGLE_FLIGHT_KEY = 'signal_decider_next_open_execution_refresh_plan_if_due'
OPEN_EXEC_DISPATCH_SINGLE_FLIGHT_KEY = 'signal_decider_exec_dispatch_open_plan'
RECOVERY_INSPECTION_SINGLE_FLIGHT_KEY = 'auto_pykrx_schedule_recovery_if_due'
DAILY_PIPELINE_SCHEDULE_SINGLE_FLIGHT_KEY = 'auto_pykrx_schedule_daily_pipeline_if_due'
BUY_AUTHORITY_REVOCATION_CONSECUTIVE_FAILURE_THRESHOLD = 3
GAP_FILL_STEP = 'data_gap_fill_if_due'
DAILY_COVERAGE_AUDIT_STEP = 'daily_coverage_audit'
DAILY_COVERAGE_AUDIT_MIN_INTERVAL = timedelta(hours=1)
# CLOSED is excluded: the daily pipeline normally runs then, and a table that is
# still being written would be reported as incomplete.
DAILY_COVERAGE_AUDIT_MARKET_STATES = frozenset(
    {'PREOPEN', 'OPEN', 'WEEKEND', 'HOLIDAY'}
)
DAILY_BAR_RECONCILIATION_STEP = 'daily_bar_reconciliation'
# The job is a cheap no-op once a session is settled; this only spaces out retries
# when the KIS reference could not be read.
DAILY_BAR_RECONCILIATION_MIN_INTERVAL = timedelta(minutes=30)
AGENT_IMPROVEMENT_LOOP_STEP = 'agent_improvement_loop'
AGENT_IMPROVEMENT_LOOP_CHECK_INTERVAL = timedelta(hours=1)
MONITOR_LEARNING_STEP = 'monitor_learning'
MONITOR_LEARNING_CHECK_INTERVAL = timedelta(hours=1)
SEOUL_TZ = ZoneInfo('Asia/Seoul')


class _StepDeferred(RuntimeError):
    """Abort the tick without counting a worker that did not start."""


class _StepStalled(RuntimeError):
    def __init__(self, key: str) -> None:
        super().__init__(f'blocking step stalled past cooldown: {key}')
        self.key = key


class _BlockingStepTimeout(RuntimeError):
    def __init__(self, name: str, worker: asyncio.Task) -> None:
        super().__init__(f'blocking step timed out: {name}')
        self.worker = worker


def is_preopen_exec_dispatch_due(market: object) -> bool:
    if getattr(market, 'state', None) != 'PREOPEN' or not bool(getattr(market, 'is_trading_day', False)):
        return False
    server_time = getattr(market, 'server_time', None)
    if not server_time:
        return False
    try:
        parsed = datetime.fromisoformat(str(server_time))
    except ValueError:
        return False
    return parsed.time() >= PREOPEN_EXEC_DISPATCH_TIME_KST


class EODBackgroundRunner:
    def __init__(self, interval_seconds: int = 60) -> None:
        self.interval_seconds = interval_seconds
        self._task: asyncio.Task | None = None
        self._market_authority_task: asyncio.Task | None = None
        self._market_authority_tick: dict | None = None
        self._running = False
        self._step_timeout_cooldowns: dict[str, datetime] = {}
        self._blocking_step_tasks: dict[str, asyncio.Task] = {}
        self._async_step_tasks: dict[str, asyncio.Task] = {}
        self._gap_fill_retry_after = 0.0
        self._last_open_drive_market_snapshot_refresh_at: datetime | None = None
        self._buy_authority_critical_failures: dict[str, int] = {}
        self._started_at: datetime | None = None
        self._stopped_at: datetime | None = None
        self._last_tick_started_at: datetime | None = None
        self._last_tick_completed_at: datetime | None = None
        self._last_tick_succeeded_at: datetime | None = None
        self._last_tick_error: dict[str, str] | None = None
        self._tick_count = 0
        self._last_daily_coverage_audit_at: datetime | None = None
        self._daily_coverage: dict | None = None
        self._last_daily_coverage_alert_key: tuple | None = None
        self._last_daily_bar_reconciliation_at: datetime | None = None
        self._daily_bar_reconciliation: dict | None = None
        self._last_agent_improvement_check_at: datetime | None = None
        self._last_monitor_learning_check_at: datetime | None = None
        self._last_portfolio_equity_date: str | None = None
        self._last_stock_news_check: datetime | None = None

    def snapshot(self, *, now: datetime | None = None) -> dict:
        current = now or datetime.now(timezone.utc)
        if current.tzinfo is None or current.utcoffset() is None:
            raise ValueError('runner snapshot timestamp must be timezone-aware')
        heartbeat_at = (
            self._last_tick_completed_at
            or self._last_tick_started_at
            or self._started_at
        )
        heartbeat_age_seconds = (
            max(int((current - heartbeat_at).total_seconds()), 0)
            if heartbeat_at is not None
            else None
        )
        stale_after_seconds = max(int(self.interval_seconds) * 3, 180)
        is_stale = bool(
            self._running
            and heartbeat_age_seconds is not None
            and heartbeat_age_seconds > stale_after_seconds
        )
        enabled = bool(
            settings.background_runner_enabled
            or settings.eod_auto_pykrx_enabled
        )
        if not enabled:
            status = 'disabled'
        elif is_stale:
            status = 'stale'
        elif self._running:
            status = 'degraded' if self._last_tick_error else 'running'
        else:
            status = 'stopped'
        return {
            'enabled': enabled,
            'runtime_background_enabled': settings.background_runner_enabled,
            'daily_pipeline_enabled': settings.eod_auto_pykrx_enabled,
            'status': status,
            'running': self._running,
            'daily_coverage': (
                dict(self._daily_coverage)
                if self._daily_coverage is not None
                else None
            ),
            'daily_bar_reconciliation': (
                dict(self._daily_bar_reconciliation)
                if self._daily_bar_reconciliation is not None
                else None
            ),
            'task_alive': bool(self._task is not None and not self._task.done()),
            'market_authority': {
                'enabled': settings.background_runner_enabled,
                'task_alive': bool(
                    self._market_authority_task is not None
                    and not self._market_authority_task.done()
                ),
                'interval_seconds': settings.market_snapshot_open_drive_refresh_interval_seconds,
                'last_tick': dict(self._market_authority_tick) if self._market_authority_tick else None,
            },
            'interval_seconds': self.interval_seconds,
            'started_at': self._started_at.isoformat() if self._started_at else None,
            'stopped_at': self._stopped_at.isoformat() if self._stopped_at else None,
            'heartbeat_at': heartbeat_at.isoformat() if heartbeat_at else None,
            'last_tick': {
                'count': self._tick_count,
                'started_at': (
                    self._last_tick_started_at.isoformat()
                    if self._last_tick_started_at
                    else None
                ),
                'completed_at': (
                    self._last_tick_completed_at.isoformat()
                    if self._last_tick_completed_at
                    else None
                ),
                'succeeded_at': (
                    self._last_tick_succeeded_at.isoformat()
                    if self._last_tick_succeeded_at
                    else None
                ),
                'error': self._last_tick_error,
            },
            'staleness': {
                'age_seconds': heartbeat_age_seconds,
                'stale_after_seconds': stale_after_seconds,
                'is_stale': is_stale,
            },
            'in_flight': {
                'blocking_steps': sorted(
                    name
                    for name, task in self._blocking_step_tasks.items()
                    if not task.done()
                ),
                'async_steps': sorted(
                    name
                    for name, task in self._async_step_tasks.items()
                    if not task.done()
                ),
            },
            'timeout_cooldowns': {
                name: expires_at.isoformat()
                for name, expires_at in sorted(self._step_timeout_cooldowns.items())
                if expires_at > current
            },
        }

    @staticmethod
    def _open_drive_market_time(market: object) -> datetime | None:
        if (
            str(getattr(market, 'market', '') or '').strip().upper() != 'KRX'
            or str(getattr(market, 'state', '') or '').strip().upper()
            not in {'PREOPEN', 'OPEN'}
            or not bool(getattr(market, 'is_trading_day', False))
        ):
            return None
        server_time = getattr(market, 'server_time', None)
        if not server_time:
            return None
        try:
            parsed = datetime.fromisoformat(str(server_time).replace('Z', '+00:00'))
        except ValueError:
            return None
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return None
        current = parsed.astimezone(SEOUL_TZ)
        local_time = current.time().replace(tzinfo=None)
        if not (
            MARKET_SNAPSHOT_OPEN_DRIVE_START_KST
            <= local_time
            < MARKET_SNAPSHOT_OPEN_DRIVE_END_EXCLUSIVE_KST
        ):
            return None
        return current

    def _next_poll_interval_seconds(self, market: object | None) -> int:
        return self.interval_seconds

    def _claim_market_snapshot_open_drive_refresh(self, market: object) -> bool:
        current = self._open_drive_market_time(market)
        if current is None:
            return False

        interval_seconds = settings.market_snapshot_investor_flow_refresh_interval_seconds
        window_start = current.replace(hour=8, minute=50, second=0, microsecond=0)
        elapsed_seconds = int((current - window_start).total_seconds())
        bucket_started_at = window_start + timedelta(
            seconds=(elapsed_seconds // interval_seconds) * interval_seconds
        )
        previous_bucket = self._last_open_drive_market_snapshot_refresh_at
        if (
            previous_bucket is not None
            and previous_bucket.date() == current.date()
            and bucket_started_at <= previous_bucket
        ):
            return False
        self._last_open_drive_market_snapshot_refresh_at = bucket_started_at
        return True

    def _step_in_timeout_cooldown(self, name: str) -> bool:
        cooldown_until = self._step_timeout_cooldowns.get(name)
        if cooldown_until is None:
            return False
        now = datetime.now(timezone.utc)
        if cooldown_until <= now:
            self._step_timeout_cooldowns.pop(name, None)
            return False
        logger.info(
            'Background runner skipping step during timeout cooldown: %s until %s',
            name,
            cooldown_until.isoformat(),
        )
        return True

    def _mark_step_timed_out(self, name: str) -> None:
        self._step_timeout_cooldowns[name] = datetime.now(timezone.utc) + timedelta(
            seconds=BACKGROUND_RUNNER_TIMEOUT_COOLDOWN_SECONDS
        )

    def _daily_coverage_audit_due(
        self,
        market: object | None,
        *,
        now: datetime | None = None,
    ) -> bool:
        if not settings.daily_coverage_audit_enabled or market is None:
            return False
        if getattr(market, 'state', None) not in DAILY_COVERAGE_AUDIT_MARKET_STATES:
            return False
        if auto_pykrx_eod_scheduler.state.active_task:
            return False
        current = now or datetime.now(timezone.utc)
        if (
            self._last_daily_coverage_audit_at is not None
            and current - self._last_daily_coverage_audit_at
            < DAILY_COVERAGE_AUDIT_MIN_INTERVAL
        ):
            return False
        return True

    def _audit_daily_coverage_sync(self, *, now: datetime | None = None) -> dict | None:
        """Audit the latest trading day (read-only) and remember/log the outcome."""

        from app.internal.daily_coverage_audit import (
            load_recent_trade_dates,
            run_audit,
        )

        dates = load_recent_trade_dates(1)
        if not dates:
            return None
        report = run_audit(dates)[0]
        checked_at = now or datetime.now(timezone.utc)
        problems = [
            {'table': row['key'], 'rows': row['count'], 'status': row['status']}
            for row in report['tables']
            if row['status'] != 'ok'
        ]
        self._daily_coverage = {
            'checked_at': checked_at.isoformat(),
            'market_date': report['market_date'],
            'status': report['status'],
            'price_bar_count': report['baseline_count'],
            'min_ratio': report['min_ratio'],
            'problem_tables': problems,
        }
        alert_key = (
            report['market_date'],
            tuple(sorted(item['table'] for item in problems)),
        )
        if report['status'] != 'ok' and alert_key != self._last_daily_coverage_alert_key:
            logger.warning(
                'Daily coverage audit: %s has incomplete derived tables '
                '(price_bars=%s): %s',
                report['market_date'],
                report['baseline_count'],
                ', '.join(
                    f"{item['table']}={item['rows']}({item['status']})"
                    for item in problems
                )
                or 'no price bars',
            )
        self._last_daily_coverage_alert_key = (
            alert_key if report['status'] != 'ok' else None
        )
        return self._daily_coverage

    async def _run_daily_coverage_audit(self) -> None:
        """Run the audit as a best-effort step that can never abort a tick."""

        self._last_daily_coverage_audit_at = datetime.now(timezone.utc)
        try:
            await self._run_blocking_step(
                DAILY_COVERAGE_AUDIT_STEP,
                self._audit_daily_coverage_sync,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning('Daily coverage audit failed: %s', exc)

    def _daily_bar_reconciliation_due(
        self,
        market: object | None,
        *,
        now: datetime | None = None,
    ) -> bool:
        # Same window as the coverage audit: never while the close pipeline may
        # still be writing the session's bars.
        if not settings.daily_bar_reconciliation_enabled or market is None:
            return False
        if getattr(market, 'state', None) not in DAILY_COVERAGE_AUDIT_MARKET_STATES:
            return False
        if auto_pykrx_eod_scheduler.state.active_task:
            return False
        current = now or datetime.now(timezone.utc)
        if (
            self._last_daily_bar_reconciliation_at is not None
            and current - self._last_daily_bar_reconciliation_at
            < DAILY_BAR_RECONCILIATION_MIN_INTERVAL
        ):
            return False
        return True

    def _reconcile_daily_bars_sync(self) -> dict | None:
        """Compare a sample of the latest finalized session's bars with KRX history."""

        from app.eod.daily_bar_reconciliation import run_if_due, summarize

        summary = summarize(run_if_due())
        if summary is not None:
            self._daily_bar_reconciliation = summary
        return summary

    def _start_daily_bar_reconciliation(self, *, now: datetime | None = None) -> None:
        # A few hundred rate-limited KIS reads outlast a blocking-step timeout, so this runs
        # in its own thread and never holds the tick.
        self._last_daily_bar_reconciliation_at = now or datetime.now(timezone.utc)
        self._start_background_thread_step(
            DAILY_BAR_RECONCILIATION_STEP,
            self._reconcile_daily_bars_sync,
        )

    def _agent_improvement_loop_due(self, *, now: datetime | None = None) -> bool:
        if not settings.agent_improvement_loop_enabled:
            return False
        current = now or datetime.now(timezone.utc)
        if (
            self._last_agent_improvement_check_at is not None
            and current - self._last_agent_improvement_check_at < AGENT_IMPROVEMENT_LOOP_CHECK_INTERVAL
        ):
            return False
        self._last_agent_improvement_check_at = current
        from app.analytics.improvement_loop_schedule import is_due

        return is_due(current)

    def _start_agent_improvement_loop(self) -> None:
        # Signal lab plus a Codex edit runs for many minutes: never hold the tick.
        from app.analytics.improvement_loop_schedule import run

        self._start_background_thread_step(AGENT_IMPROVEMENT_LOOP_STEP, run)

    def _start_monitor_learning_if_due(self, *, now: datetime | None = None) -> None:
        if not settings.monitor_learning_enabled:
            return
        current = now or datetime.now(timezone.utc)
        if (
            self._last_monitor_learning_check_at is not None
            and current - self._last_monitor_learning_check_at < MONITOR_LEARNING_CHECK_INTERVAL
        ):
            return
        from app.analytics.monitor_learning import run_due

        self._last_monitor_learning_check_at = current
        self._start_background_thread_step(MONITOR_LEARNING_STEP, run_due)

    async def start(self) -> None:
        if self._task and not self._task.done():
            return
        self._running = True
        self._started_at = datetime.now(timezone.utc)
        self._stopped_at = None
        self._task = asyncio.create_task(self._run_loop(), name='eod-background-runner')
        if settings.background_runner_enabled:
            self._market_authority_task = asyncio.create_task(
                self._run_market_authority_loop(), name='krx-market-buy-authority',
            )

    async def stop(self) -> None:
        self._running = False
        self._stopped_at = datetime.now(timezone.utc)
        if self._market_authority_task:
            self._market_authority_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._market_authority_task
            self._market_authority_task = None
        # Cancelling an asyncio.to_thread wrapper cannot stop its worker thread.
        # Keep the task registered until its callback observes real completion so
        # a same-process restart cannot launch a duplicate critical refresh.
        if self._task:
            self._task.cancel()
            with suppress(asyncio.CancelledError):
                await self._task
            self._task = None
        for name in (
            GAP_FILL_STEP,
            RECOVERY_INSPECTION_SINGLE_FLIGHT_KEY,
            DAILY_PIPELINE_SCHEDULE_SINGLE_FLIGHT_KEY,
        ):
            admission = self._async_step_tasks.get(name)
            if admission is not None and not admission.done():
                admission.cancel()
                with suppress(asyncio.CancelledError):
                    await admission
        await auto_pykrx_eod_scheduler.stop()

    async def _run_market_authority_loop(self) -> None:
        """Publish market changes without waiting for planning or daily work."""
        loop = asyncio.get_running_loop()
        while self._running:
            started = loop.time()
            tick: dict = {'started_at': datetime.now(timezone.utc).isoformat(), 'error': None}
            self._market_authority_tick = tick
            try:
                market = await async_get_market_state()
                if not settings.background_runner_enabled or self._open_drive_market_time(market) is None:
                    tick['status'] = 'idle'
                else:
                    # Poll cadence is not an expiry for valid completed data;
                    # individual broker requests already have bounded waits.
                    snapshot = await market_snapshot_service.refresh_market_indices_if_due(
                        trigger='market_authority:open',
                    )
                    if not self._running:
                        return
                    tick['collection_seconds'] = round(loop.time() - started, 3)
                    if snapshot is None:
                        tick['status'] = 'collection_in_flight'
                    else:
                        delivery_started = loop.time()
                        result = (
                            await signal_decider_exec_integration_service.synchronize_current_buy_authority()
                            if market.state == 'OPEN'
                            else {'accounts': {}, 'errors': []}
                        )
                        accounts = result.get('accounts') or {}
                        delivery_failed = bool(result.get('errors')) or any(
                            account.get('errors') for account in accounts.values()
                        )
                        tick['status'] = 'delivery_failed' if delivery_failed else 'completed'
                        tick['action'] = result.get('route_action')
                        tick['source_observed_at'] = result.get('source_observed_at')
                        tick['delivery_seconds'] = round(loop.time() - delivery_started, 3)
                        tick['acknowledged'] = bool(accounts) and all(
                            account.get('ack') is not None for account in accounts.values()
                        )
            except Exception as exc:
                tick.update(status='error', error=type(exc).__name__)
                logger.warning('Market authority tick failed: %s', type(exc).__name__)
            finally:
                tick['completed_at'] = datetime.now(timezone.utc).isoformat()
            interval = float(settings.market_snapshot_open_drive_refresh_interval_seconds)
            await asyncio.sleep(max(1.0, interval - (loop.time() - started)))

    async def _run_blocking_step(
        self,
        name: str,
        func,
        *,
        fail_closed: bool = False,
        timeout_seconds: float | None = None,
    ) -> None:
        step_timeout_seconds = (
            BACKGROUND_RUNNER_STEP_TIMEOUT_SECONDS
            if timeout_seconds is None
            else timeout_seconds
        )
        running_task = self._blocking_step_tasks.get(name)
        if running_task is not None and not running_task.done():
            logger.info('Background runner blocking step already in flight: %s', name)
            if fail_closed:
                deadline = self._step_timeout_cooldowns.get(name)
                if deadline is not None and datetime.now(timezone.utc) >= deadline:
                    raise _StepStalled(name)
                raise _StepDeferred(f'blocking step still in flight: {name}')
            return
        if running_task is not None:
            self._blocking_step_tasks.pop(name, None)
        if self._step_in_timeout_cooldown(name):
            if fail_closed:
                raise _StepDeferred(f'blocking step is in timeout cooldown: {name}')
            return
        task = asyncio.create_task(asyncio.to_thread(func), name=f'eod-background-blocking:{name}')
        self._blocking_step_tasks[name] = task
        task.add_done_callback(lambda completed, step_name=name: self._finalize_blocking_step(step_name, completed))
        try:
            await asyncio.wait_for(
                asyncio.shield(task),
                timeout=step_timeout_seconds,
            )
        except asyncio.TimeoutError:
            if not task.done() or task.cancelled() or task.exception() is not None:
                self._mark_step_timed_out(name)
                logger.warning(
                    'Background runner blocking step still running after %ss: %s; keeping single-flight lock and cooling down for %ss',
                    step_timeout_seconds,
                    name,
                    BACKGROUND_RUNNER_TIMEOUT_COOLDOWN_SECONDS,
                )
            if fail_closed:
                raise _BlockingStepTimeout(name, task)
        except Exception as exc:
            # See _run_async_step: only fail-closed steps may abort the tick.
            if fail_closed:
                raise
            self._record_step_failure(name, exc)

    async def _refresh_and_capture_portfolio_equity(self, close_at: str) -> None:
        portfolio = await portfolio_summary_service.refresh_portfolio_summary_if_due(
            trigger='background_runner:closed'
        )
        session_close = datetime.fromisoformat(close_at)
        if await asyncio.to_thread(capture_daily_equity, portfolio, session_close):
            self._last_portfolio_equity_date = session_close.astimezone(SEOUL_TZ).date().isoformat()

    def _start_portfolio_equity_capture_if_due(self, market: object) -> bool:
        if (
            not settings.background_runner_enabled
            or market.state != 'CLOSED'
            or not market.session_close_at
            or not market.current_calendar_date
            or market.current_calendar_date == self._last_portfolio_equity_date
        ):
            return False

        # Keep the post-close valuation independent of the daily pipeline.
        name = 'portfolio_equity_capture'
        running = self._async_step_tasks.get(name)
        if running is None or running.done():
            task = asyncio.create_task(
                self._refresh_and_capture_portfolio_equity(market.session_close_at),
                name=f'eod-background-async:{name}',
            )
            self._async_step_tasks[name] = task
            task.add_done_callback(lambda completed: self._finalize_async_step(name, completed))
        return True

    def _start_background_thread_step(self, name: str, func) -> None:
        """Run a blocking job in a thread without awaiting it; one in flight per name."""

        running = self._blocking_step_tasks.get(name)
        if running is not None and not running.done():
            return
        task = asyncio.create_task(asyncio.to_thread(func), name=f'eod-background-blocking:{name}')
        self._blocking_step_tasks[name] = task
        task.add_done_callback(lambda completed: self._finalize_blocking_step(name, completed))

    def _finalize_blocking_step(self, name: str, task: asyncio.Task) -> None:
        if self._blocking_step_tasks.get(name) is task:
            self._blocking_step_tasks.pop(name, None)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.warning('Background runner blocking step failed: %s: %s', name, exc)
        else:
            self._step_timeout_cooldowns.pop(name, None)

    async def _run_async_step(
        self,
        name: str,
        awaitable,
        *,
        fail_closed: bool = False,
        return_task_result: bool = False,
    ) -> object:
        running_task = self._async_step_tasks.get(name)
        if running_task is not None and not running_task.done():
            with suppress(Exception):
                awaitable.close()
            logger.info('Background runner async step already in flight: %s', name)
            if fail_closed:
                raise RuntimeError(f'async step still in flight: {name}')
            return False
        if running_task is not None:
            self._finalize_async_step(name, running_task)
        if self._step_in_timeout_cooldown(name):
            with suppress(Exception):
                awaitable.close()
            if fail_closed:
                raise RuntimeError(f'async step is in timeout cooldown: {name}')
            return False
        task = asyncio.create_task(awaitable, name=f'eod-background-async:{name}')
        self._async_step_tasks[name] = task
        task.add_done_callback(
            lambda completed, step_name=name: self._finalize_async_step(
                step_name,
                completed,
            )
        )
        try:
            await asyncio.wait_for(
                asyncio.shield(task),
                timeout=BACKGROUND_RUNNER_STEP_TIMEOUT_SECONDS,
            )
        except asyncio.TimeoutError:
            self._mark_step_timed_out(name)
            if task.done():
                self._finalize_async_step(name, task)
            logger.warning(
                'Background runner async step still running after %ss: %s; keeping single-flight lock and cooling down for %ss',
                BACKGROUND_RUNNER_STEP_TIMEOUT_SECONDS,
                name,
                BACKGROUND_RUNNER_TIMEOUT_COOLDOWN_SECONDS,
            )
            if fail_closed:
                raise RuntimeError(f'async step timed out: {name}')
            return False
        except Exception as exc:
            # A best-effort step must not abort the rest of the tick (order
            # reconciliation, protective exits, portfolio refresh). The done
            # callback has already logged the failure; surface it through the
            # runner status and let fail-closed steps keep propagating.
            if fail_closed:
                raise
            self._record_step_failure(name, exc)
            return False
        return task.result() if return_task_result else True

    def _record_step_failure(self, name: str, exc: BaseException) -> None:
        if self._last_tick_error is None:
            self._last_tick_error = {
                'type': type(exc).__name__,
                'message': f'{name}: {exc}'[:512],
            }

    def _finalize_async_step(self, name: str, task: asyncio.Task) -> None:
        if self._async_step_tasks.get(name) is task:
            self._async_step_tasks.pop(name, None)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            logger.warning('Background runner async step failed: %s: %s', name, exc)
        else:
            self._step_timeout_cooldowns.pop(name, None)

    def _schedule_exec_readback_refresh(self, *, target_trade_date: str, trigger: str) -> None:
        result = signal_decider_exec_integration_service.schedule_signal_decider_exec_readback_refresh(
            target_trade_date=target_trade_date,
            trigger=trigger,
            timeout_seconds=BACKGROUND_RUNNER_STEP_TIMEOUT_SECONDS,
        )
        refresh = result.get('refresh') if isinstance(result, dict) else {}
        request = result.get('request') if isinstance(result, dict) else {}
        logger.info(
            'Background runner exec readback refresh status',
            extra={
                'exec_readback_refresh': {
                    'target_trade_date': (request or {}).get('target_trade_date') or target_trade_date,
                    'status': (refresh or {}).get('status'),
                    'in_flight': (refresh or {}).get('in_flight'),
                    'debounced': (refresh or {}).get('debounced'),
                    'timeout_seconds': (refresh or {}).get('timeout_seconds'),
                    'last_trigger': (refresh or {}).get('last_trigger'),
                    'last_attempted_at': (refresh or {}).get('last_attempted_at'),
                    'last_succeeded_at': (refresh or {}).get('last_succeeded_at'),
                    'last_error': (refresh or {}).get('last_error'),
                }
            },
        )

    async def _run_buy_authority_critical_step(
        self,
        *,
        name: str,
        market: object,
        awaitable,
    ) -> None:
        try:
            await awaitable
        except _StepDeferred:
            raise
        except Exception as exc:
            if isinstance(exc, _BlockingStepTimeout):
                # OPEN and PREOPEN share a worker key but have distinct failure streaks.
                def reset_on_success(worker: asyncio.Task) -> bool:
                    if worker.cancelled() or worker.exception() is not None:
                        return False
                    self._buy_authority_critical_failures.pop(name, None)
                    return True

                if exc.worker.done():
                    if reset_on_success(exc.worker):
                        raise
                else:
                    exc.worker.add_done_callback(reset_on_success)
            if not isinstance(exc, _StepStalled):
                failure_count = self._buy_authority_critical_failures.get(name, 0) + 1
                self._buy_authority_critical_failures[name] = failure_count
                if failure_count < BUY_AUTHORITY_REVOCATION_CONSECUTIVE_FAILURE_THRESHOLD:
                    logger.warning(
                        'Deferring delegated BUY authority revocation after transient '
                        'critical-step failure: %s (%s/%s)',
                        name,
                        failure_count,
                        BUY_AUTHORITY_REVOCATION_CONSECUTIVE_FAILURE_THRESHOLD,
                    )
                    raise
            trigger = f'background_runner:{name}_failed'
            try:
                await signal_decider_exec_integration_service.revoke_delegated_buys_for_unavailable_market_evidence(
                    target_trade_date=str(getattr(market, 'server_time', ''))[:10],
                    trigger=trigger,
                )
                # A stalled worker is an independent safety limit. Do not count polls,
                # spam the fence or postpone another attempt after a failed write.
                if isinstance(exc, _StepStalled) and exc.key in self._blocking_step_tasks:
                    self._mark_step_timed_out(exc.key)
            except Exception as revocation_exc:
                logger.exception(
                    'Critical BUY authority revocation failed after %s: %s',
                    name,
                    revocation_exc,
                )
            raise
        else:
            self._buy_authority_critical_failures.pop(name, None)

    async def _run_pending_session_cleanup(self) -> None:
        if (
            settings.krx_daily_codex_enabled
            or not settings.openclaw_session_cleanup_enabled
            or not settings.openclaw_gateway_token
        ):
            return
        try:
            await self._run_blocking_step(
                'agent_feedback_session_cleanup',
                lambda: agent_feedback_session_cleanup_service.run_pending_cleanup(
                    limit=settings.openclaw_session_cleanup_batch_limit,
                    max_runtime_seconds=(
                        settings.openclaw_session_cleanup_run_budget_seconds
                    ),
                ),
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                'Background session cleanup failed without blocking other runner work: %s',
                exc,
            )

    def _start_stock_news_if_due(self, market: object, *, now: datetime | None = None) -> None:
        if not settings.eod_auto_pykrx_enabled or not settings.external_news_context_enabled:
            return
        current = now or datetime.now(timezone.utc)
        if self._last_stock_news_check and current - self._last_stock_news_check < timedelta(minutes=3):
            return
        try:
            day = capture_day(market, current)
        except Exception as exc:
            logger.warning('Stock news calendar unavailable: %s', type(exc).__name__)
            return
        if day is not None:
            self._last_stock_news_check = current
            self._start_background_thread_step('stock_news_capture', lambda: capture_stock_news(day))

    def _start_market_news_collect_if_due(self) -> None:
        # Context only: started in the background so a ~20 s collection never
        # delays a tick's trading steps; one collection in flight at a time.
        name = 'market_news_collect_if_due'
        if not settings.market_news_enabled:
            return
        running = self._async_step_tasks.get(name)
        if running is not None and not running.done():
            return
        task = asyncio.create_task(market_news_service.collect_if_due(), name=f'eod-background-async:{name}')
        self._async_step_tasks[name] = task
        task.add_done_callback(lambda completed: self._finalize_async_step(name, completed))

    def _start_core_quantity_refresh(self, target_trade_date: str) -> None:
        name = 'core_quantity_refresh'
        running = self._async_step_tasks.get(name)
        if running is not None and not running.done():
            return
        task = asyncio.create_task(
            signal_decider_exec_integration_service.refresh_core_quantities_if_due(
                target_trade_date=target_trade_date,
            ),
            name=f'eod-background-async:{name}',
        )
        self._async_step_tasks[name] = task
        task.add_done_callback(lambda completed: self._finalize_async_step(name, completed))

    def _start_gap_fill_worker(self, day: date) -> None:
        if auto_pykrx_eod_scheduler.state.active_task:
            return
        running = self._async_step_tasks.get(GAP_FILL_STEP)
        if running and not running.done():
            return
        loop = asyncio.get_running_loop()
        if loop.time() < self._gap_fill_retry_after:
            return

        def finished(task: asyncio.Task) -> None:
            self._gap_fill_retry_after = loop.time() + settings.data_gap_fill_min_interval_seconds
            self._finalize_async_step(GAP_FILL_STEP, task)

        task = asyncio.create_task(run_gap_fill_worker(day), name=GAP_FILL_STEP)
        self._async_step_tasks[GAP_FILL_STEP] = task
        task.add_done_callback(finished)

    def _start_recovery_inspection(self, market: object) -> None:
        # Recovery is maintenance; its result or latency cannot gate trading.
        name = RECOVERY_INSPECTION_SINGLE_FLIGHT_KEY
        running = self._async_step_tasks.get(name)
        if running is not None and not running.done():
            return
        task = asyncio.create_task(
            auto_pykrx_eod_scheduler.schedule_recovery_if_due(
                expected_market_state=market.state,
            ),
            name=f'eod-background-async:{name}',
        )
        self._async_step_tasks[name] = task
        task.add_done_callback(lambda completed: self._finalize_async_step(name, completed))

    def _start_overtime_ranking_capture_if_due(self, market: object) -> None:
        # Read-only after-hours ranking snapshot (17:45-18:30 KST), started in
        # the background so a slow or failing KIS call never delays or fails
        # a tick; before the pipeline-active short-circuit so a recovery run
        # cannot starve it. One capture in flight at a time.
        name = 'kis_overtime_ranking_capture_if_due'
        if not settings.background_runner_enabled:
            return
        running = self._async_step_tasks.get(name)
        if running is not None and not running.done():
            return
        task = asyncio.create_task(
            capture_overtime_rankings_if_due(market=market),
            name=f'eod-background-async:{name}',
        )
        self._async_step_tasks[name] = task
        task.add_done_callback(lambda completed: self._finalize_async_step(name, completed))

    async def _run_loop(self) -> None:
        live_market_snapshot_loop = asyncio.get_running_loop()
        while self._running:
            self._tick_count += 1
            self._last_tick_started_at = datetime.now(timezone.utc)
            self._last_tick_error = None
            tick_failed = False
            market: object | None = None
            try:
                self._start_monitor_learning_if_due()
                market = await async_get_market_state()
                portfolio_capture_due = self._start_portfolio_equity_capture_if_due(market)
                await self._run_pending_session_cleanup()
                self._start_overtime_ranking_capture_if_due(market)
                self._start_market_news_collect_if_due()
                self._start_stock_news_if_due(market)
                pipeline_active = auto_pykrx_eod_scheduler.state.active_task
                if pipeline_active and market.state not in {'PREOPEN', 'OPEN'}:
                    await asyncio.sleep(self.interval_seconds)
                    continue
                runtime_background_enabled = settings.background_runner_enabled
                market_snapshot_refreshed = False
                if market.state in {'PREOPEN', 'OPEN'}:
                    if market.state == 'PREOPEN' and not pipeline_active:
                        self._start_recovery_inspection(market)
                    refreshed_market = await async_get_market_state()
                    if refreshed_market.state != market.state:
                        await asyncio.sleep(self.interval_seconds)
                        continue
                    market = refreshed_market
                    if (
                        runtime_background_enabled
                        and market.state == 'PREOPEN'
                    ):
                        force_index_refresh = (
                            self._claim_market_snapshot_open_drive_refresh(
                                market
                            )
                        )
                        await self._run_async_step(
                            'market_snapshot_refresh_if_due',
                            market_snapshot_service.refresh_market_snapshot_if_due(
                                trigger=(
                                    f'background_runner:{market.state.lower()}:'
                                    'daily_pipeline_preflight'
                                ),
                                force_index=force_index_refresh,
                            ),
                            fail_closed=True,
                        )
                        market_snapshot_refreshed = True
                elif market.state in {'CLOSED', 'WEEKEND', 'HOLIDAY'}:
                    if (
                        runtime_background_enabled
                        and market.state == 'CLOSED'
                    ):
                        await self._run_async_step(
                            'market_snapshot_refresh_if_due',
                            market_snapshot_service.refresh_market_snapshot_if_due(
                                trigger=(
                                    f'background_runner:{market.state.lower()}:'
                                    'daily_pipeline_preflight'
                                ),
                                force_index=False,
                            ),
                            fail_closed=True,
                        )
                        market_snapshot_refreshed = True
                    await self._run_async_step(
                        DAILY_PIPELINE_SCHEDULE_SINGLE_FLIGHT_KEY,
                        auto_pykrx_eod_scheduler.schedule_daily_pipeline_if_due(
                            expected_market_state=market.state
                        ),
                        fail_closed=True,
                    )
                    if auto_pykrx_eod_scheduler.state.active_task:
                        await asyncio.sleep(self.interval_seconds)
                        continue
                if runtime_background_enabled and market.state == 'OPEN':
                    await self._run_buy_authority_critical_step(
                        name='refresh_master_if_due',
                        market=market,
                        awaitable=self._run_blocking_step(
                            'refresh_master_if_due',
                            refresh_master_if_due,
                            fail_closed=True,
                        ),
                    )
                    force_index_refresh = self._claim_market_snapshot_open_drive_refresh(market)
                    # Index authority is owned by the independent fast task;
                    # optional FX/flow timeouts must not revoke valid BUY plans.
                    await self._run_async_step(
                        'market_snapshot_refresh_if_due',
                        market_snapshot_service.refresh_market_snapshot_if_due(
                            trigger='background_runner:open',
                            force_index=force_index_refresh,
                        ),
                    )
                    market_snapshot_refreshed = True
                if runtime_background_enabled and market.state == 'PREOPEN':
                    await self._run_buy_authority_critical_step(
                        name='refresh_master_if_due',
                        market=market,
                        awaitable=self._run_blocking_step(
                            'refresh_master_if_due',
                            refresh_master_if_due,
                            fail_closed=True,
                        ),
                    )
                    await self._run_buy_authority_critical_step(
                        name='signal_decider_next_open_execution_refresh_plan_if_due',
                        market=market,
                        awaitable=self._run_blocking_step(
                            NEXT_OPEN_PLAN_REFRESH_SINGLE_FLIGHT_KEY,
                            lambda: signal_decider_next_open_execution_service.refresh_plan_if_due(
                                _live_market_snapshot_loop=live_market_snapshot_loop,
                            ),
                            fail_closed=True,
                            timeout_seconds=NEXT_OPEN_PLAN_REFRESH_TIMEOUT_SECONDS,
                        ),
                    )
                    delegate_execution = (
                        signal_decider_exec_integration_service.should_delegate_execution()
                    )
                    reconcile_delegated_authority = (
                        not delegate_execution
                        and signal_decider_exec_integration_service.should_manage_delegated_authority(
                            target_trade_date=market.server_time[:10],
                        )
                    )
                    if reconcile_delegated_authority or (
                        delegate_execution
                        and is_preopen_exec_dispatch_due(market)
                    ):
                        await self._run_async_step(
                            'signal_decider_exec_dispatch_next_open_plan',
                            signal_decider_exec_integration_service.dispatch_next_open_plan(
                                target_trade_date=market.server_time[:10],
                                refresh_plan=False,
                                trigger='preopen_exec_dispatch',
                            ),
                        )
                        if delegate_execution:
                            self._start_core_quantity_refresh(market.server_time[:10])
                elif runtime_background_enabled and market.state == 'OPEN':
                    if signal_decider_exec_integration_service.should_delegate_execution():
                        open_dispatch_task = self._async_step_tasks.get(
                            OPEN_EXEC_DISPATCH_SINGLE_FLIGHT_KEY
                        )
                        if open_dispatch_task is not None and not open_dispatch_task.done():
                            logger.info(
                                'Background runner skipping OPEN exec cycle while prior '
                                'dispatch is still in flight'
                            )
                        else:
                            await self._run_buy_authority_critical_step(
                                name='signal_decider_open_execution_refresh_plan_if_due',
                                market=market,
                                awaitable=self._run_blocking_step(
                                    NEXT_OPEN_PLAN_REFRESH_SINGLE_FLIGHT_KEY,
                                    lambda: signal_decider_next_open_execution_service.refresh_plan_if_due(
                                        target_trade_date=market.server_time[:10],
                                        _live_market_snapshot_loop=live_market_snapshot_loop,
                                    ),
                                    fail_closed=True,
                                    timeout_seconds=NEXT_OPEN_PLAN_REFRESH_TIMEOUT_SECONDS,
                                ),
                            )
                            dispatch_completed = await self._run_async_step(
                                OPEN_EXEC_DISPATCH_SINGLE_FLIGHT_KEY,
                                signal_decider_exec_integration_service.dispatch_next_open_plan(
                                    target_trade_date=market.server_time[:10],
                                    refresh_plan=False,
                                    trigger='market_open_exec_dispatch',
                                ),
                            )
                            if dispatch_completed:
                                self._start_core_quantity_refresh(market.server_time[:10])
                                self._schedule_exec_readback_refresh(
                                    target_trade_date=market.server_time[:10],
                                    trigger='market_open_scheduler',
                                )
                    elif signal_decider_exec_integration_service.should_manage_delegated_authority(
                        target_trade_date=market.server_time[:10],
                    ):
                        await self._run_async_step(
                            'signal_decider_exec_reconcile_disabled_authority',
                            signal_decider_exec_integration_service.dispatch_next_open_plan(
                                target_trade_date=market.server_time[:10],
                                refresh_plan=False,
                                trigger='market_open_exec_control_reconciliation',
                            ),
                        )
                    else:
                        await self._run_async_step(
                            'signal_decider_next_open_execution_run_if_due',
                            signal_decider_next_open_execution_service.run_market_open_execution_if_due(
                                trigger='market_open_scheduler'
                            ),
                        )
                        await self._run_async_step(
                            'signal_decider_intraday_auto_sell_run_if_due',
                            signal_decider_intraday_auto_sell_service.run_intraday_auto_sell_if_due(
                                trigger='market_open_scheduler'
                            ),
                        )
                if runtime_background_enabled:
                    await self._run_async_step(
                        'trading_order_reconciliation_periodic',
                        trading_order_reconciliation_service.run_periodic_if_due(),
                    )
                    if market.state not in {'WEEKEND', 'HOLIDAY'}:
                        if not market_snapshot_refreshed:
                            await self._run_async_step(
                                'market_snapshot_refresh_if_due',
                                market_snapshot_service.refresh_market_snapshot_if_due(
                                    trigger=f'background_runner:{market.state.lower()}',
                                    force_index=False,
                                ),
                            )
                        if not portfolio_capture_due:
                            await self._run_async_step(
                                'portfolio_summary_refresh_if_due',
                                portfolio_summary_service.refresh_portfolio_summary_if_due(
                                    trigger=f'background_runner:{market.state.lower()}'
                                ),
                            )
                        if settings.data_gap_fill_enabled and market_allows_gap_fill(market):
                            stamp = datetime.fromisoformat(getattr(market, 'server_time', ''))
                            self._start_gap_fill_worker(stamp.astimezone(SEOUL_TZ).date())
                    if self._daily_coverage_audit_due(market):
                        await self._run_daily_coverage_audit()
                    if self._daily_bar_reconciliation_due(market):
                        self._start_daily_bar_reconciliation()
                    if self._agent_improvement_loop_due():
                        self._start_agent_improvement_loop()
            except _StepDeferred:
                # Do not report another failure or a successful dispatch for a skipped tick.
                tick_failed = True
            except Exception as exc:
                tick_failed = True
                self._last_tick_error = {
                    'type': type(exc).__name__,
                    'message': str(exc)[:512],
                }
                logger.exception('Background runner loop failed: %s', exc)
            finally:
                self._last_tick_completed_at = datetime.now(timezone.utc)
                if not tick_failed and self._running:
                    self._last_tick_succeeded_at = self._last_tick_completed_at
            await asyncio.sleep(self._next_poll_interval_seconds(market))


background_runner = EODBackgroundRunner(interval_seconds=settings.eod_auto_pykrx_poll_seconds)
