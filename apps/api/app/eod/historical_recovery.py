"""Off-hours numeric maintenance. No scheduler, broker or agent startup in the child."""
from __future__ import annotations

import asyncio
import logging
import os
import signal
import sys
from contextlib import suppress
from datetime import date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

_KST = ZoneInfo('Asia/Seoul')
_BUDGET_SECONDS = 15 * 60


def _window_open(latest_session: str) -> bool:
    from app.core.settings import settings
    from app.market.clock import get_market_state

    if not settings.eod_auto_pykrx_enabled:
        return False
    market = get_market_state()
    now = datetime.fromisoformat(market.server_time).astimezone(_KST)
    if (
        market.is_open
        or market.latest_valid_trading_date != latest_session
        or (now + timedelta(seconds=_BUDGET_SECONDS + 60)).date() != now.date()
    ):
        return False
    if market.state in {'HOLIDAY', 'WEEKEND'}:
        return not market.is_trading_day and latest_session < now.date().isoformat()
    if market.state != 'CLOSED' or not market.is_trading_day or not market.session_close_at:
        return False
    close = datetime.fromisoformat(market.session_close_at).astimezone(_KST)
    return (
        latest_session == now.date().isoformat() and close.date() == now.date()
        and now >= close + timedelta(minutes=settings.eod_auto_pykrx_after_close_minutes)
    )


def repair_one(latest_session: str) -> None:
    """Revalidate the current session after discovery before admitting any older work."""
    from app.core.settings import settings
    from app.eod.auto_pykrx import (
        _oldest_recovery_window_date,
        _parse_markets,
        _terminal_run_skip_reason,
    )
    from app.eod.pykrx_backfill import PYKRX_BACKFILL_SERVICE
    from app.repositories.eod_run_repository import (
        load_latest_eod_collection_run,
        load_oldest_outstanding_auto_eod_recovery_target,
    )

    if not _window_open(latest_session):
        return
    lower = asyncio.run(_oldest_recovery_window_date(latest_session))
    upper = (date.fromisoformat(latest_session) - timedelta(days=1)).isoformat()
    if lower > upper:
        return
    # Both lookups are off-hours only. PREOPEN admission still sees the unresolved filing.
    target = load_oldest_outstanding_auto_eod_recovery_target(
        on_or_after=lower, on_or_before=upper, numeric_only=True, skip_deferred_audits=True,
    )
    if target is None or not lower <= target.trade_date <= upper or target.eod_run_id <= 0:
        return
    current = load_latest_eod_collection_run(
        market='KRX', trade_date=latest_session, source='pykrx', automatic_only=True,
    )
    if (
        not current or current.get('trade_date') != latest_session
        or not _terminal_run_skip_reason(current)
        or int(current.get('symbols_total') or 0) <= 0
        or current['symbols_total'] != current.get('symbols_succeeded')
        or load_oldest_outstanding_auto_eod_recovery_target(
            on_or_after=latest_session, on_or_before=latest_session, numeric_only=True, skip_deferred_audits=True,
        ) is not None
        or not _window_open(latest_session)
    ):
        return
    result = PYKRX_BACKFILL_SERVICE.run_daily_pipeline_if_due(
        market_date=target.trade_date, recovery_eod_run_id=target.eod_run_id,
        point_in_time_recovery=True, markets=_parse_markets(settings.eod_auto_pykrx_markets),
        trigger='auto_close_scheduler', refresh_universe=False,
    )
    logging.getLogger(__name__).info(
        'Historical numeric recovery date=%s eod_id=%s status=%s',
        target.trade_date, target.eod_run_id, result.get('status') or result.get('reason'),
    )


async def _run_bounded_worker(*args: str, timeout: int) -> None:
    """Bound blocking provider calls and DB sessions independently of the API."""
    process = await asyncio.create_subprocess_exec(
        sys.executable, '-m', 'app.eod.historical_recovery', *args,
        cwd=Path(__file__).resolve().parents[2],
        env={**os.environ, 'DB_POOL_SIZE': '4', 'DB_MAX_OVERFLOW': '0', 'DB_AUTO_UPGRADE': 'false'},
    )
    try:
        code = await asyncio.wait_for(process.wait(), timeout=timeout)
        if code:
            raise RuntimeError(f'Historical recovery exited with status {code}')
    finally:
        if process.returncode is None:
            with suppress(ProcessLookupError):
                process.kill()
            await process.wait()


async def run_historical_recovery(latest_session: str) -> None:
    await _run_bounded_worker(latest_session, timeout=_BUDGET_SECONDS)


def _gap_budget(day: date) -> int:
    from app.eod.data_gap_fill import _MAINTENANCE_END, _MAINTENANCE_START

    now = datetime.now(_KST)
    if day != now.date() or not _MAINTENANCE_START <= now.time() < _MAINTENANCE_END:
        return 0
    cutoff = datetime.combine(day, _MAINTENANCE_END, tzinfo=_KST)
    return int((cutoff - now).total_seconds())


async def run_gap_fill_worker(day: date) -> None:
    timeout = _gap_budget(day)
    if timeout > 0:
        await _run_bounded_worker('--gap-fill', day.isoformat(), timeout=timeout)


if __name__ == '__main__':
    import argparse

    parser = argparse.ArgumentParser(description='Bounded off-hours KRX maintenance')
    parser.add_argument('--gap-fill', action='store_true')
    parser.add_argument('session', type=date.fromisoformat)
    args = parser.parse_args()
    # Also expire if the parent disappears during a blocking provider request.
    signal.signal(signal.SIGALRM, signal.SIG_DFL)
    if args.gap_fill:
        from app.eod.data_gap_fill import run_maintenance_window

        trading_day = args.session
        remaining = _gap_budget(trading_day)
        if remaining > 0:
            signal.alarm(remaining)
            run_maintenance_window(trading_day)
    else:
        signal.alarm(_BUDGET_SECONDS)
        repair_one(args.session.isoformat())
