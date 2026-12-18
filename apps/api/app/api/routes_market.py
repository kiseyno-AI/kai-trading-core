import asyncio
import logging
from datetime import date, datetime

from fastapi import APIRouter, HTTPException, Query
from fastapi.concurrency import run_in_threadpool

from app.brokers.kis.client import KISClientError, KISConfigurationError
from app.fx.service import KoreaEximRateNotFoundError
from app.integrations.fx.client import KoreaEximAPIError, KoreaEximConfigurationError
from app.market_data_store import persist_market_status_snapshot
from app.market.clock import KST, MarketState, async_get_market_state
from app.market.live_sector_projection import live_sector_projection_service
from app.market.session import (
    get_krx_exchange_calendar_day,
    latest_krx_exchange_calendar_trading_date,
    next_krx_session_open_at,
)
from app.market.snapshot import (
    MarketSnapshotConfigurationError,
    MarketSnapshotUnavailableError,
    MarketSnapshotUpstreamError,
    market_snapshot_service,
)
from app.schemas.market import LiveSectorProjectionResponse, MarketSnapshotResponse
from app.market.business_line_profiles import business_line_summary
from app.market.symbol_codes import normalize_krx_short_code

router = APIRouter(prefix='/market', tags=['market'])
logger = logging.getLogger(__name__)
MARKET_STATUS_TIMEOUT_SECONDS = 1.5


@router.get('/status')
async def market_status() -> dict:
    try:
        state = await asyncio.wait_for(async_get_market_state(), timeout=MARKET_STATUS_TIMEOUT_SECONDS)
    except Exception as exc:
        logger.warning('Market status state lookup failed; serving fallback: %s', exc)
        state = _build_market_status_fallback(exc)
        return state.__dict__

    try:
        await run_in_threadpool(persist_market_status_snapshot, state, source='api')
    except Exception as exc:
        logger.warning('Market status persistence failed: %s', exc)
    return state.__dict__


def _build_market_status_fallback(exc: Exception) -> MarketState:
    now = datetime.now(KST)
    calendar_source_error = _market_status_calendar_source_error(exc)
    calendar_day = get_krx_exchange_calendar_day(now.date(), error=calendar_source_error)
    latest_valid_date = latest_krx_exchange_calendar_trading_date(now.date())
    latest_valid_trading_date = latest_valid_date.isoformat() if latest_valid_date is not None else None
    session_open = now.replace(hour=9, minute=0, second=0, microsecond=0)
    session_close = now.replace(hour=15, minute=30, second=0, microsecond=0)

    if not calendar_day.is_open:
        state = 'WEEKEND' if now.weekday() >= 5 else 'HOLIDAY'
        is_open = False
        market_session = 'weekend' if now.weekday() >= 5 else 'holiday'
        session_open_at = None
        session_close_at = None
    elif now < session_open:
        state = 'PREOPEN'
        is_open = False
        market_session = 'closed'
        session_open_at = session_open.isoformat()
        session_close_at = session_close.isoformat()
    elif now <= session_close:
        state = 'OPEN'
        is_open = True
        market_session = 'open'
        session_open_at = session_open.isoformat()
        session_close_at = session_close.isoformat()
    else:
        state = 'CLOSED'
        is_open = False
        market_session = 'closed'
        session_open_at = session_open.isoformat()
        session_close_at = session_close.isoformat()

    return MarketState(
        market='KRX',
        state=state,
        is_trading_day=calendar_day.is_open,
        is_open=is_open,
        server_time=now.isoformat(),
        session_open_at=session_open_at,
        session_close_at=session_close_at,
        reason='market_status_fallback',
        current_calendar_date=now.date().isoformat(),
        latest_valid_trading_date=latest_valid_trading_date,
        market_session=market_session,
        calendar_source=calendar_day.calendar_source,
        calendar_source_status=calendar_day.calendar_source_status,
        calendar_source_error=calendar_day.calendar_source_error,
        next_session_open_at=_next_session_open_iso(now, closed_today=not calendar_day.is_open),
    )


def _market_status_calendar_source_error(exc: Exception) -> str:
    message = str(exc)
    if message:
        return f'market status lookup failed: {type(exc).__name__}: {message}'
    return f'market status lookup failed: {type(exc).__name__}'


@router.get('/snapshot', response_model=MarketSnapshotResponse)
async def market_snapshot() -> dict:
    try:
        return await market_snapshot_service.get_market_snapshot()
    except (MarketSnapshotConfigurationError, MarketSnapshotUnavailableError, KISConfigurationError, KoreaEximConfigurationError) as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except (MarketSnapshotUpstreamError, KISClientError, KoreaEximAPIError, KoreaEximRateNotFoundError) as exc:
        raise HTTPException(status_code=502, detail=f'Market snapshot upstream failed: {exc}') from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f'Market snapshot failed: {exc}') from exc


@router.get('/live-sector-projection', response_model=LiveSectorProjectionResponse)
async def live_sector_projection(
    symbol: str = Query(min_length=1, max_length=32),
    source_market_date: date = Query(),
    identity_only: bool = False,
) -> dict:
    try:
        return await live_sector_projection_service.get_projection(
            symbol=symbol,
            source_market_date=source_market_date,
            identity_only=identity_only,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        logger.exception('Live sector projection failed for %s', symbol)
        raise HTTPException(
            status_code=503,
            detail='Live sector projection is temporarily unavailable.',
        ) from exc


@router.get('/business-lines')
async def get_business_lines(symbols: str | None = None) -> dict:
    """Business-line taxonomy with member counts; ``symbols`` adds their profiles."""

    requested = [code for code in (normalize_krx_short_code(item) for item in (symbols or '').split(',')) if code] or None
    return await asyncio.to_thread(business_line_summary, requested)


def _next_session_open_iso(now: datetime, *, closed_today: bool) -> str | None:
    next_open = next_krx_session_open_at(now, closed_today=closed_today)
    return next_open.isoformat() if next_open is not None else None
