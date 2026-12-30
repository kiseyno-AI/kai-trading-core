from __future__ import annotations

import asyncio
from concurrent.futures import Future
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
import inspect
import logging
from threading import Lock
from typing import Any, Protocol
from zoneinfo import ZoneInfo

from exchange_calendars.exchange_calendar_xkrx import XKRXExchangeCalendar
import pandas as pd

from app.brokers.kis.client import KISClient

MARKET_SESSION_OPEN = 'open'
MARKET_SESSION_CLOSED = 'closed'
MARKET_SESSION_WEEKEND = 'weekend'
MARKET_SESSION_HOLIDAY = 'holiday'
MARKET_SESSION_NOT_APPLICABLE = 'not_applicable'

RECOMMENDATION_BASIS_LIVE_INTRADAY = 'live_intraday'
RECOMMENDATION_BASIS_LATEST_COMPLETED_EOD = 'latest_completed_eod'

CALENDAR_SOURCE_KIS_CHK_HOLIDAY = 'kis_chk_holiday'
CALENDAR_SOURCE_EXCHANGE_CALENDARS = 'exchange_calendars'
CALENDAR_SOURCE_STATUS_OK = 'ok'
CALENDAR_SOURCE_STATUS_FALLBACK = 'fallback'
CALENDAR_SOURCE_STATUS_UNAVAILABLE = 'unavailable'
CALENDAR_SOURCE_STATUS_MISSING_DATE = 'missing_date'


class _CoreXKRXExchangeCalendar(XKRXExchangeCalendar):
    @property
    def adhoc_holidays(self) -> list[pd.Timestamp]:
        # shortcut: confirmed 2026 closures only; remove after a tested upstream release includes both.
        return pd.DatetimeIndex(super().adhoc_holidays).union(
            pd.DatetimeIndex(['2026-06-03', '2026-07-17'])
        ).tolist()


KRX_EXCHANGE_CALENDAR = _CoreXKRXExchangeCalendar()
logger = logging.getLogger(__name__)
KRX_EXCHANGE_CALENDAR_SOURCE = 'exchange_calendars:XKRX+core_2026_closures_v1'
DEFAULT_KRX_CALENDAR_CACHE_TTL = timedelta(hours=6)
DEFAULT_KRX_CALENDAR_FALLBACK_CACHE_TTL = timedelta(seconds=60)
DEFAULT_KRX_CALENDAR_SCAN_DAYS = 370
_KST = ZoneInfo('Asia/Seoul')


class KrxCalendarUnavailableError(RuntimeError):
    pass


class KrxCalendarAsyncLookupRequiredError(RuntimeError):
    pass


class KISCalendarClientProtocol(Protocol):
    def fetch_krx_holiday_calendar(
        self,
        *,
        base_date: str,
        ctx_area_nk: str = '',
        ctx_area_fk: str = '',
        tr_cont: str = '',
        max_pages: int = 10,
    ) -> Any:
        ...


@dataclass(frozen=True)
class KrxCalendarDay:
    date: date
    is_open: bool
    calendar_source: str
    calendar_source_status: str
    opnd_yn: str | None = None
    raw: dict[str, Any] | None = None
    calendar_source_error: str | None = None
    fetched_at: str | None = None

    def metadata(self) -> dict[str, Any]:
        return {
            'calendar_source': self.calendar_source,
            'calendar_source_status': self.calendar_source_status,
            'calendar_source_error': self.calendar_source_error,
            'opnd_yn': self.opnd_yn,
        }


@dataclass(frozen=True)
class _KrxCalendarCacheEntry:
    record: KrxCalendarDay
    expires_at: datetime


class InMemoryKrxCalendarCache:
    """Short-lived front cache shared by the synchronous and async readers."""

    def __init__(self, *, ttl: timedelta = DEFAULT_KRX_CALENDAR_CACHE_TTL) -> None:
        self.ttl = ttl
        self._entries: dict[date, _KrxCalendarCacheEntry] = {}
        self._lock = Lock()

    def load_day(self, value: date) -> KrxCalendarDay | None:
        now = datetime.now(timezone.utc)
        with self._lock:
            entry = self._entries.get(value)
            if entry is None:
                return None
            if entry.expires_at <= now:
                self._entries.pop(value, None)
                return None
            return entry.record

    def store_days(self, records: list[KrxCalendarDay]) -> None:
        if not records:
            return
        now = datetime.now(timezone.utc)
        today = now.astimezone(_KST).date()
        with self._lock:
            for record in records:
                expires_at = now + self.ttl
                if record.fetched_at is not None:
                    observed = datetime.fromisoformat(record.fetched_at)
                    if observed > now:
                        continue
                    # Restart must not renew a forecast. Only a day observed
                    # on or after its KST date can become permanent history.
                    if record.date >= today or observed.astimezone(_KST).date() < record.date:
                        expires_at = observed + self.ttl
                        if expires_at <= now:
                            continue
                    prior = self._entries.get(record.date)
                    if prior and prior.record.fetched_at and datetime.fromisoformat(prior.record.fetched_at) > observed:
                        continue
                self._entries[record.date] = _KrxCalendarCacheEntry(
                    record=record,
                    expires_at=expires_at,
                )

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()


class KisKrxTradingCalendarProvider:
    def __init__(
        self,
        *,
        client: KISCalendarClientProtocol | None = None,
        cache: InMemoryKrxCalendarCache | None = None,
        fallback_cache: InMemoryKrxCalendarCache | None = None,
        max_pages: int = 1,
        max_scan_days: int = DEFAULT_KRX_CALENDAR_SCAN_DAYS,
    ) -> None:
        # Injected clients/caches must never read or publish live KIS authority.
        self._persistent = client is None and cache is None and fallback_cache is None
        self._client = client
        self.cache = cache or InMemoryKrxCalendarCache()
        # Keep non-authoritative rows isolated so strict callers can only fail closed.
        self._fallback_cache = (
            fallback_cache
            if fallback_cache is not None
            else InMemoryKrxCalendarCache(
                ttl=DEFAULT_KRX_CALENDAR_FALLBACK_CACHE_TTL
            )
        )
        self.max_pages = max_pages
        self.max_scan_days = max_scan_days

        # This provider owns one KIS environment and both TTL caches. Synchronous
        # workers and the API event loop may miss the same date at the same time.
        self._flight_lock = Lock()
        self._inflight: dict[date, Future[None]] = {}

    def lookup_day(self, value: date, *, allow_fallback: bool = True) -> KrxCalendarDay:
        # Synchronous worker threads share the async DB and KIS read-through path.
        # On an event loop only the async entry point can perform external I/O.
        cached = self._load_cached_day(value, allow_fallback=allow_fallback)
        if cached is not None:
            return cached
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(self.lookup_day_async(value, allow_fallback=allow_fallback))

        # Never block the event loop waiting on its own request. An explicitly
        # synchronous test/provider client can still resolve a cold lookup here.
        try:
            payload = self._request(value)
            if inspect.isawaitable(payload):
                if inspect.iscoroutine(payload):
                    payload.close()
                raise KrxCalendarAsyncLookupRequiredError(
                    'KIS KRX calendar lookup must be awaited from async callers'
                )
        except Exception as exc:
            return self._failed_lookup(value, exc, allow_fallback=allow_fallback)
        return self._resolved_day(value, _calendar_records(payload, datetime.now(timezone.utc)),
                                  allow_fallback=allow_fallback)

    async def lookup_day_async(self, value: date, *, allow_fallback: bool = True) -> KrxCalendarDay:
        while True:
            with self._flight_lock:
                cached = self._load_cached_day(value, allow_fallback=allow_fallback)
                if cached is not None:
                    return cached
                pending = self._inflight.get(value)
                owner = pending is None
                if pending is None:
                    self._inflight[value] = pending = Future()

            if not owner:
                # Share only completion. Each waiter enforces its own strictness
                # on the cached result, and cancellation cannot cancel the fetch.
                await asyncio.shield(asyncio.wrap_future(pending))
                continue

            try:
                if self._persistent:
                    stored = await _load_confirmed_days(value)
                    with self._flight_lock:
                        if self._inflight.get(value) is not pending:
                            continue
                        self.cache.store_days(stored)
                        cached = self._load_cached_day(value, allow_fallback=allow_fallback)
                        if cached is not None:
                            return cached

                observed = datetime.now(timezone.utc)
                try:
                    payload = await _await_maybe_async(self._request(value))
                    records = _calendar_records(payload, observed)
                except Exception as exc:
                    with self._flight_lock:
                        if self._inflight.get(value) is not pending:
                            continue
                        return self._failed_lookup(value, exc, allow_fallback=allow_fallback)
                with self._flight_lock:
                    if self._inflight.get(value) is not pending:
                        continue  # Explicit invalidation discarded this response.
                    resolved = self._resolved_day(value, records, allow_fallback=allow_fallback)
                if self._persistent and records:
                    await _save_confirmed_days(records, observed)
                return resolved
            finally:
                with self._flight_lock:
                    if self._inflight.get(value) is pending:
                        del self._inflight[value]
                        pending.set_result(None)

    def _failed_lookup(self, value: date, exc: Exception, *, allow_fallback: bool) -> KrxCalendarDay:
        fallback = (
            self._exchange_calendar_fallback
            if isinstance(exc, KrxCalendarAsyncLookupRequiredError)
            else self._cache_fallback
        )
        record = fallback(value, status=CALENDAR_SOURCE_STATUS_FALLBACK, error=str(exc))
        if allow_fallback:
            return record
        raise KrxCalendarUnavailableError(f'KIS KRX calendar unavailable for {value.isoformat()}: {exc}') from exc

    def _resolved_day(
        self, value: date, records: list[KrxCalendarDay], *, allow_fallback: bool,
    ) -> KrxCalendarDay:
        try:
            self.cache.store_days(records)
        except Exception as exc:
            return self._failed_lookup(value, exc, allow_fallback=allow_fallback)
        cached = self._load_cached_day(value, allow_fallback=allow_fallback)
        if cached is not None:
            return cached
        message = f'KIS chk-holiday response did not include {value.isoformat()}'
        fallback = self._cache_fallback(value, status=CALENDAR_SOURCE_STATUS_MISSING_DATE, error=message)
        if allow_fallback:
            return fallback
        raise KrxCalendarUnavailableError(message)

    def clear_cache(self) -> None:
        with self._flight_lock:
            self.cache.clear()
            self._fallback_cache.clear()
            for pending in self._inflight.values():
                pending.set_result(None)
            self._inflight.clear()

    def _load_cached_day(
        self,
        value: date,
        *,
        allow_fallback: bool,
    ) -> KrxCalendarDay | None:
        cached = self.cache.load_day(value)
        if cached is not None:
            if (
                cached.calendar_source == CALENDAR_SOURCE_KIS_CHK_HOLIDAY
                and cached.calendar_source_status == CALENDAR_SOURCE_STATUS_OK
            ):
                return cached
            # A replaceable cache implementation may contain legacy or
            # otherwise non-authoritative rows.  Ignore them here so they
            # cannot inherit the authoritative cache TTL; provider-owned
            # fallbacks live in the short retry cache below.
        fallback = self._fallback_cache.load_day(value)
        if fallback is None:
            return None
        if allow_fallback:
            return fallback
        detail = fallback.calendar_source_error or fallback.calendar_source_status
        raise KrxCalendarUnavailableError(
            f'KIS KRX calendar unavailable for {value.isoformat()}: {detail}'
        )

    def _cache_fallback(
        self,
        value: date,
        *,
        status: str,
        error: str,
    ) -> KrxCalendarDay:
        fallback = self._exchange_calendar_fallback(
            value,
            status=status,
            error=error,
        )
        self._fallback_cache.store_days([fallback])
        return fallback

    def _client_for_request(self) -> KISCalendarClientProtocol:
        if self._client is None:
            # KIS documents chk-holiday as a real-domain domestic stock quotation API.
            self._client = KISClient(use_mock=False)
        return self._client

    def _request(self, value: date) -> Any:
        return self._client_for_request().fetch_krx_holiday_calendar(
            base_date=value.strftime('%Y%m%d'),
            max_pages=self.max_pages,
        )

    def _exchange_calendar_fallback(self, value: date, *, status: str, error: str | None) -> KrxCalendarDay:
        return get_krx_exchange_calendar_day(value, status=status, error=error)


async def _load_confirmed_days(value: date) -> list[KrxCalendarDay]:
    from app.repositories.krx_calendar_repository import load_days

    try:
        rows = await asyncio.wait_for(asyncio.to_thread(load_days, value), timeout=1)
        return [
            KrxCalendarDay(
                date=day, is_open=is_open, opnd_yn='Y' if is_open else 'N',
                calendar_source=CALENDAR_SOURCE_KIS_CHK_HOLIDAY,
                calendar_source_status=CALENDAR_SOURCE_STATUS_OK,
                fetched_at=observed.astimezone(timezone.utc).isoformat(),
            )
            for day, is_open, observed in rows
        ]
    except Exception as exc:
        logger.warning('KRX calendar cache read failed (%s)', type(exc).__name__)
        return []


async def _save_confirmed_days(records: list[KrxCalendarDay], observed: datetime) -> None:
    from app.repositories.krx_calendar_repository import store_days

    try:
        days = {r.date: r.is_open for r in records}
        await asyncio.wait_for(asyncio.to_thread(store_days, days, observed), timeout=1)
    except Exception as exc:
        logger.warning('KRX calendar cache write failed (%s)', type(exc).__name__)


def _calendar_records(payload: Any, observed: datetime) -> list[KrxCalendarDay]:
    records: dict[date, KrxCalendarDay] = {}
    conflicts: set[date] = set()
    for row in _extract_kis_calendar_rows(payload):
        record = _parse_kis_calendar_row(row, fetched_at=observed.isoformat())
        if record is None:
            continue
        prior = records.get(record.date)
        if prior is not None and prior.is_open != record.is_open:
            conflicts.add(record.date)
        records[record.date] = record
    return [record for day, record in records.items() if day not in conflicts]


async def _await_maybe_async(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _extract_kis_calendar_rows(payload: Any) -> list[dict[str, Any]]:
    if not isinstance(payload, dict):
        return []
    output = payload.get('output')
    if isinstance(output, list):
        return [item for item in output if isinstance(item, dict)]
    if isinstance(output, dict):
        return [output]
    return []


def _parse_kis_calendar_row(row: dict[str, Any], *, fetched_at: str) -> KrxCalendarDay | None:
    row_date = _parse_kis_calendar_date(
        row.get('bass_dt')
        or row.get('BASS_DT')
        or row.get('base_dt')
        or row.get('BASE_DT')
    )
    if row_date is None:
        return None
    opnd_yn = _normalize_yn(row.get('opnd_yn') or row.get('OPND_YN'))
    is_open = _yn_to_bool(opnd_yn)
    if is_open is None:
        return None
    return KrxCalendarDay(
        date=row_date,
        is_open=is_open,
        calendar_source=CALENDAR_SOURCE_KIS_CHK_HOLIDAY,
        calendar_source_status=CALENDAR_SOURCE_STATUS_OK,
        opnd_yn=opnd_yn,
        raw=dict(row),
        fetched_at=fetched_at,
    )


def _normalize_yn(value: Any) -> str | None:
    if isinstance(value, bool):
        return 'Y' if value else 'N'
    normalized = str(value or '').strip().upper()
    if normalized in {'Y', 'YES', 'TRUE', '1'}:
        return 'Y'
    if normalized in {'N', 'NO', 'FALSE', '0'}:
        return 'N'
    return None


def _yn_to_bool(value: str | None) -> bool | None:
    if value == 'Y':
        return True
    if value == 'N':
        return False
    return None


def _parse_kis_calendar_date(value: Any) -> date | None:
    if isinstance(value, date):
        return value
    text = str(value or '').strip()
    if not text:
        return None
    if len(text) == 8 and text.isdigit():
        try:
            return date(int(text[:4]), int(text[4:6]), int(text[6:8]))
        except ValueError:
            return None
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def _normalize_date(value: date | str) -> date:
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value))


def _exchange_calendar_is_open(value: date) -> bool:
    try:
        return bool(KRX_EXCHANGE_CALENDAR.is_session(pd.Timestamp(value.isoformat())))
    except Exception:
        return False


def get_krx_exchange_calendar_day(
    value: date | str,
    *,
    status: str = CALENDAR_SOURCE_STATUS_FALLBACK,
    error: str | None = None,
) -> KrxCalendarDay:
    normalized = _normalize_date(value)
    return KrxCalendarDay(
        date=normalized,
        is_open=_exchange_calendar_is_open(normalized),
        calendar_source=CALENDAR_SOURCE_EXCHANGE_CALENDARS,
        calendar_source_status=status,
        calendar_source_error=error,
    )


@lru_cache(maxsize=128)
def krx_regular_window(day: date) -> tuple[datetime, datetime]:
    """Local wall-clock bounds. The caller still verifies the trading day with KIS."""
    key = day.isoformat()
    if not _exchange_calendar_is_open(day):
        # Non-session dates have no exchange bounds. Keep the normal clock for
        # historical date-only callers, without granting trading-day authority.
        start = datetime(day.year, day.month, day.day, 9, tzinfo=_KST)
        return start, start.replace(hour=15, minute=30)
    if day == date(2027, 1, 4):
        # KRX notice 20261216003059, independent of calendar package revision.
        start = datetime(2027, 1, 4, 10, tzinfo=_KST)
        return start, start.replace(hour=15, minute=30)
    return (
        KRX_EXCHANGE_CALENDAR.session_open(key).tz_convert(_KST).to_pydatetime(),
        KRX_EXCHANGE_CALENDAR.session_close(key).tz_convert(_KST).to_pydatetime(),
    )


def during_krx_hours(at: datetime, *, include_close: bool = True) -> bool:
    if at.utcoffset() is None:
        return False
    day = at.astimezone(_KST).date()
    if not _exchange_calendar_is_open(day):
        return False
    start, end = krx_regular_window(day)
    return start <= at and (at <= end if include_close else at < end)


def next_krx_session_open_at(now: datetime, *, closed_today: bool = False) -> datetime | None:
    """Next exchange-calendar session open after timezone-aware ``now``, including special late opens (e.g. 10:00)."""
    after = pd.Timestamp(now)
    if closed_today:
        # A KIS-confirmed closure the exchange calendar does not know must not yield today's open.
        after = max(after, pd.Timestamp(datetime.combine(now.date(), datetime.max.time(), tzinfo=now.tzinfo)))
    try:
        return KRX_EXCHANGE_CALENDAR.next_open(after).tz_convert(now.tzinfo or timezone.utc).to_pydatetime()
    except Exception as exc:
        logger.warning('KRX next session open unavailable after %s: %s', now.isoformat(), exc)
        return None


def latest_krx_exchange_calendar_trading_date(
    value: date | str,
    *,
    max_scan_days: int = DEFAULT_KRX_CALENDAR_SCAN_DAYS,
) -> date | None:
    normalized = _normalize_date(value)
    for offset in range(max_scan_days + 1):
        candidate = normalized - timedelta(days=offset)
        if _exchange_calendar_is_open(candidate):
            return candidate
    return None


_calendar_provider: KisKrxTradingCalendarProvider = KisKrxTradingCalendarProvider()


def set_krx_calendar_provider(provider: KisKrxTradingCalendarProvider) -> None:
    global _calendar_provider
    _calendar_provider = provider


def reset_krx_calendar_provider() -> None:
    global _calendar_provider
    _calendar_provider = KisKrxTradingCalendarProvider()


def clear_krx_calendar_cache() -> None:
    _calendar_provider.clear_cache()


def get_krx_calendar_day(value: date | str, *, allow_fallback: bool = True) -> KrxCalendarDay:
    return _calendar_provider.lookup_day(_normalize_date(value), allow_fallback=allow_fallback)


async def async_get_krx_calendar_day(value: date | str, *, allow_fallback: bool = True) -> KrxCalendarDay:
    return await _calendar_provider.lookup_day_async(_normalize_date(value), allow_fallback=allow_fallback)


def is_krx_trading_day(value: date | str, *, allow_fallback: bool = True) -> bool:
    return get_krx_calendar_day(value, allow_fallback=allow_fallback).is_open


async def async_is_krx_trading_day(value: date | str, *, allow_fallback: bool = True) -> bool:
    return (await async_get_krx_calendar_day(value, allow_fallback=allow_fallback)).is_open


def latest_krx_trading_date(
    value: date | str,
    *,
    allow_fallback: bool = True,
    max_scan_days: int = DEFAULT_KRX_CALENDAR_SCAN_DAYS,
) -> date | None:
    normalized = _normalize_date(value)
    for offset in range(max_scan_days + 1):
        candidate = normalized - timedelta(days=offset)
        if is_krx_trading_day(candidate, allow_fallback=allow_fallback):
            return candidate
    return None


async def async_latest_krx_trading_date(
    value: date | str,
    *,
    allow_fallback: bool = True,
    max_scan_days: int = DEFAULT_KRX_CALENDAR_SCAN_DAYS,
) -> date | None:
    normalized = _normalize_date(value)
    for offset in range(max_scan_days + 1):
        candidate = normalized - timedelta(days=offset)
        if await async_is_krx_trading_day(candidate, allow_fallback=allow_fallback):
            return candidate
    return None


def previous_krx_trading_date(
    value: date | str,
    *,
    allow_fallback: bool = True,
    max_scan_days: int = DEFAULT_KRX_CALENDAR_SCAN_DAYS,
) -> date | None:
    normalized = _normalize_date(value)
    for offset in range(1, max_scan_days + 1):
        candidate = normalized - timedelta(days=offset)
        if is_krx_trading_day(candidate, allow_fallback=allow_fallback):
            return candidate
    return None


async def async_previous_krx_trading_date(
    value: date | str,
    *,
    allow_fallback: bool = True,
    max_scan_days: int = DEFAULT_KRX_CALENDAR_SCAN_DAYS,
) -> date | None:
    normalized = _normalize_date(value)
    for offset in range(1, max_scan_days + 1):
        candidate = normalized - timedelta(days=offset)
        if await async_is_krx_trading_day(candidate, allow_fallback=allow_fallback):
            return candidate
    return None


def next_krx_trading_date(
    value: date | str,
    *,
    allow_fallback: bool = True,
    max_scan_days: int = DEFAULT_KRX_CALENDAR_SCAN_DAYS,
) -> date | None:
    normalized = _normalize_date(value)
    for offset in range(1, max_scan_days + 1):
        candidate = normalized + timedelta(days=offset)
        if is_krx_trading_day(candidate, allow_fallback=allow_fallback):
            return candidate
    return None


async def async_next_krx_trading_date(
    value: date | str,
    *,
    allow_fallback: bool = True,
    max_scan_days: int = DEFAULT_KRX_CALENDAR_SCAN_DAYS,
) -> date | None:
    normalized = _normalize_date(value)
    for offset in range(1, max_scan_days + 1):
        candidate = normalized + timedelta(days=offset)
        if await async_is_krx_trading_day(candidate, allow_fallback=allow_fallback):
            return candidate
    return None


def next_krx_open_date_on_or_after(
    value: date | str,
    *,
    allow_fallback: bool = True,
    max_scan_days: int = DEFAULT_KRX_CALENDAR_SCAN_DAYS,
) -> date | None:
    normalized = _normalize_date(value)
    if is_krx_trading_day(normalized, allow_fallback=allow_fallback):
        return normalized
    return next_krx_trading_date(
        normalized,
        allow_fallback=allow_fallback,
        max_scan_days=max_scan_days,
    )


async def async_next_krx_open_date_on_or_after(
    value: date | str,
    *,
    allow_fallback: bool = True,
    max_scan_days: int = DEFAULT_KRX_CALENDAR_SCAN_DAYS,
) -> date | None:
    normalized = _normalize_date(value)
    if await async_is_krx_trading_day(normalized, allow_fallback=allow_fallback):
        return normalized
    return await async_next_krx_trading_date(
        normalized,
        allow_fallback=allow_fallback,
        max_scan_days=max_scan_days,
    )


def market_session_status_for_date(value: date | str) -> str:
    normalized = _normalize_date(value)
    if is_krx_trading_day(normalized):
        return MARKET_SESSION_CLOSED
    if normalized.weekday() >= 5:
        return MARKET_SESSION_WEEKEND
    return MARKET_SESSION_HOLIDAY


async def async_market_session_status_for_date(value: date | str) -> str:
    normalized = _normalize_date(value)
    if await async_is_krx_trading_day(normalized):
        return MARKET_SESSION_CLOSED
    if normalized.weekday() >= 5:
        return MARKET_SESSION_WEEKEND
    return MARKET_SESSION_HOLIDAY


def build_market_session_metadata(
    *,
    requested_date: date | str,
    current_state: Any,
) -> dict[str, Any]:
    normalized_requested_date = _normalize_date(requested_date)
    current_calendar_date = date.fromisoformat(
        str(
            getattr(current_state, 'current_calendar_date', None)
            or str(getattr(current_state, 'server_time', ''))[:10]
        )
    )
    requested_is_current_calendar_date = normalized_requested_date == current_calendar_date
    requested_lookup = get_krx_calendar_day(normalized_requested_date)
    requested_is_trading_day = requested_lookup.is_open
    latest_valid_trading_date = latest_krx_trading_date(normalized_requested_date)

    current_market_state = str(getattr(current_state, 'state', '') or '')
    current_market_reason = str(getattr(current_state, 'reason', '') or '') or None
    current_market_session = str(
        getattr(current_state, 'market_session', None) or market_session_status_for_date(current_calendar_date)
    )

    if requested_is_current_calendar_date:
        status = current_market_session
        reason = current_market_reason
    else:
        status = market_session_status_for_date(normalized_requested_date)
        reason = 'historical_requested_date' if status == MARKET_SESSION_CLOSED else status

    intraday_data_expected = (
        requested_is_current_calendar_date
        and requested_is_trading_day
        and bool(getattr(current_state, 'is_open', False))
    )
    quote_data_expected = intraday_data_expected
    recommendation_basis = (
        RECOMMENDATION_BASIS_LIVE_INTRADAY
        if requested_is_current_calendar_date
        and requested_is_trading_day
        and bool(getattr(current_state, 'is_open', False))
        else RECOMMENDATION_BASIS_LATEST_COMPLETED_EOD
    )

    return {
        'requested_date': normalized_requested_date.isoformat(),
        'current_calendar_date': current_calendar_date.isoformat(),
        'latest_valid_trading_date': (
            latest_valid_trading_date.isoformat() if latest_valid_trading_date is not None else None
        ),
        'requested_date_is_current_calendar_date': requested_is_current_calendar_date,
        'is_trading_day': requested_is_trading_day,
        'requested_date_is_trading_day': requested_is_trading_day,
        'current_calendar_date_is_trading_day': bool(getattr(current_state, 'is_trading_day', False)),
        'status': status,
        'market_state': current_market_state if requested_is_current_calendar_date else None,
        'current_market_state': current_market_state,
        'current_market_session': current_market_session,
        'reason': reason,
        'intraday_data_expected': intraday_data_expected,
        'quote_data_expected': quote_data_expected,
        'recommendation_basis': recommendation_basis,
        'calendar_source': requested_lookup.calendar_source,
        'calendar_source_status': requested_lookup.calendar_source_status,
        'calendar_source_error': requested_lookup.calendar_source_error,
        'current_calendar_source': getattr(current_state, 'calendar_source', None),
        'current_calendar_source_status': getattr(current_state, 'calendar_source_status', None),
        'current_calendar_source_error': getattr(current_state, 'calendar_source_error', None),
    }


async def async_build_market_session_metadata(
    *,
    requested_date: date | str,
    current_state: Any,
) -> dict[str, Any]:
    normalized_requested_date = _normalize_date(requested_date)
    current_calendar_date = date.fromisoformat(
        str(
            getattr(current_state, 'current_calendar_date', None)
            or str(getattr(current_state, 'server_time', ''))[:10]
        )
    )
    requested_is_current_calendar_date = normalized_requested_date == current_calendar_date
    requested_lookup = await async_get_krx_calendar_day(normalized_requested_date)
    requested_is_trading_day = requested_lookup.is_open
    latest_valid_trading_date = await async_latest_krx_trading_date(normalized_requested_date)

    current_market_state = str(getattr(current_state, 'state', '') or '')
    current_market_reason = str(getattr(current_state, 'reason', '') or '') or None
    current_market_session = str(getattr(current_state, 'market_session', None) or '')
    if not current_market_session:
        current_market_session = await async_market_session_status_for_date(current_calendar_date)

    if requested_is_current_calendar_date:
        status = current_market_session
        reason = current_market_reason
    else:
        status = await async_market_session_status_for_date(normalized_requested_date)
        reason = 'historical_requested_date' if status == MARKET_SESSION_CLOSED else status

    intraday_data_expected = (
        requested_is_current_calendar_date
        and requested_is_trading_day
        and bool(getattr(current_state, 'is_open', False))
    )
    quote_data_expected = intraday_data_expected
    recommendation_basis = (
        RECOMMENDATION_BASIS_LIVE_INTRADAY
        if requested_is_current_calendar_date
        and requested_is_trading_day
        and bool(getattr(current_state, 'is_open', False))
        else RECOMMENDATION_BASIS_LATEST_COMPLETED_EOD
    )

    return {
        'requested_date': normalized_requested_date.isoformat(),
        'current_calendar_date': current_calendar_date.isoformat(),
        'latest_valid_trading_date': (
            latest_valid_trading_date.isoformat() if latest_valid_trading_date is not None else None
        ),
        'requested_date_is_current_calendar_date': requested_is_current_calendar_date,
        'is_trading_day': requested_is_trading_day,
        'requested_date_is_trading_day': requested_is_trading_day,
        'current_calendar_date_is_trading_day': bool(getattr(current_state, 'is_trading_day', False)),
        'status': status,
        'market_state': current_market_state if requested_is_current_calendar_date else None,
        'current_market_state': current_market_state,
        'current_market_session': current_market_session,
        'reason': reason,
        'intraday_data_expected': intraday_data_expected,
        'quote_data_expected': quote_data_expected,
        'recommendation_basis': recommendation_basis,
        'calendar_source': requested_lookup.calendar_source,
        'calendar_source_status': requested_lookup.calendar_source_status,
        'calendar_source_error': requested_lookup.calendar_source_error,
        'current_calendar_source': getattr(current_state, 'calendar_source', None),
        'current_calendar_source_status': getattr(current_state, 'calendar_source_status', None),
        'current_calendar_source_error': getattr(current_state, 'calendar_source_error', None),
    }
