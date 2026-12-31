from __future__ import annotations

import asyncio
import copy
import json
import logging
import threading
import time
from dataclasses import dataclass
from datetime import date, datetime, time as datetime_time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import TYPE_CHECKING, Any, Iterable
from zoneinfo import ZoneInfo

import websockets

from app.brokers.kis.client import (
    KISAPIError,
    KISClient,
    KISClientError,
    KISConfigurationError,
    KISHTTPError,
    quote_connections,
)
from app.brokers.kis.provider import kis_client
from app.core.settings import settings
from app.market.clock import async_get_market_state
from app.market.session import (
    during_krx_hours,
    CALENDAR_SOURCE_KIS_CHK_HOLIDAY,
    CALENDAR_SOURCE_STATUS_OK,
    CALENDAR_SOURCE_STATUS_UNAVAILABLE,
)
from app.market.symbol_codes import is_canonical_krx_short_code
from app.quotes.monitoring_session_history import (
    MonitoringLastQuote,
    MonitoringSessionHistory,
    monitoring_session_history,
)

if TYPE_CHECKING:
    from app.quotes.research_tape import ResearchTape

logger = logging.getLogger(__name__)

KST = ZoneInfo('Asia/Seoul')
KIS_REALTIME_PRICE_TR_ID = 'H0STCNT0'
KIS_REALTIME_ORDERBOOK_TR_ID = 'H0STASP0'
KIS_REALTIME_ORDERBOOK_MAX_AGE = timedelta(seconds=2)
_EVENT_MARK_WINDOW = timedelta(seconds=3)
KIS_WAIT_ORDERBOOK_COVERAGE_MAX_AGE = timedelta(seconds=10)
MONITORING_SESSION_CHECKPOINT_SECONDS = 2.0
KIS_REALTIME_MAX_CHANNELS = 41
KIS_UNSUBSCRIBE_ACK_TIMEOUT_SECONDS = 10.0
KIS_REALTIME_PRICE_SOURCE = 'kis_realtime_ws'
KIS_REALTIME_PRICE_PING_INTERVAL_SECONDS = 30.0
KIS_REALTIME_PRICE_PING_TIMEOUT_SECONDS = 10.0
KIS_REALTIME_PRICE_SOURCE_REFRESH_TIMEOUT_SECONDS = 10.0
KIS_REALTIME_PRICE_MARKET_STATE_POLL_SECONDS = 5.0
KIS_REALTIME_PRICE_SOURCE_MAX_FUTURE_SKEW = timedelta(seconds=30)
KIS_REALTIME_MONITORED_SOURCE_SCHEMA_VERSION = (
    'execution_runtime_dashboard_read_model_v1'
)
KIS_REALTIME_MONITORED_SOURCE_ENDPOINT = 'monitored_symbols'
KIS_REALTIME_PRICE_COLUMNS = (
    'MKSC_SHRN_ISCD',
    'STCK_CNTG_HOUR',
    'STCK_PRPR',
    'PRDY_VRSS_SIGN',
    'PRDY_VRSS',
    'PRDY_CTRT',
    'WGHN_AVRG_STCK_PRC',
    'STCK_OPRC',
    'STCK_HGPR',
    'STCK_LWPR',
    'ASKP1',
    'BIDP1',
    'CNTG_VOL',
    'ACML_VOL',
    'ACML_TR_PBMN',
    'SELN_CNTG_CSNU',
    'SHNU_CNTG_CSNU',
    'NTBY_CNTG_CSNU',
    'CTTR',
    'SELN_CNTG_SMTN',
    'SHNU_CNTG_SMTN',
    'CCLD_DVSN',
    'SHNU_RATE',
    'PRDY_VOL_VRSS_ACML_VOL_RATE',
    'OPRC_HOUR',
    'OPRC_VRSS_PRPR_SIGN',
    'OPRC_VRSS_PRPR',
    'HGPR_HOUR',
    'HGPR_VRSS_PRPR_SIGN',
    'HGPR_VRSS_PRPR',
    'LWPR_HOUR',
    'LWPR_VRSS_PRPR_SIGN',
    'LWPR_VRSS_PRPR',
    'BSOP_DATE',
    'NEW_MKOP_CLS_CODE',
    'TRHT_YN',
    'ASKP_RSQN1',
    'BIDP_RSQN1',
    'TOTAL_ASKP_RSQN',
    'TOTAL_BIDP_RSQN',
    'VOL_TNRT',
    'PRDY_SMNS_HOUR_ACML_VOL',
    'PRDY_SMNS_HOUR_ACML_VOL_RATE',
    'HOUR_CLS_CODE',
    'MRKT_TRTM_CLS_CODE',
    'VI_STND_PRC',
    'MARKET_CLS_CODE',
)


class KISRealtimePriceSubscriptionError(RuntimeError):
    pass


@dataclass(frozen=True)
class KISRealtimeMonitoredSymbolSource:
    symbols: tuple[str, ...]
    market_date: str | None
    source_version: datetime | None
    membership_complete: bool
    protected_symbols: tuple[str, ...] = ()
    critical_protected_symbols: tuple[str, ...] = ()


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _parse_iso_datetime(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace('Z', '+00:00'))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(timezone.utc)


def _isoformat(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat()


def _normalize_symbol(value: Any) -> str | None:
    normalized = ''.join(ch for ch in str(value or '').strip().upper() if ch.isalnum())
    return normalized or None


def _normalize_text(value: Any) -> str:
    return str(value or '').strip()


def _parse_decimal(value: Any) -> Decimal | None:
    normalized = _normalize_text(value).replace(',', '')
    if not normalized:
        return None
    try:
        parsed = Decimal(normalized)
    except (InvalidOperation, ValueError):
        return None
    return parsed if parsed.is_finite() else None


def _to_json_number(value: Decimal | None) -> int | float | None:
    if value is None:
        return None
    if value == value.to_integral():
        return int(value)
    return float(value)


def _parse_positive_int(value: Any, *, default: int) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return default
    return max(0, parsed)


def _parse_data_count(value: Any, *, default: int) -> int:
    try:
        parsed = int(str(value or '').strip())
    except ValueError:
        return default
    return max(0, parsed)


def _parse_kis_timestamp(*, business_date: Any, hhmmss: Any, received_at: datetime) -> datetime:
    date_digits = ''.join(ch for ch in _normalize_text(business_date) if ch.isdigit())
    time_digits = ''.join(ch for ch in _normalize_text(hhmmss) if ch.isdigit())
    if len(time_digits) < 6:
        return received_at
    try:
        local_date = (
            datetime.strptime(date_digits[:8], '%Y%m%d').date()
            if len(date_digits) >= 8
            else received_at.astimezone(KST).date()
        )
        local_time = datetime_time(
            hour=int(time_digits[:2]),
            minute=int(time_digits[2:4]),
            second=int(time_digits[4:6]),
        )
        return datetime.combine(local_date, local_time, tzinfo=KST).astimezone(timezone.utc)
    except ValueError:
        return received_at


@dataclass(frozen=True)
class KISRealtimePriceTick:
    symbol: str
    current_price: Decimal | None
    price_as_of: datetime
    received_at: datetime
    change: Decimal | None
    change_pct: Decimal | None
    volume: Decimal | None
    turnover: Decimal | None
    bid_price: Decimal | None
    ask_price: Decimal | None
    trade_halt: bool | None
    raw_fields: dict[str, str]

    def to_public_dict(self, *, price_status: str = 'available') -> dict[str, Any]:
        return {
            'symbol': self.symbol,
            'current_price': _to_json_number(self.current_price),
            'price_as_of': _isoformat(self.price_as_of),
            'price_received_at': _isoformat(self.received_at),
            'price_source': KIS_REALTIME_PRICE_SOURCE,
            'price_status': price_status,
            'change': _to_json_number(self.change),
            'change_pct': _to_json_number(self.change_pct),
            'volume': _to_json_number(self.volume),
            'turnover': _to_json_number(self.turnover),
            'bid_price': _to_json_number(self.bid_price),
            'ask_price': _to_json_number(self.ask_price),
            'trade_halt': self.trade_halt,
        }


def parse_realtime_price_fields(
    fields: dict[str, Any],
    *,
    received_at: datetime | None = None,
) -> KISRealtimePriceTick | None:
    received_at = received_at or _utc_now()
    symbol = _normalize_symbol(fields.get('MKSC_SHRN_ISCD'))
    if not symbol:
        return None
    price_as_of = _parse_kis_timestamp(
        business_date=fields.get('BSOP_DATE'),
        hhmmss=fields.get('STCK_CNTG_HOUR'),
        received_at=received_at,
    )
    trade_halt_text = _normalize_text(fields.get('TRHT_YN')).upper()
    trade_halt = None
    if trade_halt_text:
        trade_halt = trade_halt_text in {'Y', '1', 'TRUE'}
    return KISRealtimePriceTick(
        symbol=symbol,
        current_price=_parse_decimal(fields.get('STCK_PRPR')),
        price_as_of=price_as_of,
        received_at=received_at,
        change=_parse_decimal(fields.get('PRDY_VRSS')),
        change_pct=_parse_decimal(fields.get('PRDY_CTRT')),
        volume=_parse_decimal(fields.get('ACML_VOL')),
        turnover=_parse_decimal(fields.get('ACML_TR_PBMN')),
        bid_price=_parse_decimal(fields.get('BIDP1')),
        ask_price=_parse_decimal(fields.get('ASKP1')),
        trade_halt=trade_halt,
        raw_fields={column: _normalize_text(fields.get(column)) for column in KIS_REALTIME_PRICE_COLUMNS},
    )


def parse_realtime_price_message(
    message: str,
    *,
    expected_tr_id: str = KIS_REALTIME_PRICE_TR_ID,
    received_at: datetime | None = None,
) -> list[KISRealtimePriceTick]:
    received_at = received_at or _utc_now()
    chunks = message.split('|', 3)
    if len(chunks) < 4:
        return []
    encryption_flag, tr_id, data_count_text, payload = chunks
    if tr_id != expected_tr_id or encryption_flag != '0':
        return []

    values = payload.split('^')
    data_count = _parse_data_count(data_count_text, default=0)
    if not data_count or len(values) % data_count:
        return []
    # H0STCNT0 in koreainvestment/open-trading-api b0a0d33b (ccnl_krx)
    # appends MARKET_CLS_CODE to the legacy 46 columns. Never shift the next tick.
    column_count = len(values) // data_count
    if column_count not in {46, 47}:
        return []
    ticks: list[KISRealtimePriceTick] = []
    for start in range(0, len(values), column_count):
        row_values = values[start:start + column_count]
        fields = dict(zip(KIS_REALTIME_PRICE_COLUMNS, row_values))
        tick = parse_realtime_price_fields(fields, received_at=received_at)
        if tick is not None:
            ticks.append(tick)
    return ticks


@dataclass(frozen=True)
class KISRealtimeOrderbook:
    bid: Decimal
    ask: Decimal
    bid_size: int
    ask_size: int
    as_of: datetime
    received_at: datetime


class KISRealtimePriceService:
    def __init__(
        self, *, client: KISClient | None = None, session_history: MonitoringSessionHistory | None = None,
        research_tape: ResearchTape | None = None,
    ) -> None:
        self.client = client or kis_client
        self._task: asyncio.Task[None] | None = None
        self._wait_orderbook_task: asyncio.Task[None] | None = None
        self._session_history = session_history
        self._research_tape = research_tape
        self._opening_at: datetime | None = None
        self._opening_until: datetime | None = None
        self._opening_symbols: tuple[str, ...] = ()
        self._event_symbols_today: set[str] = set()
        self._opening_channels: set[tuple[str, str]] = set()
        self._opening_pending: set[tuple[str, str]] = set()
        self._opening_uncertain: set[tuple[str, str]] = set()
        self._opening_rejected: set[str] = set()
        self._opening_shortfall = (0, 0)
        self._missing_exit_frames: set[tuple[str, str]] | None = None
        self._opening_task: asyncio.Task[None] | None = None
        self._research_errors = 0
        self._research_excluded = 0
        self._session_history_task: asyncio.Task[None] | None = None
        self._pending_session_history: dict[date, dict[str, MonitoringLastQuote | None]] = {}
        self._websocket: Any = None
        self._stop_requested = False
        self._subscription_changed_event: asyncio.Event | None = None
        self._source_refresh_lock: asyncio.Lock | None = None
        self._source_refresh_task: asyncio.Task[KISRealtimeMonitoredSymbolSource | list[str]] | None = None
        self._source_refresh_observation_revision: int | None = None
        self._last_source_refresh_monotonic = 0.0
        self._state_lock = threading.RLock()
        self._prices: dict[str, KISRealtimePriceTick] = {}
        self._sampled_display_prices: dict[str, dict[str, Any]] = {}
        self._base_symbols: set[str] = set()
        self._base_symbol_order: list[str] = []
        self._desired_symbols: set[str] = set()
        self._desired_symbol_order: list[str] = []
        self._protected_symbols: set[str] = set()
        self._critical_protected_symbols: set[str] = set()
        self._observation_revision = 0
        self._last_source_version: datetime | None = None
        self._subscribed_symbols: set[str] = set()
        self._orderbook_symbols: set[str] = set()
        self._rejected_orderbook_symbols: set[str] = set()
        self._pending_unsubscriptions: dict[tuple[str, str], float] = {}
        self._orderbook_fallback_market_date: date | None = None
        self._orderbooks: dict[str, KISRealtimeOrderbook] = {}
        self._wait_orderbook_sampled_symbols: set[str] = set()
        self._wait_orderbook_first_sample_at: datetime | None = None
        self._limited_symbols: set[str] = set()
        self._last_observed_symbols_at: datetime | None = None
        self._health: dict[str, Any] = self._build_health_state()

    def _build_health_state(self) -> dict[str, Any]:
        return {
            'enabled': settings.kis_realtime_price_enabled,
            'configured': False,
            'status': 'idle',
            'websocket_connected': False,
            'market_state': None,
            'market_session_active': False,
            'market_calendar_source': None,
            'market_calendar_source_status': None,
            'market_calendar_source_error': None,
            'market_session_open_at': None,
            'market_session_close_at': None,
            'environment': self.client._environment(),
            'tr_id': self._price_tr_id(),
            'ws_url': self.client.websocket_url(),
            'max_subscriptions': settings.kis_realtime_price_max_subscriptions,
            'desired_symbols': [],
            'protected_symbols': [],
            'critical_protected_symbols': [],
            'subscribed_symbols': [],
            'limited_symbols': [],
            'last_observed_symbols_at': None,
            'last_source_version': None,
            'last_subscription_refresh_at': None,
            'last_connected_at': None,
            'last_disconnected_at': None,
            'last_message_received_at': None,
            'last_price_received_at': None,
            'last_error': None,
            'reconnect_attempts': 0,
            'consecutive_failures': 0,
            'approval': {
                'status': 'idle',
                'updated_at': None,
                'message': None,
            },
            'subscription': {
                'status': 'idle',
                'updated_at': None,
                'message': None,
            },
            'metrics': {
                'messages_received': 0,
                'system_messages': 0,
                'price_messages_received': 0,
                'prices_ingested': 0,
                'parse_errors': 0,
                'invalid_trade_frames': 0,
                'subscription_refreshes': 0,
                'source_results_ignored': 0,
                'subscribe_requests': 0,
                'unsubscribe_requests': 0,
            },
        }

    def _price_tr_id(self) -> str:
        return _normalize_text(settings.kis_realtime_price_tr_id) or KIS_REALTIME_PRICE_TR_ID

    def _is_configured(self) -> tuple[bool, str | None]:
        if not settings.kis_realtime_price_enabled:
            return False, 'disabled_by_config'
        if not settings.kis_app_key or not settings.kis_app_secret:
            return False, 'missing_kis_credentials'
        return True, None

    def _set_status(self, status: str) -> None:
        configured, reason = self._is_configured()
        with self._state_lock:
            self._health['enabled'] = settings.kis_realtime_price_enabled
            self._health['configured'] = configured
            self._health['status'] = status
            self._health['environment'] = self.client._environment()
            self._health['tr_id'] = self._price_tr_id()
            self._health['ws_url'] = self.client.websocket_url()
            self._health['max_subscriptions'] = settings.kis_realtime_price_max_subscriptions
            self._sync_health_symbols_locked()
            if not configured and reason:
                self._health['last_error'] = {
                    'stage': 'configuration',
                    'fatal': True,
                    'retryable': False,
                    'message': reason,
                    'occurred_at': _isoformat(_utc_now()),
                }

    def _sync_health_symbols_locked(self) -> None:
        ordered_symbols = self._ordered_desired_symbols_locked()
        self._health['desired_symbols'] = ordered_symbols
        self._health['protected_symbols'] = sorted(self._protected_symbols)
        self._health['critical_protected_symbols'] = sorted(
            self._critical_protected_symbols
        )
        self._health['subscribed_symbols'] = sorted(self._subscribed_symbols)
        self._health['orderbook_subscribed_symbols'] = sorted(self._orderbook_symbols)
        self._health['pending_unsubscribe_count'] = len(self._pending_unsubscriptions)
        self._health['limited_symbols'] = sorted(self._limited_symbols)
        self._health['last_observed_symbols_at'] = _isoformat(self._last_observed_symbols_at)

    def _record_error(self, *, stage: str, message: str, fatal: bool, retryable: bool) -> None:
        now = _utc_now()
        with self._state_lock:
            self._health['last_error'] = {
                'stage': stage,
                'fatal': fatal,
                'retryable': retryable,
                'message': message,
                'occurred_at': _isoformat(now),
            }
            self._health['consecutive_failures'] = int(self._health['consecutive_failures']) + 1
            self._health['status'] = 'fatal' if fatal else 'reconnecting'

    def _mark_connected(self) -> None:
        with self._state_lock:
            self._health['status'] = 'connected'
            self._health['websocket_connected'] = True
            self._health['last_connected_at'] = _isoformat(_utc_now())
            self._health['consecutive_failures'] = 0
            self._subscribed_symbols.clear()
            self._opening_channels.clear()
            self._opening_pending.clear()
            self._opening_uncertain.clear()
            self._orderbook_symbols.clear()
            self._rejected_orderbook_symbols.clear()
            self._pending_unsubscriptions.clear()
            self._orderbooks.clear()
            self._sync_health_symbols_locked()

    def _mark_disconnected(self) -> None:
        with self._state_lock:
            self._health['websocket_connected'] = False
            self._health['last_disconnected_at'] = _isoformat(_utc_now())
            self._subscribed_symbols.clear()
            self._opening_channels.clear()
            self._opening_pending.clear()
            self._opening_uncertain.clear()
            self._orderbook_symbols.clear()
            self._rejected_orderbook_symbols.clear()
            self._pending_unsubscriptions.clear()
            self._orderbooks.clear()
            self._sync_health_symbols_locked()

    def _increment_reconnect_attempt(self) -> None:
        with self._state_lock:
            self._health['reconnect_attempts'] = int(self._health['reconnect_attempts']) + 1

    @staticmethod
    def _market_session_is_active(market: Any) -> bool:
        server_time = _parse_iso_datetime(
            getattr(market, 'server_time', None)
        )
        session_open_at = _parse_iso_datetime(
            getattr(market, 'session_open_at', None)
        )
        session_close_at = _parse_iso_datetime(
            getattr(market, 'session_close_at', None)
        )
        now = _utc_now()
        return bool(
            str(getattr(market, 'market', '') or '').strip().upper()
            == 'KRX'
            and str(getattr(market, 'state', '') or '').strip().upper()
            == 'OPEN'
            and bool(getattr(market, 'is_trading_day', False))
            and bool(getattr(market, 'is_open', False))
            and getattr(market, 'calendar_source', None)
            == CALENDAR_SOURCE_KIS_CHK_HOLIDAY
            and getattr(market, 'calendar_source_status', None)
            == CALENDAR_SOURCE_STATUS_OK
            and server_time is not None
            and session_open_at is not None
            and session_close_at is not None
            and session_open_at <= server_time <= session_close_at
            and session_open_at <= now <= session_close_at
        )

    def _recorded_market_session_is_active(self, *, at: datetime | None = None) -> bool:
        with self._state_lock:
            active = bool(self._health.get('market_session_active'))
            session_open_at = _parse_iso_datetime(
                self._health.get('market_session_open_at')
            )
            session_close_at = _parse_iso_datetime(
                self._health.get('market_session_close_at')
            )
        observed_at = at if at is not None else _utc_now()
        return bool(
            active
            and session_open_at is not None
            and session_close_at is not None
            and session_open_at <= observed_at <= session_close_at
        )

    def _record_market_session(self, market: Any, *, active: bool) -> str:
        market_state = (
            str(getattr(market, 'state', '') or '').strip().upper()
            or 'UNKNOWN'
        )
        with self._state_lock:
            self._health['market_state'] = market_state
            self._health['market_session_active'] = active
            self._health['market_calendar_source'] = getattr(
                market,
                'calendar_source',
                None,
            )
            self._health['market_calendar_source_status'] = getattr(
                market,
                'calendar_source_status',
                None,
            )
            self._health['market_calendar_source_error'] = getattr(
                market,
                'calendar_source_error',
                None,
            )
            self._health['market_session_open_at'] = getattr(
                market,
                'session_open_at',
                None,
            )
            self._health['market_session_close_at'] = getattr(
                market,
                'session_close_at',
                None,
            )
        return market_state

    def _set_market_idle(self, market: Any) -> None:
        market_state = self._record_market_session(market, active=False)
        with self._state_lock:
            self._health['websocket_connected'] = False
        idle_state = (
            'unverified'
            if market_state == 'OPEN'
            else market_state.lower()
        )
        self._set_status(f'idle_market_{idle_state}')

    def _set_market_state_unverified(self, *, error: str) -> None:
        with self._state_lock:
            self._health['market_state'] = 'UNKNOWN'
            self._health['market_session_active'] = False
            self._health['market_calendar_source'] = None
            self._health[
                'market_calendar_source_status'
            ] = CALENDAR_SOURCE_STATUS_UNAVAILABLE
            self._health['market_calendar_source_error'] = error
            self._health['market_session_open_at'] = None
            self._health['market_session_close_at'] = None
            self._health['websocket_connected'] = False
            self._health['status'] = 'idle_market_unverified'
            self._sync_health_symbols_locked()

    async def start(self) -> None:
        self._set_status('starting')
        configured, reason = self._is_configured()
        if not settings.kis_realtime_price_enabled:
            self._set_status('disabled')
            return
        if not configured:
            logger.info('KIS realtime prices not started: %s', reason)
            self._set_status('config_missing')
            return
        if self._task is not None and not self._task.done():
            return
        directory = settings.krx_research_tape_dir.strip()
        if directory and not settings.kis_use_mock and self._research_tape is None:
            try:
                from app.quotes.research_tape import ResearchTape

                tape = ResearchTape(directory)
                tape.start()
                self._research_tape = tape
            except Exception:
                self._research_errors += 1
                logger.warning('Optional KRX research recorder unavailable')
        self._stop_requested = False
        self._subscription_changed_event = asyncio.Event()
        self._source_refresh_lock = asyncio.Lock()
        self._task = asyncio.create_task(
            self._run(),
            name='kis-realtime-prices',
        )
        self._wait_orderbook_task = asyncio.create_task(
            self._run_wait_orderbooks(),
            name='kis-wait-orderbooks',
        )
        if self._session_history is not None:
            self._session_history_task = asyncio.create_task(
                self._run_session_checkpoints(), name='kis-monitoring-session-history',
            )

    async def stop(self) -> None:
        self._stop_requested = True
        task = self._task
        source_refresh_task = self._source_refresh_task
        websocket = self._websocket
        self._task = None
        orderbook_task = self._wait_orderbook_task
        self._wait_orderbook_task = None
        if orderbook_task is not None:
            orderbook_task.cancel()
        self._source_refresh_task = None
        self._source_refresh_observation_revision = None
        self._websocket = None
        with self._state_lock:
            self._health['websocket_connected'] = False
            self._health['market_session_active'] = False

        if self._subscription_changed_event is not None:
            self._subscription_changed_event.set()

        if websocket is not None:
            try:
                await websocket.close()
            except Exception:
                logger.debug('Ignoring realtime price websocket close failure during shutdown', exc_info=True)

        if task is not None:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

        opening_task, self._opening_task = self._opening_task, None
        if opening_task and not opening_task.done():
            opening_task.cancel()
            await asyncio.gather(opening_task, return_exceptions=True)
        self._opening_at = None
        self._opening_until = None
        self._opening_symbols = ()
        self._event_symbols_today.clear()
        self._missing_exit_frames = None
        if source_refresh_task is not None and not source_refresh_task.done():
            source_refresh_task.cancel()
            try:
                await source_refresh_task
            except asyncio.CancelledError:
                pass

        if orderbook_task is not None:
            await asyncio.gather(orderbook_task, return_exceptions=True)
        history_task = self._session_history_task
        self._session_history_task = None
        if history_task is not None:
            # The checkpoint's file write must finish before the final flush.
            await asyncio.gather(history_task, return_exceptions=True)
        await self._flush_session_history()
        tape, self._research_tape = self._research_tape, None
        if tape is not None:
            try:
                await asyncio.to_thread(tape.stop)
                logger.info(
                    'KRX tape shutdown counters invalid_trade_frames=%d excluded_trades=%d recorder_errors=%d writer=%s',
                    self._health['metrics']['invalid_trade_frames'], self._research_excluded,
                    self._research_errors, tape.stats(),
                )
            except Exception:
                self._research_errors += 1
        self._set_status('stopped')

    def _research_accepts_clock_lead(self, lead: timedelta) -> bool:
        if self._research_tape is None:
            return False
        from app.quotes.research_tape import MAX_EXCHANGE_LEAD

        return lead <= MAX_EXCHANGE_LEAD

    def _offer_research(self, **event: Any) -> None:
        if self._research_tape is not None:
            try:
                self._research_tape.offer(event)
            except Exception:
                self._research_errors += 1
                return
            if not self._missing_exit_frames:
                return
            with self._state_lock:
                pending, end = self._missing_exit_frames, self._opening_until
                key = event['source'], event['symbol']
                if not pending or not end or key not in pending:
                    return
                # A print up to three seconds before the first book can qualify.
                start = end - _EVENT_MARK_WINDOW
                if key[0] == KIS_REALTIME_PRICE_TR_ID:
                    start -= _EVENT_MARK_WINDOW
                if start <= event['observed_at'] <= event['received_at'] < end:
                    pending.discard(key)

    async def _run_session_checkpoints(self) -> None:
        while not self._stop_requested:
            await self._flush_session_history()
            await asyncio.sleep(MONITORING_SESSION_CHECKPOINT_SECONDS)

    async def _flush_session_history(self) -> None:
        if self._session_history is None:
            return
        with self._state_lock:
            pending = {day: rows.copy() for day, rows in self._pending_session_history.items()}
        for day, rows in pending.items():
            try:
                await asyncio.to_thread(self._session_history.record, day, rows)
            except Exception:
                logger.exception('Could not save KRX monitoring history for %s', day)
                continue
            with self._state_lock:
                if self._pending_session_history.get(day) == rows:
                    self._pending_session_history.pop(day, None)

    @staticmethod
    def _normalize_monitored_symbols(
        symbols: Iterable[Any],
        *,
        preserve_order: bool,
    ) -> list[str]:
        if preserve_order:
            seen: set[str] = set()
            normalized_symbols = []
            for value in symbols:
                symbol = _normalize_symbol(value)
                if symbol and symbol not in seen:
                    seen.add(symbol)
                    normalized_symbols.append(symbol)
        else:
            normalized_symbols = sorted(
                {
                    symbol
                    for value in symbols
                    if (symbol := _normalize_symbol(value))
                }
            )
        return normalized_symbols

    def _replace_monitored_symbols(
        self,
        normalized_symbols: list[str],
        *,
        trigger: str,
        source_version: datetime | None = None,
    ) -> dict[str, Any]:
        with self._state_lock:
            before = set(self._desired_symbols)
            before_order = list(self._desired_symbol_order)
            self._base_symbols = set(normalized_symbols)
            self._base_symbol_order = list(normalized_symbols)
            self._desired_symbols = set(normalized_symbols)
            self._desired_symbol_order = list(normalized_symbols)
            self._protected_symbols.intersection_update(self._desired_symbols)
            self._critical_protected_symbols.intersection_update(
                self._desired_symbols
            )
            self._observation_revision += 1
            self._last_observed_symbols_at = _utc_now()
            if source_version is not None:
                self._last_source_version = source_version
                self._health['last_source_version'] = _isoformat(source_version)
            self._target_symbols_snapshot_locked()
            changed = before != self._desired_symbols or before_order != self._desired_symbol_order
            if changed:
                self._health['subscription']['message'] = f'symbols_observed:{trigger}'
                self._health['subscription']['updated_at'] = _isoformat(self._last_observed_symbols_at)
        if changed and self._subscription_changed_event is not None:
            self._subscription_changed_event.set()
        return self.subscription_snapshot()

    def observe_monitored_symbols(
        self,
        symbols: Iterable[Any],
        *,
        trigger: str,
        preserve_order: bool = False,
    ) -> dict[str, Any]:
        return self._replace_monitored_symbols(
            self._normalize_monitored_symbols(
                symbols,
                preserve_order=preserve_order,
            ),
            trigger=trigger,
        )

    @classmethod
    def _runtime_monitored_source_from_payload(
        cls,
        payload: dict[str, Any],
    ) -> KISRealtimeMonitoredSymbolSource:
        raw_items = payload.get('items')
        items = raw_items if isinstance(raw_items, list) else []
        source_items_are_valid = bool(
            isinstance(raw_items, list)
            and all(
                isinstance(item, dict)
                and isinstance(item.get('symbol'), str)
                and item['symbol'] == item['symbol'].strip()
                and is_canonical_krx_short_code(item['symbol'])
                for item in raw_items
            )
        )
        source_symbols = cls._normalize_monitored_symbols(
            (
                item.get('symbol')
                for item in items
                if isinstance(item, dict)
            ),
            preserve_order=True,
        )
        symbols = [
            symbol
            for symbol in source_symbols
            if is_canonical_krx_short_code(symbol)
        ]
        source_symbols_are_krx = len(symbols) == len(source_symbols)
        protected_symbols = [
            symbol
            for symbol in cls._normalize_monitored_symbols(
                (
                    item.get('symbol')
                    for item in items
                    if isinstance(item, dict)
                    and cls._runtime_monitored_item_is_protected(item)
                ),
                preserve_order=True,
            )
            if symbol in symbols
        ]
        critical_protected_symbols = [
            symbol
            for symbol in cls._normalize_monitored_symbols(
                (
                    item.get('symbol')
                    for item in items
                    if isinstance(item, dict)
                    and cls._runtime_monitored_item_protection_priority(item)
                    == 2
                ),
                preserve_order=True,
            )
            if symbol in symbols
        ]
        freshness = (
            payload.get('freshness')
            if isinstance(payload.get('freshness'), dict)
            else {}
        )
        source_coverage = (
            payload.get('source_coverage')
            if isinstance(payload.get('source_coverage'), dict)
            else {}
        )
        realtime_subscription = (
            payload.get('realtime_subscription')
            if isinstance(payload.get('realtime_subscription'), dict)
            else {}
        )
        desired_symbols = realtime_subscription.get('desired_symbols')
        desired_symbol_count = realtime_subscription.get(
            'desired_symbol_count'
        )
        subscription_summary_is_valid = bool(
            isinstance(desired_symbols, list)
            and desired_symbols == symbols
            and isinstance(desired_symbol_count, int)
            and not isinstance(desired_symbol_count, bool)
            and desired_symbol_count == len(symbols)
        )
        market_date = (
            str(payload['market_date'])
            if payload.get('market_date') is not None
            else None
        )
        source_version = _parse_iso_datetime(freshness.get('generated_at'))
        source_version_is_plausible = bool(
            source_version is not None
            and source_version
            <= _utc_now() + KIS_REALTIME_PRICE_SOURCE_MAX_FUTURE_SKEW
        )
        return KISRealtimeMonitoredSymbolSource(
            symbols=tuple(symbols),
            market_date=market_date,
            source_version=source_version,
            membership_complete=bool(
                market_date
                and source_version
                and source_version_is_plausible
                and source_items_are_valid
                and source_symbols_are_krx
                and subscription_summary_is_valid
                and source_coverage.get('membership_complete') is True
                and freshness.get('schema_version')
                == KIS_REALTIME_MONITORED_SOURCE_SCHEMA_VERSION
                and freshness.get('endpoint')
                == KIS_REALTIME_MONITORED_SOURCE_ENDPOINT
                and freshness.get('market_date') == market_date
                and freshness.get('status') == 'fresh'
                and freshness.get('is_stale') is False
                and freshness.get('is_partial') is False
                and freshness.get('refreshing') is False
            ),
            protected_symbols=tuple(protected_symbols),
            critical_protected_symbols=tuple(
                critical_protected_symbols
            ),
        )

    @staticmethod
    def _runtime_monitored_item_is_protected(item: dict[str, Any]) -> bool:
        return (
            KISRealtimePriceService._runtime_monitored_item_protection_priority(
                item
            )
            > 0
        )

    @staticmethod
    def _runtime_monitored_item_protection_priority(
        item: dict[str, Any],
    ) -> int:
        monitoring_state = _normalize_text(item.get('monitoring_state')).lower()
        if (
            item.get('held_position')
            or (_parse_decimal(item.get('position_quantity')) or Decimal('0'))
            > Decimal('0')
        ):
            return 2
        if item.get('exec_monitoring_active') is True:
            return 1
        if monitoring_state in {'watching_target_stop', 'reconciling'}:
            return 1
        return 0

    def observe_runtime_monitored_payload(
        self,
        payload: dict[str, Any],
        *,
        trigger: str,
        expected_observation_revision: int | None = None,
    ) -> dict[str, Any]:
        return self._apply_runtime_monitored_source(
            self._runtime_monitored_source_from_payload(payload),
            trigger=trigger,
            expected_observation_revision=expected_observation_revision,
        )

    def observation_revision(self) -> int:
        with self._state_lock:
            return self._observation_revision

    def _apply_runtime_monitored_source(
        self,
        source: KISRealtimeMonitoredSymbolSource,
        *,
        trigger: str,
        expected_observation_revision: int | None,
    ) -> dict[str, Any]:
        incoming_base_order = list(dict.fromkeys(source.symbols))
        incoming_base_symbols = set(incoming_base_order)
        incoming_protected = set(source.protected_symbols).intersection(
            incoming_base_symbols
        )
        incoming_critical = set(
            source.critical_protected_symbols
        ).intersection(incoming_protected)
        source_membership_complete = bool(source.membership_complete)
        subscription_changed = False
        with self._state_lock:
            now = _utc_now()
            current_market_date = now.astimezone(KST).date().isoformat()
            source_is_stale = bool(
                source.source_version is not None
                and self._last_source_version is not None
                and source.source_version < self._last_source_version
            )
            source_is_future = bool(
                source.source_version is not None
                and source.source_version
                > now + KIS_REALTIME_PRICE_SOURCE_MAX_FUTURE_SKEW
            )
            source_is_superseded = bool(
                expected_observation_revision is not None
                and expected_observation_revision != self._observation_revision
            )
            wrong_market_date = bool(
                source.market_date is not None
                and source.market_date != current_market_date
            )
            source_rejected = bool(
                source_is_stale
                or source_is_future
                or source_is_superseded
                or wrong_market_date
            )
            current_base_order = [
                symbol
                for symbol in self._base_symbol_order
                if symbol in self._base_symbols
            ]
            current_base_order.extend(
                sorted(self._base_symbols.difference(current_base_order))
            )
            same_source_version = bool(
                source.source_version is not None
                and source.source_version == self._last_source_version
            )
            same_source_facts = bool(
                incoming_base_order == current_base_order
                and incoming_protected == self._protected_symbols
                and incoming_critical == self._critical_protected_symbols
            )
            base_is_cached_noop = bool(
                not source_rejected
                and same_source_version
                and same_source_facts
            )
            if base_is_cached_noop:
                return self.subscription_snapshot()

            before_desired = set(self._desired_symbols)
            before_order = list(self._desired_symbol_order)
            before_base = set(self._base_symbols)
            before_protected = set(self._protected_symbols)
            before_critical = set(self._critical_protected_symbols)
            revision_required = False
            observed_membership = False

            if source_rejected:
                self._health['metrics']['source_results_ignored'] += 1
            elif not base_is_cached_noop:
                if same_source_version:
                    source_membership_complete = False
                if not source_membership_complete and not incoming_base_order:
                    if (
                        source.market_date == current_market_date
                        and source.source_version is not None
                    ):
                        self._last_source_version = source.source_version
                        self._health['last_source_version'] = _isoformat(
                            source.source_version
                        )
                        revision_required = True
                    self._health['metrics']['source_results_ignored'] += 1
                else:
                    if source_membership_complete:
                        next_protected = set(incoming_protected)
                        next_critical = set(incoming_critical)
                        next_secondary = next_protected - next_critical
                        next_base_order = [
                            *(
                                symbol
                                for symbol in incoming_base_order
                                if symbol in next_critical
                            ),
                            *(
                                symbol
                                for symbol in incoming_base_order
                                if symbol in next_secondary
                            ),
                            *(
                                symbol
                                for symbol in incoming_base_order
                                if symbol not in next_protected
                            ),
                        ]
                    else:
                        current_protected = (
                            self._protected_symbols
                            & self._base_symbols
                        )
                        current_critical = (
                            self._critical_protected_symbols
                            & current_protected
                        )
                        current_secondary = (
                            current_protected - current_critical
                        )
                        incoming_secondary = (
                            incoming_protected - incoming_critical
                        )
                        next_critical = current_critical | incoming_critical
                        next_secondary = (
                            current_secondary | incoming_secondary
                        ) - next_critical
                        next_protected = next_critical | next_secondary
                        seen: set[str] = set()

                        def append_unseen(
                            ordered: list[str],
                            values: Iterable[str],
                        ) -> None:
                            for symbol in values:
                                if symbol not in seen:
                                    seen.add(symbol)
                                    ordered.append(symbol)

                        next_base_order: list[str] = []
                        append_unseen(
                            next_base_order,
                            (
                                symbol
                                for symbol in incoming_base_order
                                if symbol in incoming_critical
                                and symbol in current_critical
                            ),
                        )
                        append_unseen(
                            next_base_order,
                            (
                                symbol
                                for symbol in incoming_base_order
                                if symbol in incoming_critical
                                and symbol not in current_critical
                            ),
                        )
                        append_unseen(
                            next_base_order,
                            (
                                symbol
                                for symbol in current_base_order
                                if symbol in current_critical
                                and symbol not in incoming_critical
                            ),
                        )
                        append_unseen(
                            next_base_order,
                            (
                                symbol
                                for symbol in incoming_base_order
                                if symbol in incoming_secondary
                                and symbol in current_secondary
                            ),
                        )
                        append_unseen(
                            next_base_order,
                            (
                                symbol
                                for symbol in incoming_base_order
                                if symbol in incoming_secondary
                                and symbol not in current_secondary
                            ),
                        )
                        append_unseen(
                            next_base_order,
                            (
                                symbol
                                for symbol in current_base_order
                                if symbol in current_secondary
                                and symbol not in incoming_secondary
                                and symbol not in next_critical
                            ),
                        )
                        append_unseen(
                            next_base_order,
                            (
                                symbol
                                for symbol in current_base_order
                                if symbol not in next_protected
                            ),
                        )
                        append_unseen(
                            next_base_order,
                            (
                                symbol
                                for symbol in incoming_base_order
                                if symbol not in next_protected
                            ),
                        )
                    self._base_symbol_order = list(next_base_order)
                    self._base_symbols = set(next_base_order)
                    self._protected_symbols = next_protected.intersection(
                        self._base_symbols
                    )
                    self._critical_protected_symbols = (
                        next_critical.intersection(self._base_symbols)
                    )
                    if (
                        source.market_date == current_market_date
                        and source.source_version is not None
                    ):
                        self._last_source_version = source.source_version
                        self._health['last_source_version'] = _isoformat(
                            source.source_version
                        )
                    revision_required = True
                    observed_membership = True

            next_base_order = [
                symbol
                for symbol in self._base_symbol_order
                if symbol in self._base_symbols
            ]
            next_base_order.extend(
                sorted(self._base_symbols.difference(next_base_order))
            )
            protected_base_order = [
                symbol
                for symbol in next_base_order
                if symbol in self._protected_symbols
            ]
            passive_base_order = [
                symbol
                for symbol in next_base_order
                if symbol not in self._protected_symbols
            ]
            self._desired_symbol_order = list(
                dict.fromkeys(
                    [
                        *protected_base_order,
                        *passive_base_order,
                    ]
                )
            )
            self._desired_symbols = set(self._desired_symbol_order)
            subscription_changed = bool(
                before_desired != self._desired_symbols
                or before_order != self._desired_symbol_order
                or before_protected != self._protected_symbols
                or before_critical != self._critical_protected_symbols
            )
            partition_state_changed = bool(
                before_base != self._base_symbols
                or before_protected != self._protected_symbols
                or before_critical != self._critical_protected_symbols
            )
            if revision_required:
                self._observation_revision += 1
            if observed_membership:
                self._last_observed_symbols_at = now
            if revision_required or partition_state_changed:
                self._target_symbols_snapshot_locked()
            if subscription_changed:
                self._health['subscription']['message'] = (
                    f'symbols_observed:{trigger}'
                )
                self._health['subscription']['updated_at'] = _isoformat(
                    self._last_observed_symbols_at or now
                )
        if subscription_changed and self._subscription_changed_event is not None:
            self._subscription_changed_event.set()
        return self.subscription_snapshot()

    async def refresh_subscription_source_if_due(self, *, trigger: str, force: bool = False) -> dict[str, Any]:
        interval = max(1.0, float(settings.kis_realtime_price_subscription_refresh_seconds))
        now_monotonic = time.monotonic()
        existing_source_task = self._source_refresh_task
        if existing_source_task is not None and not existing_source_task.done():
            return self.subscription_snapshot()
        if (
            not force
            and (now_monotonic - self._last_source_refresh_monotonic) < interval
            and existing_source_task is None
        ):
            return self.subscription_snapshot()
        if self._source_refresh_lock is None:
            self._source_refresh_lock = asyncio.Lock()
        async with self._source_refresh_lock:
            now_monotonic = time.monotonic()
            source_task = self._source_refresh_task
            if (
                source_task is None
                and not force
                and (now_monotonic - self._last_source_refresh_monotonic) < interval
            ):
                return self.subscription_snapshot()
            if source_task is None:
                self._last_source_refresh_monotonic = now_monotonic
                with self._state_lock:
                    self._source_refresh_observation_revision = (
                        self._observation_revision
                    )
                source_task = asyncio.create_task(
                    self._load_runtime_monitored_symbols(trigger=trigger),
                    name='kis-realtime-price-symbol-source',
                )
                self._source_refresh_task = source_task
            try:
                symbols = await asyncio.wait_for(
                    asyncio.shield(source_task),
                    timeout=KIS_REALTIME_PRICE_SOURCE_REFRESH_TIMEOUT_SECONDS,
                )
            except TimeoutError:
                message = (
                    'monitored-symbol refresh timed out after '
                    f'{KIS_REALTIME_PRICE_SOURCE_REFRESH_TIMEOUT_SECONDS:g}s'
                )
                self._record_error(
                    stage='subscription_source',
                    message=message,
                    fatal=False,
                    retryable=True,
                )
                logger.warning('KIS realtime price %s', message)
            except Exception as exc:
                if self._source_refresh_task is source_task:
                    self._source_refresh_task = None
                    self._source_refresh_observation_revision = None
                self._record_error(
                    stage='subscription_source',
                    message=str(exc),
                    fatal=False,
                    retryable=True,
                )
                logger.warning('KIS realtime price monitored-symbol refresh failed: %s', exc)
            else:
                expected_observation_revision = (
                    self._source_refresh_observation_revision
                )
                if self._source_refresh_task is source_task:
                    self._source_refresh_task = None
                    self._source_refresh_observation_revision = None
                with self._state_lock:
                    self._health['metrics']['subscription_refreshes'] += 1
                    self._health['last_subscription_refresh_at'] = _isoformat(_utc_now())
                source = (
                    symbols
                    if isinstance(symbols, KISRealtimeMonitoredSymbolSource)
                    else KISRealtimeMonitoredSymbolSource(
                        # Unversioned legacy results may add symbols but cannot
                        # prove that a missing symbol should be removed.
                        symbols=tuple(
                            self._normalize_monitored_symbols(
                                symbols,
                                preserve_order=True,
                            )
                        ),
                        market_date=None,
                        source_version=None,
                        membership_complete=False,
                    )
                )
                self._apply_runtime_monitored_source(
                    source,
                    trigger=trigger,
                    expected_observation_revision=(
                        expected_observation_revision
                    ),
                )
        return self.subscription_snapshot()

    async def _load_runtime_monitored_symbols(
        self,
        *,
        trigger: str,
    ) -> KISRealtimeMonitoredSymbolSource:
        from app.orders.exec_integration import signal_decider_exec_integration_service

        return await signal_decider_exec_integration_service.load_realtime_monitored_symbol_source(
            trigger=f'kis_realtime_price:{trigger}',
        )

    def _fresh_display_tick_locked(self, symbol: str, now: datetime) -> bool:
        tick = self._prices.get(symbol)
        freshness = timedelta(seconds=min(2.0, settings.kis_realtime_price_stale_after_seconds))
        return bool(
            symbol in self._subscribed_symbols and symbol not in self._limited_symbols
            and tick and tick.symbol == symbol and not tick.trade_halt
            and tick.current_price is not None and tick.current_price > 0
            and tick.bid_price is not None and tick.ask_price is not None
            and 0 < tick.bid_price <= tick.ask_price
            and tick.price_as_of.astimezone(KST).date() == now.date()
            and timedelta(0) <= now - tick.price_as_of <= freshness
            and timedelta(0) <= now - tick.received_at <= freshness
        )

    async def _run_wait_orderbooks(self) -> None:
        async with quote_connections(self.client):
            await self._sample_wait_orderbooks()

    async def _sample_wait_orderbooks(self) -> None:
        from app.agent_context.wait_price_observations import wait_price_observations

        previous_confirmation = ''
        while not self._stop_requested:
            local_now = _utc_now().astimezone(KST)
            wait_symbols = wait_price_observations.symbols(local_now.date())
            with self._state_lock:
                # WAIT evidence still needs the independent ask/size sample.
                symbols = sorted(set(wait_symbols) | {
                    symbol for symbol in self._desired_symbols
                    if not self._fresh_display_tick_locked(symbol, local_now)
                })
            if (
                not symbols or not self._recorded_market_session_is_active()
                or not during_krx_hours(local_now, include_close=False)
            ):
                await asyncio.sleep(2)
                continue
            sampled = set()
            first_sample_at = None
            failures = 0
            confirmation_candidates = set()
            for offset in range(0, len(symbols), 30):
                if not self._recorded_market_session_is_active():
                    break
                if offset and self.client._environment() == 'demo':
                    await asyncio.sleep(1.1)
                batch = symbols[offset:offset + 30]
                try:
                    rows = await self.client.fetch_domestic_multi_quotes(batch)
                except KISClientError:
                    failures += 1
                    continue
                received_at = _utc_now()
                received, candidates = await asyncio.to_thread(
                    self._record_wait_ask_samples, batch, rows, received_at,
                )
                if received and first_sample_at is None:
                    first_sample_at = received_at
                sampled.update(received)
                confirmation_candidates.update(candidates)
            if confirmation_candidates and self._recorded_market_session_is_active():
                symbol = min(
                    confirmation_candidates,
                    key=lambda candidate: (candidate <= previous_confirmation, candidate),
                )
                previous_confirmation = symbol
                if self.client._environment() == 'demo':
                    await asyncio.sleep(1.1)
                await self._confirm_wait_ask(symbol)
            with self._state_lock:
                self._wait_orderbook_sampled_symbols = sampled
                self._wait_orderbook_first_sample_at = first_sample_at
                self._health['wait_orderbook_observation'] = {
                    'requested_count': len(wait_symbols), 'sampled_count': len(sampled),
                    'failed_batches': failures, 'last_sample_at': _isoformat(_utc_now()),
                }
            await asyncio.sleep(2 if self.client._environment() == 'demo' else 1)

    def _record_wait_ask_samples(
        self, batch: list[str], rows: list[dict[str, Any]], received_at: datetime,
    ) -> tuple[set[str], set[str]]:
        from app.agent_context.wait_price_observations import wait_price_observations

        sampled: set[str] = set()
        confirmation_candidates: set[str] = set()
        wait_symbols = set(wait_price_observations.symbols(received_at.astimezone(KST).date()))
        for row in rows:
            symbol = _normalize_symbol(row.get('inter_shrn_iscd'))
            if symbol is None or symbol not in batch:
                continue
            price = _parse_decimal(row.get('inter2_prpr'))
            ask = _parse_decimal(row.get('inter2_askp'))
            bid = _parse_decimal(row.get('inter2_bidp'))
            previous_close = _parse_decimal(row.get('inter2_prdy_clpr'))
            if price is not None and price <= 0:
                price = None
            valid_book = ask is not None and bid is not None and 0 < bid <= ask
            if price is not None:
                change = price - previous_close if previous_close is not None and previous_close > 0 else None
                with self._state_lock:
                    # REST snapshots have no exchange trade time and must never become execution ticks.
                    self._sampled_display_prices[symbol] = {
                        'current_price': _to_json_number(price),
                        'price_as_of': _isoformat(received_at),
                        'price_received_at': _isoformat(received_at),
                        'price_time_basis': 'received_at',
                        'price_source': 'kis_rest_multi_quote',
                        'previous_close_price': _to_json_number(previous_close),
                        'change': _to_json_number(change),
                        'change_pct': _to_json_number(_parse_decimal(row.get('prdy_ctrt'))),
                        'bid_price': _to_json_number(bid) if valid_book else None,
                        'ask_price': _to_json_number(ask) if valid_book else None,
                    }

            if self._research_tape is not None and (price is not None or valid_book):
                # Keep the displayed quantities from this row, never total depth or a prior quote.
                self._offer_research(
                    source='rest', symbol=symbol, received_at=received_at, observed_at=None,
                    price=price, bid=bid if valid_book else None, ask=ask if valid_book else None,
                    bid_size=row.get('shnu_rsqn'), ask_size=row.get('seln_rsqn'),
                )

            # Non-WAIT monitoring samples provide display prices, never passive execution evidence.
            if symbol not in wait_symbols:
                continue
            size_text = _normalize_text(row.get('seln_rsqn'))
            if (
                ask is None or bid is None or not 0 < bid <= ask
                or not size_text.isascii() or not size_text.isdecimal() or int(size_text) <= 0
            ):
                continue
            sampled.add(symbol)
            if wait_price_observations.observe_ask(
                symbol, ask, int(size_text), price_as_of=None,
                received_at=received_at, source='kis_orderbook_rest_sample',
            ):
                confirmation_candidates.add(symbol)
        with self._state_lock:
            for key in list(self._sampled_display_prices):
                if key not in self._desired_symbols:
                    self._sampled_display_prices.pop(key, None)
        return sampled, confirmation_candidates

    async def _confirm_wait_ask(self, symbol: str) -> None:
        from app.agent_context.wait_price_observations import wait_price_observations

        try:
            response = await self.client.fetch_domestic_orderbook(symbol)
        except KISClientError:
            return
        received_at = _utc_now()
        book = response.get('output1')
        if not isinstance(book, dict):
            return
        hour = _normalize_text(book.get('aspr_acpt_hour'))
        as_of = _parse_kis_timestamp(business_date=None, hhmmss=hour, received_at=received_at)
        size_text = _normalize_text(book.get('askp_rsqn1'))
        ask = _parse_decimal(book.get('askp1'))
        bid = _parse_decimal(book.get('bidp1'))
        if (
            hour != as_of.astimezone(KST).strftime('%H%M%S')
            or not size_text.isascii() or not size_text.isdecimal()
            or ask is None or bid is None or not 0 < bid <= ask
        ):
            return
        bid_size_text = _normalize_text(book.get('bidp_rsqn1'))
        if self._research_tape is not None:
            self._offer_research(
                source='rest_book', symbol=symbol, observed_at=as_of, received_at=received_at,
                bid=bid, ask=ask, bid_size=bid_size_text, ask_size=size_text,
                depth=[
                    [book.get(f'{key}{level}') for key in ('askp', 'bidp', 'askp_rsqn', 'bidp_rsqn')]
                    for level in range(1, 11)
                ],
            )
        await asyncio.to_thread(
            wait_price_observations.observe_ask,
            symbol, ask, int(size_text), price_as_of=as_of, received_at=received_at,
            source='kis_orderbook_rest_confirmed',
        )
        if bid_size_text.isascii() and bid_size_text.isdecimal():
            await asyncio.to_thread(
                wait_price_observations.observe_bid,
                symbol, bid, int(bid_size_text), price_as_of=as_of, received_at=received_at,
                source='kis_orderbook_rest_confirmed',
            )

    async def _run(self) -> None:
        base_reconnect_delay = max(
            0.5,
            float(settings.kis_realtime_reconnect_base_delay_seconds),
        )
        reconnect_delay = base_reconnect_delay
        max_reconnect_delay = max(reconnect_delay, float(settings.kis_realtime_reconnect_max_delay_seconds))

        while not self._stop_requested:
            stage = 'market_state'
            try:
                market = await async_get_market_state()
                if not self._market_session_is_active(market):
                    reconnect_delay = base_reconnect_delay
                    self._set_market_idle(market)
                    await self._wait_for_change_or_timeout(
                        settings.kis_realtime_price_idle_poll_seconds
                    )
                    continue
                self._record_market_session(market, active=True)

                stage = 'subscription_source'
                await self.refresh_subscription_source_if_due(
                    trigger='background',
                    force=False,
                )
                stage = 'market_state'
                market = await async_get_market_state()
                if not self._market_session_is_active(market):
                    reconnect_delay = base_reconnect_delay
                    self._set_market_idle(market)
                    continue
                self._record_market_session(market, active=True)
                if not await self._has_stream_targets():
                    reconnect_delay = base_reconnect_delay
                    self._set_status('idle_no_symbols')
                    await self._wait_for_change_or_timeout(
                        settings.kis_realtime_price_idle_poll_seconds
                    )
                    continue

                stage = 'approval'
                approval = await self.client.issue_approval_key()
                with self._state_lock:
                    self._health['approval'] = {
                        'status': 'succeeded',
                        'updated_at': _isoformat(_utc_now()),
                        'message': 'approval_key_issued',
                    }

                stage = 'market_state'
                market = await async_get_market_state()
                if not self._market_session_is_active(market):
                    reconnect_delay = base_reconnect_delay
                    self._set_market_idle(market)
                    continue
                self._record_market_session(market, active=True)

                stage = 'connect'
                async with websockets.connect(
                    self.client.websocket_url(),
                    ping_interval=KIS_REALTIME_PRICE_PING_INTERVAL_SECONDS,
                    ping_timeout=KIS_REALTIME_PRICE_PING_TIMEOUT_SECONDS,
                ) as websocket:
                    stage = 'market_state'
                    market = await async_get_market_state()
                    if not self._market_session_is_active(market):
                        reconnect_delay = base_reconnect_delay
                        self._set_market_idle(market)
                        continue
                    self._record_market_session(market, active=True)
                    self._websocket = websocket
                    self._mark_connected()
                    stage = 'subscription'
                    await self._sync_subscriptions(websocket, approval_key=approval['approval_key'])

                    next_market_state_check = 0.0
                    while not self._stop_requested:
                        now_monotonic = time.monotonic()
                        if now_monotonic >= next_market_state_check:
                            stage = 'market_state'
                            current_market = await async_get_market_state()
                            if not self._market_session_is_active(
                                current_market
                            ):
                                reconnect_delay = base_reconnect_delay
                                self._set_market_idle(current_market)
                                break
                            self._record_market_session(
                                current_market,
                                active=True,
                            )
                            next_market_state_check = (
                                time.monotonic()
                                + KIS_REALTIME_PRICE_MARKET_STATE_POLL_SECONDS
                            )
                        stage = 'receive'
                        await self._receive_or_refresh(
                            websocket,
                            approval_key=approval['approval_key'],
                        )
                        if not await self._has_stream_targets():
                            break
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                fatal = self._is_fatal_error(exc)
                retryable = self._is_retryable_error(exc)
                self._record_error(
                    stage='subscription' if isinstance(exc, KISRealtimePriceSubscriptionError) else stage,
                    message=str(exc),
                    fatal=fatal,
                    retryable=retryable,
                )
                if stage == 'market_state':
                    reconnect_delay = base_reconnect_delay
                    self._set_market_state_unverified(error=str(exc))
                    self._mark_disconnected()
                    self._websocket = None
                    if self._stop_requested:
                        break
                    await self._wait_for_change_or_timeout(
                        settings.kis_realtime_price_idle_poll_seconds
                    )
                    continue
                self._mark_disconnected()
                self._websocket = None
                if fatal or self._stop_requested:
                    break
                self._increment_reconnect_attempt()
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, max_reconnect_delay)
            else:
                reconnect_delay = base_reconnect_delay
                self._mark_disconnected()
                self._websocket = None

    async def _receive_or_refresh(
        self,
        websocket: Any,
        *,
        approval_key: str,
    ) -> None:
        interval = max(1.0, float(settings.kis_realtime_price_subscription_refresh_seconds))
        event = self._subscription_changed_event
        wait_timeout = min(1.0, interval)
        try:
            message = await asyncio.wait_for(websocket.recv(), timeout=wait_timeout)
        except TimeoutError:
            message = None

        if message is not None:
            await self._handle_message(websocket, message)

        if event is not None and event.is_set():
            event.clear()
            await self._sync_subscriptions(
                websocket,
                approval_key=approval_key,
            )
            return
        # Release opening channels before a potentially slow source refresh.
        if self._opening_channels and not self._opening_window(_utc_now()):
            await self._sync_subscriptions(websocket, approval_key=approval_key)
            return
        # Live removals need their ACKs first. Optional cleanup must not stall live membership.
        if not (self._pending_unsubscriptions.keys() - self._opening_pending):
            await self.refresh_subscription_source_if_due(trigger='background', force=False)
        await self._sync_subscriptions(websocket, approval_key=approval_key)

    async def _wait_for_change_or_timeout(self, timeout_seconds: float) -> None:
        event = self._subscription_changed_event
        timeout = max(1.0, float(timeout_seconds))
        if event is None:
            await asyncio.sleep(timeout)
            return
        try:
            await asyncio.wait_for(event.wait(), timeout=timeout)
        except TimeoutError:
            return
        finally:
            event.clear()

    def _is_fatal_error(self, exc: Exception) -> bool:
        if isinstance(exc, (KISConfigurationError, KISAPIError)):
            return True
        if isinstance(exc, KISHTTPError) and exc.status_code is not None and 400 <= exc.status_code < 500:
            return True
        return False

    def _is_retryable_error(self, exc: Exception) -> bool:
        if isinstance(exc, KISClientError):
            return exc.retryable
        return not self._is_fatal_error(exc)

    def _ordered_desired_symbols_locked(self) -> list[str]:
        ordered = [
            symbol
            for symbol in self._desired_symbol_order
            if symbol in self._desired_symbols
        ]
        if len(ordered) < len(self._desired_symbols):
            ordered.extend(sorted(self._desired_symbols - set(ordered)))
        return ordered

    def _channel_limit(self) -> int:
        return min(
            _parse_positive_int(settings.kis_realtime_price_max_subscriptions, default=40),
            KIS_REALTIME_MAX_CHANNELS,
        )

    def _orderbook_targets_locked(self, desired: list[str]) -> list[str]:
        book_capacity = max(0, self._channel_limit() - 1)
        if not book_capacity or self._orderbook_fallback_market_date == _utc_now().astimezone(KST).date():
            return []
        candidates = self._protected_symbols - self._rejected_orderbook_symbols
        return sorted(
            (symbol for symbol in desired if symbol in candidates),
            key=lambda symbol: symbol not in self._critical_protected_symbols,
        )[:book_capacity]

    def _target_symbols_snapshot_locked(self) -> tuple[list[str], list[str]]:
        desired = self._ordered_desired_symbols_locked()
        trade_capacity = self._channel_limit() - len(self._orderbook_targets_locked(desired))
        allowed = desired[:trade_capacity]
        limited = desired[trade_capacity:]
        self._limited_symbols = set(limited)
        self._sync_health_symbols_locked()
        return allowed, limited

    def _target_symbols_snapshot(self) -> tuple[list[str], list[str]]:
        with self._state_lock:
            return self._target_symbols_snapshot_locked()

    async def _read_event_symbols(
        self, directory: str, start: datetime, opening: datetime, closing: datetime,
    ) -> None:
        try:
            from app.quotes.opening_research import closing_symbols, opening_symbols

            if start == opening:
                read = asyncio.to_thread(opening_symbols, Path(directory), opening)
            else:
                read = asyncio.to_thread(closing_symbols, Path(directory), opening, closing)
            symbols = await asyncio.wait_for(read, timeout=3.0)
        except (OSError, LookupError, TypeError, ValueError, RuntimeError, OverflowError, AttributeError, ImportError) as exc:
            logger.warning('Skipping optional KRX event tape at %s (%s)', start, type(exc).__name__)
            return
        with self._state_lock:
            if self._opening_at == start:
                self._opening_symbols = symbols
                self._event_symbols_today.update(symbols)
                if start != opening and symbols:
                    self._missing_exit_frames = {
                        (channel, code) for code in symbols
                        for channel in (KIS_REALTIME_PRICE_TR_ID, KIS_REALTIME_ORDERBOOK_TR_ID)
                    }
                logger.info('KRX event tape candidates=%d start=%s', len(symbols), start)

    async def _has_stream_targets(self) -> bool:
        live, _ = self._target_symbols_snapshot()
        directory = settings.krx_opening_panel_dir.strip()
        if (not directory or self._research_tape is None or settings.kis_use_mock
                or self._price_tr_id() != KIS_REALTIME_PRICE_TR_ID):
            return bool(live)
        with self._state_lock:
            opening = _parse_iso_datetime(self._health.get('market_session_open_at'))
            closing = _parse_iso_datetime(self._health.get('market_session_close_at'))
            now = _utc_now()
            pending = self._missing_exit_frames
            if pending is not None and self._opening_until and now >= self._opening_until:
                missing_trades = sum(channel == KIS_REALTIME_PRICE_TR_ID for channel, _ in pending)
                logger.log(
                    logging.WARNING if pending else logging.INFO,
                    'KRX exit tape end=%s missing_trade_frames=%d missing_book_frames=%d',
                    self._opening_until, missing_trades, len(pending) - missing_trades,
                )
                self._missing_exit_frames = None
            if not opening or not closing or not self._recorded_market_session_is_active(at=now):
                return bool(live)
            opening = opening.astimezone(KST)
            start, end = opening, opening + timedelta(minutes=15)
            if now >= end:
                # Warm up the socket a minute before the three-second exit observation.
                exit_at = closing.astimezone(KST) - timedelta(minutes=11)
                start, end = exit_at - timedelta(minutes=1), exit_at + _EVENT_MARK_WINDOW
                if not start <= now < end:
                    return bool(live)
            if start != self._opening_at:
                if not self._opening_at or self._opening_at.date() != start.date():
                    self._event_symbols_today.clear()
                self._opening_at, self._opening_until = start, end
                self._opening_symbols = ()
                self._opening_rejected.clear()
                self._opening_shortfall = (0, 0)
                self._opening_task = asyncio.create_task(self._read_event_symbols(directory, start, opening, closing))
        # Never wait on research storage before subscribing a live watch.
        if live:
            return True
        if self._opening_task and not self._opening_task.done():
            await asyncio.gather(self._opening_task, return_exceptions=True)
        with self._state_lock:
            return bool(self._opening_targets_locked(set()))

    def _opening_window(self, stamp: datetime) -> bool:
        return (self._opening_at is not None and self._opening_until is not None
                and self._opening_at <= stamp < self._opening_until)

    def _opening_targets_locked(self, live: set[tuple[str, str]]) -> set[tuple[str, str]]:
        now = _utc_now()
        extra: set[tuple[str, str]] = set()
        if not self._opening_symbols or not self._opening_window(now):
            return extra
        budget = KIS_REALTIME_MAX_CHANNELS - int(settings.kis_realtime_order_notice_enabled)
        spare = min(self._channel_limit(), budget) - len(live) - len(self._opening_uncertain)
        fallback = self._orderbook_fallback_market_date == now.astimezone(KST).date()
        limited = unavailable = 0
        for symbol in self._opening_symbols:
            pair = {(KIS_REALTIME_PRICE_TR_ID, symbol), (KIS_REALTIME_ORDERBOOK_TR_ID, symbol)}
            if (fallback or symbol in self._opening_rejected or symbol in self._rejected_orderbook_symbols
                    or not pair.isdisjoint(self._opening_uncertain)):
                unavailable += 1
                continue
            missing = pair - live
            if len(missing) <= spare:
                extra.update(missing)
                spare -= len(missing)
            else:
                limited += 1
        if self._opening_shortfall != (limited, unavailable):
            self._opening_shortfall = (limited, unavailable)
            if limited or unavailable:
                logger.warning('KRX event tape capacity_limited=%d unavailable=%d', limited, unavailable)
        return extra

    def _quarantine_opening_channel_locked(self, key: tuple[str, str]) -> None:
        # Keep its budget reserved until a late ACK or socket close. Research
        # cannot make a healthy live socket reconnect just to regain capacity.
        self._opening_rejected.add(key[1])
        self._opening_channels.discard(key)
        self._opening_pending.discard(key)
        self._pending_unsubscriptions.pop(key, None)
        self._opening_uncertain.add(key)

    async def _sync_subscriptions(self, websocket: Any, *, approval_key: str) -> None:
        if not self._recorded_market_session_is_active():
            return
        price_tr_id = self._price_tr_id()
        with self._state_lock:
            now_monotonic = time.monotonic()
            overdue = {
                key for key, deadline in self._pending_unsubscriptions.items()
                if now_monotonic >= deadline
            }
            for key in overdue & self._opening_pending:
                self._quarantine_opening_channel_locked(key)
                overdue.remove(key)
            if overdue:
                reason = 'KIS unsubscribe acknowledgment timed out'
                if any(channel == KIS_REALTIME_ORDERBOOK_TR_ID for channel, _ in overdue):
                    self._record_orderbook_fallback_locked(_utc_now().astimezone(KST).date(), reason)
                raise KISRealtimePriceSubscriptionError(reason)
            allowed_symbols, limited_symbols = self._target_symbols_snapshot_locked()
            book_targets = self._orderbook_targets_locked(self._ordered_desired_symbols_locked())
            channel_symbols = {
                price_tr_id: self._subscribed_symbols,
                KIS_REALTIME_ORDERBOOK_TR_ID: self._orderbook_symbols,
            }
            target = {(price_tr_id, symbol) for symbol in allowed_symbols}
            target.update((KIS_REALTIME_ORDERBOOK_TR_ID, symbol) for symbol in book_targets)
            if target & self._opening_uncertain or len(target) + len(self._opening_uncertain) > self._channel_limit():
                raise KISRealtimePriceSubscriptionError('Live watch needs an unconfirmed KIS channel')
            revision = self._observation_revision
            extra = self._opening_targets_locked(target)
            # Promote/demote shared registrations without sending duplicate KIS requests.
            for channel, symbol in self._opening_channels & target:
                if symbol in self._opening_rejected:
                    raise KISRealtimePriceSubscriptionError('Live watch needs a rejected KIS channel')
                channel_symbols[channel].add(symbol)
                self._opening_channels.remove((channel, symbol))
            for channel, symbol in extra:
                if symbol in channel_symbols[channel]:
                    channel_symbols[channel].remove(symbol)
                    self._opening_channels.add((channel, symbol))
                    if channel == KIS_REALTIME_ORDERBOOK_TR_ID:
                        self._orderbooks.pop(symbol, None)
            subscribed = {(channel, symbol) for channel, symbols in channel_symbols.items() for symbol in symbols}
            subscribed.update(self._opening_channels)
            # Keep the same priority when sending as when allocating the spare slots.
            research_additions = sorted(
                extra - subscribed, key=lambda key: (self._opening_symbols.index(key[1]), key[0]),
            )

        for tr_id, symbol in sorted(subscribed - target - extra):
            if not self._recorded_market_session_is_active():
                return
            await self._send_subscription(
                websocket, approval_key=approval_key, symbol=symbol, tr_id=tr_id,
                tr_type=settings.kis_realtime_price_unsubscribe_tr_type,
            )
            with self._state_lock:
                channel_symbols[tr_id].discard(symbol)
                if (tr_id, symbol) in self._opening_channels:
                    self._opening_channels.remove((tr_id, symbol))
                    self._opening_pending.add((tr_id, symbol))
                self._pending_unsubscriptions[(tr_id, symbol)] = time.monotonic() + KIS_UNSUBSCRIBE_ACK_TIMEOUT_SECONDS
                if tr_id == KIS_REALTIME_ORDERBOOK_TR_ID:
                    self._orderbooks.pop(symbol, None)
                self._health['metrics']['unsubscribe_requests'] += 1

        # Send live subscriptions first. Yield to any newer live roster before
        # starting a research pair or recycling an unconfirmed channel.
        for tr_id, symbol in sorted(target - subscribed) + research_additions:
            research = (tr_id, symbol) in extra
            if research and (self._pending_unsubscriptions or revision != self._observation_revision
                             or not self._opening_window(_utc_now())):
                break
            if not self._recorded_market_session_is_active():
                return
            with self._state_lock:
                occupied = (sum(map(len, channel_symbols.values())) + len(self._opening_channels)
                            + len(self._pending_unsubscriptions) + len(self._opening_uncertain))
                if occupied >= self._channel_limit():
                    break
                if (tr_id, symbol) in self._pending_unsubscriptions:
                    continue
            await self._send_subscription(
                websocket, approval_key=approval_key, symbol=symbol, tr_id=tr_id, tr_type='1',
            )
            with self._state_lock:
                if research:
                    self._opening_channels.add((tr_id, symbol))
                else:
                    channel_symbols[tr_id].add(symbol)
                self._health['metrics']['subscribe_requests'] += 1

        with self._state_lock:
            status = ('limited' if limited_symbols else 'subscribed') if target else 'idle_no_symbols'
            self._health['status'] = status
            self._health['subscription'] = {
                'status': 'succeeded' if status == 'subscribed' else 'idle' if not target else status,
                'updated_at': _isoformat(_utc_now()),
                'message': (
                    f'{len(limited_symbols)} symbol(s) limited by configured max'
                    if limited_symbols else 'subscriptions_current' if target else 'no_monitored_symbols'
                ),
            }
            self._sync_health_symbols_locked()

    async def _send_subscription(
        self,
        websocket: Any,
        *,
        approval_key: str,
        symbol: str,
        tr_type: str,
        tr_id: str | None = None,
    ) -> None:
        message = {
            'header': {
                'approval_key': approval_key,
                'custtype': 'P',
                'tr_type': str(tr_type),
                'content-type': 'utf-8',
            },
            'body': {
                'input': {
                    'tr_id': tr_id or self._price_tr_id(),
                    'tr_key': symbol,
                }
            },
        }
        await websocket.send(json.dumps(message))
        pause_seconds = max(0.0, float(settings.kis_realtime_price_subscribe_pause_seconds))
        if pause_seconds:
            await asyncio.sleep(pause_seconds)

    async def _handle_message(self, websocket: Any, message: Any) -> None:
        received_at = _utc_now()
        text_message = message if isinstance(message, str) else message.decode('utf-8', errors='ignore')
        with self._state_lock:
            self._health['metrics']['messages_received'] += 1
            self._health['last_message_received_at'] = _isoformat(received_at)

        if text_message.startswith('{'):
            await self._handle_system_message(websocket, text_message, received_at=received_at)
            return
        if text_message.startswith(f'0|{KIS_REALTIME_ORDERBOOK_TR_ID}|'):
            self._ingest_orderbook_message(text_message, received_at=received_at)
            return
        self.ingest_price_message(text_message, received_at=received_at)

    async def _handle_system_message(self, websocket: Any, message: str, *, received_at: datetime) -> None:
        payload = json.loads(message)
        header = payload.get('header') or {}
        body = payload.get('body') or {}
        tr_id = _normalize_text(header.get('tr_id'))

        with self._state_lock:
            self._health['metrics']['system_messages'] += 1

        if tr_id == 'PINGPONG':
            await websocket.pong(message)
            return

        if tr_id not in {self._price_tr_id(), KIS_REALTIME_ORDERBOOK_TR_ID}:
            return

        result_code = _normalize_text(body.get('rt_cd'))
        message_code = _normalize_text(body.get('msg_cd'))
        symbol = self._system_message_symbol(header=header, body=body)
        if result_code == '0' and message_code == 'OPSP0001' and symbol:
            with self._state_lock:
                self._pending_unsubscriptions.pop((tr_id, symbol), None)
                self._opening_pending.discard((tr_id, symbol))
                self._opening_uncertain.discard((tr_id, symbol))
                if (
                    self._session_history is not None
                    and tr_id == self._price_tr_id()
                    and symbol in self._subscribed_symbols
                    and self._recorded_market_session_is_active(at=received_at)
                ):
                    market_date = received_at.astimezone(KST).date()
                    self._pending_session_history.setdefault(market_date, {}).setdefault(symbol, None)
                self._sync_health_symbols_locked()
            return
        message_text = _normalize_text(body.get('msg1')) or 'system_message'
        if result_code and result_code != '0':
            failed_symbol = symbol
            failure_message = (
                f'{message_text} (rt_cd={result_code}, symbol={failed_symbol})'
                if failed_symbol
                else f'{message_text} (rt_cd={result_code})'
            )
            with self._state_lock:
                if failed_symbol:
                    key = (tr_id, failed_symbol)
                    if key in self._opening_uncertain:
                        return
                    if key in self._opening_pending:
                        self._quarantine_opening_channel_locked(key)
                        return
                    if key in self._opening_channels:
                        self._opening_rejected.add(failed_symbol)
                        # If the broker might still hold the registration, send
                        # one normal unsubscribe on the next synchronization.
                        if message_code not in {'OPSP0002', 'OPSP0003'}:
                            self._opening_channels.discard(key)
                        return
                if tr_id == KIS_REALTIME_ORDERBOOK_TR_ID:
                    market_date = received_at.astimezone(KST).date()
                    if self._orderbook_fallback_market_date == market_date:
                        return
                    self._health['last_orderbook_subscription_error'] = failure_message
                    if (
                        failed_symbol in self._orderbook_symbols
                        and message_code not in {'OPSP0002', 'OPSP0003'}
                    ):
                        self._orderbook_symbols.discard(failed_symbol)
                        self._rejected_orderbook_symbols.add(failed_symbol)
                        self._orderbooks.pop(failed_symbol, None)
                        self._sync_health_symbols_locked()
                        return
                    # The broker may still reserve an unconfirmed channel. Reset once
                    # and keep trades on the next socket without retrying books today.
                    self._record_orderbook_fallback_locked(market_date, failure_message)
                elif failed_symbol:
                    self._subscribed_symbols.discard(failed_symbol)
                else:
                    self._subscribed_symbols.clear()
                self._health['status'] = 'reconnecting'
                self._health['subscription'] = {
                    'status': 'failed',
                    'updated_at': _isoformat(received_at),
                    'message': failure_message,
                    'result_code': result_code,
                    'failed_symbol': failed_symbol,
                }
                self._sync_health_symbols_locked()
            raise KISRealtimePriceSubscriptionError(failure_message)

    def _record_orderbook_fallback_locked(self, market_date: date, reason: str) -> None:
        self._orderbook_fallback_market_date = market_date
        self._health['orderbook_fallback_market_date'] = market_date.isoformat()
        self._health['last_orderbook_subscription_error'] = reason
        self._orderbooks.clear()

    def _ingest_orderbook_message(self, message: str, *, received_at: datetime) -> None:
        chunks = message.split('|', 3)
        if len(chunks) != 4:
            return
        _, _, count_text, payload = chunks
        values = payload.split('^')
        count = _parse_data_count(count_text, default=0)
        if not count or len(values) % count:
            return
        width = len(values) // count
        # KIS publishes 63 columns today. The legacy 59-column frame shares these offsets.
        if width not in {59, 63}:
            return
        observations = []
        live_books = []
        with self._state_lock:
            for offset in range(0, len(values), width):
                symbol, hour, session_class = values[offset:offset + 3]
                research = (KIS_REALTIME_ORDERBOOK_TR_ID, symbol) in self._opening_channels
                if research:
                    if not self._opening_window(received_at):
                        continue
                elif symbol not in self._orderbook_symbols:
                    continue
                if len(hour) != 6 or not hour.isascii() or not hour.isdecimal():
                    self._orderbooks.pop(symbol, None)
                    continue
                try:
                    exchange_time = datetime.strptime(hour, '%H%M%S').time()
                except ValueError:
                    self._orderbooks.pop(symbol, None)
                    continue
                as_of = datetime.combine(received_at.astimezone(KST).date(), exchange_time, KST)
                previous = self._orderbooks.get(symbol)
                if previous and as_of < previous.as_of:
                    continue
                ask = _parse_decimal(values[offset + 3])
                bid = _parse_decimal(values[offset + 13])
                ask_size = _parse_decimal(values[offset + 23])
                bid_size = _parse_decimal(values[offset + 33])
                if (
                    session_class != '0' or not during_krx_hours(as_of, include_close=False)
                    or received_at - as_of > KIS_REALTIME_ORDERBOOK_MAX_AGE
                    or (as_of > received_at and not self._research_accepts_clock_lead(as_of - received_at))
                    or ask is None or bid is None or not 0 < bid <= ask
                    or ask_size is None or not 0 < ask_size == ask_size.to_integral_value()
                    or bid_size is None or not 0 < bid_size == bid_size.to_integral_value()
                ):
                    self._orderbooks.pop(symbol, None)
                    continue
                book = KISRealtimeOrderbook(
                    bid=bid, ask=ask, bid_size=int(bid_size), ask_size=int(ask_size),
                    as_of=as_of, received_at=received_at,
                )
                if self._research_tape is not None and (not research or self._opening_window(as_of)):
                    observations.append((symbol, book, offset))
                if research:
                    continue
                if as_of > received_at:
                    self._orderbooks.pop(symbol, None)
                    continue
                self._orderbooks[symbol] = book
                live_books.append((symbol, book))
        from app.agent_context.wait_price_observations import wait_price_observations

        for symbol, book, offset in observations:
            self._offer_research(
                source=KIS_REALTIME_ORDERBOOK_TR_ID, symbol=symbol,
                observed_at=book.as_of, received_at=book.received_at,
                bid=book.bid, ask=book.ask, bid_size=book.bid_size, ask_size=book.ask_size,
                depth=[[values[offset + col + level] for col in (3, 13, 23, 33)] for level in range(10)],
                auction_price=values[offset + 47],
            )
        for symbol, book in live_books:
            wait_price_observations.observe_ask(
                symbol, book.ask, book.ask_size, price_as_of=book.as_of, received_at=book.received_at,
                source='kis_orderbook_websocket',
            )
            wait_price_observations.observe_bid(
                symbol, book.bid, book.bid_size, price_as_of=book.as_of, received_at=book.received_at,
                source='kis_orderbook_websocket',
            )

    def orderbooks_snapshot(self, *, now: datetime | None = None) -> dict[str, Any]:
        now = now or _utc_now()
        with self._state_lock:
            market_open = self._recorded_market_session_is_active()
            connected = market_open and self._health['websocket_connected']
            sampled_at = self._wait_orderbook_first_sample_at
            session_close_at = _parse_iso_datetime(self._health.get('market_session_close_at'))
            coverage_expires_at = None
            if market_open and sampled_at and sampled_at <= now:
                coverage_expires_at = sampled_at + KIS_WAIT_ORDERBOOK_COVERAGE_MAX_AGE
                if session_close_at is not None:
                    coverage_expires_at = min(coverage_expires_at, session_close_at)
                if now >= coverage_expires_at:
                    coverage_expires_at = None
            return {
                'connected': connected,
                'passive_quote_symbols': sorted(self._wait_orderbook_sampled_symbols) if coverage_expires_at else [],
                'passive_quote_expires_at': _isoformat(coverage_expires_at),
                'items': [
                    {
                        'symbol': symbol,
                        'bid_price': _to_json_number(book.bid), 'ask_price': _to_json_number(book.ask),
                        'bid_size': book.bid_size, 'ask_size': book.ask_size,
                        'price_as_of': _isoformat(book.as_of),
                        'price_received_at': _isoformat(book.received_at),
                        'source': 'kis_orderbook_ws',
                    }
                    for symbol, book in self._orderbooks.items()
                    if connected and symbol in self._protected_symbols
                    and timedelta(0) <= now - book.as_of <= KIS_REALTIME_ORDERBOOK_MAX_AGE
                ],
            }

    @staticmethod
    def _system_message_symbol(*, header: dict[str, Any], body: dict[str, Any]) -> str | None:
        output = body.get('output') if isinstance(body.get('output'), dict) else {}
        input_payload = body.get('input') if isinstance(body.get('input'), dict) else {}
        for source in (header, output, input_payload, body):
            for key in ('tr_key', 'trkey', 'symbol', 'MKSC_SHRN_ISCD'):
                if symbol := _normalize_symbol(source.get(key)):
                    return symbol
        return None

    def ingest_price_message(
        self,
        message: str,
        *,
        received_at: datetime | None = None,
    ) -> list[dict[str, Any]]:
        received_at = received_at or _utc_now()
        ticks = parse_realtime_price_message(
            message,
            expected_tr_id=self._price_tr_id(),
            received_at=received_at,
        )
        if not ticks:
            with self._state_lock:
                self._health['metrics']['parse_errors'] += 1
                if message.startswith(f'0|{self._price_tr_id()}|'):
                    self._health['metrics']['invalid_trade_frames'] += 1
            return []
        verified = []
        live_ticks = []
        with self._state_lock:
            self._health['metrics']['price_messages_received'] += 1
            self._health['metrics']['prices_ingested'] += len(ticks)
            self._health['last_price_received_at'] = _isoformat(received_at)
            for tick in ticks:
                # A morning removal may still be unconfirmed after the close roster replaces it.
                research = tick.symbol in self._event_symbols_today and tick.symbol not in self._subscribed_symbols
                if research:
                    # A stale frame can arrive after unsubscribe or before registration.
                    if ((KIS_REALTIME_PRICE_TR_ID, tick.symbol) not in self._opening_channels
                            or not self._opening_window(received_at) or not self._opening_window(tick.price_as_of)):
                        continue
                else:
                    self._prices[tick.symbol] = tick
                    live_ticks.append(tick)
                record_trade = self._collect_session_trade_locked(tick, research_only=research)
                if self._research_tape is not None:
                    if record_trade:
                        verified.append(tick)
                    else:
                        self._research_excluded += 1
        for tick in verified:
            raw = tick.raw_fields
            self._offer_research(
                source=KIS_REALTIME_PRICE_TR_ID, symbol=tick.symbol, observed_at=tick.price_as_of,
                received_at=tick.received_at, price=tick.current_price, volume=raw.get('CNTG_VOL'),
                cumulative_volume=raw.get('ACML_VOL'), turnover=tick.turnover, vwap=raw.get('WGHN_AVRG_STCK_PRC'),
                strength=raw.get('CTTR'), buy_volume=raw.get('SHNU_CNTG_SMTN'), sell_volume=raw.get('SELN_CNTG_SMTN'),
                bid=tick.bid_price, ask=tick.ask_price, bid_size=raw.get('BIDP_RSQN1'),
                ask_size=raw.get('ASKP_RSQN1'), vi_reference=raw.get('VI_STND_PRC'), halted=tick.trade_halt,
            )
        from app.agent_context.wait_price_observations import wait_price_observations

        for tick in live_ticks:
            size = tick.raw_fields.get('ASKP_RSQN1', '')
            if (
                not tick.trade_halt and size.isascii() and size.isdecimal()
                and tick.ask_price is not None and tick.bid_price is not None
                and 0 < tick.bid_price <= tick.ask_price
                and tick.raw_fields.get('STCK_CNTG_HOUR') == tick.price_as_of.astimezone(KST).strftime('%H%M%S')
            ):
                wait_price_observations.observe_ask(
                    tick.symbol, tick.ask_price, int(size), price_as_of=tick.price_as_of,
                    received_at=tick.received_at, source='kis_trade_packet_ask',
                )
                bid_size = tick.raw_fields.get('BIDP_RSQN1', '')
                if bid_size.isascii() and bid_size.isdecimal():
                    wait_price_observations.observe_bid(
                        tick.symbol, tick.bid_price, int(bid_size), price_as_of=tick.price_as_of,
                        received_at=tick.received_at, source='kis_trade_packet_bid',
                    )
            wait_price_observations.observe(tick)
        return [tick.to_public_dict() for tick in live_ticks]

    def _collect_session_trade_locked(self, tick: KISRealtimePriceTick, *, research_only: bool = False) -> bool:
        """Checkpoint a causal last price and return whether the trade qualifies for research."""
        if (
            (self._session_history is None and self._research_tape is None)
            or not self._health.get('market_session_active')
            or (not research_only and tick.symbol not in self._subscribed_symbols)
        ):
            return False
        opened_at = _parse_iso_datetime(self._health.get('market_session_open_at'))
        closed_at = _parse_iso_datetime(self._health.get('market_session_close_at'))
        local = tick.price_as_of.astimezone(KST)
        if (
            opened_at is None or closed_at is None
            or not opened_at <= tick.price_as_of <= closed_at
            or local.date() != tick.received_at.astimezone(KST).date()
            or tick.raw_fields.get('BSOP_DATE') != local.strftime('%Y%m%d')
            or tick.raw_fields.get('STCK_CNTG_HOUR') != local.strftime('%H%M%S')
        ):
            return False
        # A halt can invalidate the preceding print even when it carries no price.
        # Record the marker on tape without changing the monitoring checkpoint.
        if tick.trade_halt:
            return self._research_tape is not None and (
                tick.price_as_of <= tick.received_at
                or self._research_accepts_clock_lead(tick.price_as_of - tick.received_at)
            )
        if tick.current_price is None or not tick.current_price.is_finite() or tick.current_price <= 0:
            return False
        # A backward host clock step can put real trades ahead of receipt.
        # Preserve both timestamps on tape only, never in the last-price checkpoint.
        if tick.price_as_of > tick.received_at:
            return self._research_accepts_clock_lead(tick.price_as_of - tick.received_at)
        if research_only or self._session_history is None:
            return True
        session = self._pending_session_history.setdefault(local.date(), {})
        previous = session.get(tick.symbol)
        if previous is None or tick.price_as_of >= previous.as_of:
            session[tick.symbol] = MonitoringLastQuote(tick.current_price, tick.price_as_of)
        return True

    def ingest_price_fields(
        self,
        fields: dict[str, Any],
        *,
        received_at: datetime | None = None,
    ) -> dict[str, Any] | None:
        tick = parse_realtime_price_fields(fields, received_at=received_at)
        if tick is None:
            with self._state_lock:
                self._health['metrics']['parse_errors'] += 1
            return None
        with self._state_lock:
            self._prices[tick.symbol] = tick
            self._health['metrics']['prices_ingested'] += 1
            self._health['last_price_received_at'] = _isoformat(tick.received_at)
        return tick.to_public_dict()

    def price_fields_for_symbol(self, symbol: Any) -> dict[str, Any]:
        normalized = _normalize_symbol(symbol)
        if not normalized:
            return self._empty_price_fields('invalid_symbol')
        now = _utc_now()
        with self._state_lock:
            self._target_symbols_snapshot_locked()
            tick = self._prices.get(normalized)
            sampled = self._sampled_display_prices.get(normalized)
            desired = normalized in self._desired_symbols
            subscribed = normalized in self._subscribed_symbols
            limited = normalized in self._limited_symbols
            enabled = settings.kis_realtime_price_enabled
            configured, _ = self._is_configured()
            market_state = str(
                self._health.get('market_state') or ''
            ).strip().upper()
            market_session_active = bool(
                self._health.get('market_session_active')
            )
            subscription_fields = self._subscription_fields_for_symbol_locked(
                desired=desired,
                subscribed=subscribed,
                limited=limited,
                enabled=enabled,
                configured=configured,
            )

        if (
            not market_session_active
            and market_state in {'PREOPEN', 'CLOSED', 'WEEKEND', 'HOLIDAY'}
        ):
            return self._empty_price_fields(
                'market_closed',
                subscription_fields={
                    'realtime_subscribed': False,
                    'realtime_subscription_reason': (
                        f'market_{market_state.lower()}'
                    ),
                },
            )

        if (
            sampled is not None and (desired or subscribed or limited)
            and enabled and configured and self._recorded_market_session_is_active()
        ):
            received_at = _parse_iso_datetime(sampled.get('price_received_at'))
            fresh = received_at is not None and timedelta(0) <= now - received_at <= timedelta(
                seconds=max(1.0, float(settings.kis_realtime_price_stale_after_seconds)),
            )
            if fresh and (tick is None or limited or self._price_status_for_tick(tick, now=now) != 'available'):
                return {**sampled, 'price_status': 'available', 'display_price_available': True, **subscription_fields}

        if tick is not None:
            status = 'limited' if limited else self._price_status_for_tick(tick, now=now)
            return {
                **tick.to_public_dict(price_status=status),
                **subscription_fields,
                'display_price_available': tick.current_price is not None,
            }
        if limited:
            return self._empty_price_fields('limited', subscription_fields=subscription_fields)
        if not enabled:
            return self._empty_price_fields('disabled', subscription_fields=subscription_fields)
        if not configured:
            return self._empty_price_fields('not_configured', subscription_fields=subscription_fields)
        if desired or subscribed:
            return self._empty_price_fields('pending', subscription_fields=subscription_fields)
        return self._empty_price_fields('not_monitored', subscription_fields=subscription_fields)

    @staticmethod
    def _subscription_fields_for_symbol_locked(
        *,
        desired: bool,
        subscribed: bool,
        limited: bool,
        enabled: bool,
        configured: bool,
    ) -> dict[str, Any]:
        if limited:
            reason = 'capacity_limited'
        elif subscribed:
            reason = 'subscribed'
        elif not enabled:
            reason = 'disabled'
        elif not configured:
            reason = 'not_configured'
        elif desired:
            reason = 'pending'
        else:
            reason = 'not_monitored'
        return {
            'realtime_subscribed': bool(subscribed),
            'realtime_subscription_reason': reason,
        }

    def _price_status_for_tick(self, tick: KISRealtimePriceTick, *, now: datetime) -> str:
        stale_after_seconds = max(1.0, float(settings.kis_realtime_price_stale_after_seconds))
        age_seconds = max(0.0, (now - tick.received_at).total_seconds())
        return 'stale' if age_seconds > stale_after_seconds else 'available'

    @staticmethod
    def _empty_price_fields(
        status: str,
        *,
        subscription_fields: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return {
            'current_price': None,
            'price_as_of': None,
            'price_received_at': None,
            'price_source': None,
            'price_status': status,
            'display_price_available': False,
            **(subscription_fields or {}),
        }

    def monitored_snapshot(self) -> dict[str, Any]:
        now = _utc_now()
        with self._state_lock:
            symbols = sorted(
                self._desired_symbols
                | self._subscribed_symbols
                | self._limited_symbols
            )
            status = self._health.get('status')
            health = copy.deepcopy(self._health)

        items = [
            {
                'symbol': symbol,
                **self.price_fields_for_symbol(symbol),
            }
            for symbol in symbols
        ]
        price_status_counts: dict[str, int] = {}
        for item in items:
            price_status = str(item.get('price_status') or 'unknown')
            price_status_counts[price_status] = price_status_counts.get(price_status, 0) + 1
        return {
            'status': status,
            'as_of': _isoformat(now),
            'summary': {
                'items_total': len(items),
                'desired_count': len(health.get('desired_symbols') or []),
                'subscribed_count': sum(
                    1 for item in items if item.get('realtime_subscribed')
                ),
                'pending_count': price_status_counts.get('pending', 0),
                'limited_count': price_status_counts.get('limited', 0),
                'price_status_counts': dict(sorted(price_status_counts.items())),
            },
            'items': items,
            'health': health,
        }

    def subscription_snapshot(self) -> dict[str, Any]:
        allowed, limited = self._target_symbols_snapshot()
        with self._state_lock:
            return {
                'desired_symbols': sorted(self._desired_symbols),
                'allowed_symbols': allowed,
                'limited_symbols': limited,
                'subscribed_symbols': sorted(self._subscribed_symbols),
                'protected_symbols': sorted(self._protected_symbols),
                'critical_protected_symbols': sorted(
                    self._critical_protected_symbols
                ),
                'max_subscriptions': settings.kis_realtime_price_max_subscriptions,
            }

    def health_snapshot(self) -> dict[str, Any]:
        now = _utc_now()
        with self._state_lock:
            self._sync_health_symbols_locked()
            payload = copy.deepcopy(self._health)
        if self._research_tape is not None:
            try:
                payload['research_tape'] = self._research_tape.stats()
                payload['research_excluded_trades'] = self._research_excluded
            except Exception:
                self._research_errors += 1
        if self._research_errors:
            payload['research_tape_errors'] = self._research_errors
        last_message_received_at = payload.get('last_message_received_at')
        if last_message_received_at:
            try:
                last_message_at = datetime.fromisoformat(last_message_received_at)
            except ValueError:
                last_message_at = None
            if last_message_at is not None:
                payload['last_message_age_seconds'] = round(
                    max(0.0, (now - last_message_at).total_seconds()),
                    3,
                )
        return payload


kis_realtime_price_service = KISRealtimePriceService(session_history=monitoring_session_history)
