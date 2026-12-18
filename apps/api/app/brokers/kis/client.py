from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager, nullcontext
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
import re
import threading
import time
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

import httpx

from app.brokers.kis.request_rate_limit import (
    KISRequestAdmissionTimeout,
    KISRequestRateLimitError,
    KISRequestRateLimiter,
    KISRequestWindowExpired,
)
from app.brokers.kis.token_cache import (
    CachedKISToken,
    CachedKISTokenFailure,
    CachedKISTokenRevocation,
    KISTokenCacheError,
    KISTokenCacheStore,
    is_valid_bearer_token,
    run_token_cache_io,
)
from app.core.audit_logging import request_with_audit
from app.core.settings import settings
from app.us_equities.kis_market_codes import to_kis_price_exchange


class KISClientError(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        payload: dict[str, Any] | None = None,
        status_code: int | None = None,
        retryable: bool = False,
        ambiguous_submission: bool = False,
    ) -> None:
        super().__init__(message)
        self.payload = payload or {}
        self.status_code = status_code
        self.retryable = retryable
        self.ambiguous_submission = ambiguous_submission


class KISConfigurationError(KISClientError):
    pass


class KISTimeoutError(KISClientError):
    pass


class KISTransportError(KISClientError):
    pass


class KISHTTPError(KISClientError):
    pass


class KISAPIError(KISClientError):
    def __init__(
        self,
        message: str,
        *,
        payload: dict[str, Any] | None = None,
        status_code: int | None = None,
        msg_code: str | None = None,
        result_code: str | None = None,
        retryable: bool = False,
        ambiguous_submission: bool = False,
    ) -> None:
        super().__init__(
            message,
            payload=payload,
            status_code=status_code,
            retryable=retryable,
            ambiguous_submission=ambiguous_submission,
        )
        self.msg_code = msg_code
        self.result_code = result_code


def _safe_json(response: httpx.Response) -> dict[str, Any]:
    try:
        payload = response.json()
    except ValueError:
        return {}
    return payload if isinstance(payload, dict) else {}


def _has_order_number(payload: dict[str, Any]) -> bool:
    output = payload.get('output')
    rows = output if isinstance(output, list) else [output]
    return any(
        str(key).casefold() == 'odno' and value is not None and str(value).strip()
        for row in (payload, *rows) if isinstance(row, dict)
        for key, value in row.items()
    )


def _parse_token_expiry_seconds(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        seconds = value
    elif (
        isinstance(value, str)
        and len(value) <= 6
        and value.isascii()
        and value.isdigit()
    ):
        seconds = int(value)
    else:
        return None
    return seconds if 0 < seconds <= 172_800 else None


_KIS_TOKEN_EXPIRY_PATTERN = re.compile(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}')
_KIS_TIMEZONE = ZoneInfo('Asia/Seoul')


def _parse_kis_token_expiry(value: object) -> datetime | None:
    if not isinstance(value, str) or _KIS_TOKEN_EXPIRY_PATTERN.fullmatch(value) is None:
        return None
    try:
        parsed = datetime.strptime(value, '%Y-%m-%d %H:%M:%S')
    except (ValueError, OverflowError):
        return None
    if parsed.strftime('%Y-%m-%d %H:%M:%S') != value:
        return None
    return parsed.replace(tzinfo=_KIS_TIMEZONE).astimezone(timezone.utc)


_quote_scope: ContextVar[tuple[KISClient, asyncio.Task | None, httpx.AsyncClient] | None] = ContextVar(
    'kis_quote_scope', default=None,
)


@asynccontextmanager
async def quote_connections(client: KISClient):
    """Keep the socket only within this read loop. Never share with child tasks or orders."""
    if not isinstance(client, KISClient):
        yield
        return
    async with httpx.AsyncClient(
        base_url=client.base_url, timeout=15.0,
        event_hooks={'request': [client._shared_request_hook]},
    ) as connection:
        token = _quote_scope.set((client, asyncio.current_task(), connection))
        try:
            yield
        finally:
            _quote_scope.reset(token)


class KISClient:
    def __init__(self, *, use_mock: bool | None = None) -> None:
        self.use_mock = settings.kis_use_mock if use_mock is None else bool(use_mock)
        self.base_url = settings.kis_mock_base_url if self.use_mock else settings.kis_base_url
        self._token_cache: dict[str, object] = {
            'access_token': '',
            'expires_at': datetime.min.replace(tzinfo=timezone.utc),
            'token_type': 'Bearer',
            'cache_key': '',
            'generation': '',
        }
        self._token_failure: tuple[str, datetime, KISClientError] | None = None
        # A plain lock + monotonic timestamp (not an asyncio.Lock) so the limiter
        # works across the several event loops Core uses.
        self._request_slot_lock = threading.Lock()
        self._next_request_slot_at = 0.0
        self._next_ledger_read_slot_at = 0.0

    def _reserve_request_slot_delay(self) -> float:
        """Reserve the next request slot and return how long to wait for it."""
        interval = float(settings.kis_min_request_interval_seconds or 0)
        if interval <= 0:
            return 0.0
        with self._request_slot_lock:
            now = time.monotonic()
            start = max(now, self._next_request_slot_at)
            self._next_request_slot_at = start + interval
            return start - now

    async def _wait_for_request_slot(self, *, ledger_read: bool = False) -> None:
        ledger_interval = float(settings.kis_ledger_read_min_interval_seconds or 0) if ledger_read else 0.0
        if ledger_interval > 0:
            interval = float(settings.kis_min_request_interval_seconds or 0)
            while True:
                with self._request_slot_lock:
                    now = time.monotonic()
                    delay = self._next_ledger_read_slot_at - now
                    if delay <= 0:
                        start = max(now, self._next_request_slot_at) if interval > 0 else now
                        self._next_ledger_read_slot_at = start + ledger_interval
                        if interval > 0:
                            self._next_request_slot_at = start + interval
                        delay = start - now
                        break
                # Waiting ledger reads leave future quote/order capacity unreserved.
                await asyncio.sleep(delay)
            if delay > 0:
                await asyncio.sleep(delay)
            return
        delay = self._reserve_request_slot_delay()
        if delay > 0:
            await asyncio.sleep(delay)

    async def _wait_for_shared_request_slot(
        self, *, timeout_seconds: float = 10.0, ledger_read: bool = False,
    ) -> None:
        try:
            interval = (
                settings.kis_shared_rest_demo_interval_seconds if self.use_mock
                else settings.kis_shared_rest_real_interval_seconds
            )
            limiter = KISRequestRateLimiter(
                directory=settings.kis_token_cache_directory,
                environment=self._environment(), app_key=settings.kis_app_key,
                interval_seconds=max(interval, settings.kis_min_request_interval_seconds),
            )
            deadline = limiter.deadline_after(timeout_seconds)
            retried_expired_window = False
            while True:
                limiter.remaining_seconds(deadline)
                try:
                    admission = await run_token_cache_io(
                        limiter.try_acquire_lease, deadline_ns=deadline, ledger_read=ledger_read,
                    )
                except KISRequestWindowExpired:
                    if retried_expired_window:
                        raise
                    retried_expired_window = True
                    continue
                remaining = limiter.remaining_seconds(deadline)
                if admission.delay_seconds == 0 and admission.is_current():
                    limiter.remaining_seconds(deadline)
                    return
                if admission.delay_seconds > 0:
                    await asyncio.sleep(min(remaining, admission.delay_seconds))
        except KISRequestWindowExpired as exc:
            raise KISClientError('Shared KIS REST request budget windows expired during storage', retryable=True) from exc
        except KISRequestAdmissionTimeout as exc:
            raise KISClientError('Shared KIS REST request budget admission timed out', retryable=True) from exc
        except KISRequestRateLimitError as exc:
            raise KISClientError('Shared KIS REST request budget is unavailable', retryable=True) from exc

    async def _shared_request_hook(self, _request: httpx.Request) -> None:
        started = time.perf_counter()
        try:
            await self._wait_for_shared_request_slot()
        finally:
            _request.extensions['kis_shared_admission_ms'] = round((time.perf_counter() - started) * 1000, 3)

    def _environment(self) -> str:
        return 'demo' if self.use_mock else 'real'

    def websocket_url(self) -> str:
        return settings.kis_realtime_mock_ws_url if self.use_mock else settings.kis_realtime_ws_url

    def _token_store(self) -> KISTokenCacheStore:
        return KISTokenCacheStore(
            directory=settings.kis_token_cache_directory,
            environment=self._environment(),
            app_key=settings.kis_app_key,
            app_secret=settings.kis_app_secret,
            minimum_issue_interval_seconds=(
                settings.kis_token_min_issue_interval_seconds
            ),
            issuance_lease_seconds=settings.kis_token_issuance_lease_seconds,
        )

    def _get_cached_token(self, *, cache_key: str) -> dict | None:
        now = datetime.now(timezone.utc)
        cached_token = str(self._token_cache.get('access_token') or '')
        expires_at = self._token_cache.get('expires_at')
        token_type = str(self._token_cache.get('token_type') or 'Bearer')
        if (
            self._token_cache.get('cache_key') == cache_key
            and cached_token
            and isinstance(expires_at, datetime)
            and now < expires_at
        ):
            return {
                'access_token': cached_token,
                'expires_in': int((expires_at - now).total_seconds()),
                'token_type': token_type,
                'cached': True,
            }
        return None

    def _clear_cached_token(self, *, cache_key: str) -> None:
        if self._token_cache.get('cache_key') != cache_key:
            return
        self._token_cache = {
            'access_token': '',
            'expires_at': datetime.min.replace(tzinfo=timezone.utc),
            'token_type': 'Bearer',
            'cache_key': '',
            'generation': '',
        }

    async def _invalidate_rejected_token(
        self,
        *,
        store: KISTokenCacheStore,
        access_token: str,
        generation: str,
    ) -> None:
        try:
            try:
                await store.invalidate_if_matches(
                    generation=generation or None,
                    access_token=access_token,
                    minimum_issue_interval_seconds=(
                        settings.kis_token_min_issue_interval_seconds
                    ),
                )
            except KISTokenCacheError as exc:
                raise KISConfigurationError(
                    'KIS token cache is not safe to invalidate'
                ) from exc
        finally:
            if (
                self._token_cache.get('cache_key') == store.cache_key
                and self._token_cache.get('generation') == generation
                and self._token_cache.get('access_token') == access_token
            ):
                self._clear_cached_token(cache_key=store.cache_key)

    def _reuse_authoritative_token(
        self,
        store: KISTokenCacheStore,
        state: CachedKISToken | CachedKISTokenRevocation | None,
    ) -> dict | None:
        if not isinstance(state, CachedKISToken):
            self._clear_cached_token(cache_key=store.cache_key)
            return None
        if datetime.now(timezone.utc) >= state.refresh_after:
            self._clear_cached_token(cache_key=store.cache_key)
            return None
        cached = self._get_cached_token(cache_key=store.cache_key)
        if (
            cached is not None
            and self._token_cache.get('generation') == state.generation
            and self._token_cache.get('access_token') == state.access_token
        ):
            return cached
        return self._use_persisted_token(store, state)

    def _use_persisted_token(
        self,
        store: KISTokenCacheStore,
        record: CachedKISToken,
        *,
        defer_reason: str | None = None,
    ) -> dict:
        self._token_cache = {
            'access_token': record.access_token,
            'expires_at': record.refresh_after,
            'token_type': record.token_type,
            'cache_key': store.cache_key,
            'generation': record.generation,
        }
        result_expiry = (
            record.expires_at
            if defer_reason == 'minimum_issue_interval'
            else record.refresh_after
        )
        result = {
            'access_token': record.access_token,
            'expires_in': max(
                0,
                int((result_expiry - datetime.now(timezone.utc)).total_seconds()),
            ),
            'token_type': record.token_type,
            'cached': True,
        }
        if defer_reason is not None:
            result['refresh_deferred'] = True
            result['defer_reason'] = defer_reason
        return result

    @staticmethod
    def _token_is_invalidated_by_guard(
        record: CachedKISToken,
        guard: CachedKISTokenFailure | None,
    ) -> bool:
        if guard is None or guard.record_type == 'issuance_success':
            return False
        if guard.invalidates_generation is not None:
            return guard.invalidates_generation == record.generation
        return guard.failed_at >= record.issued_at

    def _raise_if_token_failure_is_cooling_down(
        self,
        store: KISTokenCacheStore,
        shared_failure: CachedKISTokenFailure | None,
    ) -> None:
        failure = self._token_failure
        if failure is not None:
            cache_key, cooldown_until, error = failure
            if cache_key == store.cache_key and datetime.now(timezone.utc) < cooldown_until:
                raise type(error)(
                    str(error),
                    payload=dict(error.payload),
                    status_code=error.status_code,
                    retryable=error.retryable,
                )
            if cache_key == store.cache_key or datetime.now(timezone.utc) >= cooldown_until:
                self._token_failure = None

        if (
            shared_failure is None
            or datetime.now(timezone.utc) >= shared_failure.cooldown_until
        ):
            return
        error_type: type[KISClientError]
        if shared_failure.error_kind == 'timeout':
            error_type = KISTimeoutError
        elif shared_failure.error_kind in {
            'transport',
            'ambiguous_attempt',
            'minimum_issue_interval',
        }:
            error_type = KISTransportError
        elif shared_failure.error_kind == 'protocol':
            error_type = KISAPIError
        else:
            error_type = KISHTTPError
        raise error_type(
            'KIS token issue suppressed during shared failure cooldown',
            status_code=shared_failure.status_code,
            retryable=shared_failure.retryable,
        )

    async def _remember_token_failure(
        self,
        error: KISClientError,
        store: KISTokenCacheStore,
    ) -> None:
        cooldown_seconds = max(
            int(settings.kis_token_failure_cooldown_seconds),
            int(settings.kis_token_min_issue_interval_seconds),
        )
        failed_at = datetime.now(timezone.utc)
        cooldown_until = failed_at + timedelta(seconds=cooldown_seconds)
        self._token_failure = (
            store.cache_key,
            cooldown_until,
            error,
        )
        if isinstance(error, KISTimeoutError):
            error_kind = 'timeout'
        elif isinstance(error, KISTransportError):
            error_kind = 'transport'
        elif isinstance(error, KISAPIError):
            error_kind = 'protocol'
        else:
            error_kind = 'http'
        await run_token_cache_io(
            store.save_failure,
            error_kind=error_kind,
            status_code=error.status_code,
            retryable=error.retryable,
            failed_at=failed_at,
            cooldown_until=cooldown_until,
        )

    def _resolve_tr_id(self, *, real: str, demo: str | None = None) -> str:
        if self._environment() == 'demo' and demo:
            return demo
        return real

    async def issue_access_token(self, force_refresh: bool = False) -> dict:
        if not settings.kis_app_key or not settings.kis_app_secret:
            raise KISConfigurationError('KIS_APP_KEY and KIS_APP_SECRET must be configured')

        try:
            return await self._issue_access_token(force_refresh=force_refresh)
        except KISTokenCacheError as exc:
            raise KISConfigurationError('KIS token cache is not safe to use') from exc

    async def _issue_access_token(self, *, force_refresh: bool) -> dict:
        store = self._token_store()
        observed_state = (
            await run_token_cache_io(store.load_cache_state) if force_refresh else None
        )
        force_refresh_generation = (
            observed_state.generation if isinstance(observed_state, CachedKISToken) else None
        )
        # One credential-scoped file lock coordinates every loop, client, and process.
        async with store.lock():
            current_time = datetime.now(timezone.utc)
            current_state = await run_token_cache_io(
                store.load_cache_state,
                now=current_time,
            )
            shared_guard = await run_token_cache_io(
                store.load_failure,
                now=current_time,
                include_expired=True,
            )
            disk_record = (
                current_state if isinstance(current_state, CachedKISToken) else None
            )
            success_generation_mismatch = bool(
                shared_guard is not None
                and shared_guard.record_type == 'issuance_success'
                and (
                    (
                        disk_record is None
                        and not isinstance(current_state, CachedKISTokenRevocation)
                    )
                    or (
                        disk_record is not None
                        and shared_guard.generation != disk_record.generation
                    )
                )
            )
            raw_record = (
                None
                if success_generation_mismatch
                or (
                    disk_record is not None
                    and self._token_is_invalidated_by_guard(disk_record, shared_guard)
                )
                else disk_record
            )
            if success_generation_mismatch:
                self._clear_cached_token(cache_key=store.cache_key)
            if force_refresh:
                if (
                    raw_record is not None
                    and current_time < raw_record.expires_at
                    and raw_record.generation != force_refresh_generation
                ):
                    return self._use_persisted_token(
                        store,
                        raw_record,
                        defer_reason='peer_refresh',
                    )
            else:
                authoritative = self._reuse_authoritative_token(store, raw_record)
                if authoritative is not None:
                    return authoritative
            if (
                raw_record is not None
                and current_time < raw_record.issued_at
                + timedelta(seconds=settings.kis_token_min_issue_interval_seconds)
            ):
                if current_time < raw_record.expires_at:
                    return self._use_persisted_token(
                        store,
                        raw_record,
                        defer_reason='minimum_issue_interval',
                    )
                raise KISTransportError(
                    'KIS token issue suppressed during minimum issue interval',
                    retryable=True,
                )
            if (
                isinstance(current_state, CachedKISTokenRevocation)
                and current_time < current_state.not_before
            ):
                raise KISTransportError(
                    'KIS token issue suppressed after token revocation',
                    retryable=True,
                )
            self._raise_if_token_failure_is_cooling_down(store, shared_guard)

            issuance_started_at = datetime.now(timezone.utc)
            issuance_lease_seconds = int(settings.kis_token_issuance_lease_seconds)
            await run_token_cache_io(
                store.save_issuance_attempt,
                started_at=issuance_started_at,
                cooldown_until=issuance_started_at
                + timedelta(seconds=issuance_lease_seconds),
                invalidates_generation=(
                    disk_record.generation if disk_record is not None else None
                ),
            )

            payload = {
                'grant_type': 'client_credentials',
                'appkey': settings.kis_app_key,
                'appsecret': settings.kis_app_secret,
            }
            async with httpx.AsyncClient(
                base_url=self.base_url,
                timeout=float(settings.kis_token_request_timeout_seconds),
                event_hooks={'request': [self._shared_request_hook]},
            ) as client:
                try:
                    async with asyncio.timeout(
                        float(settings.kis_token_request_timeout_seconds)
                    ):
                        response = await request_with_audit(
                            client,
                            'kis',
                            'POST',
                            '/oauth2/tokenP',
                            json_body=payload,
                        )
                except (TimeoutError, httpx.TimeoutException) as exc:
                    error = KISTimeoutError('KIS token issue timed out', retryable=True)
                    await self._remember_token_failure(error, store)
                    raise error from exc
                except httpx.HTTPError as exc:
                    error = KISTransportError(
                        'KIS token issue transport failure',
                        retryable=True,
                    )
                    await self._remember_token_failure(error, store)
                    raise error from exc
                if response.status_code >= 400:
                    error_payload = _safe_json(response)
                    message = error_payload.get('msg1') or response.text
                    error = KISHTTPError(
                        f'KIS token issue failed [{response.status_code}]: {message}',
                        payload=error_payload,
                        status_code=response.status_code,
                        retryable=response.status_code >= 500,
                    )
                    await self._remember_token_failure(error, store)
                    raise error
                try:
                    token = response.json()
                except ValueError as exc:
                    error = KISAPIError('KIS token issue returned malformed JSON')
                    await self._remember_token_failure(error, store)
                    raise error from exc

            refresh_margin = max(0, settings.kis_token_refresh_margin_seconds)
            if not isinstance(token, dict):
                error = KISAPIError('KIS token issue returned a non-object payload')
                await self._remember_token_failure(error, store)
                raise error
            raw_access_token = token.get('access_token')
            raw_token_type = token.get('token_type', 'Bearer')
            expires_in = _parse_token_expiry_seconds(token.get('expires_in'))
            provider_expiry_value = token.get('access_token_token_expired')
            provider_expiry = (
                _parse_kis_token_expiry(provider_expiry_value)
                if 'access_token_token_expired' in token
                else None
            )
            if (
                not is_valid_bearer_token(raw_access_token)
                or not isinstance(raw_token_type, str)
                or raw_token_type.lower() != 'bearer'
                or expires_in is None
                or (
                    'access_token_token_expired' in token
                    and provider_expiry is None
                )
            ):
                error = KISAPIError('KIS token issue returned an invalid token payload')
                await self._remember_token_failure(error, store)
                raise error
            access_token = raw_access_token
            token_type = 'Bearer'

            response_received_at = datetime.now(timezone.utc)
            expires_at = issuance_started_at + timedelta(seconds=expires_in)
            if provider_expiry is not None:
                expires_at = min(expires_at, provider_expiry)
            refresh_after = expires_at - timedelta(seconds=refresh_margin)
            if (
                expires_at <= response_received_at
                or refresh_after <= response_received_at
            ):
                error = KISAPIError('KIS token issue returned an expired token payload')
                await self._remember_token_failure(error, store)
                raise error
            record = await run_token_cache_io(
                store.save_token_after_issuance,
                access_token=access_token,
                token_type=token_type,
                issued_at=response_received_at,
                expires_at=expires_at,
                refresh_after=refresh_after,
                minimum_issue_interval_seconds=(
                    settings.kis_token_min_issue_interval_seconds
                ),
            )
            self._token_cache = {
                'access_token': record.access_token,
                'expires_at': record.refresh_after,
                'token_type': record.token_type,
                'cache_key': store.cache_key,
                'generation': record.generation,
            }
            self._token_failure = None
            token['access_token'] = access_token
            token['token_type'] = token_type
            token['expires_in'] = max(
                0,
                int((expires_at - response_received_at).total_seconds()),
            )
            token['cached'] = False
            return token

    async def healthcheck(self) -> dict:
        return {
            'broker': 'kis',
            'base_url': self.base_url,
            'websocket_url': self.websocket_url(),
            'environment': self._environment(),
            'use_mock': self.use_mock,
            'app_key_configured': bool(settings.kis_app_key),
            'app_secret_configured': bool(settings.kis_app_secret),
            'hts_id_configured': bool(settings.kis_hts_id),
            'realtime_order_notice_enabled': settings.kis_realtime_order_notice_enabled,
            'realtime_price_enabled': settings.kis_realtime_price_enabled,
        }

    async def issue_approval_key(self) -> dict[str, Any]:
        if not settings.kis_app_key or not settings.kis_app_secret:
            raise KISConfigurationError('KIS_APP_KEY and KIS_APP_SECRET must be configured')

        payload = {
            'grant_type': 'client_credentials',
            'appkey': settings.kis_app_key,
            'secretkey': settings.kis_app_secret,
        }
        async with httpx.AsyncClient(
            base_url=self.base_url, timeout=15.0,
            event_hooks={'request': [self._shared_request_hook]},
        ) as client:
            try:
                response = await request_with_audit(
                    client,
                    'kis',
                    'POST',
                    '/oauth2/Approval',
                    json_body=payload,
                )
            except httpx.TimeoutException as exc:
                raise KISTimeoutError('KIS approval key issue timed out', retryable=True) from exc
            except httpx.HTTPError as exc:
                raise KISTransportError('KIS approval key transport failure', retryable=True) from exc
            if response.status_code >= 400:
                error_payload = _safe_json(response)
                message = error_payload.get('msg1') or response.text
                raise KISHTTPError(
                    f'KIS approval key issue failed [{response.status_code}]: {message}',
                    payload=error_payload,
                    status_code=response.status_code,
                    retryable=response.status_code >= 500,
                )
            approval_payload = _safe_json(response)

        approval_key = str(approval_payload.get('approval_key') or '').strip()
        if not approval_key:
            raise KISAPIError(
                'KIS approval key response did not include approval_key',
                payload=approval_payload,
            )
        return {
            'approval_key': approval_key,
            'cached': False,
        }

    async def _issue_hashkey(self, *, headers: Mapping[str, str], payload: Mapping[str, Any]) -> str:
        async with httpx.AsyncClient(
            base_url=self.base_url, timeout=15.0,
            event_hooks={'request': [self._shared_request_hook]},
        ) as client:
            try:
                response = await request_with_audit(
                    client,
                    'kis',
                    'POST',
                    '/uapi/hashkey',
                    headers=headers,
                    json_body=dict(payload),
                )
            except httpx.TimeoutException as exc:
                raise KISTimeoutError('KIS hashkey request timed out', retryable=True) from exc
            except httpx.HTTPError as exc:
                raise KISTransportError('KIS hashkey transport failure', retryable=True) from exc
            if response.status_code >= 400:
                error_payload = _safe_json(response)
                message = error_payload.get('msg1') or response.text
                raise KISHTTPError(
                    f'KIS hashkey request failed [{response.status_code}]: {message}',
                    payload=error_payload,
                    status_code=response.status_code,
                    retryable=response.status_code >= 500,
                )
            hash_payload = _safe_json(response)
            value = hash_payload.get('HASH')
            if not isinstance(value, str) or not value.strip():
                raise KISTransportError('KIS hashkey response is missing HASH', retryable=True)
            return value.strip()

    async def _request(
        self,
        method: str,
        path: str,
        *,
        tr_id: str,
        params: Mapping[str, Any] | None = None,
        json_body: Mapping[str, Any] | None = None,
        tr_cont: str = '',
        use_hashkey: bool = False,
        deadline_guard: Callable[[], None] | None = None,
    ) -> tuple[dict[str, Any], str]:
        if deadline_guard is not None:
            deadline_guard()
        token = await self.issue_access_token()
        token_store = self._token_store()
        used_access_token = str(token['access_token'])
        used_generation = str(self._token_cache.get('generation') or '')
        headers = {
            'authorization': f'Bearer {used_access_token}',
            'appkey': settings.kis_app_key,
            'appsecret': settings.kis_app_secret,
            'tr_id': tr_id,
            'custtype': 'P',
        }
        if tr_cont:
            headers['tr_cont'] = tr_cont
        if use_hashkey and json_body:
            await self._wait_for_request_slot()
            try:
                hashkey = await self._issue_hashkey(headers=headers, payload=json_body)
            except KISHTTPError as exc:
                if exc.status_code == 401:
                    await self._invalidate_rejected_token(
                        store=token_store,
                        access_token=used_access_token,
                        generation=used_generation,
                    )
                raise
            headers['hashkey'] = hashkey

        ledger_read = method.upper() == 'GET' and path.startswith('/uapi/domestic-stock/v1/trading/')
        if not ledger_read:
            await self._wait_for_request_slot()
        async def check_request_deadline(_request: httpx.Request) -> None:
            if ledger_read:
                await self._wait_for_request_slot(ledger_read=True)
            if deadline_guard is not None:
                deadline_guard()
            started = time.perf_counter()
            try:
                if ledger_read:
                    await self._wait_for_shared_request_slot(ledger_read=True)
                else:
                    await self._wait_for_shared_request_slot()
            finally:
                _request.extensions['kis_shared_admission_ms'] = round((time.perf_counter() - started) * 1000, 3)
            if deadline_guard is not None:
                deadline_guard()

        client_options: dict[str, Any] = {'event_hooks': {'request': [check_request_deadline]}}
        scope = _quote_scope.get()
        reuse = (
            scope is not None and scope[0] is self and scope[1] is asyncio.current_task()
            and method == 'GET' and path.startswith('/uapi/domestic-stock/v1/quotations/')
            and deadline_guard is None
        )
        context = (
            nullcontext(scope[2]) if scope is not None and reuse
            else httpx.AsyncClient(base_url=self.base_url, timeout=15.0, **client_options)
        )
        async with context as client:
            try:
                response = await request_with_audit(
                    client,
                    'kis',
                    method.upper(),
                    path,
                    headers=headers,
                    params=dict(params or {}),
                    json_body=dict(json_body) if json_body is not None else None,
                )
            except httpx.TimeoutException as exc:
                raise KISTimeoutError(
                    f'KIS request timed out for {path}',
                    retryable=method == 'GET',
                    ambiguous_submission=method.upper() == 'POST',
                ) from exc
            except httpx.HTTPError as exc:
                raise KISTransportError(
                    f'KIS transport failure for {path}',
                    retryable=method == 'GET',
                    ambiguous_submission=method.upper() == 'POST',
                ) from exc

        if response.status_code >= 400:
            error_payload = _safe_json(response)
            message = error_payload.get('msg1') or response.text
            if response.status_code == 401:
                await self._invalidate_rejected_token(
                    store=token_store,
                    access_token=used_access_token,
                    generation=used_generation,
                )
            raise KISHTTPError(
                f'KIS request failed [{response.status_code}] {path}: {message}',
                payload=error_payload,
                status_code=response.status_code,
                retryable=method == 'GET' and (response.status_code >= 500 or response.status_code == 429),
                ambiguous_submission=method == 'POST' and (
                    response.status_code >= 500 or _has_order_number(error_payload)
                ),
            )

        payload = _safe_json(response)
        # Only trading and market TRs enter here. OAuth, approval and hashkey
        # each have a dedicated decoder. A nonzero numeric status indicates
        # rejection only when there is no contradictory order identity.
        raw_code = payload.get('rt_cd')
        result_code = raw_code.strip() if isinstance(raw_code, str) else ''
        if not re.fullmatch(r'0|-?[1-9][0-9]{0,2}', result_code) or (
            method == 'POST' and result_code != '0' and _has_order_number(payload)
        ):
            raise KISTransportError(
                f'KIS response has no valid result code for {path}',
                status_code=response.status_code,
                retryable=method == 'GET',
                ambiguous_submission=method == 'POST',
            )
        if result_code != '0':
            message = payload.get('msg1') or 'KIS request rejected'
            msg_code = str(payload.get('msg_cd') or '').strip() or None
            if msg_code == 'EGW00123':
                await self._invalidate_rejected_token(
                    store=token_store,
                    access_token=used_access_token,
                    generation=used_generation,
                )
            raise KISAPIError(
                f'KIS request rejected {path}: {message}',
                payload=payload,
                status_code=response.status_code,
                msg_code=msg_code,
                result_code=result_code,
                retryable=method == 'GET' and msg_code == 'EGW00201',
            )

        return payload, response.headers.get('tr_cont', '')

    async def _get(self, path: str, *, tr_id: str, params: Mapping[str, Any],
                   deadline_guard: Callable[[], None] | None = None) -> dict[str, Any]:
        body, _ = await self._get_response(path, tr_id=tr_id, params=params,
                                         **({'deadline_guard': deadline_guard} if deadline_guard is not None else {}))
        return body

    async def _get_response(
        self,
        path: str,
        *,
        tr_id: str,
        params: Mapping[str, Any],
        tr_cont: str = '',
        deadline_guard: Callable[[], None] | None = None,
    ) -> tuple[dict[str, Any], str]:
        return await self._request(
            'GET', path, tr_id=tr_id, params=params, tr_cont=tr_cont,
            **({'deadline_guard': deadline_guard} if deadline_guard is not None else {}),
        )

    async def _post(self, path: str, *, tr_id: str, body: Mapping[str, Any]) -> dict[str, Any]:
        response_body, _ = await self._request(
            'POST',
            path,
            tr_id=tr_id,
            json_body=body,
            use_hashkey=True,
        )
        output = response_body.get('output')
        number = (output.get('ODNO') or output.get('odno')) if isinstance(output, dict) else None
        if not isinstance(number, str) or not re.fullmatch(r'[0-9]{1,10}', number.strip()) or not int(number):
            raise KISTransportError(
                f'KIS order acknowledgement lacks a valid order number for {path}',
                ambiguous_submission=True,
            )
        return response_body

    async def _get_paginated_ranking(
        self,
        path: str,
        *,
        tr_id: str,
        params: dict[str, Any],
        output_keys: tuple[str, ...],
        max_pages: int = 10,
    ) -> dict:
        merged: dict[str, list] = {key: [] for key in output_keys}
        pages: list[dict[str, Any]] = []
        tr_cont = ''
        continuation_pending = False

        for _ in range(max_pages):
            body, next_tr_cont = await self._get_response(path, tr_id=tr_id, params=params, tr_cont=tr_cont)
            pages.append(body)
            for key in output_keys:
                value = body.get(key)
                if isinstance(value, list):
                    merged[key].extend(value)
                elif isinstance(value, dict):
                    merged[key].append(value)

            continuation_pending = next_tr_cont in {'M', 'F'}
            if not continuation_pending:
                break
            tr_cont = 'N'

        return {
            **merged,
            'page_count': len(pages),
            'max_pages_reached': continuation_pending and len(pages) >= max_pages,
            'raw_pages': pages,
        }

    async def fetch_domestic_quote(self, symbol: str, market_code: str = 'J') -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/inquire-price',
            tr_id='FHKST01010100',
            params={
                'fid_cond_mrkt_div_code': market_code,
                'fid_input_iscd': symbol,
            },
        )

    async def fetch_domestic_intraday_prices(self, symbol: str) -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice',
            tr_id='FHKST03010200',
            params={
                'FID_COND_MRKT_DIV_CODE': 'J',
                'FID_INPUT_ISCD': symbol,
                'FID_INPUT_HOUR_1': datetime.now(_KIS_TIMEZONE).strftime('%H%M%S'),
                'FID_PW_DATA_INCU_YN': 'N',
                'FID_ETC_CLS_CODE': '',
            },
        )

    async def fetch_overseas_quote(self, *, exchange: str, symbol: str) -> dict[str, Any]:
        normalized_symbol = symbol.strip().upper()
        if not normalized_symbol:
            raise ValueError('symbol is required')
        return await self._get(
            '/uapi/overseas-price/v1/quotations/price',
            tr_id='HHDFS00000300',
            params={
                'AUTH': '',
                'EXCD': to_kis_price_exchange(exchange),
                'SYMB': normalized_symbol,
            },
        )

    async def fetch_overseas_quote_detail(self, *, exchange: str, symbol: str) -> dict[str, Any]:
        normalized_symbol = symbol.strip().upper()
        if not normalized_symbol:
            raise ValueError('symbol is required')
        return await self._get(
            '/uapi/overseas-price/v1/quotations/price-detail',
            tr_id='HHDFS76200200',
            params={
                'AUTH': '',
                'EXCD': to_kis_price_exchange(exchange),
                'SYMB': normalized_symbol,
            },
        )

    async def fetch_overseas_daily_prices(
        self,
        *,
        exchange: str,
        symbol: str,
        as_of_date: str = '',
        adjusted: bool = True,
    ) -> dict[str, Any]:
        normalized_symbol = symbol.strip().upper()
        if not normalized_symbol:
            raise ValueError('symbol is required')
        return await self._get(
            '/uapi/overseas-price/v1/quotations/dailyprice',
            tr_id='HHDFS76240000',
            params={
                'AUTH': '',
                'EXCD': to_kis_price_exchange(exchange),
                'SYMB': normalized_symbol,
                'GUBN': '0',
                'BYMD': as_of_date.strip(),
                'MODP': '1' if adjusted else '0',
            },
        )

    async def fetch_overseas_index_daily_prices(
        self,
        *,
        index_code: str,
        start_date: str,
        end_date: str,
        deadline_guard: Callable[[], None] | None = None,
    ) -> dict[str, Any]:
        """Read raw index bars; callers must validate session completion/freshness."""
        normalized_index = index_code.strip().upper()
        if not normalized_index:
            raise ValueError('index_code is required')
        for name, value in (('start_date', start_date), ('end_date', end_date)):
            if not isinstance(value, str) or not re.fullmatch(r'[0-9]{8}', value):
                raise ValueError(f'{name} must be a valid YYYYMMDD date')
            try:
                datetime.strptime(value, '%Y%m%d')
            except ValueError:
                raise ValueError(f'{name} must be a valid YYYYMMDD date') from None
        if start_date > end_date:
            raise ValueError('start_date must not be after end_date')
        body, continuation = await self._get_response(
            '/uapi/overseas-price/v1/quotations/inquire-daily-chartprice',
            tr_id='FHKST03030100',
            params={
                'FID_COND_MRKT_DIV_CODE': 'N',
                'FID_INPUT_ISCD': normalized_index,
                'FID_INPUT_DATE_1': start_date,
                'FID_INPUT_DATE_2': end_date,
                'FID_PERIOD_DIV_CODE': 'D',
            },
            **({'deadline_guard': deadline_guard} if deadline_guard is not None else {}),
        )
        if continuation in {'M', 'F'}:
            raise KISClientError('KIS index history is incomplete; request a shorter date range')
        return body

    async def _fetch_overseas_ranking(
        self,
        *,
        path: str,
        tr_id: str,
        params: dict[str, Any],
        max_pages: int,
    ) -> dict[str, Any]:
        rows: list[dict[str, Any]] = []
        summaries: list[dict[str, Any]] = []
        raw_pages: list[dict[str, Any]] = []
        tr_cont = ''
        continuation_pending = False
        request_params = {**params, 'KEYB': str(params.get('KEYB') or ''), 'AUTH': str(params.get('AUTH') or '')}
        for _ in range(max_pages):
            body, response_tr_cont = await self._get_response(
                path,
                tr_id=tr_id,
                params=request_params,
                tr_cont=tr_cont,
            )
            raw_pages.append(body)
            output1 = body.get('output1')
            if isinstance(output1, dict):
                summaries.append(output1)
            elif isinstance(output1, list):
                summaries.extend(item for item in output1 if isinstance(item, dict))
            output2 = body.get('output2')
            if isinstance(output2, dict):
                rows.append(output2)
            elif isinstance(output2, list):
                rows.extend(item for item in output2 if isinstance(item, dict))
            request_params['KEYB'] = str(body.get('keyb') or body.get('KEYB') or '')
            continuation_pending = response_tr_cont in {'M', 'F'}
            if not continuation_pending:
                break
            tr_cont = 'N'
        return {
            'output1': summaries,
            'output2': rows,
            'page_count': len(raw_pages),
            'max_pages_reached': continuation_pending and len(raw_pages) >= max_pages,
            'raw_pages': raw_pages,
        }

    async def fetch_overseas_market_cap_ranking(
        self,
        *,
        exchange: str,
        volume_range: str = '0',
        currency_division: str = '0',
        max_pages: int = 10,
    ) -> dict[str, Any]:
        return await self._fetch_overseas_ranking(
            path='/uapi/overseas-stock/v1/ranking/market-cap',
            tr_id='HHDFS76350100',
            params={
                'EXCD': to_kis_price_exchange(exchange),
                'VOL_RANG': volume_range,
                'CURR_GB': currency_division,
            },
            max_pages=max_pages,
        )

    async def fetch_overseas_trading_value_ranking(
        self,
        *,
        exchange: str,
        period_code: str = '5',
        volume_range: str = '0',
        minimum_price: str = '5',
        maximum_price: str = '',
        max_pages: int = 10,
    ) -> dict[str, Any]:
        return await self._fetch_overseas_ranking(
            path='/uapi/overseas-stock/v1/ranking/trade-pbmn',
            tr_id='HHDFS76320010',
            params={
                'EXCD': to_kis_price_exchange(exchange),
                'NDAY': period_code,
                'VOL_RANG': volume_range,
                'PRC1': minimum_price,
                'PRC2': maximum_price,
            },
            max_pages=max_pages,
        )

    async def fetch_domestic_multi_quotes(self, symbols: list[str]) -> list[dict[str, Any]]:
        if not 1 <= len(symbols) <= 30:
            raise ValueError('KIS multi-quote requests require 1 to 30 symbols')
        params = {}
        for index, symbol in enumerate(symbols, 1):
            params[f'FID_COND_MRKT_DIV_CODE_{index}'] = 'J'
            params[f'FID_INPUT_ISCD_{index}'] = symbol
        payload = await self._get(
            '/uapi/domestic-stock/v1/quotations/intstock-multprice',
            tr_id='FHKST11300006',
            params=params,
        )
        rows = payload.get('output')
        return [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []

    async def fetch_domestic_orderbook(self, symbol: str, market_code: str = 'J') -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/inquire-asking-price-exp-ccn',
            tr_id='FHKST01010200',
            params={
                'FID_COND_MRKT_DIV_CODE': market_code,
                'FID_INPUT_ISCD': symbol,
            },
        )

    async def fetch_domestic_quote_risk_status(self, symbol: str, market_code: str = 'J') -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/inquire-price-2',
            tr_id='FHPST01010000',
            params={
                'FID_COND_MRKT_DIV_CODE': market_code,
                'FID_INPUT_ISCD': symbol,
            },
        )

    async def fetch_domestic_stock_info(self, symbol: str, product_type_code: str = '300') -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/search-stock-info',
            tr_id='CTPF1002R',
            params={
                'PDNO': symbol,
                'PRDT_TYPE_CD': product_type_code,
            },
        )

    async def fetch_domestic_product_info(self, symbol: str, product_type_code: str = '300') -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/search-info',
            tr_id='CTPF1604R',
            params={
                'PDNO': symbol,
                'PRDT_TYPE_CD': product_type_code,
            },
        )

    async def fetch_domestic_daily_chart(
        self,
        symbol: str,
        *,
        market_code: str = 'J',
        start_date: str,
        end_date: str,
        period_code: str = 'D',
        adjusted_price: str = '0',
        deadline_guard: Callable[[], None] | None = None,
    ) -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice',
            tr_id='FHKST03010100',
            params={
                'FID_COND_MRKT_DIV_CODE': market_code,
                'FID_INPUT_ISCD': symbol,
                'FID_INPUT_DATE_1': start_date,
                'FID_INPUT_DATE_2': end_date,
                'FID_PERIOD_DIV_CODE': period_code,
                'FID_ORG_ADJ_PRC': adjusted_price,
            },
            **({'deadline_guard': deadline_guard} if deadline_guard is not None else {}),
        )

    async def fetch_market_index_daily_chart(
        self, *, market: str, start_date: str, end_date: str,
        deadline_guard: Callable[[], None] | None = None,
    ) -> dict:
        if market not in {'KOSPI', 'KOSDAQ'}:
            raise ValueError('market must be KOSPI or KOSDAQ')
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/inquire-daily-indexchartprice',
            tr_id='FHKUP03500100',
            params={
                'FID_COND_MRKT_DIV_CODE': 'U',
                'FID_INPUT_ISCD': '0001' if market == 'KOSPI' else '1001',
                'FID_INPUT_DATE_1': start_date,
                'FID_INPUT_DATE_2': end_date,
                'FID_PERIOD_DIV_CODE': 'D',
            },
            **({'deadline_guard': deadline_guard} if deadline_guard is not None else {}),
        )

    async def fetch_krx_holiday_calendar(
        self,
        *,
        base_date: str,
        ctx_area_nk: str = '',
        ctx_area_fk: str = '',
        tr_cont: str = '',
        max_pages: int = 10,
    ) -> dict[str, Any]:
        normalized_base_date = str(base_date or '').strip()
        if not normalized_base_date:
            raise ValueError('base_date is required as YYYYMMDD')

        params = {
            'BASS_DT': normalized_base_date,
            'CTX_AREA_NK': str(ctx_area_nk or ''),
            'CTX_AREA_FK': str(ctx_area_fk or ''),
        }
        rows: list[dict[str, Any]] = []
        pages: list[dict[str, Any]] = []
        continuation_pending = False
        next_tr_cont = tr_cont

        for _ in range(max_pages):
            body, response_tr_cont = await self._get_response(
                '/uapi/domestic-stock/v1/quotations/chk-holiday',
                tr_id='CTCA0903R',
                params=params,
                tr_cont=next_tr_cont,
            )
            pages.append(body)
            output_rows = body.get('output')
            if isinstance(output_rows, list):
                rows.extend(item for item in output_rows if isinstance(item, dict))
            elif isinstance(output_rows, dict):
                rows.append(output_rows)

            params['CTX_AREA_NK'] = str(body.get('ctx_area_nk') or body.get('CTX_AREA_NK') or '')
            params['CTX_AREA_FK'] = str(body.get('ctx_area_fk') or body.get('CTX_AREA_FK') or '')
            continuation_pending = response_tr_cont in {'M', 'F'}
            if not continuation_pending:
                break
            next_tr_cont = 'N'

        return {
            'output': rows,
            'ctx_area_nk': params['CTX_AREA_NK'],
            'ctx_area_fk': params['CTX_AREA_FK'],
            'tr_cont': next_tr_cont if continuation_pending else '',
            'page_count': len(pages),
            'max_pages_reached': continuation_pending and len(pages) >= max_pages,
            'raw_pages': pages,
        }

    async def fetch_market_index_price(self, *, index_code: str) -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/inquire-index-price',
            tr_id='FHPUP02100000',
            params={
                'fid_cond_mrkt_div_code': 'U',
                'fid_input_iscd': index_code,
            },
        )

    async def fetch_market_index_time_series(self, *, index_code: str) -> dict:
        """Fetch current-session index bars with KIS business-date/time fields."""
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/inquire-time-indexchartprice',
            tr_id='FHKUP03500200',
            params={
                'FID_COND_MRKT_DIV_CODE': 'U',
                'FID_ETC_CLS_CODE': '0',
                'FID_INPUT_ISCD': index_code,
                'FID_INPUT_HOUR_1': '60',
                'FID_PW_DATA_INCU_YN': 'Y',
            },
        )

    async def fetch_investor_time_by_market(self, *, market_code: str, sector_code: str) -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/inquire-investor-time-by-market',
            tr_id='FHPTJ04030000',
            params={
                'FID_INPUT_ISCD': market_code,
                'FID_INPUT_ISCD_2': sector_code,
            },
        )

    async def fetch_domestic_program_trade_by_stock(
        self,
        symbol: str,
        *,
        market_code: str = 'J',
    ) -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/program-trade-by-stock',
            tr_id='FHPPG04650101',
            params={
                'FID_COND_MRKT_DIV_CODE': market_code,
                'FID_INPUT_ISCD': symbol,
            },
        )

    async def fetch_domestic_investor_trend_estimate(self, symbol: str) -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/investor-trend-estimate',
            tr_id='HHPTJ04160200',
            params={
                'MKSC_SHRN_ISCD': symbol,
            },
        )

    async def fetch_domestic_investor_trade_daily(
        self,
        symbol: str,
        *,
        trade_date: str,
        market_code: str = 'J',
    ) -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/investor-trade-by-stock-daily',
            tr_id='FHPTJ04160001',
            params={
                'FID_COND_MRKT_DIV_CODE': market_code,
                'FID_INPUT_ISCD': symbol,
                'FID_INPUT_DATE_1': trade_date,
                'FID_ORG_ADJ_PRC': '',
                'FID_ETC_CLS_CODE': '',
            },
        )

    async def fetch_domestic_daily_short_sale(
        self,
        symbol: str,
        *,
        start_date: str,
        end_date: str,
        market_code: str = 'J',
    ) -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/daily-short-sale',
            tr_id='FHPST04830000',
            params={
                'FID_COND_MRKT_DIV_CODE': market_code,
                'FID_INPUT_ISCD': symbol,
                'FID_INPUT_DATE_1': start_date,
                'FID_INPUT_DATE_2': end_date,
            },
        )

    async def fetch_domestic_news_titles(
        self,
        *,
        symbol: str = '',
        news_offer_enterprise_code: str = '',
        market_class_code: str = '',
        title_contains: str = '',
        input_date: str = '',
        input_hour: str = '',
        rank_sort_cls_code: str = '',
        input_serial_number: str = '',
        max_pages: int = 10,
    ) -> dict:
        return await self._get_paginated_ranking(
            '/uapi/domestic-stock/v1/quotations/news-title',
            tr_id='FHKST01011800',
            params={
                'FID_NEWS_OFER_ENTP_CODE': news_offer_enterprise_code,
                'FID_COND_MRKT_CLS_CODE': market_class_code,
                'FID_INPUT_ISCD': symbol,
                'FID_TITL_CNTT': title_contains,
                'FID_INPUT_DATE_1': input_date,
                'FID_INPUT_HOUR_1': input_hour,
                'FID_RANK_SORT_CLS_CODE': rank_sort_cls_code,
                'FID_INPUT_SRNO': input_serial_number,
            },
            output_keys=('output',),
            max_pages=max_pages,
        )

    async def submit_domestic_cash_order(
        self,
        *,
        order_side: str,
        account_number: str,
        account_product_code: str,
        symbol: str,
        order_division_code: str,
        order_quantity: str,
        order_price: str,
        exchange_id_division_code: str = 'KRX',
        sell_type: str = '',
        condition_price: str = '',
    ) -> dict[str, Any]:
        normalized_side = order_side.strip().lower()
        if normalized_side not in {'buy', 'sell'}:
            raise ValueError('order_side must be buy or sell')

        tr_id = self._resolve_tr_id(
            real='TTTC0012U' if normalized_side == 'buy' else 'TTTC0011U',
            demo='VTTC0012U' if normalized_side == 'buy' else 'VTTC0011U',
        )
        body = {
            'CANO': account_number,
            'ACNT_PRDT_CD': account_product_code,
            'PDNO': symbol,
            'ORD_DVSN': order_division_code,
            'ORD_QTY': order_quantity,
            'ORD_UNPR': order_price,
            'EXCG_ID_DVSN_CD': exchange_id_division_code,
            'SLL_TYPE': sell_type,
            'CNDT_PRIC': condition_price,
        }
        return await self._post('/uapi/domestic-stock/v1/trading/order-cash', tr_id=tr_id, body=body)

    async def submit_domestic_order_cancel_replace(
        self,
        *,
        account_number: str,
        account_product_code: str,
        broker_order_id: str,
        exchange_forward_order_orgno: str,
        order_division_code: str,
        replace_cancel_division_code: str,
        order_quantity: str,
        order_price: str,
        all_quantity_order_yn: str,
        exchange_id_division_code: str = 'KRX',
        condition_price: str = '',
    ) -> dict[str, Any]:
        tr_id = self._resolve_tr_id(real='TTTC0013U', demo='VTTC0013U')
        body = {
            'CANO': account_number,
            'ACNT_PRDT_CD': account_product_code,
            'KRX_FWDG_ORD_ORGNO': exchange_forward_order_orgno,
            'ORGN_ODNO': broker_order_id,
            'ORD_DVSN': order_division_code,
            'RVSE_CNCL_DVSN_CD': replace_cancel_division_code,
            'ORD_QTY': order_quantity,
            'ORD_UNPR': order_price,
            'QTY_ALL_ORD_YN': all_quantity_order_yn,
            'EXCG_ID_DVSN_CD': exchange_id_division_code,
        }
        if condition_price:
            body['CNDT_PRIC'] = condition_price
        return await self._post('/uapi/domestic-stock/v1/trading/order-rvsecncl', tr_id=tr_id, body=body)

    async def fetch_domestic_cancelable_orders(
        self,
        *,
        account_number: str,
        account_product_code: str,
        inquiry_division_1: str = '0',
        inquiry_division_2: str = '0',
        max_pages: int = 10,
    ) -> dict[str, Any]:
        params = {
            'CANO': account_number,
            'ACNT_PRDT_CD': account_product_code,
            'INQR_DVSN_1': inquiry_division_1,
            'INQR_DVSN_2': inquiry_division_2,
            'CTX_AREA_FK100': '',
            'CTX_AREA_NK100': '',
        }
        items: list[dict[str, Any]] = []
        pages: list[dict[str, Any]] = []
        tr_cont = ''
        continuation_pending = False

        for _ in range(max_pages):
            body, next_tr_cont = await self._request(
                'GET',
                '/uapi/domestic-stock/v1/trading/inquire-psbl-rvsecncl',
                tr_id='TTTC0084R',
                params=params,
                tr_cont=tr_cont,
            )
            pages.append(body)
            value = body.get('output')
            if isinstance(value, list):
                items.extend(value)
            params['CTX_AREA_FK100'] = str(body.get('ctx_area_fk100') or '')
            params['CTX_AREA_NK100'] = str(body.get('ctx_area_nk100') or '')
            continuation_pending = next_tr_cont in {'M', 'F'}
            if not continuation_pending:
                break
            tr_cont = 'N'

        return {
            'output': items,
            'page_count': len(pages),
            'max_pages_reached': continuation_pending and len(pages) >= max_pages,
            'raw_pages': pages,
        }

    async def fetch_domestic_account_balance(
        self,
        *,
        account_number: str,
        account_product_code: str,
        after_hours_price_flag: str = 'N',
        inquiry_division: str = '02',
        unit_price_division: str = '01',
        include_fund_settlement: str = 'N',
        finance_auto_repayment: str = 'N',
        process_division: str = '00',
        max_pages: int = 10,
    ) -> dict[str, Any]:
        tr_id = self._resolve_tr_id(real='TTTC8434R', demo='VTTC8434R')
        params = {
            'CANO': account_number,
            'ACNT_PRDT_CD': account_product_code,
            'AFHR_FLPR_YN': after_hours_price_flag,
            'OFL_YN': '',
            'INQR_DVSN': inquiry_division,
            'UNPR_DVSN': unit_price_division,
            'FUND_STTL_ICLD_YN': include_fund_settlement,
            'FNCG_AMT_AUTO_RDPT_YN': finance_auto_repayment,
            'PRCS_DVSN': process_division,
            'CTX_AREA_FK100': '',
            'CTX_AREA_NK100': '',
        }
        rows: list[dict[str, Any]] = []
        pages: list[dict[str, Any]] = []
        summary: dict[str, Any] = {}
        tr_cont = ''
        continuation_pending = False

        async def read_page():
            return await self._request(
                'GET', '/uapi/domestic-stock/v1/trading/inquire-balance',
                tr_id=tr_id, params=params, tr_cont=tr_cont,
            )

        retried = False
        for _ in range(max_pages):
            started = time.monotonic()
            try:
                body, next_tr_cont = await read_page()
            except KISHTTPError as exc:
                # Only this explicit read throttle. Reacquire both budgets and
                # keep a single retry across pages within the original 15s.
                remaining = 15.0 - (time.monotonic() - started)
                if (retried or exc.status_code != 500 or exc.payload.get('msg_cd') != 'EGW00215'
                        or remaining <= 1.1):
                    raise
                retried = True
                try:
                    await asyncio.sleep(1.1)
                    body, next_tr_cont = await asyncio.wait_for(read_page(), remaining - 1.1)
                except asyncio.TimeoutError:
                    raise exc from None
            pages.append(body)
            output_rows = body.get('output1')
            if not isinstance(output_rows, list) or not all(isinstance(row, dict) for row in output_rows):
                raise KISTransportError('KIS balance response has invalid holdings', retryable=True)
            rows.extend(output_rows)
            output_summary = body.get('output2')
            if isinstance(output_summary, dict):
                summary = output_summary
            elif isinstance(output_summary, list):
                summary = next((item for item in reversed(output_summary) if isinstance(item, dict)), summary)
            params['CTX_AREA_FK100'] = str(body.get('ctx_area_fk100') or '')
            params['CTX_AREA_NK100'] = str(body.get('ctx_area_nk100') or '')
            continuation_pending = next_tr_cont in {'M', 'F'}
            if not continuation_pending:
                break
            tr_cont = 'N'

        return {
            'output1': rows,
            'output2': summary,
            'page_count': len(pages),
            'max_pages_reached': continuation_pending and len(pages) >= max_pages,
            'raw_pages': pages,
        }

    async def fetch_domestic_account_asset_summary(
        self,
        *,
        account_number: str,
        account_product_code: str,
        inquiry_division_1: str = '',
        apply_previous_base_date: str = '',
    ) -> dict[str, Any]:
        return await self._get(
            '/uapi/domestic-stock/v1/trading/inquire-account-balance',
            tr_id='CTRP6548R',
            params={
                'CANO': account_number,
                'ACNT_PRDT_CD': account_product_code,
                'INQR_DVSN_1': inquiry_division_1,
                'BSPR_BF_DT_APLY_YN': apply_previous_base_date,
            },
        )

    async def fetch_domestic_buying_power(
        self,
        *,
        account_number: str,
        account_product_code: str,
        symbol: str,
        order_price: str,
        order_division_code: str,
        include_cma_evaluation: str = 'N',
        include_overseas: str = 'N',
    ) -> dict[str, Any]:
        tr_id = self._resolve_tr_id(real='TTTC8908R', demo='VTTC8908R')
        return await self._get(
            '/uapi/domestic-stock/v1/trading/inquire-psbl-order',
            tr_id=tr_id,
            params={
                'CANO': account_number,
                'ACNT_PRDT_CD': account_product_code,
                'PDNO': symbol,
                'ORD_UNPR': order_price,
                'ORD_DVSN': order_division_code,
                'CMA_EVLU_AMT_ICLD_YN': include_cma_evaluation,
                'OVRS_ICLD_YN': include_overseas,
            },
        )

    async def fetch_domestic_daily_order_fills(
        self,
        *,
        period_division: str,
        account_number: str,
        account_product_code: str,
        inquiry_start_date: str,
        inquiry_end_date: str,
        sell_buy_division_code: str,
        conclusion_division: str,
        inquiry_division: str,
        inquiry_division_3: str,
        symbol: str = '',
        order_branch_number: str = '',
        broker_order_id: str = '',
        inquiry_division_1: str = '',
        exchange_id_division_code: str = 'KRX',
        max_pages: int = 10,
    ) -> dict[str, Any]:
        normalized_period = period_division.strip().lower()
        if normalized_period not in {'before', 'inner'}:
            raise ValueError('period_division must be before or inner')

        tr_id = self._resolve_tr_id(
            real='CTSC9215R' if normalized_period == 'before' else 'TTTC0081R',
            demo='VTSC9215R' if normalized_period == 'before' else 'VTTC0081R',
        )
        params = {
            'CANO': account_number,
            'ACNT_PRDT_CD': account_product_code,
            'INQR_STRT_DT': inquiry_start_date,
            'INQR_END_DT': inquiry_end_date,
            'SLL_BUY_DVSN_CD': sell_buy_division_code,
            'PDNO': symbol,
            'CCLD_DVSN': conclusion_division,
            'INQR_DVSN': inquiry_division,
            'INQR_DVSN_3': inquiry_division_3,
            'ORD_GNO_BRNO': order_branch_number,
            'ODNO': broker_order_id,
            'INQR_DVSN_1': inquiry_division_1,
            'CTX_AREA_FK100': '',
            'CTX_AREA_NK100': '',
            'EXCG_ID_DVSN_CD': exchange_id_division_code,
        }
        rows: list[dict[str, Any]] = []
        pages: list[dict[str, Any]] = []
        summary: dict[str, Any] = {}
        tr_cont = ''
        continuation_pending = False

        for _ in range(max_pages):
            body, next_tr_cont = await self._request(
                'GET',
                '/uapi/domestic-stock/v1/trading/inquire-daily-ccld',
                tr_id=tr_id,
                params=params,
                tr_cont=tr_cont,
            )
            pages.append(body)
            output_rows = body.get('output1')
            if isinstance(output_rows, list):
                rows.extend(output_rows)
            output_summary = body.get('output2')
            if isinstance(output_summary, dict):
                summary = output_summary
            params['CTX_AREA_FK100'] = str(body.get('ctx_area_fk100') or '')
            params['CTX_AREA_NK100'] = str(body.get('ctx_area_nk100') or '')
            continuation_pending = next_tr_cont in {'M', 'F'}
            if not continuation_pending:
                break
            tr_cont = 'N'

        return {
            'output1': rows,
            'output2': summary,
            'page_count': len(pages),
            'max_pages_reached': continuation_pending and len(pages) >= max_pages,
            'raw_pages': pages,
        }

    async def fetch_domestic_ranking_volume_power(
        self,
        *,
        market_code: str = 'J',
        input_iscd: str = '0000',
        div_cls_code: str = '0',
        min_price: str = '0',
        max_price: str = '1000000',
        min_volume: str = '0',
        target_cls_code: str = '0',
        target_exclude_cls_code: str = '0',
        max_pages: int = 10,
    ) -> dict:
        return await self._get_paginated_ranking(
            '/uapi/domestic-stock/v1/ranking/volume-power',
            tr_id='FHPST01680000',
            params={
                'fid_trgt_exls_cls_code': target_exclude_cls_code,
                'fid_cond_mrkt_div_code': market_code,
                'fid_cond_scr_div_code': '20168',
                'fid_input_iscd': input_iscd,
                'fid_div_cls_code': div_cls_code,
                'fid_input_price_1': min_price,
                'fid_input_price_2': max_price,
                'fid_vol_cnt': min_volume,
                'fid_trgt_cls_code': target_cls_code,
            },
            output_keys=('output',),
            max_pages=max_pages,
        )

    async def fetch_domestic_ranking_overtime_volume(
        self,
        *,
        market_code: str = 'J',
        input_iscd: str = '0000',
        rank_sort_cls_code: str = '2',
        min_price: str = '',
        max_price: str = '',
        min_volume: str = '',
        target_cls_code: str = '',
        target_exclude_cls_code: str = '',
        max_pages: int = 10,
    ) -> dict:
        return await self._get_paginated_ranking(
            '/uapi/domestic-stock/v1/ranking/overtime-volume',
            tr_id='FHPST02350000',
            params={
                'FID_COND_MRKT_DIV_CODE': market_code,
                'FID_COND_SCR_DIV_CODE': '20235',
                'FID_INPUT_ISCD': input_iscd,
                'FID_RANK_SORT_CLS_CODE': rank_sort_cls_code,
                'FID_INPUT_PRICE_1': min_price,
                'FID_INPUT_PRICE_2': max_price,
                'FID_VOL_CNT': min_volume,
                'FID_TRGT_CLS_CODE': target_cls_code,
                'FID_TRGT_EXLS_CLS_CODE': target_exclude_cls_code,
            },
            output_keys=('output1', 'output2'),
            max_pages=max_pages,
        )

    async def fetch_domestic_ranking_overtime_fluctuation(
        self,
        *,
        market_code: str = 'J',
        market_cls_code: str = '',
        input_iscd: str = '0000',
        div_cls_code: str = '2',
        min_price: str = '',
        max_price: str = '',
        min_volume: str = '',
        target_cls_code: str = '',
        target_exclude_cls_code: str = '',
        max_pages: int = 10,
    ) -> dict:
        return await self._get_paginated_ranking(
            '/uapi/domestic-stock/v1/ranking/overtime-fluctuation',
            tr_id='FHPST02340000',
            params={
                'FID_COND_MRKT_DIV_CODE': market_code,
                'FID_MRKT_CLS_CODE': market_cls_code,
                'FID_COND_SCR_DIV_CODE': '20234',
                'FID_INPUT_ISCD': input_iscd,
                'FID_DIV_CLS_CODE': div_cls_code,
                'FID_INPUT_PRICE_1': min_price,
                'FID_INPUT_PRICE_2': max_price,
                'FID_VOL_CNT': min_volume,
                'FID_TRGT_CLS_CODE': target_cls_code,
                'FID_TRGT_EXLS_CLS_CODE': target_exclude_cls_code,
            },
            output_keys=('output1', 'output2'),
            max_pages=max_pages,
        )

    async def fetch_domestic_volume_rank(self, market_code: str = 'J', input_iscd: str = '0000') -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/quotations/volume-rank',
            tr_id='FHPST01710000',
            params={
                'FID_COND_MRKT_DIV_CODE': market_code,
                'FID_COND_SCR_DIV_CODE': '20171',
                'FID_INPUT_ISCD': input_iscd,
                'FID_DIV_CLS_CODE': '0',
                'FID_BLNG_CLS_CODE': '0',
                'FID_TRGT_CLS_CODE': '111111111',
                'FID_TRGT_EXLS_CLS_CODE': '000000',
                'FID_INPUT_PRICE_1': '0',
                'FID_INPUT_PRICE_2': '0',
                'FID_VOL_CNT': '0',
                'FID_INPUT_DATE_1': '0',
            },
        )

    async def fetch_domestic_quote_balance_ranking(
        self,
        *,
        market_code: str = 'J',
        input_iscd: str = '0000',
        rank_sort_cls_code: str = '0',
        div_cls_code: str = '0',
        target_cls_code: str = '0',
        target_exclude_cls_code: str = '0',
        min_price: str = '',
        max_price: str = '',
        min_volume: str = '',
        max_pages: int = 10,
    ) -> dict:
        return await self._get_paginated_ranking(
            '/uapi/domestic-stock/v1/ranking/quote-balance',
            tr_id='FHPST01720000',
            params={
                'fid_vol_cnt': min_volume,
                'fid_cond_mrkt_div_code': market_code,
                'fid_cond_scr_div_code': '20172',
                'fid_input_iscd': input_iscd,
                'fid_rank_sort_cls_code': rank_sort_cls_code,
                'fid_div_cls_code': div_cls_code,
                'fid_trgt_cls_code': target_cls_code,
                'fid_trgt_exls_cls_code': target_exclude_cls_code,
                'fid_input_price_1': min_price,
                'fid_input_price_2': max_price,
            },
            output_keys=('output',),
            max_pages=max_pages,
        )

    async def fetch_domestic_fluctuation_rank(self, market_code: str = 'J', count: int = 20) -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/ranking/fluctuation',
            tr_id='FHPST01700000',
            params={
                'fid_rsfl_rate2': '',
                'fid_cond_mrkt_div_code': market_code,
                'fid_cond_scr_div_code': '20170',
                'fid_input_iscd': '0000',
                'fid_rank_sort_cls_code': '0',
                'fid_input_cnt_1': str(count),
                'fid_prc_cls_code': '0',
                'fid_input_price_1': '',
                'fid_input_price_2': '',
                'fid_vol_cnt': '',
                'fid_trgt_cls_code': '0',
                'fid_trgt_exls_cls_code': '0',
                'fid_div_cls_code': '0',
                'fid_rsfl_rate1': '',
            },
        )

    async def fetch_domestic_hts_top_view(self) -> dict:
        return await self._get(
            '/uapi/domestic-stock/v1/ranking/hts-top-view',
            tr_id='HHMCM000100C0',
            params={},
        )
