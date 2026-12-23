from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import date
from typing import Any, Callable, Mapping, Sequence

from app.brokers.kis.client import KISAPIError
from app.brokers.kis.provider import kis_client
from app.core.settings import settings
from app.market_data_store import (
    list_symbols_with_daily_bar_on_date,
    load_daily_market_risk_snapshots,
    load_latest_available_daily_market_risk_snapshot_date,
    load_symbols,
    replace_daily_derived_results_exact_scope,
    upsert_daily_market_risk_snapshot,
    upsert_daily_market_risk_snapshots,
)
from app.repositories.eod_run_repository import daily_price_bar_writer_admission
from app.signals.factor_coverage import persist_symbol_items_with_isolation

MARKET_RISK_SNAPSHOT_SOURCE = 'kis_quote2_snapshot_v1'
DEFAULT_MARKET_CODE = 'J'
DEFAULT_FETCH_CONCURRENCY = 1
DEFAULT_FETCH_THROTTLE_SECONDS = 0.25
RATE_LIMIT_RETRY_DELAYS_SECONDS = (1.0, 2.0, 4.0)
LATEST_FALLBACK_POLICY = 'latest_on_or_before_requested_market_date'
ACTIVE_VI_CODES = frozenset({'Y', '1', '01'})
INACTIVE_VI_CODES = frozenset({'N', '0', '00'})
REQUIRED_PROVIDER_ADMISSION_SCHEMA_VERSION = (
    'required_provider_admission_v1'
)
BLOCKED_MISSING_CREDENTIAL_CLASSIFICATION = (
    'blocked_missing_credential'
)
KIS_MARKET_RISK_REQUIRED_STAGE_IDS = (
    'market_risk_snapshots',
    'market_risk_filter',
)


def build_required_provider_admission(
    *,
    provider: str,
    missing_credentials: Sequence[str],
    required_stage_ids: Sequence[str],
) -> dict[str, Any]:
    """Build a non-attempt provider-readiness result.

    Missing credentials are an admission condition, not a provider attempt.
    Consumers must not turn this payload into per-symbol failure debt or spend
    an automatic-recovery attempt while it remains blocked.
    """

    normalized_missing_credentials = list(
        dict.fromkeys(
            str(name).strip()
            for name in missing_credentials
            if str(name).strip()
        )
    )
    normalized_stage_ids = list(
        dict.fromkeys(
            str(stage_id).strip()
            for stage_id in required_stage_ids
            if str(stage_id).strip()
        )
    )
    ready = not normalized_missing_credentials
    classification = (
        'ready'
        if ready
        else BLOCKED_MISSING_CREDENTIAL_CLASSIFICATION
    )
    result: dict[str, Any] = {
        'schema_version': REQUIRED_PROVIDER_ADMISSION_SCHEMA_VERSION,
        'provider': str(provider).strip().lower(),
        'required': True,
        'required_stage_ids': normalized_stage_ids,
        'ready': ready,
        'status': classification,
        'classification': classification,
        'missing_credentials': normalized_missing_credentials,
        'attempt_started': False,
        'consumes_retry_budget': False,
        'recoverable': True,
    }
    if not ready:
        result['recovery'] = {
            'action': 'configure_credentials',
            'recheck_required': True,
        }
    return result


def kis_market_risk_provider_readiness() -> dict[str, Any]:
    missing_credentials: list[str] = []
    if not settings.kis_app_key.strip():
        missing_credentials.append('KIS_APP_KEY')
    if not settings.kis_app_secret.strip():
        missing_credentials.append('KIS_APP_SECRET')
    return build_required_provider_admission(
        provider='kis',
        missing_credentials=missing_credentials,
        required_stage_ids=KIS_MARKET_RISK_REQUIRED_STAGE_IDS,
    )


def normalize_market_date(value: str | date) -> date:
    if isinstance(value, date):
        return value
    normalized = str(value).strip()
    if not normalized:
        raise ValueError('market_date must not be blank')
    return date.fromisoformat(normalized)


def normalize_optional_market_date(value: str | date | None) -> date | None:
    if value is None:
        return None
    return normalize_market_date(value)


def normalize_symbol(symbol: str) -> str:
    normalized = symbol.strip().upper()
    if not normalized:
        raise ValueError('symbol must not be blank')
    if normalized.isdigit():
        normalized = normalized.zfill(6)
    return normalized


def normalize_symbols(symbols: Sequence[str] | None) -> list[str] | None:
    if symbols is None:
        return None
    return list(dict.fromkeys(normalize_symbol(symbol) for symbol in symbols))


def normalize_market_code(value: str) -> str:
    normalized = str(value or '').strip().upper()
    if not normalized:
        raise ValueError('market_code must not be blank')
    return normalized


def build_required_provider_blocked_result(
    *,
    stage_id: str,
    market_date: str | date,
    provider_admission: Mapping[str, Any],
    symbols: Sequence[str] | None = None,
) -> dict[str, Any]:
    deferred_symbols = normalize_symbols(symbols) or []
    provider = str(provider_admission.get('provider') or '').strip().lower()
    return {
        'triggered': False,
        'status': 'blocked',
        'classification': BLOCKED_MISSING_CREDENTIAL_CLASSIFICATION,
        'reason': f'{provider}_credentials_not_configured',
        'stage': str(stage_id).strip(),
        'market_date': normalize_market_date(market_date).isoformat(),
        'provider': provider,
        'provider_admission': dict(provider_admission),
        'attempt_started': False,
        'consumes_retry_budget': False,
        'deferred_symbols': deferred_symbols,
        'deferred_symbol_count': len(deferred_symbols),
    }


def _normalize_code(value: Any) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip()
    return normalized or None


def _normalize_warning_code(value: Any) -> str | None:
    normalized = _normalize_code(value)
    if normalized is None:
        return None
    if normalized.isdigit() and len(normalized) < 2:
        return normalized.zfill(2)
    return normalized


def _normalize_flag(value: Any) -> bool:
    normalized = str(value or '').strip().upper()
    return normalized in {'Y', '1', 'TRUE', 'T'}


def classify_vi_code(value: Any) -> tuple[bool, str]:
    normalized = str(value or '').strip().upper()
    if normalized in ACTIVE_VI_CODES:
        return True, 'active'
    if normalized in INACTIVE_VI_CODES:
        return False, 'inactive'
    return False, 'unknown'


def _extract_quote_payload(response: dict[str, Any]) -> dict[str, Any]:
    for key in ('output', 'output1'):
        payload = response.get(key)
        if isinstance(payload, dict):
            return payload
    return response


@dataclass(slots=True)
class MarketRiskSymbolInput:
    symbol: str
    name_ko: str | None
    market: str | None


def build_market_risk_snapshot(
    *,
    symbol: str,
    market_date: str | date,
    quote_response: dict[str, Any],
    source: str = MARKET_RISK_SNAPSHOT_SOURCE,
    market: str | None = None,
    name_ko: str | None = None,
    market_code: str = DEFAULT_MARKET_CODE,
    eod_run_id: int | None = None,
) -> dict[str, Any]:
    normalized_market_date = normalize_market_date(market_date).isoformat()
    normalized_symbol = normalize_symbol(symbol)
    normalized_market_code = normalize_market_code(market_code)
    payload = _extract_quote_payload(quote_response)

    market_warning_code = _normalize_warning_code(payload.get('mrkt_warn_cls_code'))
    market_warning_name = _normalize_code(payload.get('mrkt_warn_cls_name'))
    is_management_item = _normalize_flag(payload.get('mang_issu_yn'))
    is_investment_caution = _normalize_flag(payload.get('invt_caful_yn'))
    is_short_overheated = _normalize_flag(payload.get('short_over_yn'))
    short_overheat_class_code = _normalize_code(payload.get('short_over_cls_code'))
    is_short_sale_overheated = _normalize_flag(payload.get('ssts_hot_yn'))
    vi_class_code = _normalize_code(payload.get('vi_cls_code'))
    is_vi_triggered, vi_evidence_status = classify_vi_code(vi_class_code)
    is_dishonest_disclosure = _normalize_flag(payload.get('insn_pbnt_yn'))
    is_trade_halted = _normalize_flag(payload.get('trht_yn'))

    return {
        'symbol': normalized_symbol,
        'name_ko': name_ko,
        'market': market or 'KRX',
        'eod_run_id': eod_run_id,
        'market_date': normalized_market_date,
        'source': source,
        'feature_version': source,
        'market_code': normalized_market_code,
        'source_endpoint': 'inquire-price-2',
        'market_warning_code': market_warning_code,
        'market_warning_name': market_warning_name,
        'is_management_item': is_management_item,
        'is_investment_caution': is_investment_caution,
        'is_short_overheated': is_short_overheated,
        'short_overheat_class_code': short_overheat_class_code,
        'is_short_sale_overheated': is_short_sale_overheated,
        'vi_class_code': vi_class_code,
        'is_vi_triggered': is_vi_triggered,
        'vi_evidence_status': vi_evidence_status,
        'is_dishonest_disclosure': is_dishonest_disclosure,
        'is_trade_halted': is_trade_halted,
        'snapshot_payload': {
            'feature_version': source,
            'market_code': normalized_market_code,
            'source_endpoint': 'inquire-price-2',
            'vi_evidence_status': vi_evidence_status,
            'raw': payload,
        },
    }


class DailyMarketRiskSnapshotService:
    def __init__(
        self,
        *,
        client=None,
        fetch_concurrency: int = DEFAULT_FETCH_CONCURRENCY,
        provider_readiness: Callable[[], Mapping[str, Any]] | None = None,
    ) -> None:
        self.client = client if client is not None else kis_client
        self.fetch_concurrency = max(int(fetch_concurrency or DEFAULT_FETCH_CONCURRENCY), 1)
        self.provider_readiness = provider_readiness

    def _load_symbol_rows(
        self,
        *,
        market_date: date,
        symbols: Sequence[str] | None,
    ) -> tuple[
        list[MarketRiskSymbolInput],
        list[str],
        list[str],
        list[str],
    ]:
        if symbols is None:
            requested_symbols = list_symbols_with_daily_bar_on_date(
                market_date.isoformat()
            )
            if not requested_symbols:
                return [], [], [], []
        else:
            requested_symbols = list(symbols)

        row_map = {
            row['symbol']: row
            for row in load_symbols(symbols=requested_symbols)
        }
        matched_symbols = [
            symbol for symbol in requested_symbols if symbol in row_map
        ]
        missing_symbols = [
            symbol for symbol in requested_symbols if symbol not in row_map
        ]
        inputs = [
            MarketRiskSymbolInput(
                symbol=symbol,
                name_ko=row_map[symbol].get('name_ko'),
                market=row_map[symbol].get('market'),
            )
            for symbol in matched_symbols
        ]
        return inputs, requested_symbols, matched_symbols, missing_symbols

    @daily_price_bar_writer_admission
    async def collect_for_market_date(
        self,
        *,
        market_date: str | date,
        symbols: Sequence[str] | None = None,
        source: str = MARKET_RISK_SNAPSHOT_SOURCE,
        market_code: str = DEFAULT_MARKET_CODE,
        run_id: int | None = None,
        fetch_concurrency: int | None = None,
        progress_callback: Callable[..., Any] | None = None,
        exact_scope_symbols: Sequence[str] | None = None,
        authoritative_market_scope: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        normalized_market_date = normalize_market_date(market_date)
        normalized_symbols = normalize_symbols(symbols)
        normalized_market_code = normalize_market_code(market_code)
        if self.provider_readiness is not None:
            provider_admission = dict(self.provider_readiness())
            if provider_admission.get('ready') is not True:
                deferred_scope = (
                    exact_scope_symbols
                    if exact_scope_symbols is not None
                    else normalized_symbols
                )
                return {
                    **build_required_provider_blocked_result(
                        stage_id='market_risk_snapshots',
                        market_date=normalized_market_date,
                        provider_admission=provider_admission,
                        symbols=deferred_scope,
                    ),
                    'source': source,
                    'feature_version': source,
                    'matched_symbols': [],
                    'missing_symbols': [],
                    'summary': {
                        'matched_symbol_count': 0,
                        'collected_count': 0,
                        'management_item_count': 0,
                        'warning_count': 0,
                        'trade_halted_count': 0,
                        'deferred_symbol_count': len(
                            normalize_symbols(deferred_scope) or []
                        ),
                    },
                    'snapshots_persisted': 0,
                    'snapshots_failed': 0,
                    'failed_symbols': [],
                    'failed_symbol_errors': [],
                    'items': [],
                }
        loaded_symbol_rows = self._load_symbol_rows(
            market_date=normalized_market_date,
            symbols=normalized_symbols,
        )
        if len(loaded_symbol_rows) == 3:
            # Preserve compatibility with injected loaders that predate the
            # explicit requested-symbol return value.
            symbol_rows, matched_symbols, missing_symbols = loaded_symbol_rows
            requested_symbols = [*matched_symbols, *missing_symbols]
        else:
            (
                symbol_rows,
                requested_symbols,
                matched_symbols,
                missing_symbols,
            ) = loaded_symbol_rows

        failed_symbols: list[str] = list(missing_symbols)
        failed_symbol_errors: list[dict[str, str]] = [
            {
                'symbol': symbol,
                'error': 'symbol_not_found_in_symbol_master',
            }
            for symbol in missing_symbols
        ]

        if not symbol_rows:
            result = {
                'market_date': normalized_market_date.isoformat(),
                'source': source,
                'feature_version': source,
                'requested_symbols': requested_symbols,
                'matched_symbols': matched_symbols,
                'missing_symbols': missing_symbols,
                'summary': {
                    'matched_symbol_count': 0,
                    'collected_count': 0,
                    'management_item_count': 0,
                    'warning_count': 0,
                    'trade_halted_count': 0,
                },
                'snapshots_persisted': 0,
                'snapshots_failed': len(failed_symbols),
                'failed_symbols': failed_symbols,
                'failed_symbol_errors': failed_symbol_errors,
                'items': [],
            }
            if exact_scope_symbols is not None:
                result['scope_finalization'] = (
                    replace_daily_derived_results_exact_scope(
                        market_date=normalized_market_date,
                        stage_id='market_risk_snapshots',
                        results=[],
                        exact_symbols=exact_scope_symbols,
                        authoritative_market_scope=(
                            authoritative_market_scope
                        ),
                    )['scope_finalization']
                )
            return result

        semaphore = asyncio.Semaphore(max(int(fetch_concurrency or self.fetch_concurrency), 1))
        throttle_lock = asyncio.Lock()
        progress_lock = asyncio.Lock()
        last_request_at = 0.0
        processed_count = len(missing_symbols)
        succeeded_count = 0
        failed_count = len(missing_symbols)
        total_count = len(requested_symbols)

        async def _emit_progress(**payload: Any) -> None:
            if progress_callback is None:
                return
            progress_callback(**payload)

        await _emit_progress(
            status='running',
            current_step='fetching_kis_market_risk_snapshots',
            current_activity=(
                f'Fetching KIS market-risk snapshot for {symbol_rows[0].symbol}'
                if symbol_rows
                else 'Fetching KIS market-risk snapshots'
            ),
            processed=processed_count,
            total=total_count,
            succeeded=0,
            failed=failed_count,
            current_symbol=symbol_rows[0].symbol if symbol_rows else None,
        )

        async def _wait_for_request_slot() -> None:
            nonlocal last_request_at
            async with throttle_lock:
                now = asyncio.get_running_loop().time()
                wait_seconds = DEFAULT_FETCH_THROTTLE_SECONDS - (now - last_request_at)
                if wait_seconds > 0:
                    await asyncio.sleep(wait_seconds)
                    now = asyncio.get_running_loop().time()
                last_request_at = now

        def _is_rate_limit_error(exc: Exception) -> bool:
            message = str(exc)
            return '초당 거래건수' in message or 'rate limit' in message.lower()

        def _is_timeout_error(exc: Exception) -> bool:
            exc_type = type(exc).__name__.lower()
            message = str(exc).lower()
            return (
                isinstance(exc, TimeoutError)
                or 'timeout' in exc_type
                or 'timed out' in message
                or 'timeout' in message
            )

        def _is_retryable_fetch_error(exc: Exception) -> bool:
            # Quote2 can report a receive failure inside HTTP 200. Keep this
            # exception local to the throttled snapshot GET and its retry cap.
            if (
                isinstance(exc, KISAPIError)
                and exc.status_code == 200
                and not exc.ambiguous_submission
                and isinstance(exc.payload, Mapping)
                and str(exc.payload.get('msg1') or '').strip() == '호출 후처리(MCI수신) 오류 입니다.'
            ):
                return True
            retryable = getattr(exc, 'retryable', None)
            if isinstance(retryable, bool):
                return retryable
            return _is_rate_limit_error(exc) or _is_timeout_error(exc)

        async def _fetch_symbol(item: MarketRiskSymbolInput) -> dict[str, Any]:
            nonlocal processed_count, succeeded_count, failed_count
            async with semaphore:
                attempts = len(RATE_LIMIT_RETRY_DELAYS_SECONDS) + 1
                last_error: Exception | None = None
                for attempt_index in range(attempts):
                    try:
                        await _wait_for_request_slot()
                        response = await self.client.fetch_domestic_quote_risk_status(
                            item.symbol,
                            market_code=normalized_market_code,
                        )
                        payload = {
                            'symbol': item.symbol,
                            'item': build_market_risk_snapshot(
                                symbol=item.symbol,
                                name_ko=item.name_ko,
                                market=item.market,
                                market_date=normalized_market_date,
                                quote_response=response,
                                source=source,
                                market_code=normalized_market_code,
                                eod_run_id=run_id,
                            ),
                        }
                    except Exception as exc:
                        last_error = exc
                        if not _is_retryable_fetch_error(exc) or attempt_index >= len(RATE_LIMIT_RETRY_DELAYS_SECONDS):
                            break
                        await asyncio.sleep(RATE_LIMIT_RETRY_DELAYS_SECONDS[attempt_index])
                    else:
                        # Progress persistence is part of the stage's durable
                        # checkpoint contract.  Keep it outside the provider /
                        # symbol-computation try block so a checkpoint failure
                        # cannot be mislabeled as retry debt for this symbol.
                        async with progress_lock:
                            processed_count += 1
                            succeeded_count += 1
                            await _emit_progress(
                                status='running',
                                current_step='fetching_kis_market_risk_snapshots',
                                current_activity=f'Fetched KIS market-risk snapshot for {item.symbol}',
                                processed=processed_count,
                                total=total_count,
                                succeeded=succeeded_count,
                                failed=failed_count,
                                current_symbol=item.symbol,
                            )
                        return payload
                payload = {
                    'symbol': item.symbol,
                    'error': str(last_error) if last_error is not None else 'unknown KIS market-risk fetch failure',
                }
                async with progress_lock:
                    processed_count += 1
                    failed_count += 1
                    await _emit_progress(
                        status='running',
                        current_step='fetching_kis_market_risk_snapshots',
                        current_activity=f'KIS market-risk snapshot failed for {item.symbol}',
                        processed=processed_count,
                        total=total_count,
                        succeeded=succeeded_count,
                        failed=failed_count,
                        current_symbol=item.symbol,
                    )
                return payload

        fetch_results = await asyncio.gather(*[_fetch_symbol(item) for item in symbol_rows])

        items: list[dict[str, Any]] = []
        for result in fetch_results:
            item = result.get('item')
            if item is not None:
                items.append(item)
                continue
            failed_symbols.append(result['symbol'])
            failed_symbol_errors.append({'symbol': result['symbol'], 'error': result['error']})

        items.sort(
            key=lambda item: (
                not item['is_trade_halted'],
                not item['is_management_item'],
                item['market_warning_code'] or '99',
                item['symbol'],
            )
        )

        persisted_items: list[dict[str, Any]] = []
        scope_finalization: dict[str, Any] | None = None
        if exact_scope_symbols is not None:
            publication = replace_daily_derived_results_exact_scope(
                market_date=normalized_market_date,
                stage_id='market_risk_snapshots',
                results=items,
                exact_symbols=exact_scope_symbols,
                authoritative_market_scope=authoritative_market_scope,
            )
            successful_symbol_set = set(publication['successful_symbols'])
            persisted_items = [
                item for item in items
                if item['symbol'] in successful_symbol_set
            ]
            failed_symbols.extend(publication['failed_symbols'])
            failed_symbol_errors.extend(
                publication['failed_symbol_errors']
            )
            scope_finalization = publication['scope_finalization']
        elif items:
            (
                persisted_items,
                write_failed_symbols,
                write_failed_symbol_errors,
            ) = persist_symbol_items_with_isolation(
                items,
                bulk_write=upsert_daily_market_risk_snapshots,
                item_write=upsert_daily_market_risk_snapshot,
            )
            failed_symbols.extend(write_failed_symbols)
            failed_symbol_errors.extend(write_failed_symbol_errors)

        result = {
            'market_date': normalized_market_date.isoformat(),
            'source': source,
            'feature_version': source,
            'requested_symbols': requested_symbols,
            'matched_symbols': matched_symbols,
            'missing_symbols': missing_symbols,
            'summary': {
                'matched_symbol_count': len(matched_symbols),
                'collected_count': len(items),
                'management_item_count': sum(1 for item in items if item.get('is_management_item')),
                'warning_count': sum(1 for item in items if item.get('market_warning_code') not in (None, '00')),
                'trade_halted_count': sum(1 for item in items if item.get('is_trade_halted')),
            },
            'snapshots_persisted': len(persisted_items),
            'snapshots_failed': len(failed_symbols),
            'failed_symbols': failed_symbols,
            'failed_symbol_errors': failed_symbol_errors,
            'items': persisted_items,
        }
        if scope_finalization is not None:
            result['scope_finalization'] = scope_finalization
        return result

    def inspect(
        self,
        *,
        market_date: str | date | None = None,
        symbol: str | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        normalized_requested_market_date = normalize_optional_market_date(market_date)
        normalized_symbol = normalize_symbol(symbol) if symbol is not None else None
        requested_symbols = [normalized_symbol] if normalized_symbol else []
        resolved_market_date = load_latest_available_daily_market_risk_snapshot_date(
            market_date=normalized_requested_market_date,
            symbols=requested_symbols or None,
        )
        items = (
            load_daily_market_risk_snapshots(
                market_date=resolved_market_date,
                symbols=requested_symbols or None,
                limit=(1 if normalized_symbol else limit),
            )
            if resolved_market_date is not None
            else []
        )
        matched_symbols = [item['symbol'] for item in items]
        matched_symbol_set = set(matched_symbols)
        requested_market_date = (
            normalized_requested_market_date.isoformat() if normalized_requested_market_date is not None else None
        )
        is_latest_fallback = (
            requested_market_date is not None
            and resolved_market_date is not None
            and resolved_market_date != requested_market_date
        )
        summary = {
            'entries': len(items),
            'requested_symbol': normalized_symbol,
            'matched_symbols': matched_symbols,
            'missing_symbols': [value for value in requested_symbols if value not in matched_symbol_set],
            'management_item_count': sum(1 for item in items if item.get('is_management_item')),
            'warning_count': sum(1 for item in items if item.get('market_warning_code') not in (None, '00')),
            'trade_halted_count': sum(1 for item in items if item.get('is_trade_halted')),
        }
        payload: dict[str, Any] = {
            'requested_market_date': requested_market_date,
            'resolved_market_date': resolved_market_date,
            'market_date': resolved_market_date,
            'latest_mode': normalized_requested_market_date is None,
            'is_latest_fallback': is_latest_fallback,
            'fallback_policy': LATEST_FALLBACK_POLICY,
            'feature_version': (items[0].get('feature_version') if items else MARKET_RISK_SNAPSHOT_SOURCE),
            'summary': summary,
        }
        if normalized_symbol:
            payload['item'] = items[0] if items else None
        else:
            payload['items'] = items
        return payload


daily_market_risk_snapshot_service = DailyMarketRiskSnapshotService(
    provider_readiness=kis_market_risk_provider_readiness,
)
