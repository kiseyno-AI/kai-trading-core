from __future__ import annotations

import asyncio
import io
import os
import re
import stat
import tempfile
from urllib.parse import unquote
import zipfile
from collections.abc import Callable
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from xml.etree import ElementTree
from zoneinfo import ZoneInfo

import httpx

from app.core.audit_logging import log_fetch_event, request_read_with_retry_and_audit
from app.core.settings import settings
from app.market.symbol_codes import (
    KRX_EQUITY_MARKETS,
    is_krx_preferred_share,
    normalize_krx_short_code,
)


class DartAPIError(RuntimeError):
    pass


class DartLookupError(LookupError):
    pass


_FILENAME_STAR_PATTERN = re.compile(r"filename\*\s*=\s*([^']*)''([^;]+)")
_FILENAME_PATTERN = re.compile(r'filename\s*=\s*"?(?P<filename>[^";]+)"?')
NON_AUTHORITATIVE_CORP_CODE_MEMORY_TTL_SECONDS = 300


class DartClient:
    def __init__(
        self,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        krx_stock_name_loader: Callable[[list[str]], dict[str, str]] | None = None,
    ) -> None:
        self.base_url = settings.dart_base_url.rstrip('/')
        self.api_key = settings.dart_api_key
        self.transport = transport
        self._krx_stock_name_loader = krx_stock_name_loader
        self._corp_codes: list[dict[str, str]] = []
        self._corp_codes_loaded_at: datetime | None = None
        self._corp_codes_source = 'uninitialized'
        self._corp_codes_source_fetched_at: datetime | None = None
        self._corp_codes_cache_age_seconds: float | None = None
        self._corp_codes_authoritative = False
        self._corp_codes_lock = asyncio.Lock()

    async def fetch_company_overview(self, corp_code: str) -> dict[str, Any]:
        payload = await self._get_json('/company.json', {'corp_code': corp_code})
        log_fetch_event(
            service='dart',
            operation='fetch_company_overview',
            status='completed',
            corp_code=corp_code,
            response_status=payload.get('status'),
            corp_name=payload.get('corp_name'),
            stock_code=payload.get('stock_code'),
        )
        return payload

    async def fetch_single_company_financial_statements(
        self,
        *,
        corp_code: str,
        bsns_year: str,
        reprt_code: str,
        fs_div: str,
    ) -> dict[str, Any]:
        payload = await self._get_json(
            '/fnlttSinglAcntAll.json',
            {
                'corp_code': corp_code,
                'bsns_year': bsns_year,
                'reprt_code': reprt_code,
                'fs_div': fs_div,
            },
            allowed_statuses={'013'},
        )
        log_fetch_event(
            service='dart',
            operation='fetch_single_company_financial_statements',
            status='completed',
            corp_code=corp_code,
            business_year=bsns_year,
            report_code=reprt_code,
            fs_div=fs_div,
            response_status=payload.get('status'),
            row_count=len(payload.get('list', [])),
            response_message=payload.get('message'),
        )
        if payload.get('status') == '013':
            return {
                'status': '013',
                'message': payload.get('message'),
                'list': [],
            }
        return payload

    async def fetch_filings(
        self,
        *,
        corp_code: str,
        bgn_de: str,
        end_de: str,
        page_no: int = 1,
        page_count: int = 10,
        last_reprt_at: str = 'Y',
    ) -> dict[str, Any]:
        payload = await self.fetch_disclosure_list(
            corp_code=corp_code,
            bgn_de=bgn_de,
            end_de=end_de,
            page_no=page_no,
            page_count=page_count,
            last_reprt_at=last_reprt_at,
        )
        return payload

    async def fetch_disclosure_list(
        self,
        *,
        corp_code: str | None = None,
        bgn_de: str,
        end_de: str,
        page_no: int = 1,
        page_count: int = 10,
        last_reprt_at: str = 'N',
    ) -> dict[str, Any]:
        params = {
            'bgn_de': bgn_de,
            'end_de': end_de,
            'page_no': str(page_no),
            'page_count': str(page_count),
            'last_reprt_at': last_reprt_at,
            'sort': 'date',
            'sort_mth': 'desc',
        }
        if corp_code:
            params['corp_code'] = corp_code

        payload = await self._get_json(
            '/list.json',
            params,
            allowed_statuses={'013'},
        )
        log_fetch_event(
            service='dart',
            operation='fetch_disclosure_list',
            status='completed',
            corp_code=corp_code,
            window_start=bgn_de,
            window_end=end_de,
            page_no=page_no,
            page_count=page_count,
            last_report_only=last_reprt_at,
            response_status=payload.get('status'),
            total_count=payload.get('total_count'),
            item_count=len(payload.get('list', [])),
            response_message=payload.get('message'),
        )
        if payload.get('status') == '013':
            return {
                'status': '013',
                'message': payload.get('message'),
                'page_no': str(page_no),
                'page_count': '0',
                'total_count': '0',
                'list': [],
            }
        return payload

    async def fetch_financial_statements(
        self,
        *,
        corp_code: str,
        bsns_year: str,
        reprt_code: str,
        fs_div: str = 'CFS',
    ) -> dict[str, Any]:
        payload = await self._get_json(
            '/fnlttSinglAcntAll.json',
            {
                'corp_code': corp_code,
                'bsns_year': bsns_year,
                'reprt_code': reprt_code,
                'fs_div': fs_div,
            },
            allowed_statuses={'013'},
        )
        log_fetch_event(
            service='dart',
            operation='fetch_financial_statements',
            status='completed',
            corp_code=corp_code,
            business_year=bsns_year,
            report_code=reprt_code,
            fs_div=fs_div,
            response_status=payload.get('status'),
            row_count=len(payload.get('list', [])),
            response_message=payload.get('message'),
        )
        if payload.get('status') == '013':
            return {
                'status': '013',
                'message': payload.get('message'),
                'list': [],
            }
        return payload

    async def download_document(self, *, rcept_no: str) -> dict[str, Any]:
        response = await self._request('/document.xml', {'rcept_no': rcept_no})
        self._raise_for_binary_error_envelope(response, path='/document.xml')
        payload = self._build_binary_payload(
            response,
            default_filename=f'dart-document-{rcept_no}.zip',
        )
        log_fetch_event(
            service='dart',
            operation='download_document',
            status='completed',
            receipt_number=rcept_no,
            content_type=payload['content_type'],
            file_name=payload['filename'],
            payload_bytes=payload['size_bytes'],
        )
        return payload

    async def download_xbrl(self, *, rcept_no: str, reprt_code: str | None = None) -> dict[str, Any]:
        params = {'rcept_no': rcept_no}
        if reprt_code:
            params['reprt_code'] = reprt_code

        response = await self._request('/fnlttXbrl.xml', params)
        self._raise_for_binary_error_envelope(response, path='/fnlttXbrl.xml')
        filename_suffix = f'-{reprt_code}' if reprt_code else ''
        payload = self._build_binary_payload(
            response,
            default_filename=f'dart-xbrl-{rcept_no}{filename_suffix}.zip',
        )
        log_fetch_event(
            service='dart',
            operation='download_xbrl',
            status='completed',
            receipt_number=rcept_no,
            report_code=reprt_code,
            content_type=payload['content_type'],
            file_name=payload['filename'],
            payload_bytes=payload['size_bytes'],
        )
        return payload

    def corp_code_mapping_authority(self) -> dict[str, Any]:
        return {
            'source': self._corp_codes_source,
            'source_fetched_at': (
                self._corp_codes_source_fetched_at.isoformat()
                if self._corp_codes_source_fetched_at is not None
                else None
            ),
            'loaded_at': (
                self._corp_codes_loaded_at.isoformat()
                if self._corp_codes_loaded_at is not None
                else None
            ),
            'cache_age_seconds': self._corp_codes_cache_age_seconds,
            'authoritative': self._corp_codes_authoritative,
        }

    def _can_confirm_absence(self, market_date: date | None) -> bool:
        """A TTL-valid list can still predate a new KRX listing."""
        fetched = self._corp_codes_source_fetched_at
        return market_date is None or (
            fetched is not None and fetched.astimezone(ZoneInfo('Asia/Seoul')).date() >= market_date
        )

    async def lookup_corp_code(
        self,
        *,
        corp_code: str | None = None,
        stock_code: str | None = None,
        corp_name: str | None = None,
        market_date: date | None = None,
    ) -> dict[str, str]:
        if corp_code:
            corp = await self._find_corp(lambda item: item['corp_code'] == corp_code)
            if corp:
                return corp
            raise DartLookupError(f'Unknown corp_code: {corp_code}')

        if stock_code:
            normalized_stock_code = stock_code.strip().zfill(6)
            corp_codes = await self._load_corp_codes()
            for corp in corp_codes:
                if corp['stock_code'] == normalized_stock_code:
                    return corp
            if self._corp_codes_authoritative:
                can_confirm_absence = self._can_confirm_absence(market_date)
                recovered, conflicts = await self._recover_missing_stock_mappings(
                    corp_codes, [normalized_stock_code],
                )
                if normalized_stock_code in recovered:
                    return recovered[normalized_stock_code]
                if conflicts:
                    raise DartLookupError(
                        f'Unverified mapping for stock_code {normalized_stock_code}: '
                        f'{conflicts[0]["reason"]}'
                    )
                if not can_confirm_absence:
                    raise DartLookupError(
                        f'Unverified mapping for stock_code {normalized_stock_code}: '
                        'corp list does not cover requested session'
                    )
            raise DartLookupError(f'Unknown stock_code: {normalized_stock_code}')

        if corp_name:
            normalized_name = corp_name.strip().lower()
            corp = await self._find_corp(lambda item: item['corp_name'].strip().lower() == normalized_name)
            if corp:
                return corp
            raise DartLookupError(f'Unknown corp_name: {corp_name}')

        raise DartLookupError('One of corp_code, stock_code, or corp_name is required')

    async def lookup_corp_codes_for_stocks(
        self,
        *,
        stock_codes: list[str],
        market_date: date | None = None,
    ) -> dict[str, Any]:
        normalized_stock_codes = list(
            dict.fromkeys(
                str(stock_code or '').strip().zfill(6)
                for stock_code in stock_codes
                if str(stock_code or '').strip()
            )
        )
        corp_codes = await self._load_corp_codes()
        requested = set(normalized_stock_codes)
        candidates_by_stock: dict[str, list[dict[str, str]]] = {}
        for item in corp_codes:
            stock_code = str(item.get('stock_code') or '').strip().zfill(6)
            if stock_code not in requested:
                continue
            candidates_by_stock.setdefault(stock_code, []).append(item)
        resolved_by_stock: dict[str, dict[str, str]] = {}
        conflicting_mappings: list[dict[str, Any]] = []
        for stock_code, candidates in candidates_by_stock.items():
            corp_codes_for_stock = sorted(
                {
                    str(item.get('corp_code') or '').strip()
                    for item in candidates
                    if str(item.get('corp_code') or '').strip()
                }
            )
            if len(corp_codes_for_stock) != 1:
                conflicting_mappings.append(
                    {
                        'stock_code': stock_code,
                        'corp_codes': corp_codes_for_stock,
                        'reason': 'ambiguous_stock_to_corp_mapping',
                    }
                )
                continue
            resolved_by_stock[stock_code] = next(
                item
                for item in candidates
                if str(item.get('corp_code') or '').strip()
                == corp_codes_for_stock[0]
            )
        absent_stock_codes = [
            stock_code
            for stock_code in normalized_stock_codes
            if stock_code not in resolved_by_stock
            and stock_code not in candidates_by_stock
        ]
        # Snapshot the authority and session check without an await between them.
        # The existing overview fallback may then yield while another lookup refreshes the cache.
        authority = self.corp_code_mapping_authority()
        if authority['authoritative']:
            can_confirm_absence = self._can_confirm_absence(market_date)
            recovered, fallback_conflicts = await self._recover_missing_stock_mappings(
                corp_codes, absent_stock_codes,
            )
            resolved_by_stock.update(recovered)
            conflicting_mappings.extend(fallback_conflicts)
            attempted = recovered.keys() | {item['stock_code'] for item in fallback_conflicts}
            absent_stock_codes = [code for code in absent_stock_codes if code not in attempted]
            if not can_confirm_absence:
                conflicting_mappings.extend(
                    {'stock_code': code, 'corp_codes': [], 'reason': 'corp_list_predates_market_date'}
                    for code in absent_stock_codes
                )
                absent_stock_codes = []
        else:
            conflicting_mappings.extend(
                {
                    'stock_code': stock_code,
                    'corp_codes': [
                        str(
                            resolved_by_stock[stock_code].get('corp_code')
                            or ''
                        ).strip()
                    ],
                    'reason': (
                        'stock_mapping_resolved_from_non_authoritative_corp_list'
                    ),
                }
                for stock_code in normalized_stock_codes
                if stock_code in resolved_by_stock
            )
            conflicting_mappings.extend(
                {
                    'stock_code': stock_code,
                    'corp_codes': [],
                    'reason': (
                        'stock_mapping_absent_from_non_authoritative_corp_list'
                    ),
                }
                for stock_code in absent_stock_codes
            )
        return {
            'resolved': [
                {
                    'stock_code': stock_code,
                    'corp_code': resolved_by_stock[stock_code]['corp_code'],
                    'corp_name': resolved_by_stock[stock_code]['corp_name'],
                }
                for stock_code in normalized_stock_codes
                if stock_code in resolved_by_stock
                and authority['authoritative']
            ],
            'unsupported_stock_codes': absent_stock_codes if authority['authoritative'] else [],
            'conflicting_mappings': conflicting_mappings,
            'mapping_authority': authority,
        }

    async def _recover_missing_stock_mappings(
        self,
        corp_codes: list[dict[str, str]],
        stock_codes: list[str],
    ) -> tuple[dict[str, dict[str, str]], list[dict[str, Any]]]:
        if not stock_codes or self._krx_stock_name_loader is None:
            return {}, []

        stock_names = await asyncio.to_thread(self._krx_stock_name_loader, stock_codes)
        candidates_by_name: dict[str, list[dict[str, str]]] = {
            name.strip().casefold(): [] for name in stock_names.values() if name.strip()
        }
        if not candidates_by_name:
            return {}, []
        listed_corp_codes: set[str] = set()
        for corp in corp_codes:
            candidates = candidates_by_name.get(corp['corp_name'].strip().casefold())
            if candidates is not None:
                candidates.append(corp)
            if corp['stock_code']:
                listed_corp_codes.add(corp['corp_code'])

        recovered: dict[str, dict[str, str]] = {}
        conflicts: list[dict[str, Any]] = []
        for stock_code in stock_codes:
            name = stock_names.get(stock_code, '').strip().casefold()
            candidates = candidates_by_name.get(name, [])
            blank_code_candidates = [corp for corp in candidates if not corp['stock_code']]
            if not blank_code_candidates:
                continue
            candidate_codes = sorted({corp['corp_code'] for corp in candidates})
            reason = 'ambiguous_company_name'
            if len(candidate_codes) == 1 and candidate_codes[0] not in listed_corp_codes:
                candidate = blank_code_candidates[0]
                try:
                    overview = await self.fetch_company_overview(candidate['corp_code'])
                except (DartAPIError, httpx.HTTPError, ValueError, AttributeError):
                    reason = 'company_overview_lookup_failed'
                else:
                    # The name only locates a candidate. DART must confirm its stock code.
                    if (
                        overview.get('status') == '000'
                        and normalize_krx_short_code(overview.get('stock_code')) == stock_code
                    ):
                        recovered[stock_code] = {**candidate, 'stock_code': stock_code}
                        continue
                    reason = 'company_overview_stock_code_unconfirmed'
            conflicts.append({
                'stock_code': stock_code,
                'corp_codes': candidate_codes,
                'reason': reason,
            })
        return recovered, conflicts

    async def _find_corp(self, predicate) -> dict[str, str] | None:
        corp_codes = await self._load_corp_codes()
        for item in corp_codes:
            if predicate(item):
                return item
        return None

    def _corp_code_memory_cache_is_fresh(
        self,
        *,
        now: datetime,
        ttl: timedelta,
    ) -> bool:
        if not self._corp_codes or self._corp_codes_loaded_at is None:
            return False
        memory_ttl = (
            ttl
            if self._corp_codes_authoritative
            else min(
                ttl,
                timedelta(
                    seconds=NON_AUTHORITATIVE_CORP_CODE_MEMORY_TTL_SECONDS
                ),
            )
        )
        if now - self._corp_codes_loaded_at >= memory_ttl:
            return False
        if self._corp_codes_authoritative:
            if self._corp_codes_source_fetched_at is None:
                return False
            source_age = max(
                (now - self._corp_codes_source_fetched_at).total_seconds(),
                0.0,
            )
            self._corp_codes_cache_age_seconds = source_age
            return source_age <= ttl.total_seconds()
        return True

    async def _load_corp_codes(self) -> list[dict[str, str]]:
        now = datetime.now(timezone.utc)
        ttl = timedelta(seconds=settings.dart_corp_code_cache_ttl_seconds)
        if self._corp_code_memory_cache_is_fresh(now=now, ttl=ttl):
            return self._corp_codes

        async with self._corp_codes_lock:
            now = datetime.now(timezone.utc)
            if self._corp_code_memory_cache_is_fresh(now=now, ttl=ttl):
                return self._corp_codes

            snapshot = self._load_persisted_corp_code_snapshot(
                fresh_as_of=now,
                ttl=ttl,
            )
            if snapshot is not None:
                persisted, source_fetched_at = snapshot
                cache_age_seconds = max(
                    (now - source_fetched_at).total_seconds(),
                    0.0,
                )
                if cache_age_seconds <= ttl.total_seconds():
                    self._corp_codes = persisted
                    self._corp_codes_loaded_at = now
                    self._corp_codes_source = 'persistent_cache'
                    self._corp_codes_source_fetched_at = source_fetched_at
                    self._corp_codes_cache_age_seconds = cache_age_seconds
                    self._corp_codes_authoritative = True
                    log_fetch_event(
                        service='dart',
                        operation='load_corp_codes',
                        status='completed',
                        source='persistent_cache',
                        source_fetched_at=(
                            source_fetched_at.isoformat()
                            if source_fetched_at is not None
                            else None
                        ),
                        cache_age_seconds=cache_age_seconds,
                        authoritative=True,
                        cache_ttl_seconds=(
                            settings.dart_corp_code_cache_ttl_seconds
                        ),
                        corp_code_count=len(persisted),
                    )
                    return persisted

            payload = b''
            content_type: str | None = None
            try:
                response = await self._request('/corpCode.xml', {})
                payload = response.content
                content_type = response.headers.get('content-type')
                self._raise_for_binary_error_envelope(response, path='/corpCode.xml')
                corp_codes = self._parse_corp_code_payload(payload, content_type=content_type)
                if not corp_codes:
                    raise DartAPIError('DART corp code archive contained no valid records')
            except (DartAPIError, httpx.HTTPError) as exc:
                snapshot = self._load_persisted_corp_code_snapshot()
                if snapshot is not None:
                    persisted, source_fetched_at = snapshot
                    cache_age_seconds = max(
                        (now - source_fetched_at).total_seconds(),
                        0.0,
                    )
                    self._corp_codes = persisted
                    self._corp_codes_loaded_at = now
                    self._corp_codes_source = 'persistent_fallback'
                    self._corp_codes_source_fetched_at = source_fetched_at
                    self._corp_codes_cache_age_seconds = cache_age_seconds
                    self._corp_codes_authoritative = bool(
                        cache_age_seconds is not None
                        and cache_age_seconds <= ttl.total_seconds()
                    )
                    log_fetch_event(
                        service='dart',
                        operation='load_corp_codes',
                        status='completed',
                        source='persistent_fallback',
                        source_fetched_at=(
                            source_fetched_at.isoformat()
                            if source_fetched_at is not None
                            else None
                        ),
                        cache_age_seconds=cache_age_seconds,
                        authoritative=self._corp_codes_authoritative,
                        corp_code_count=len(persisted),
                        upstream_error_type=type(exc).__name__,
                    )
                    return persisted
                log_fetch_event(
                    service='dart',
                    operation='load_corp_codes',
                    status='failed',
                    content_type=content_type,
                    payload_bytes=len(payload),
                    error_message=str(exc),
                )
                raise

            self._persist_corp_code_payload(payload)
            self._corp_codes = corp_codes
            self._corp_codes_loaded_at = now
            self._corp_codes_source = 'upstream'
            self._corp_codes_source_fetched_at = now
            self._corp_codes_cache_age_seconds = 0.0
            self._corp_codes_authoritative = True
            log_fetch_event(
                service='dart',
                operation='load_corp_codes',
                status='completed',
                cache_ttl_seconds=settings.dart_corp_code_cache_ttl_seconds,
                corp_code_count=len(corp_codes),
                payload_bytes=len(payload),
            )
            return corp_codes

    @staticmethod
    def _corp_code_cache_path() -> Path | None:
        configured = settings.dart_corp_code_cache_file.strip()
        if not configured:
            return None
        return Path(configured).expanduser()

    def _load_persisted_corp_code_snapshot(
        self,
        *,
        fresh_as_of: datetime | None = None,
        ttl: timedelta | None = None,
    ) -> tuple[list[dict[str, str]], datetime] | None:
        cache_path = self._corp_code_cache_path()
        if cache_path is None:
            return None

        file_descriptor: int | None = None
        try:
            open_flags = (
                os.O_RDONLY
                | getattr(os, 'O_CLOEXEC', 0)
                | getattr(os, 'O_NONBLOCK', 0)
            )
            no_follow_flag = getattr(os, 'O_NOFOLLOW', 0)
            if not no_follow_flag and cache_path.is_symlink():
                raise DartAPIError('DART corp code cache must be a regular file')
            file_descriptor = os.open(
                cache_path,
                open_flags | no_follow_flag,
            )
            with os.fdopen(file_descriptor, 'rb') as cache_file:
                file_descriptor = None
                file_stat = os.fstat(cache_file.fileno())
                if not stat.S_ISREG(file_stat.st_mode):
                    raise DartAPIError(
                        'DART corp code cache must be a regular file'
                    )
                max_cache_bytes = 64 * 1024 * 1024
                if file_stat.st_size > max_cache_bytes:
                    raise DartAPIError(
                        'DART corp code cache exceeds the 64 MiB safety limit'
                    )
                source_fetched_at = datetime.fromtimestamp(
                    file_stat.st_mtime,
                    tz=timezone.utc,
                )
                if fresh_as_of is not None and ttl is not None:
                    cache_age_seconds = max(
                        (fresh_as_of - source_fetched_at).total_seconds(),
                        0.0,
                    )
                    if cache_age_seconds > ttl.total_seconds():
                        return None
                payload = cache_file.read(max_cache_bytes + 1)
                if len(payload) > max_cache_bytes:
                    raise DartAPIError(
                        'DART corp code cache exceeds the 64 MiB safety limit'
                    )

            corp_codes = self._parse_corp_code_payload(payload)
            if not corp_codes:
                raise DartAPIError('DART corp code cache contained no valid records')
            return corp_codes, source_fetched_at
        except FileNotFoundError:
            return None
        except (DartAPIError, OSError) as exc:
            log_fetch_event(
                service='dart',
                operation='load_persisted_corp_codes',
                status='failed',
                cache_path=str(cache_path),
                error_message=str(exc),
            )
            return None
        finally:
            if file_descriptor is not None:
                try:
                    os.close(file_descriptor)
                except OSError:
                    pass

    def _load_persisted_corp_codes(self) -> list[dict[str, str]] | None:
        snapshot = self._load_persisted_corp_code_snapshot()
        return snapshot[0] if snapshot is not None else None

    def _persist_corp_code_payload(self, payload: bytes) -> None:
        cache_path = self._corp_code_cache_path()
        if cache_path is None:
            return

        temporary_path: str | None = None
        try:
            cache_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            file_descriptor, temporary_path = tempfile.mkstemp(
                prefix=f'.{cache_path.name}.',
                suffix='.tmp',
                dir=cache_path.parent,
            )
            try:
                os.fchmod(file_descriptor, 0o600)
                with os.fdopen(file_descriptor, 'wb') as cache_file:
                    cache_file.write(payload)
                    cache_file.flush()
                    os.fsync(cache_file.fileno())
            except Exception:
                try:
                    os.close(file_descriptor)
                except OSError:
                    pass
                raise
            os.replace(temporary_path, cache_path)
            temporary_path = None
            cache_path.chmod(0o600)
        except OSError as exc:
            log_fetch_event(
                service='dart',
                operation='persist_corp_codes',
                status='failed',
                cache_path=str(cache_path),
                error_message=str(exc),
            )
        finally:
            if temporary_path is not None:
                try:
                    Path(temporary_path).unlink(missing_ok=True)
                except OSError:
                    pass

    async def _get_json(
        self,
        path: str,
        params: dict[str, str],
        *,
        allowed_statuses: set[str] | None = None,
    ) -> dict[str, Any]:
        response = await self._request(path, params)
        payload = response.json()
        status = payload.get('status')
        if status and status != '000' and (allowed_statuses is None or status not in allowed_statuses):
            log_fetch_event(
                service='dart',
                operation='request_json',
                status='failed',
                path=path,
                response_status=status,
                error_message=payload.get('message'),
            )
            raise DartAPIError(f"DART request failed [{status}]: {payload.get('message', 'Unknown error')}")
        return payload

    async def _get_bytes(self, path: str, params: dict[str, str]) -> bytes:
        response = await self._request(path, params)
        return response.content

    async def _request(self, path: str, params: dict[str, str]) -> httpx.Response:
        if not self.api_key:
            raise DartAPIError('DART_API_KEY is not configured')

        request_params = {'crtfc_key': self.api_key, **params}
        async with httpx.AsyncClient(timeout=20.0, transport=self.transport) as client:
            response = await request_read_with_retry_and_audit(
                client,
                'dart',
                'GET',
                f'{self.base_url}{path}',
                params=request_params,
                max_attempts=2,
            )
            if response.status_code >= 400:
                log_fetch_event(
                    service='dart',
                    operation='request_http',
                    status='failed',
                    path=path,
                    status_code=response.status_code,
                    error_message=f'DART HTTP {response.status_code} response body omitted from audit log',
                )
                raise DartAPIError(f'DART request failed [{response.status_code}]: {response.text}')
            return response

    @staticmethod
    def _parse_corp_code_payload(
        payload: bytes,
        *,
        content_type: str | None = None,
    ) -> list[dict[str, str]]:
        if zipfile.is_zipfile(io.BytesIO(payload)):
            return DartClient._parse_corp_code_zip(payload, content_type=content_type)

        xml_root = DartClient._try_parse_xml(payload)
        if xml_root is not None:
            if xml_root.findall('list'):
                return DartClient._parse_corp_code_xml_root(xml_root)

            status = (xml_root.findtext('.//status') or '').strip()
            message = (xml_root.findtext('.//message') or '').strip()
            if status and status != '000':
                DartClient._raise_for_binary_error_payload(
                    {'status': status, 'message': message},
                    path='/corpCode.xml',
                )

            raise DartAPIError(
                'Invalid DART corp code archive response '
                f'({DartClient._describe_binary_payload(payload, content_type=content_type, xml_root=xml_root)})'
            )

        raise DartAPIError(
            'Invalid DART corp code archive response '
            f'({DartClient._describe_binary_payload(payload, content_type=content_type)})'
        )

    @staticmethod
    def _parse_corp_code_zip(
        payload: bytes,
        *,
        content_type: str | None = None,
    ) -> list[dict[str, str]]:
        try:
            with zipfile.ZipFile(io.BytesIO(payload)) as archive:
                first_member = archive.namelist()[0]
                xml_bytes = archive.read(first_member)
        except (IndexError, zipfile.BadZipFile) as exc:
            raise DartAPIError(
                'Invalid DART corp code archive response '
                f'({DartClient._describe_binary_payload(payload, content_type=content_type)})'
            ) from exc

        root = DartClient._try_parse_xml(xml_bytes)
        if root is None:
            raise DartAPIError(
                'Invalid DART corp code archive response '
                f'({DartClient._describe_binary_payload(xml_bytes, content_type="application/xml")})'
            )
        return DartClient._parse_corp_code_xml_root(root)

    @staticmethod
    def _parse_corp_code_xml_root(root: ElementTree.Element) -> list[dict[str, str]]:
        corp_codes: list[dict[str, str]] = []
        for item in root.findall('list'):
            corp_code = (item.findtext('corp_code') or '').strip()
            corp_name = (item.findtext('corp_name') or '').strip()
            stock_code = (item.findtext('stock_code') or '').strip()
            modify_date = (item.findtext('modify_date') or '').strip()
            if not corp_code or not corp_name:
                continue
            corp_codes.append(
                {
                    'corp_code': corp_code,
                    'corp_name': corp_name,
                    'stock_code': stock_code,
                    'modify_date': modify_date,
                }
            )
        return corp_codes

    @staticmethod
    def _try_parse_xml(payload: bytes) -> ElementTree.Element | None:
        try:
            return ElementTree.fromstring(payload)
        except ElementTree.ParseError:
            return None

    @staticmethod
    def _describe_binary_payload(
        payload: bytes,
        *,
        content_type: str | None = None,
        xml_root: ElementTree.Element | None = None,
    ) -> str:
        parts = [f'size_bytes={len(payload)}']
        if content_type:
            parts.append(f'content_type={content_type}')

        prefix = payload[:16].hex()
        if prefix:
            parts.append(f'prefix_hex={prefix}')

        if xml_root is not None:
            parts.append(f'xml_root={xml_root.tag}')

        return ', '.join(parts)

    @staticmethod
    def _build_binary_payload(response: httpx.Response, *, default_filename: str) -> dict[str, Any]:
        headers = dict(response.headers)
        return {
            'content': response.content,
            'content_type': response.headers.get('content-type', 'application/octet-stream'),
            'filename': DartClient._extract_filename(response.headers.get('content-disposition'), default_filename),
            'size_bytes': len(response.content),
            'headers': headers,
        }

    @staticmethod
    def _extract_filename(content_disposition: str | None, default_filename: str) -> str:
        if not content_disposition:
            return default_filename

        star_match = _FILENAME_STAR_PATTERN.search(content_disposition)
        if star_match:
            return unquote(star_match.group(2)) or default_filename

        match = _FILENAME_PATTERN.search(content_disposition)
        if match:
            return match.group('filename')

        return default_filename

    @staticmethod
    def _raise_for_binary_error_envelope(response: httpx.Response, *, path: str) -> None:
        content = response.content or b''
        if not content:
            return

        stripped = content.lstrip()
        content_type = (response.headers.get('content-type') or '').lower()

        if stripped.startswith(b'{') or 'json' in content_type:
            try:
                payload = response.json()
            except Exception:
                return
            DartClient._raise_for_binary_error_payload(payload, path=path)
            return

        if stripped.startswith(b'<') or 'xml' in content_type or 'text/' in content_type:
            try:
                root = ElementTree.fromstring(content)
            except ElementTree.ParseError:
                return
            payload = {
                'status': (root.findtext('.//status') or '').strip(),
                'message': (root.findtext('.//message') or '').strip(),
            }
            DartClient._raise_for_binary_error_payload(payload, path=path)

    @staticmethod
    def _raise_for_binary_error_payload(payload: dict[str, Any], *, path: str) -> None:
        status = str(payload.get('status') or '').strip()
        if status and status != '000':
            message = payload.get('message', 'Unknown error')
            log_fetch_event(
                service='dart',
                operation='request_binary',
                status='failed',
                path=path,
                response_status=status,
                error_message=message,
            )
            raise DartAPIError(f'DART request failed [{status}]: {message}')


def _load_krx_stock_names(stock_codes: list[str]) -> dict[str, str]:
    from app.repositories.symbol_repository import load_symbols

    rows = load_symbols(
        is_active=True, markets=sorted(KRX_EQUITY_MARKETS), symbols=stock_codes,
    )
    return {
        row['symbol']: row['name_ko']
        for row in rows
        if row['instrument_type'] == 'equity'
        and not is_krx_preferred_share(row['symbol'], row['name_ko'], row['market'])
    }


dart_client = DartClient(krx_stock_name_loader=_load_krx_stock_names)
