from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from app.brokers.kis.client import (
    KISClient,
    KISClientError,
    KISConfigurationError,
    KISHTTPError,
    KISTimeoutError,
    KISTransportError,
)
from app.brokers.kis.provider import kis_client
from app.market.symbol_codes import is_canonical_krx_short_code
from app.orders.account_scope import AccountScope, parse_kis_account_reference


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _normalize_text(value: Any, *, field: str, uppercase: bool = False, lowercase: bool = False) -> str:
    normalized = str(value or '').strip()
    if not normalized:
        raise TradingAccountInquiryValidationError(f'{field} is required')
    if uppercase:
        return normalized.upper()
    if lowercase:
        return normalized.lower()
    return normalized


def _normalize_optional_text(value: Any, *, uppercase: bool = False, lowercase: bool = False) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip()
    if not normalized:
        return None
    if uppercase:
        return normalized.upper()
    if lowercase:
        return normalized.lower()
    return normalized


def _to_decimal(value: Any, *, field: str, positive: bool = False) -> Decimal:
    try:
        normalized = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise TradingAccountInquiryValidationError(f'{field} must be numeric') from exc
    if not normalized.is_finite():
        raise TradingAccountInquiryValidationError(f'{field} must be finite')
    if positive and normalized <= Decimal('0'):
        raise TradingAccountInquiryValidationError(f'{field} must be greater than zero')
    return normalized


def _safe_decimal(value: Any) -> Decimal | None:
    if value is None or value == '':
        return None
    try:
        return value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _pick_first(mapping: dict[str, Any] | None, *keys: str) -> Any:
    if not isinstance(mapping, dict):
        return None
    lowered = {str(key).lower(): value for key, value in mapping.items()}
    for key in keys:
        if key in mapping:
            return mapping[key]
        candidate = lowered.get(key.lower())
        if candidate is not None:
            return candidate
    return None


def _to_json_number(value: Decimal | None) -> int | float | None:
    if value is None:
        return None
    if value == value.to_integral():
        return int(value)
    return float(value)


def _ratio_from_percent(value: Decimal | None) -> float | None:
    if value is None:
        return None
    return float(value / Decimal('100'))


def _ratio(numerator: Decimal | None, denominator: Decimal | None) -> float | None:
    if numerator is None or denominator is None or denominator == Decimal('0'):
        return None
    return float(numerator / denominator)


def _ensure_mapping(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, list):
        return next((item for item in reversed(value) if isinstance(item, dict)), {})
    return {}


class TradingAccountInquiryError(RuntimeError):
    def __init__(self, message: str, *, payload: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.payload = payload or {}


class TradingAccountInquiryValidationError(TradingAccountInquiryError):
    pass


class TradingAccountInquiryUpstreamError(TradingAccountInquiryError):
    pass


class TradingAccountInquiryService:
    def __init__(self, *, client: KISClient | None = None) -> None:
        self.client = client or kis_client
        # Only completed dashboard reads can seed this private sizing shortcut.
        self._flat_equity: dict[str, tuple[datetime, Decimal]] = {}
        self._balance_reads: dict[str, int] = {}

    async def get_sizing_snapshot(
        self, *, account_reference: str, flat_since: datetime | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        scope = self._parse_account_scope(account_reference)
        started = _utc_now()

        def recent_flat(seconds: int, source: str):
            cached = self._flat_equity.get(scope.account_reference)
            if flat_since is None or not cached or cached[0] < flat_since:
                return None
            at, equity = cached
            if not timedelta(0) <= _utc_now() - at <= timedelta(seconds=seconds):
                return None
            evidence = {'account_reference': scope.account_reference, 'as_of': at.isoformat()}
            return (
                {**evidence, 'valuation': {'total_asset_value': _to_json_number(equity)}, 'balance_source': source},
                {**evidence, 'completeness': {'status': 'complete'}, 'items': []},
            )

        cached = recent_flat(90, 'recent_flat')
        if cached:
            return cached
        try:
            balance = await self._get_balance(scope)
        except TradingAccountInquiryUpstreamError as exc:
            cause = exc.__cause__
            if isinstance(cause, (KISTimeoutError, KISTransportError)) or (
                isinstance(cause, KISHTTPError) and cause.status_code == 500 and cause.payload.get('msg_cd') == 'EGW00215'
            ):
                cached = recent_flat(240, 'recent_flat_after_read_error')
                if cached:
                    return cached
            raise
        at = started.isoformat()
        positions = self._positions_from_balance(scope, balance, as_of=at)
        equity = self._first_decimal(_ensure_mapping(balance.get('output2')), ('tot_evlu_amt',))
        if equity is None:
            return await self._summary_from_balance(scope, balance, as_of=at), positions
        return {'account_reference': scope.account_reference, 'as_of': at, 'balance_source': 'balance',
                'valuation': {'total_asset_value': _to_json_number(equity)}}, positions

    async def get_portfolio_snapshot(
        self, *, account_reference: str,
    ) -> tuple[dict[str, Any] | TradingAccountInquiryError, dict[str, Any]]:
        """Preserve observed holdings if only the supplementary asset read fails."""
        scope = self._parse_account_scope(account_reference)
        # Bound both views by the start of the first balance page, even when
        # pagination or the supplementary asset inquiry takes time.
        started = _utc_now()
        as_of = started.isoformat()
        generation = self._balance_reads.get(scope.account_reference, 0)
        balance = await self._get_balance(scope)
        positions = self._positions_from_balance(scope, balance, as_of=as_of)
        totals = _ensure_mapping(balance.get('output2'))
        equity = self._first_decimal(totals, ('tot_evlu_amt',))
        # A newer read may already have observed exposure while this paginated
        # request was outstanding. Never cache an overlapping older result.
        if (self._balance_reads.get(scope.account_reference) == generation + 1
                and positions['completeness']['status'] == 'complete' and not positions['items']
                and equity is not None and equity.is_finite() and equity > 0
                and all(self._first_decimal(totals, (key,)) == 0 for key in
                        ('scts_evlu_amt', 'thdt_buy_amt', 'thdt_sll_amt'))):
            self._flat_equity[scope.account_reference] = (started, equity)
        try:
            summary = await self._summary_from_balance(scope, balance, as_of=as_of)
        except TradingAccountInquiryError as exc:
            return exc, positions
        return summary, positions

    async def _get_balance(self, scope: AccountScope) -> dict[str, Any]:
        self._balance_reads[scope.account_reference] = self._balance_reads.get(scope.account_reference, 0) + 1
        try:
            balance = await self.client.fetch_domestic_account_balance(
                account_number=scope.account_number,
                account_product_code=scope.account_product_code,
            )
            self._flat_equity.pop(scope.account_reference, None)
            return balance
        except KISClientError as exc:
            raise self._map_upstream_error(exc, account_reference=scope.account_reference) from exc

    async def get_account_summary(self, *, account_reference: str) -> dict[str, Any]:
        scope = self._parse_account_scope(account_reference)
        balance = await self._get_balance(scope)
        return await self._summary_from_balance(scope, balance)

    async def _summary_from_balance(
        self, scope: AccountScope, balance: dict[str, Any], *, as_of: str | None = None,
    ) -> dict[str, Any]:
        try:
            asset_summary = await self.client.fetch_domestic_account_asset_summary(
                account_number=scope.account_number,
                account_product_code=scope.account_product_code,
            )
        except KISClientError as exc:
            raise self._map_upstream_error(exc, account_reference=scope.account_reference) from exc

        balance_totals = _ensure_mapping(balance.get('output2'))
        asset_totals = _ensure_mapping(asset_summary.get('output2'))
        purchase_amount = self._first_decimal(
            balance_totals,
            ('pchs_amt_smtl_amt',),
            asset_totals,
            ('pchs_amt_smtl', 'pchs_amt'),
        )
        pnl_amount = self._first_decimal(
            balance_totals,
            ('evlu_pfls_smtl_amt', 'evlu_pfls_amt_smtl'),
            asset_totals,
            ('evlu_pfls_amt_smtl', 'evlu_pfls_amt'),
        )
        day_pnl_amount = self._first_decimal(
            asset_totals,
            ('asst_icdc_amt',),
            balance_totals,
            ('asst_icdc_amt',),
        )
        day_pnl_pct = self._first_decimal(
            asset_totals,
            ('asst_icdc_erng_rt',),
            balance_totals,
            ('asst_icdc_erng_rt',),
        )

        return {
            'account_reference': scope.account_reference,
            'broker_name': 'kis',
            'as_of': as_of or _utc_now().isoformat(),
            'cash': {
                'settled_cash': _to_json_number(
                    self._first_decimal(balance_totals, ('dnca_tot_amt',), asset_totals, ('dncl_amt', 'tot_dncl_amt'))
                ),
                'withdrawable_cash': _to_json_number(
                    self._first_decimal(asset_totals, ('dncl_amt', 'tot_dncl_amt'), balance_totals, ('dnca_tot_amt',))
                ),
                'orderable_cash': _to_json_number(
                    self._first_decimal(balance_totals, ('dnca_tot_amt',), asset_totals, ('tot_dncl_amt', 'dncl_amt'))
                ),
                'pending_buy_amount': _to_json_number(self._first_decimal(balance_totals, ('thdt_buy_amt',))),
                'pending_sell_amount': _to_json_number(self._first_decimal(balance_totals, ('thdt_sll_amt',))),
            },
            'valuation': {
                'securities_value': _to_json_number(
                    self._first_decimal(
                        balance_totals,
                        ('scts_evlu_amt', 'evlu_amt_smtl_amt'),
                        asset_totals,
                        ('evlu_amt_smtl', 'evlu_amt'),
                    )
                ),
                'total_asset_value': _to_json_number(
                    self._first_decimal(balance_totals, ('tot_evlu_amt',), asset_totals, ('tot_asst_amt', 'nass_tot_amt'))
                ),
                'pnl_amount': _to_json_number(pnl_amount),
                'pnl_pct': _ratio(pnl_amount, purchase_amount),
                'day_pnl_amount': _to_json_number(day_pnl_amount),
                'day_pnl_pct': _ratio_from_percent(day_pnl_pct),
                'estimated_d2_deposit': _to_json_number(
                    self._first_decimal(balance_totals, ('prvs_rcdl_excc_amt', 'nxdy_excc_amt'))
                ),
            },
            'raw': {
                'provider': 'kis',
                'source_api': 'inquire-balance|inquire-account-balance',
                'balance': balance,
                'account_asset_summary': asset_summary,
            },
        }

    async def get_positions(
        self,
        *,
        account_reference: str,
        symbol: str | None = None,
        include_zero: bool = False,
    ) -> dict[str, Any]:
        scope = self._parse_account_scope(account_reference)
        normalized_symbol = _normalize_optional_text(symbol, uppercase=True)
        balance = await self._get_balance(scope)
        return self._positions_from_balance(
            scope, balance, normalized_symbol=normalized_symbol, include_zero=include_zero,
        )

    def _positions_from_balance(
        self,
        scope: AccountScope,
        balance: dict[str, Any],
        *,
        normalized_symbol: str | None = None,
        include_zero: bool = False,
        as_of: str | None = None,
    ) -> dict[str, Any]:
        balance_totals = _ensure_mapping(balance.get('output2'))
        total_asset_value = self._first_decimal(balance_totals, ('tot_evlu_amt',))
        source_rows: list[Any] = []
        completeness_issues: list[dict[str, Any]] = []
        raw_pages = balance.get('raw_pages')
        if isinstance(raw_pages, list) and raw_pages:
            for page_index, page in enumerate(raw_pages):
                if not isinstance(page, dict):
                    completeness_issues.append(
                        {
                            'code': 'position_page_not_object',
                            'page_index': page_index,
                        }
                    )
                    continue
                page_rows = page.get('output1')
                if not isinstance(page_rows, list):
                    completeness_issues.append(
                        {
                            'code': 'position_rows_not_list',
                            'page_index': page_index,
                        }
                    )
                    continue
                source_rows.extend(page_rows)
        else:
            output_rows = balance.get('output1')
            if isinstance(output_rows, list):
                source_rows = list(output_rows)
            else:
                completeness_issues.append({'code': 'position_rows_not_list'})

        filtered_rows: list[dict[str, Any]] = []
        valid_source_row_count = 0
        malformed_row_count = 0
        for row_index, row in enumerate(source_rows):
            if not isinstance(row, dict):
                malformed_row_count += 1
                completeness_issues.append(
                    {
                        'code': 'position_row_not_object',
                        'row_index': row_index,
                    }
                )
                continue

            raw_symbol = _pick_first(row, 'pdno')
            row_symbol = (
                raw_symbol.strip().upper()
                if isinstance(raw_symbol, str) and raw_symbol.strip()
                else None
            )
            quantity = _safe_decimal(_pick_first(row, 'hldg_qty'))
            if quantity is None or not quantity.is_finite() or quantity < Decimal('0'):
                malformed_row_count += 1
                completeness_issues.append(
                    {
                        'code': 'position_quantity_invalid',
                        'row_index': row_index,
                    }
                )
                continue
            symbol_is_valid = is_canonical_krx_short_code(row_symbol)
            if not symbol_is_valid:
                malformed_row_count += 1
                completeness_issues.append(
                    {
                        'code': (
                            'positive_position_symbol_invalid'
                            if quantity > Decimal('0')
                            else 'position_symbol_invalid'
                        ),
                        'row_index': row_index,
                    }
                )
                continue

            valid_source_row_count += 1
            if normalized_symbol and row_symbol != normalized_symbol:
                continue
            if not include_zero and quantity <= Decimal('0'):
                continue
            filtered_rows.append(row)

        if balance.get('max_pages_reached') is True:
            completeness_issues.append({'code': 'position_pagination_limit_reached'})

        total_positions_value = sum(
            (_safe_decimal(_pick_first(row, 'evlu_amt')) or Decimal('0'))
            for row in filtered_rows
        )

        items = [
            self._normalize_position(
                row,
                total_asset_value=total_asset_value,
                total_positions_value=total_positions_value,
            )
            for row in filtered_rows
        ]
        items.sort(key=lambda item: item.get('market_value') or 0, reverse=True)

        return {
            'account_reference': scope.account_reference,
            'broker_name': 'kis',
            'as_of': as_of or _utc_now().isoformat(),
            'count': len(items),
            'items': items,
            'completeness': {
                'status': 'incomplete' if completeness_issues else 'complete',
                'source_row_count': len(source_rows),
                'valid_source_row_count': valid_source_row_count,
                'returned_row_count': len(items),
                'malformed_row_count': malformed_row_count,
                'issues': completeness_issues,
            },
            'raw': {
                'provider': 'kis',
                'source_api': 'inquire-balance',
                'balance': balance,
            },
        }

    async def get_buying_power(
        self,
        *,
        account_reference: str,
        symbol: str,
        price: Any,
        order_type: str,
        include_cma: bool = False,
        include_overseas: bool = False,
        side: str = 'buy',
    ) -> dict[str, Any]:
        scope = self._parse_account_scope(account_reference)
        normalized_symbol = _normalize_text(symbol, field='symbol', uppercase=True)
        normalized_side = _normalize_text(side, field='side', lowercase=True)
        if normalized_side != 'buy':
            raise TradingAccountInquiryValidationError('only buy-side buying power is supported for the initial KIS inquiry adapter')

        normalized_price = _to_decimal(price, field='price', positive=True)
        normalized_order_type = _normalize_text(order_type, field='order_type', lowercase=True)
        order_division_code = self._resolve_kis_order_code(order_type=normalized_order_type)

        try:
            payload = await self.client.fetch_domestic_buying_power(
                account_number=scope.account_number,
                account_product_code=scope.account_product_code,
                symbol=normalized_symbol,
                order_price=format(normalized_price, 'f'),
                order_division_code=order_division_code,
                include_cma_evaluation='Y' if include_cma else 'N',
                include_overseas='Y' if include_overseas else 'N',
            )
        except KISClientError as exc:
            raise self._map_upstream_error(exc, account_reference=scope.account_reference) from exc

        output = _ensure_mapping(payload.get('output'))
        buyable_amount = self._first_decimal(output, ('nrcvb_buy_amt', 'max_buy_amt'))
        buyable_quantity = self._first_decimal(output, ('nrcvb_buy_qty', 'max_buy_qty'))
        max_buy_amount = self._first_decimal(output, ('max_buy_amt',))
        max_buy_quantity = self._first_decimal(output, ('max_buy_qty',))

        return {
            'account_reference': scope.account_reference,
            'broker_name': 'kis',
            'symbol': normalized_symbol,
            'as_of': _utc_now().isoformat(),
            'input': {
                'price': _to_json_number(normalized_price),
                'order_type': normalized_order_type,
                'side': normalized_side,
                'include_cma': include_cma,
                'include_overseas': include_overseas,
            },
            'buying_power': {
                'buyable_quantity': _to_json_number(buyable_quantity),
                'buyable_amount': _to_json_number(buyable_amount),
                'max_buy_quantity': _to_json_number(max_buy_quantity),
                'max_buy_amount': _to_json_number(max_buy_amount),
                'orderable_cash': _to_json_number(self._first_decimal(output, ('ord_psbl_cash',))),
                'cash_limited': bool(
                    (buyable_quantity is not None and max_buy_quantity is not None and buyable_quantity < max_buy_quantity)
                    or (buyable_amount is not None and max_buy_amount is not None and buyable_amount < max_buy_amount)
                ),
            },
            'raw': {
                'provider': 'kis',
                'source_api': 'inquire-psbl-order',
                'order_division_code': order_division_code,
                'response': payload,
            },
        }

    def _parse_account_scope(self, account_reference: str) -> AccountScope:
        normalized = _normalize_text(account_reference, field='account_reference')
        try:
            return parse_kis_account_reference(normalized)
        except ValueError as exc:
            raise TradingAccountInquiryValidationError(str(exc), payload={'account_reference': normalized}) from exc

    def _normalize_position(
        self,
        row: dict[str, Any],
        *,
        total_asset_value: Decimal | None,
        total_positions_value: Decimal | None,
    ) -> dict[str, Any]:
        quantity = _safe_decimal(_pick_first(row, 'hldg_qty')) or Decimal('0')
        market_value = _safe_decimal(_pick_first(row, 'evlu_amt'))
        pnl_amount = _safe_decimal(_pick_first(row, 'evlu_pfls_amt'))
        purchase_amount = _safe_decimal(_pick_first(row, 'pchs_amt'))
        weight_denominator = total_asset_value if total_asset_value and total_asset_value > Decimal('0') else total_positions_value
        pnl_pct = _ratio_from_percent(_safe_decimal(_pick_first(row, 'evlu_pfls_rt', 'evlu_erng_rt')))
        if pnl_pct is None:
            pnl_pct = _ratio(pnl_amount, purchase_amount)

        return {
            'symbol': _normalize_optional_text(_pick_first(row, 'pdno'), uppercase=True),
            'name': _normalize_optional_text(_pick_first(row, 'prdt_name')),
            'quantity': _to_json_number(quantity),
            'sellable_quantity': _to_json_number(_safe_decimal(_pick_first(row, 'ord_psbl_qty'))),
            'average_price': _to_json_number(_safe_decimal(_pick_first(row, 'pchs_avg_pric'))),
            'last_price': _to_json_number(_safe_decimal(_pick_first(row, 'prpr'))),
            'market_value': _to_json_number(market_value),
            'pnl_amount': _to_json_number(pnl_amount),
            'pnl_pct': pnl_pct,
            'weight_pct': _ratio(market_value, weight_denominator),
        }

    def _resolve_kis_order_code(self, *, order_type: str) -> str:
        if order_type == 'limit':
            return '00'
        if order_type == 'market':
            return '01'
        if order_type == 'best':
            return '03'
        raise TradingAccountInquiryValidationError(f'unsupported order_type for KIS buying power inquiry: {order_type}')

    def _first_decimal(
        self,
        primary: dict[str, Any] | None,
        primary_keys: tuple[str, ...],
        secondary: dict[str, Any] | None = None,
        secondary_keys: tuple[str, ...] = (),
    ) -> Decimal | None:
        for key in primary_keys:
            candidate = _safe_decimal(_pick_first(primary, key))
            if candidate is not None:
                return candidate
        for key in secondary_keys:
            candidate = _safe_decimal(_pick_first(secondary, key))
            if candidate is not None:
                return candidate
        return None

    def _map_upstream_error(self, exc: KISClientError, *, account_reference: str) -> TradingAccountInquiryUpstreamError:
        return TradingAccountInquiryUpstreamError(
            str(exc),
            payload={
                'account_reference': account_reference,
                'detail': str(exc),
                'upstream_error_type': type(exc).__name__,
                'provider': 'kis',
                'retryable': getattr(exc, 'retryable', False),
                'configured': not isinstance(exc, KISConfigurationError),
            },
        )


trading_account_inquiry_service = TradingAccountInquiryService()
