from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal, DecimalException, InvalidOperation
import math
from typing import Any
from zoneinfo import ZoneInfo

from app.core.settings import settings

DECISION_INPUT_QUALITY_SCHEMA_VERSION = 'decision_input_quality_v1'

STATUS_AVAILABLE = 'available'
STATUS_PARTIAL = 'partial'
STATUS_STALE = 'stale'
STATUS_EMPTY = 'empty'
STATUS_UNAVAILABLE = 'unavailable'
STATUS_PROVIDER_ERROR = 'provider_error'
STATUS_NOT_APPLICABLE = 'not_applicable'

EFFECT_CONFIRMED = 'confirmed'
EFFECT_NEUTRAL_SECONDARY_CONTEXT = 'neutral_secondary_context'
EFFECT_MINOR_DISCOUNT = 'minor_discount'
EFFECT_MAJOR_DISCOUNT = 'major_discount'
EFFECT_HARD_BLOCK = 'hard_block'

SOURCE_QUALITY_PROVIDER = 'provider_sourced'
SOURCE_QUALITY_ESTIMATED_FALLBACK = 'estimated_fallback'
SOURCE_QUALITY_FALLBACK = 'fallback'
SOURCE_QUALITY_DERIVED = 'derived'
SOURCE_QUALITY_MISSING = 'missing'
SOURCE_QUALITY_PROVIDER_ERROR = 'provider_error'
SOURCE_QUALITY_NOT_APPLICABLE = 'not_applicable'
SOURCE_QUALITY_UNKNOWN = 'unknown'

CORE_BLOCKS = frozenset({'liquidity_turnover', 'intraday_realtime'})
MARKET_SETUP_BLOCKS = frozenset(
    {
        'factor_score_coverage',
        'flows_short_selling',
        'sector_relative_strength',
        'technical_evidence',
    }
)
AUXILIARY_BLOCKS = frozenset({'disclosures_news', 'financials_cashflow'})

RAW_TURNOVER_SAFE_NOTIONAL_RATE = Decimal('0.005')
ESTIMATED_TURNOVER_SAFE_NOTIONAL_RATE = Decimal('0.002')
_KRX_TIMEZONE = ZoneInfo('Asia/Seoul')

_EXECUTABLE_SPREAD_PROVENANCE = {
    'quote_context': {
        'source': 'kis',
        'source_tables': frozenset({'current_quote_cache', 'quote_snapshots'}),
    },
    'intraday_execution_context': {
        'source': 'kis_intraday_snapshot_v1',
        'source_tables': frozenset({'current_kis_intraday_snapshot_cache', 'kis_intraday_snapshots'}),
    },
}
_EXECUTABLE_SNAPSHOT_SPREAD_CONTEXTS = {
    'current_quote_cache': frozenset({'quote_context'}),
    'live_intraday': frozenset({'quote_context', 'intraday_execution_context'}),
}
_EXECUTABLE_SPREAD_COMPONENT_FIELDS = frozenset(
    {'current_price', 'bid_price', 'ask_price', 'spread_points', 'spread_bps'}
)


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _as_list(value: Any) -> list[Any]:
    return value if isinstance(value, list) else []


def _as_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _as_decimal(value: Any) -> Decimal | None:
    if value in (None, ''):
        return None
    try:
        parsed = Decimal(str(value))
        return parsed if parsed.is_finite() else None
    except (InvalidOperation, ValueError):
        return None


def _as_float(value: Any) -> float | None:
    decimal_value = _as_decimal(value)
    if decimal_value is None:
        return None
    try:
        rendered = float(decimal_value)
    except (OverflowError, ValueError):
        return None
    return rendered if math.isfinite(rendered) else None


def _as_int(value: Any) -> int | None:
    decimal_value = _as_decimal(value)
    if decimal_value is None:
        return None
    return int(decimal_value)


def _dedupe_text(items: list[str]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    for item in items:
        text = str(item or '').strip()
        if not text or text in seen:
            continue
        seen.add(text)
        result.append(text)
    return result


def _first_present(*values: Any) -> Any:
    for value in values:
        if value not in (None, '', [], {}):
            return value
    return None


def _freshness_from_block(block: dict[str, Any]) -> str | None:
    candidates = [
        _as_dict(block.get('freshness')).get('freshness_status'),
        _as_dict(_as_dict(block.get('turnover')).get('freshness')).get('freshness_status'),
        _as_dict(_as_dict(block.get('liquidity_ranking')).get('freshness')).get('freshness_status'),
        _as_dict(_as_dict(block.get('intraday_liquidity')).get('freshness')).get('freshness_status'),
        _as_dict(_as_dict(block.get('quote')).get('freshness')).get('freshness_status'),
        _as_dict(_as_dict(block.get('intraday_snapshot')).get('freshness')).get('freshness_status'),
        _as_dict(_as_dict(block.get('market_relative')).get('freshness')).get('freshness_status'),
        _as_dict(_as_dict(block.get('sector_peers')).get('freshness')).get('freshness_status'),
        _as_dict(_as_dict(block.get('market_breadth')).get('freshness')).get('freshness_status'),
        _as_dict(_as_dict(block.get('investor_flow')).get('freshness')).get('freshness_status'),
        _as_dict(_as_dict(block.get('short_selling')).get('freshness')).get('freshness_status'),
    ]
    return _as_text(_first_present(*candidates))


def _source_quality_from_block(block_name: str, block: dict[str, Any]) -> str:
    status = str(block.get('status') or '').strip().lower()
    if status == STATUS_PROVIDER_ERROR:
        return SOURCE_QUALITY_PROVIDER_ERROR
    if status == STATUS_NOT_APPLICABLE:
        return SOURCE_QUALITY_NOT_APPLICABLE

    turnover = _as_dict(block.get('turnover'))
    trading_value_source = str(turnover.get('trading_value_source') or '').strip().lower()
    if trading_value_source == 'raw':
        return SOURCE_QUALITY_PROVIDER
    if trading_value_source == 'estimated':
        return SOURCE_QUALITY_ESTIMATED_FALLBACK
    if trading_value_source == 'missing':
        return SOURCE_QUALITY_MISSING

    freshness = _as_dict(block.get('freshness'))
    provenance_status = str(freshness.get('provenance_status') or '').strip().lower()
    issue_types = {str(item).strip().lower() for item in _as_list(freshness.get('issue_types'))}
    if 'fallback' in provenance_status or 'derived_or_fallback' in issue_types:
        return SOURCE_QUALITY_FALLBACK
    if provenance_status == 'derived_from_provider_data':
        return SOURCE_QUALITY_DERIVED
    if provenance_status == 'provider_sourced':
        return SOURCE_QUALITY_PROVIDER

    if block_name == 'disclosures_news' and status == STATUS_EMPTY:
        return SOURCE_QUALITY_NOT_APPLICABLE
    if status in {STATUS_UNAVAILABLE, STATUS_EMPTY}:
        return SOURCE_QUALITY_MISSING
    return SOURCE_QUALITY_UNKNOWN


def _block_reason(block_name: str, block: dict[str, Any], *, freshness_status: str | None, source_quality: str) -> list[str]:
    reasons = _dedupe_text(
        [
            _as_text(block.get('reason')) or '',
            _as_text(_as_dict(block.get('turnover')).get('reason')) or '',
            _as_text(_as_dict(block.get('liquidity_ranking')).get('reason')) or '',
            _as_text(_as_dict(block.get('intraday_liquidity')).get('reason')) or '',
            _as_text(_as_dict(block.get('quote')).get('reason')) or '',
            _as_text(_as_dict(block.get('intraday_snapshot')).get('reason')) or '',
        ]
    )
    if not reasons:
        status = str(block.get('status') or STATUS_UNAVAILABLE)
        reasons.append(f'{block_name} status is {status}.')
    if freshness_status in {'stale', 'available_but_old'} and not any('stale' in reason for reason in reasons):
        reasons.append(f'{block_name} freshness is {freshness_status}.')
    if source_quality in {SOURCE_QUALITY_FALLBACK, SOURCE_QUALITY_ESTIMATED_FALLBACK}:
        reasons.append(f'{block_name} depends on {source_quality} source quality.')
    return reasons


def _effect_for_block(block_name: str, block: dict[str, Any], *, source_quality: str) -> tuple[str, int]:
    status = str(block.get('status') or STATUS_UNAVAILABLE).strip().lower()
    if block_name in AUXILIARY_BLOCKS:
        if status in {STATUS_EMPTY, STATUS_UNAVAILABLE, STATUS_NOT_APPLICABLE}:
            return EFFECT_NEUTRAL_SECONDARY_CONTEXT, 0
        if block_name == 'disclosures_news' and status == STATUS_PROVIDER_ERROR:
            return EFFECT_MINOR_DISCOUNT, 3
        if (
            status in {STATUS_STALE, STATUS_PROVIDER_ERROR}
            or source_quality in {SOURCE_QUALITY_ESTIMATED_FALLBACK, SOURCE_QUALITY_FALLBACK}
        ):
            return EFFECT_MINOR_DISCOUNT, 6
        if status == STATUS_PARTIAL:
            return EFFECT_MINOR_DISCOUNT, 4
    if source_quality == SOURCE_QUALITY_ESTIMATED_FALLBACK:
        return EFFECT_MAJOR_DISCOUNT, 20
    if source_quality == SOURCE_QUALITY_FALLBACK:
        return EFFECT_MAJOR_DISCOUNT, 25
    if source_quality == SOURCE_QUALITY_MISSING and block_name == 'liquidity_turnover':
        return EFFECT_HARD_BLOCK, 40
    if block_name in CORE_BLOCKS and status in {STATUS_STALE, STATUS_UNAVAILABLE, STATUS_PROVIDER_ERROR}:
        return EFFECT_HARD_BLOCK, 35
    if block_name in CORE_BLOCKS and status == STATUS_PARTIAL:
        return EFFECT_MAJOR_DISCOUNT, 18
    if status == STATUS_AVAILABLE:
        return EFFECT_CONFIRMED, 0
    if status == STATUS_PARTIAL:
        return EFFECT_MINOR_DISCOUNT, 8
    if status in {STATUS_STALE, STATUS_PROVIDER_ERROR, STATUS_UNAVAILABLE}:
        return EFFECT_MINOR_DISCOUNT, 12
    return EFFECT_NEUTRAL_SECONDARY_CONTEXT, 0


def _normalize_quality_blocks(decider_data_quality_context: dict[str, Any]) -> dict[str, dict[str, Any]]:
    blocks = _as_dict(decider_data_quality_context.get('blocks'))
    normalized: dict[str, dict[str, Any]] = {}
    for block_name, raw_block in blocks.items():
        block = _as_dict(raw_block)
        guidance = _as_dict(block.get('decision_guidance'))
        category = str(guidance.get('category') or block_name)
        freshness_status = _freshness_from_block(block)
        source_quality = _source_quality_from_block(str(block_name), block)
        effect, penalty = _effect_for_block(str(block_name), block, source_quality=source_quality)
        normalized[str(block_name)] = {
            'category': category,
            'freshness_status': freshness_status,
            'source_quality': source_quality,
            'coverage_status': block.get('status') or STATUS_UNAVAILABLE,
            'decision_tier': guidance.get('decision_tier'),
            'decision_effect': effect,
            'confidence_penalty': penalty,
            'reasons': _block_reason(
                str(block_name),
                block,
                freshness_status=freshness_status,
                source_quality=source_quality,
            ),
        }
    return normalized


def _quote_context(pre_decider_enrichment_context: dict[str, Any]) -> dict[str, Any]:
    return _as_dict(pre_decider_enrichment_context.get('quote_orderbook_snapshot'))


def _market_data_phase_contract(pre_decider_enrichment_context: dict[str, Any]) -> dict[str, Any]:
    return _as_dict(pre_decider_enrichment_context.get('market_data_phase_contract'))


def _trading_value_context(pre_decider_enrichment_context: dict[str, Any]) -> dict[str, Any]:
    return _as_dict(pre_decider_enrichment_context.get('trading_value'))


def _eod_reference_price_is_expected(
    quote: dict[str, Any],
    market_data_phase_contract: dict[str, Any],
) -> bool:
    recommendation_basis = str(
        market_data_phase_contract.get('recommendation_basis')
        or quote.get('recommendation_basis')
        or ''
    ).strip().lower()
    if recommendation_basis != 'latest_completed_eod':
        return False
    if market_data_phase_contract.get('realtime_quote_orderbook_required') is True:
        return False
    if market_data_phase_contract.get('eod_reference_price_accepted') is False:
        return False
    snapshot_type = str(quote.get('snapshot_type') or '').strip().lower()
    return snapshot_type in {'eod_stale', 'closed_market_no_eod_price'}


def _aware_timestamp(value: Any) -> datetime | None:
    text = _as_text(value)
    if text is None:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed


def _executable_spread_provenance(
    quote: dict[str, Any],
    *,
    market_date: str | None,
) -> tuple[bool, str, str]:
    if str(quote.get('status') or '').strip().lower() != STATUS_AVAILABLE:
        return False, 'unavailable', 'quote_status_not_executable'

    snapshot_type = str(quote.get('snapshot_type') or '').strip().lower()
    allowed_source_contexts = _EXECUTABLE_SNAPSHOT_SPREAD_CONTEXTS.get(snapshot_type)
    if allowed_source_contexts is None:
        return False, 'invalid', 'quote_snapshot_type_not_executable'

    requested_market_date = _as_text(market_date)
    try:
        parsed_market_date = date.fromisoformat(requested_market_date or '')
    except ValueError:
        return False, 'invalid', 'quote_market_date_invalid'
    if _as_text(quote.get('market_date')) != requested_market_date:
        return False, 'invalid', 'quote_market_date_mismatch'
    if _as_text(quote.get('as_of_market_date')) != requested_market_date:
        return False, 'invalid', 'quote_as_of_market_date_mismatch'
    if str(quote.get('quote_freshness_status') or '').strip().lower() != 'fresh':
        return False, 'unavailable', 'quote_freshness_not_fresh'

    observed_at = _aware_timestamp(quote.get('quote_freshness_timestamp'))
    if observed_at is None:
        return False, 'invalid', 'quote_timestamp_invalid_or_timezone_missing'
    if observed_at.astimezone(_KRX_TIMEZONE).date() != parsed_market_date:
        return False, 'invalid', 'quote_timestamp_market_date_mismatch'
    evaluated_at = _utcnow()
    if evaluated_at.tzinfo is None or evaluated_at.utcoffset() is None:
        return False, 'invalid', 'quote_evaluation_timestamp_invalid'
    evaluated_at = evaluated_at.astimezone(timezone.utc)
    observed_at_utc = observed_at.astimezone(timezone.utc)
    if observed_at_utc > evaluated_at:
        return False, 'invalid', 'quote_timestamp_in_future'
    stale_after_seconds = _as_float(settings.kis_realtime_price_stale_after_seconds)
    if (
        stale_after_seconds is None
        or stale_after_seconds <= 0
        or stale_after_seconds > 300
    ):
        return False, 'invalid', 'quote_staleness_setting_invalid'
    if (evaluated_at - observed_at_utc).total_seconds() > stale_after_seconds:
        return False, 'unavailable', 'quote_timestamp_stale'

    context_name = _as_text(quote.get('spread_source_context'))
    if context_name not in allowed_source_contexts:
        return False, 'invalid', 'quote_spread_source_context_mismatch'
    contract = _EXECUTABLE_SPREAD_PROVENANCE[context_name]
    source = _as_dict(quote.get('source'))
    if _as_text(source.get(context_name)) != contract['source']:
        return False, 'invalid', 'quote_source_provenance_unrecognized'
    provenance = _as_dict(_as_dict(quote.get('freshness')).get(context_name))
    provenance_timestamp = _aware_timestamp(provenance.get('as_of_timestamp'))
    source_tables = [str(value).strip() for value in _as_list(provenance.get('source_tables'))]
    if (
        str(provenance.get('freshness_status') or '').strip().lower() != 'fresh'
        or str(provenance.get('provenance_status') or '').strip().lower() != SOURCE_QUALITY_PROVIDER
        or _as_text(provenance.get('as_of_market_date')) != requested_market_date
        or provenance_timestamp != observed_at
        or _as_text(provenance.get('source_provider')) != contract['source']
        or len(source_tables) != len(set(source_tables))
        or set(source_tables) != contract['source_tables']
    ):
        return False, 'invalid', 'quote_provider_provenance_unverified'

    component_sources = _as_dict(quote.get('spread_component_source_context'))
    if (
        set(component_sources) != _EXECUTABLE_SPREAD_COMPONENT_FIELDS
        or any(component_sources.get(field) != context_name for field in _EXECUTABLE_SPREAD_COMPONENT_FIELDS)
    ):
        return False, 'invalid', 'quote_spread_component_provenance_mismatch'
    current_price = _as_decimal(quote.get('current_price'))
    bid_price = _as_decimal(quote.get('bid_price'))
    ask_price = _as_decimal(quote.get('ask_price'))
    spread_points = _as_decimal(quote.get('spread_points'))
    spread_bps = _as_decimal(quote.get('spread_bps'))
    if (
        current_price is None
        or bid_price is None
        or ask_price is None
        or spread_points is None
        or spread_bps is None
        or current_price <= 0
        or bid_price <= 0
        or ask_price <= bid_price
        or spread_points <= 0
        or spread_bps <= 0
    ):
        return False, 'invalid', 'quote_book_not_positive_and_coherent'
    try:
        spread_is_coherent = (
            spread_points == ask_price - bid_price
            and abs(
                spread_bps
                - ((spread_points / current_price) * Decimal('10000'))
            )
            <= Decimal('0.0001')
        )
    except DecimalException:
        return False, 'invalid', 'quote_book_not_positive_and_coherent'
    if not spread_is_coherent:
        return False, 'invalid', 'quote_book_not_positive_and_coherent'
    return True, 'available', 'current_quote_spread'


def _is_quote_stale_or_fallback(
    quote: dict[str, Any],
    *,
    market_data_phase_contract: dict[str, Any] | None = None,
) -> tuple[bool, list[str]]:
    phase_contract = _as_dict(market_data_phase_contract)
    status = str(quote.get('status') or '').strip().lower()
    snapshot_type = str(quote.get('snapshot_type') or '').strip().lower()
    quote_freshness_status = str(quote.get('quote_freshness_status') or '').strip().lower()
    reasons: list[str] = []
    eod_reference_expected = _eod_reference_price_is_expected(quote, phase_contract)
    if (status in {'stale', 'stale_eod'} or quote_freshness_status in {'stale', 'available_but_old'}) and not eod_reference_expected:
        reasons.append('quote_orderbook_snapshot is stale.')
    if 'fallback' in snapshot_type or (snapshot_type in {'eod_stale'} and not eod_reference_expected):
        reasons.append(f'quote_orderbook_snapshot uses {snapshot_type} pricing context.')
    freshness = _as_dict(quote.get('freshness'))
    for nested in freshness.values():
        nested_payload = _as_dict(nested)
        issue_types = {str(item).strip().lower() for item in _as_list(nested_payload.get('issue_types'))}
        provenance_status = str(nested_payload.get('provenance_status') or '').strip().lower()
        if 'derived_or_fallback' in issue_types or 'fallback' in provenance_status:
            reasons.append('quote_orderbook_snapshot provenance includes fallback data.')
    return bool(reasons), _dedupe_text(reasons)


def _liquidity_tier(trading_value_krw: int | None, avg_trading_value_20d: float | None) -> str:
    reference_value = trading_value_krw if trading_value_krw is not None else avg_trading_value_20d
    if reference_value is None or reference_value <= 0:
        return 'unknown'
    if reference_value >= 10_000_000_000:
        return 'high'
    if reference_value >= 2_000_000_000:
        return 'medium'
    if reference_value >= 300_000_000:
        return 'weak'
    return 'very_weak'


def _safe_notional(
    *,
    trading_value_source: str,
    raw_trading_value_krw: int | None,
    estimated_trading_value_krw: int | None,
    avg_trading_value_20d: float | None,
) -> int | None:
    if (
        trading_value_source == 'raw'
        and raw_trading_value_krw is not None
        and raw_trading_value_krw > 0
    ):
        return int(Decimal(raw_trading_value_krw) * RAW_TURNOVER_SAFE_NOTIONAL_RATE)
    fallback_value = estimated_trading_value_krw
    if fallback_value is None and avg_trading_value_20d is not None:
        fallback_value = int(avg_trading_value_20d)
    if fallback_value is not None and fallback_value > 0:
        return int(Decimal(fallback_value) * ESTIMATED_TURNOVER_SAFE_NOTIONAL_RATE)
    return None


def _execution_feasibility(
    *,
    decider_data_quality_context: dict[str, Any],
    pre_decider_enrichment_context: dict[str, Any],
    allocation_budget_krw: Decimal | None,
    estimated_reference_price: Decimal | None,
    planned_notional_krw: Decimal | None,
    market_date: str | None,
) -> dict[str, Any]:
    quote = _quote_context(pre_decider_enrichment_context)
    phase_contract = _market_data_phase_contract(pre_decider_enrichment_context)
    trading_value = _trading_value_context(pre_decider_enrichment_context)
    liquidity_block = _as_dict(_as_dict(decider_data_quality_context.get('blocks')).get('liquidity_turnover'))
    liquidity_ranking = _as_dict(liquidity_block.get('liquidity_ranking'))
    turnover = _as_dict(liquidity_block.get('turnover'))

    trading_value_source = str(
        trading_value.get('source')
        or turnover.get('trading_value_source')
        or 'missing'
    ).strip().lower()
    raw_trading_value_krw = _as_int(
        _first_present(
            trading_value.get('raw_trading_value_krw'),
            turnover.get('raw_trading_value_krw'),
            trading_value.get('trading_value_krw') if trading_value_source == 'raw' else None,
        )
    )
    estimated_trading_value_krw = _as_int(
        _first_present(
            trading_value.get('estimated_trading_value_krw'),
            turnover.get('estimated_trading_value_krw'),
            trading_value.get('trading_value_krw') if trading_value_source == 'estimated' else None,
        )
    )
    avg_trading_value_20d = _as_float(liquidity_ranking.get('avg_trading_value_20d'))
    reference_trading_value_krw = _as_int(
        _first_present(
            trading_value.get('trading_value_krw'),
            turnover.get('trading_value_krw'),
            turnover.get('turnover_krw'),
        )
    )
    invalid_turnover_fields = [
        field_name
        for field_name, value in (
            ('raw_trading_value_krw', raw_trading_value_krw),
            ('estimated_trading_value_krw', estimated_trading_value_krw),
            ('reference_trading_value_krw', reference_trading_value_krw),
            ('avg_trading_value_20d', avg_trading_value_20d),
        )
        if value is not None and value <= 0
    ]
    usable_raw_trading_value_krw = (
        raw_trading_value_krw
        if raw_trading_value_krw is not None and raw_trading_value_krw > 0
        else None
    )
    usable_estimated_trading_value_krw = (
        estimated_trading_value_krw
        if estimated_trading_value_krw is not None
        and estimated_trading_value_krw > 0
        else None
    )
    usable_avg_trading_value_20d = (
        avg_trading_value_20d
        if avg_trading_value_20d is not None and avg_trading_value_20d > 0
        else None
    )
    liquidity_tier = _liquidity_tier(
        usable_raw_trading_value_krw or usable_estimated_trading_value_krw,
        usable_avg_trading_value_20d,
    )
    max_safe_notional_krw = (
        None
        if invalid_turnover_fields
        else _safe_notional(
            trading_value_source=trading_value_source,
            raw_trading_value_krw=usable_raw_trading_value_krw,
            estimated_trading_value_krw=usable_estimated_trading_value_krw,
            avg_trading_value_20d=usable_avg_trading_value_20d,
        )
    )
    blocking_reasons: list[dict[str, Any]] = []
    quote_degraded, quote_reasons = _is_quote_stale_or_fallback(
        quote,
        market_data_phase_contract=phase_contract,
    )
    if 'spread_bps' in quote:
        raw_spread_bps = quote.get('spread_bps')
        spread_field_present = True
    elif 'quote_spread_bps_of_price' in quote:
        raw_spread_bps = quote.get('quote_spread_bps_of_price')
        spread_field_present = True
    else:
        raw_spread_bps = None
        spread_field_present = False
    parsed_spread_bps = _as_decimal(raw_spread_bps)
    parsed_spread_float = _as_float(parsed_spread_bps)
    spread_bps: float | None = None
    quote_status = str(quote.get('status') or '').strip().lower()
    spread_is_invalid = spread_field_present and raw_spread_bps is not None and (
        parsed_spread_bps is None
        or parsed_spread_bps < 0
        or parsed_spread_float is None
    )
    if spread_is_invalid:
        expected_slippage_status = 'invalid'
        expected_slippage_reason = 'quote_spread_nonfinite_or_negative'
        expected_slippage_basis = 'unavailable'
    elif raw_spread_bps is None and quote_status in {
        'available',
        'not_applicable',
        'stale_eod',
    }:
        expected_slippage_status = 'missing'
        expected_slippage_reason = 'quote_spread_missing'
        expected_slippage_basis = 'unavailable'
    elif raw_spread_bps is None:
        expected_slippage_status = 'unavailable'
        expected_slippage_reason = 'quote_unavailable'
        expected_slippage_basis = 'unavailable'
    elif _eod_reference_price_is_expected(quote, phase_contract):
        expected_slippage_status = 'unavailable'
        expected_slippage_reason = 'quote_spread_not_executable_eod'
        expected_slippage_basis = 'unavailable'
    else:
        (
            spread_is_executable,
            expected_slippage_status,
            expected_slippage_reason,
        ) = _executable_spread_provenance(quote, market_date=market_date)
        expected_slippage_basis = 'quote_spread_bps' if spread_is_executable else 'unavailable'
        spread_bps = parsed_spread_float if spread_is_executable else None
    if quote_degraded:
        blocking_reasons.append(
            {
                'code': 'quote_stale_or_fallback',
                'decision_effect': EFFECT_MAJOR_DISCOUNT,
                'reasons': quote_reasons,
            }
        )
    source_value_missing = (
        trading_value_source == 'raw' and raw_trading_value_krw is None
    ) or (
        trading_value_source == 'estimated'
        and estimated_trading_value_krw is None
    )
    if invalid_turnover_fields:
        blocking_reasons.append(
            {
                'code': 'source_turnover_invalid',
                'decision_effect': EFFECT_HARD_BLOCK,
                'reasons': [
                    'Trading value must be strictly positive; invalid fields: '
                    + ', '.join(invalid_turnover_fields)
                    + '.',
                ],
            }
        )
    elif trading_value_source == 'missing' or source_value_missing:
        blocking_reasons.append(
            {
                'code': 'source_turnover_missing',
                'decision_effect': EFFECT_HARD_BLOCK,
                'reasons': ['Raw source trading value is missing; do not infer buy quality from missing turnover.'],
            }
        )
    elif trading_value_source != 'raw':
        blocking_reasons.append(
            {
                'code': 'source_turnover_not_raw',
                'decision_effect': EFFECT_MAJOR_DISCOUNT,
                'reasons': [f'Trading value source is {trading_value_source}, not raw provider turnover.'],
            }
        )

    comparable_notional = planned_notional_krw or allocation_budget_krw
    sizing_hints: list[dict[str, Any]] = []
    if max_safe_notional_krw is not None:
        hint: dict[str, Any] = {
            'code': 'max_safe_notional',
            'max_safe_notional_krw': max_safe_notional_krw,
            'basis': (
                'raw_trading_value_0_5pct'
                if trading_value_source == 'raw' and raw_trading_value_krw is not None
                else 'estimated_or_average_trading_value_0_2pct'
            ),
        }
        if estimated_reference_price is not None and estimated_reference_price > 0:
            hint['max_safe_quantity'] = int((Decimal(max_safe_notional_krw) / estimated_reference_price).to_integral_value(rounding='ROUND_FLOOR'))
        if comparable_notional is not None and comparable_notional > Decimal(max_safe_notional_krw):
            hint['budget_exceeds_safe_notional'] = True
            hint['requested_or_planned_notional_krw'] = str(comparable_notional)
            blocking_reasons.append(
                {
                    'code': 'requested_notional_exceeds_liquidity_hint',
                    'decision_effect': EFFECT_MAJOR_DISCOUNT,
                    'reasons': ['Requested or planned notional exceeds the liquidity-derived safe notional hint.'],
                }
            )
        sizing_hints.append(hint)
    else:
        sizing_hints.append(
            {
                'code': 'max_safe_notional_unavailable',
                'reason': 'No valid positive trading value was available for sizing hints.',
            }
        )

    score = 100
    score -= 35 if any(
        item['code'] in {'source_turnover_missing', 'source_turnover_invalid'}
        for item in blocking_reasons
    ) else 0
    score -= 20 if quote_degraded else 0
    score -= 15 if trading_value_source not in {'raw', 'missing'} else 0
    score -= {'high': 0, 'medium': 8, 'weak': 20, 'very_weak': 35, 'unknown': 25}.get(liquidity_tier, 20)
    score -= 8 if parsed_spread_float is not None and parsed_spread_float >= 100 else 0
    score = max(0, min(100, score))

    return {
        'score': score,
        'liquidity_tier': liquidity_tier,
        'max_safe_notional_krw': max_safe_notional_krw,
        'expected_slippage_bps': spread_bps,
        'expected_slippage_basis': expected_slippage_basis,
        'expected_slippage_status': expected_slippage_status,
        'expected_slippage_reason': expected_slippage_reason,
        'blocking_reasons': blocking_reasons,
        'sizing_hints': sizing_hints,
        'inputs': {
            'trading_value_source': trading_value_source,
            'raw_trading_value_krw': raw_trading_value_krw,
            'estimated_trading_value_krw': estimated_trading_value_krw,
            'avg_trading_value_20d': avg_trading_value_20d,
            'quote_status': quote.get('status'),
            'quote_snapshot_type': quote.get('snapshot_type'),
            'market_data_phase_contract': phase_contract or None,
            'allocation_budget_krw': str(allocation_budget_krw) if allocation_budget_krw is not None else None,
            'planned_notional_krw': str(planned_notional_krw) if planned_notional_krw is not None else None,
            'estimated_reference_price': str(estimated_reference_price) if estimated_reference_price is not None else None,
        },
    }


def _market_setup_edge(normalized_blocks: dict[str, dict[str, Any]]) -> dict[str, Any]:
    confirmations: list[str] = []
    penalties: list[dict[str, Any]] = []
    missing_context: list[str] = []
    # These lists are part of the plan fingerprint. A set has no stable order across restarts.
    for block_name, block in normalized_blocks.items():
        if block_name not in MARKET_SETUP_BLOCKS:
            continue
        if block['decision_effect'] == EFFECT_CONFIRMED:
            confirmations.append(f'{block_name}_confirmed')
        elif block['decision_effect'] in {EFFECT_MINOR_DISCOUNT, EFFECT_MAJOR_DISCOUNT}:
            penalties.append(
                {
                    'code': f'{block_name}_degraded',
                    'category': block['category'],
                    'confidence_penalty': block['confidence_penalty'],
                    'reasons': block['reasons'],
                }
            )
            missing_context.append(block_name)
    score = max(0, 100 - sum(int(item['confidence_penalty']) for item in penalties))
    return {
        'score': score,
        'positive_confirmations': confirmations,
        'quality_penalties': penalties,
        'missing_context': missing_context,
    }


def _final_judgment(
    *,
    normalized_blocks: dict[str, dict[str, Any]],
    execution_feasibility: dict[str, Any],
    market_setup_edge: dict[str, Any],
) -> dict[str, Any]:
    hard_blocks: list[dict[str, Any]] = []
    quality_penalties: list[dict[str, Any]] = []
    positive_confirmations: list[str] = list(market_setup_edge.get('positive_confirmations') or [])
    missing_context: list[str] = list(market_setup_edge.get('missing_context') or [])
    secondary_context: list[dict[str, Any]] = []

    for block_name, block in normalized_blocks.items():
        if block['decision_effect'] == EFFECT_CONFIRMED:
            positive_confirmations.append(f'{block_name}_available')
            continue
        if block['decision_effect'] == EFFECT_HARD_BLOCK:
            hard_blocks.append(
                {
                    'code': f'{block_name}_hard_block',
                    'category': block['category'],
                    'reasons': block['reasons'],
                }
            )
            missing_context.append(block_name)
        elif block['decision_effect'] in {EFFECT_MINOR_DISCOUNT, EFFECT_MAJOR_DISCOUNT}:
            quality_penalties.append(
                {
                    'code': f'{block_name}_quality_penalty',
                    'category': block['category'],
                    'decision_effect': block['decision_effect'],
                    'confidence_penalty': block['confidence_penalty'],
                    'reasons': block['reasons'],
                }
            )
            missing_context.append(block_name)
        elif block['decision_effect'] == EFFECT_NEUTRAL_SECONDARY_CONTEXT:
            secondary_context.append(
                {
                    'block_name': block_name,
                    'category': block['category'],
                    'coverage_status': block['coverage_status'],
                    'decision_effect': block['decision_effect'],
                    'confidence_penalty': 0,
                }
            )

    for reason in execution_feasibility.get('blocking_reasons') or []:
        code = str(_as_dict(reason).get('code') or '')
        effect = str(_as_dict(reason).get('decision_effect') or '')
        if effect == EFFECT_HARD_BLOCK:
            hard_blocks.append(reason)
        else:
            quality_penalties.append(
                {
                    'code': code or 'execution_feasibility_penalty',
                    'category': 'execution_feasibility',
                    'decision_effect': effect or EFFECT_MAJOR_DISCOUNT,
                    'confidence_penalty': 25 if effect == EFFECT_MAJOR_DISCOUNT else 12,
                    'reasons': list(_as_dict(reason).get('reasons') or []),
                }
            )

    total_penalty = sum(int(item.get('confidence_penalty') or 0) for item in quality_penalties)
    score = min(
        int(execution_feasibility.get('score') or 0),
        int(market_setup_edge.get('score') or 0),
        max(0, 100 - total_penalty),
    )
    if hard_blocks:
        score = min(score, 35)
    if hard_blocks:
        decision_band = 'block'
    elif score >= 85:
        decision_band = 'high_conviction'
    elif score >= 75:
        decision_band = 'normal_buy'
    elif score >= 55:
        decision_band = 'small_probe'
    else:
        decision_band = 'watch'
    recommended_agent_question = (
        'Do not approve this buy until hard-blocked execution-quality inputs are repaired or explicitly waived.'
        if hard_blocks
        else 'If approving, size only within the execution-feasibility hints and cite the strongest confirmations.'
    )
    return {
        'buy_quality_score': score,
        'decision_band': decision_band,
        'hard_blocks': hard_blocks,
        'quality_penalties': quality_penalties,
        'positive_confirmations': _dedupe_text(positive_confirmations),
        'missing_context': _dedupe_text(missing_context),
        'secondary_context': secondary_context,
        'recommended_agent_question': recommended_agent_question,
    }


def build_decision_input_quality_envelope(
    *,
    symbol: str | None = None,
    market_date: str | None = None,
    decider_data_quality_context: dict[str, Any] | None = None,
    pre_decider_enrichment_context: dict[str, Any] | None = None,
    allocation_budget_krw: Any = None,
    estimated_reference_price: Any = None,
    planned_notional_krw: Any = None,
) -> dict[str, Any]:
    quality_context = _as_dict(decider_data_quality_context)
    pre_decider_context = _as_dict(pre_decider_enrichment_context)
    normalized_blocks = _normalize_quality_blocks(quality_context)
    allocation_budget = _as_decimal(allocation_budget_krw)
    reference_price = _as_decimal(estimated_reference_price)
    planned_notional = _as_decimal(planned_notional_krw)
    execution_feasibility = _execution_feasibility(
        decider_data_quality_context=quality_context,
        pre_decider_enrichment_context=pre_decider_context,
        allocation_budget_krw=allocation_budget,
        estimated_reference_price=reference_price,
        planned_notional_krw=planned_notional,
        market_date=market_date,
    )
    market_setup_edge = _market_setup_edge(normalized_blocks)
    final_judgment = _final_judgment(
        normalized_blocks=normalized_blocks,
        execution_feasibility=execution_feasibility,
        market_setup_edge=market_setup_edge,
    )
    return {
        'schema_version': DECISION_INPUT_QUALITY_SCHEMA_VERSION,
        'symbol': symbol,
        'market_date': market_date,
        'quality_provenance': {
            'source_contexts': [
                'decider_data_quality_context',
                'pre_decider_enrichment_context',
                'next_open_validation_context',
            ],
            'builder': 'app.agent_context.decision_input_quality.build_decision_input_quality_envelope',
            'deterministic': True,
            'data_policy': {
                'paid_api_dependency': False,
                'source_policy': 'free_current_sources_only',
                'missingness_policy': 'encode_missingness_and_apply_conservative_gates_without_requesting_paid_data',
            },
        },
        'data_quality': {
            'status': quality_context.get('status') or STATUS_UNAVAILABLE,
            'blocks': normalized_blocks,
        },
        'market_setup_edge': market_setup_edge,
        'execution_feasibility': execution_feasibility,
        'final_judgment': final_judgment,
    }
