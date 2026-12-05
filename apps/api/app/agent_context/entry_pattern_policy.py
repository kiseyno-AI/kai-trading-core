from __future__ import annotations

from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any

from app.core.numbers import finite_float


ENTRY_PATTERN_EFFECTIVE_MARKET_DATE = date(2026, 12, 4)
_SOURCE_BOUNDS = {
    'short-term-decider': (Decimal('-1'), Decimal('4')),
    'signal-decider': (Decimal('5'), None),
}


def _positive_decimal(value: Any) -> Decimal | None:
    number = finite_float(value)
    if number is None or number <= 0:
        return None
    try:
        return Decimal(str(value).strip().replace(',', ''))
    except InvalidOperation:
        return None


def build_entry_pattern_policy(
    *,
    role: str,
    market_date: date,
    price_context: dict[str, Any] | None,
) -> dict[str, Any] | None:
    """Describe approved planning hypotheses without creating order authority."""
    if role not in _SOURCE_BOUNDS or market_date < ENTRY_PATTERN_EFFECTIVE_MARKET_DATE:
        return None

    minimum, maximum = _SOURCE_BOUNDS[role]
    context = price_context if isinstance(price_context, dict) else {}
    source_date = str(context.get('trade_date') or '') or None
    open_price = _positive_decimal(context.get('open_price'))
    close_price = _positive_decimal(context.get('close_price'))
    reason = None
    if not context:
        reason = 'missing_price_context'
    elif source_date != market_date.isoformat():
        reason = 'source_trade_date_mismatch'
    elif open_price is None or close_price is None:
        reason = 'invalid_source_prices'

    change = None
    if reason is None:
        # Decimal keeps the inclusive -1%, +4%, and +5% candle edges exact.
        change = (close_price / open_price - 1) * 100
        if finite_float(change) is None:
            reason = 'invalid_source_prices'
    available = reason is None
    facts = {
        'trade_date': source_date,
        'open_price': float(open_price) if available else None,
        'close_price': float(close_price) if available else None,
        'signed_intraday_change_pct': float(change) if available else None,
    }
    price_condition: dict[str, Any] = {'applies_to_entry_price_basis': 'trigger_limit'}
    if role == 'short-term-decider':
        price_condition.update(
            kind='trigger_at_or_below_source_close',
            reference_close_price=facts['close_price'],
        )
    else:
        price_condition.update(
            kind='gross_reward_risk_at_least',
            minimum=2.0,
            worst_entry_definition={
                'at_or_above': 'chase_limit_price',
                'at_or_below': 'trigger_price',
            },
        )
    result = {
        'schema_version': 'entry_pattern_policy_v1',
        'role': role,
        'authority': 'advisory_only',
        'use': 'active_price_planning',
        'effective_market_date': ENTRY_PATTERN_EFFECTIVE_MARKET_DATE.isoformat(),
        'research_cutoff_date': '2026-12-04',
        'status': 'available' if available else 'unavailable',
        'source_price_facts': facts,
        'source_condition': {
            'min_pct': float(minimum),
            'max_pct': float(maximum) if maximum is not None else None,
            'matched': (
                change >= minimum and (maximum is None or change <= maximum)
                if available else None
            ),
        },
        'price_condition': price_condition,
        'evidence': {'is_in_sample': True, 'calibrated_expected_return': False},
        'missing_context_policy': 'neutral_continue_existing_planning',
        'execution_authority': False,
    }
    if reason is not None:
        result['unavailable_reason'] = reason
    return result
