"""Keep WAIT authority on individual decisions and research scores in shadow."""
from __future__ import annotations

from datetime import date
from decimal import Decimal
import hashlib
import json
from typing import Any

from app.agent_context.entry_pattern_policy import build_entry_pattern_policy
from app.core.numbers import finite_float
from app.core.settings import settings
from app.market.symbol_codes import is_canonical_krx_short_code


_LEGACY_VERSION = 'entry_pattern_selection_20261206_v1'
ENTRY_SELECTION_EFFECTIVE_SOURCE_DATE = date(2026, 12, 4)
# Frozen closed-trade cash contributions; open marks do not enter this utility.
# 200 bp is the weakest result of the fixed 100/150/200-bp cost stress scenarios.
_ENTRY_EVIDENCE = {
    'short-term-decider': {
        'pattern_id': 'rounded_short_7', 'closed_trades': 18,
        'positive_closed_cash': '3.85545463606267931',
        'absolute_negative_closed_cash': '4.30203278161756955',
    },
    'signal-decider': {
        'pattern_id': 'scp0171', 'closed_trades': 10,
        'positive_closed_cash': '5.5681551489070042',
        'absolute_negative_closed_cash': '2.35874517549864095',
    },
}
_LEGACY_FINGERPRINT = hashlib.sha256(json.dumps({
    'version': _LEGACY_VERSION, 'evidence': _ENTRY_EVIDENCE,
    'source_cutoff': '2026-12-04', 'cost_bps': 200,
    'source_csv_sha256': '73618d0c1c9a3c43de3e537e71757d56511ab52ab8a6cf64d0e2a8df58cea043',
    'rules': {'short': 'signed_candle[-1,4] and trigger<=close',
              'signal': 'signed_candle>=5 and worst_entry_gross_rr>=2'},
    'wait_admission': 'pattern_required_no_model_score_fallback',
}, sort_keys=True).encode()).hexdigest()


ENTRY_SELECTION_POLICY_VERSION = 'entry_selection_20261218_v2'
INDIVIDUAL_SELECTION_SOURCE_DATE = date(2026, 12, 18)
_MAX_NET_REWARD_RISK = Decimal('3')
ENTRY_SELECTION_POLICY_FINGERPRINT = hashlib.sha256(json.dumps({
    'version': ENTRY_SELECTION_POLICY_VERSION, 'legacy': _LEGACY_FINGERPRINT,
    'effective_date': INDIVIDUAL_SELECTION_SOURCE_DATE.isoformat(),
    'score': 'model_confidence', 'shadow': '10*m*r/(m*r+10-m)', 'max_net_reward_risk': str(_MAX_NET_REWARD_RISK),
    'reward': 'min(contract,reported_if_present)-configured_round_trip_cost',
    'risk': 'worst_entry-stop+configured_round_trip_cost',
    'pattern': 'diagnostic_only',
}, sort_keys=True).encode()).hexdigest()


def uses_individual_wait_score(selection: dict[str, Any]) -> bool:
    return selection.get('applied') is True and selection.get('policy_version') == ENTRY_SELECTION_POLICY_VERSION


def _score_individual_wait(
    result: dict[str, Any], *, model: Decimal, entry: Decimal, target: Decimal,
    stop: Decimal, expected_return_pct: Any, cost_bps: Any,
) -> dict[str, Any]:
    """Rank conditional payoffs. Model conviction is a weight, not a measured probability."""
    cost_bps = finite_float(cost_bps)
    if cost_bps is None or cost_bps < 0:
        result['reason'] = 'invalid_entry_cost'
        return result
    cost = entry * Decimal(str(cost_bps)) / 10000
    reward = target - entry
    forecast = finite_float(expected_return_pct)
    if expected_return_pct is not None:
        if forecast is None:
            result['reason'] = 'invalid_entry_return'
            return result
        reward = min(reward, entry * Decimal(str(forecast)) / 100)
    if reward <= cost:
        result['reason'] = 'nonpositive_entry_net_return'
        return result
    net_ratio = (reward - cost) / (entry - stop + cost)
    # Bound the influence of an ambitious target or exceptionally tight stop.
    weighted = model * min(net_ratio, _MAX_NET_REWARD_RISK)
    shadow = Decimal(10) * weighted / (weighted + (10 - model))
    result.update(status='scored', entry_score_10=float(model), shadow_score_10=float(shadow), evidence={
        'shadow_basis': 'model_net_payoff',
        'round_trip_cost_bps': cost_bps, 'reported_expected_return_pct': forecast,
        'net_reward_risk': float(net_ratio), 'max_net_reward_risk': float(_MAX_NET_REWARD_RISK),
        'calibrated_probability': False, 'pattern_weight': 0,
    })
    return result


def resolve_snapshot_entry_selection(snapshot: Any, *, frozen_cost_bps: Any = None) -> dict[str, Any]:
    """Derive a reproducible selection utility without changing a stored decision.

    Reuse the same snapshot geometry and action adapters used by the planner.
    Imports are deferred like wait_price_observations to avoid module cycles.
    The caller still owns source authority, risk, costs, funding and live checks.
    """
    from app.orders.next_open_execution import (
        _short_term_tactical_action, _snapshot_request_payload,
        _trigger_entry_price_values,
    )

    role = str(getattr(snapshot, 'agent_name', '') or '')
    market_date = getattr(snapshot, 'market_date', None)
    model_score = finite_float(getattr(snapshot, 'confidence_score_10', None))
    result: dict[str, Any] = {
        'schema_version': 'entry_selection_v1',
        'policy_version': _LEGACY_VERSION,
        'policy_fingerprint': _LEGACY_FINGERPRINT,
        'applied': False, 'status': 'model_only',
        'model_confidence_score_10': model_score,
        'entry_score_10': model_score,
        'score_basis': 'model_confidence',
    }
    if role not in _ENTRY_EVIDENCE or not isinstance(market_date, date):
        return result
    if market_date < ENTRY_SELECTION_EFFECTIVE_SOURCE_DATE:
        return result
    individual = market_date >= INDIVIDUAL_SELECTION_SOURCE_DATE
    action = str(getattr(snapshot, 'next_day_open_action', None)
                 or getattr(snapshot, 'decision_action', '') or '').strip().lower()
    if action != 'wait':
        if action in {'reject', 'avoid_chase'}:
            result.update(status='action_not_eligible', entry_score_10=None)
        return result
    if role == 'short-term-decider' and _short_term_tactical_action(snapshot) not in {'wait', 'watch_for_trigger'}:
        result.update(status='action_not_eligible', entry_score_10=None)
        return result
    if str(getattr(snapshot, 'entry_price_basis', '') or '').strip().lower() not in {'trigger_limit', 'trigger'}:
        return result
    if not is_canonical_krx_short_code(getattr(snapshot, 'symbol', None)):
        result.update(status='identity_not_eligible', entry_score_10=None)
        return result

    if individual:
        result.update(policy_version=ENTRY_SELECTION_POLICY_VERSION,
                      policy_fingerprint=ENTRY_SELECTION_POLICY_FINGERPRINT)
    result.update(applied=True, status='unavailable', entry_score_10=None,
                  score_basis='model_confidence' if individual else 'stressed_closed_cash_profit_share', role=role,
                  source_market_date=market_date.isoformat())
    if model_score is None or not 0 <= model_score <= 10 or (individual and model_score < 1):
        result['reason'] = 'invalid_model_score'
        return result
    request = _snapshot_request_payload(snapshot)
    day = request.get('symbol_day_context')
    day = day if isinstance(day, dict) else {}
    source = build_entry_pattern_policy(role=role, market_date=market_date,
                                        price_context=day.get('price_context'))
    if source is None or source['status'] != 'available':
        result['reason'] = (source or {}).get('unavailable_reason', 'source_unavailable')
        return result
    result['source_price_facts'] = source['source_price_facts']
    result['pattern_id'] = _ENTRY_EVIDENCE[role]['pattern_id']
    levels = _trigger_entry_price_values(snapshot)
    # The KRX stock price contract is whole KRW backed by signed BIGINT columns.
    if any(v is None or finite_float(v) is None or v <= 0
           or individual and (v != v.to_integral_value() or v > 2**63 - 1)
           for v in levels.values()):
        result['reason'] = 'invalid_price_contract'
        return result
    trigger, chase, target, stop = (levels[k] for k in (
        'trigger_price', 'chase_limit_price', 'target_price', 'stop_loss_price'))
    if not stop < trigger <= chase < target:
        result['reason'] = 'invalid_price_contract'
        return result
    direction = 'at_or_below' if role == 'signal-decider' else 'at_or_above'
    worst_entry = trigger if direction == 'at_or_below' else chase
    reward_risk = (target - worst_entry) / (worst_entry - stop)
    result['trigger_direction'] = direction
    result['price_contract'] = {**{k: float(v) for k, v in levels.items()},
                                'worst_entry_price': float(worst_entry),
                                'gross_reward_risk': float(reward_risk)}
    price_match = (trigger <= Decimal(str(source['source_price_facts']['close_price']))
                   if role == 'short-term-decider' else reward_risk >= 2)
    matched = bool(source['source_condition']['matched'] and price_match)
    if individual:
        result['pattern_matched'] = matched
        result['source_condition_matched'] = source['source_condition']['matched']
        result['price_condition_matched'] = price_match
        return _score_individual_wait(
            result, model=Decimal(str(model_score)), entry=worst_entry, target=target, stop=stop,
            cost_bps=(settings.signal_decider_next_open_non_spread_round_trip_cost_bps
                      if frozen_cost_bps is None else frozen_cost_bps),
            expected_return_pct=getattr(snapshot, 'expected_return_pct', None),
        )
    if not matched:
        result.update(status='not_matched', reason='entry_pattern_not_matched')
        return result
    evidence = _ENTRY_EVIDENCE[role]
    gain = Decimal(evidence['positive_closed_cash'])
    loss = Decimal(evidence['absolute_negative_closed_cash'])
    score = Decimal(10) * gain / (gain + loss)
    result.update(status='matched', entry_score_10=float(score), evidence={
        **evidence, 'research_cutoff_date': '2026-12-04', 'round_trip_cost_bps': 200,
        'unit': 'combined_initial_equity_percentage_points',
        'formula': '10*positive_closed_cash/(positive_closed_cash+absolute_negative_closed_cash)',
        'is_in_sample': True, 'primary_trials': 4153, 'calibrated_probability': False,
        'source_csv_sha256': '73618d0c1c9a3c43de3e537e71757d56511ab52ab8a6cf64d0e2a8df58cea043',
    })
    return result
