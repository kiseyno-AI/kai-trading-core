"""Deterministic, account-wide KRX entry targets; this module never submits orders."""

from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from decimal import Decimal, InvalidOperation, ROUND_DOWN
from typing import Any

from app.market.symbol_codes import is_canonical_krx_short_code


LEGACY_MIN_ENTRY_SCORE_10 = Decimal('6')


def _decimal(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return number if number.is_finite() else None


def _whole(value: Any) -> int | None:
    number = _decimal(value)
    return int(number) if number is not None and number >= 0 and number == number.to_integral_value() else None


def _expectancy_adjustment(row: Mapping[str, Any], cost_bps: Decimal) -> tuple[Decimal, dict | None]:
    evidence = row.get('entry_expectancy')
    if not isinstance(evidence, dict):
        return Decimal(1), None
    if evidence.get('status') != 'available':
        return Decimal(1), dict(evidence)
    multiplier = _decimal(evidence.get('allocation_multiplier'))
    horizon = _whole(row.get('holding_horizon_sessions'))
    probabilities = [_decimal(evidence.get(key)) for key in ('p_target_first', 'p_stop_first', 'p_timeout')]
    binding = row.get('price_contract_digest')
    if (
        evidence.get('schema_version') != 'entry_expectancy_v1'
        or not isinstance(binding, str) or len(binding) != 64
        or evidence.get('price_contract_digest') != binding
        or evidence.get('decision_agent_name') != row.get('decision_agent_name')
        or horizon is None or horizon < 1
        or _whole(evidence.get('holding_horizon_sessions')) != horizon
        or _decimal(evidence.get('round_trip_cost_bps')) != cost_bps
        or multiplier is None or not Decimal('0.5') <= multiplier <= Decimal('1.5')
        or _decimal(evidence.get('expected_net_return_pct')) is None
        or any(p is None or not 0 <= p <= 1 for p in probabilities)
        or abs(sum((p or Decimal(0) for p in probabilities), Decimal(0)) - 1) > Decimal('0.000001')
    ):
        return Decimal(1), {'schema_version': 'entry_expectancy_v1', 'status': 'ignored_invalid',
                            'reasons': ['expectancy_material_mismatch'], 'allocation_multiplier': 1}
    return multiplier, dict(evidence)


def _verified_rebound(row: Mapping[str, Any]) -> dict | None:
    from app.orders.signal_entry_policy import MODEL, valid_edge

    policy = row.get('signal_rebound')
    if (
        not isinstance(policy, dict) or policy.get('model') != MODEL
        or row.get('decision_agent_name') != 'signal-decider' or row.get('entry_expectancy_eligible') is not True
        or (_decimal(policy.get('atr')) or 0) <= 0
    ):
        return None
    if policy.get('reason') == 'score':
        return policy
    if (
        policy.get('reason') == 'positive_net' and row.get('holding_horizon_sessions') == 5
        and valid_edge(
            policy.get('edge'), snapshot_id=row.get('decision_snapshot_id'), score=_decimal(row.get('entry_score_10')),
            symbol=row.get('symbol'), trigger=_decimal(row.get('trigger_price')),
            chase_limit=_decimal(row.get('chase_limit_price')), target=_decimal(row.get('target_price')),
            stop=_decimal(row.get('stop_loss_price')), cost_bps=50,
        )
    ):
        return policy
    return None


def calculate_core_quantity_targets(
    candidates: Sequence[Mapping[str, Any]],
    *,
    account_equity_krw: Any,
    available_cash_krw: Any,
    symbol_exposure_krw: Mapping[str, Any] | None = None,
    reserved_buy_notional_by_symbol: Mapping[str, Any] | None = None,
    risk_fraction: Decimal = Decimal('0.015'),
    max_symbol_fraction: Decimal = Decimal('0.30'),
    round_trip_cost_bps: Decimal = Decimal('50'),
    min_entry_score_10: Decimal | float = LEGACY_MIN_ENTRY_SCORE_10,
    max_symbol_notional_krw: Any = None,
    max_total_buy_notional_krw: Any = None,
    available_portfolio_risk_krw: Any = None,
) -> list[dict[str, Any]]:
    """Size cumulative entry quantities independently by role, sharing account limits.

    Cash MUST already be net of every pending-buy principal reservation. Symbol exposure is
    current held notional; reserved notional is separate and is not subtracted
    from cash again. Filled quantity is lifetime BUY fills for the entry family,
    not current holdings. A smaller target never requests a SELL.

    The default 1.5% trade-risk ceiling, 30% symbol ceiling and 50bps KRX cost
    match existing Exec guardrails. There is no minimum/fixed monetary allocation.
    The immutable chase limit is the worst entry used for cash and risk sizing.
    A verified signal WAIT can meet the standard floor via positive net expectancy.
    The original entry score continues to determine weight. Only legacy
    candidates without an entry score field use model confidence.
    An optional total budget counts cumulative entry fills plus still-open BUY
    reservations, including entries that are now observation-only.

    Portfolio headroom is net of actual held risk and outside-cohort commitments,
    before this cohort's pending BUY risk. Supplying it enables fee-inclusive
    additional cash/risk and one residual pass using the existing weights.
    This calculator reserves own pending costs; the caller reserves outside costs.
    Pending reductions never refund cash or risk during this calculation.
    Omitting it preserves legacy allocation behavior.
    """
    risk_fraction = _decimal(risk_fraction)
    max_symbol_fraction = _decimal(max_symbol_fraction)
    round_trip_cost_bps = _decimal(round_trip_cost_bps)
    score_floor = _decimal(min_entry_score_10)
    absolute_symbol_cap = _decimal(max_symbol_notional_krw)
    total_buy_cap = _decimal(max_total_buy_notional_krw)
    portfolio_risk = _decimal(available_portfolio_risk_krw)
    if (
        risk_fraction is None or not 0 < risk_fraction <= Decimal('0.015')
        or max_symbol_fraction is None or not 0 < max_symbol_fraction <= 1
        or round_trip_cost_bps is None or round_trip_cost_bps < 0
        or score_floor is None or not 0 <= score_floor <= 10
        or max_symbol_notional_krw is not None and (absolute_symbol_cap is None or absolute_symbol_cap <= 0)
        or max_total_buy_notional_krw is not None and (total_buy_cap is None or total_buy_cap < 0)
        or available_portfolio_risk_krw is not None and (portfolio_risk is None or portfolio_risk < 0)
    ):
        raise ValueError('Invalid Core quantity sizing limits')
    equity = _decimal(account_equity_krw)
    cash = _decimal(available_cash_krw)
    account_ready = equity is not None and equity > 0 and cash is not None and cash >= 0
    counts = Counter(str(row.get('core_plan_item_id')) for row in candidates)
    prepared = []
    weights = defaultdict(Decimal)
    own_reservations = defaultdict(Decimal)
    filled_notionals = defaultdict(Decimal)
    liquidity_limits = {}
    committed_notional = Decimal(0)
    total_commitment_known = True
    pending_risk = Decimal(0)
    risk_commitment_known = True
    all_pending_notionals = defaultdict(Decimal)
    all_filled_notionals = defaultdict(Decimal)
    for row in candidates:
        reasons = []
        warnings = []
        filled = _whole(row.get('filled_quantity', 0))
        pending = _whole(row.get('pending_buy_quantity', 0))
        prices = [_decimal(row.get(key)) for key in (
            'trigger_price', 'chase_limit_price', 'target_price', 'stop_loss_price',
        )]
        trigger, entry, target, stop = prices
        entry_score = _decimal(row.get('entry_score_10', row.get('confidence_score_10')))
        if filled is None or pending is None or not row.get('core_plan_item_id') or counts[str(row.get('core_plan_item_id'))] != 1:
            total_commitment_known = False
            risk_commitment_known = False
        elif filled or pending:
            if entry is None or entry <= 0:
                total_commitment_known = False
                risk_commitment_known = False
            else:
                committed_notional += (filled + pending) * entry
                all_pending_notionals[str(row.get('symbol'))] += pending * entry
                all_filled_notionals[str(row.get('symbol'))] += filled * entry
        if portfolio_risk is not None and pending:
            if entry is None or stop is None or not 0 < stop < entry:
                risk_commitment_known = False
            else:
                pending_distance = entry - stop
                volatility = _decimal(row.get('atr_pct_14'))
                if volatility is not None and volatility > 0:
                    pending_distance = max(pending_distance, entry * volatility / 100)
                pending_risk += pending * (pending_distance + entry * round_trip_cost_bps / 10000)
        if filled is None or pending is None:
            reasons.append('invalid_execution_quantities')
        filled, pending = filled or 0, pending or 0
        if not row.get('core_plan_item_id') or counts[str(row.get('core_plan_item_id'))] != 1:
            reasons.append('invalid_or_duplicate_plan_item_id')
        if (
            row.get('decision_agent_name') not in {'signal-decider', 'short-term-decider'}
            or not is_canonical_krx_short_code(row.get('symbol'))
            or row.get('symbol') != str(row.get('symbol')).strip().upper()
        ):
            reasons.append('invalid_candidate_identity')
            if pending:
                risk_commitment_known = False
        if any(value is None or value <= 0 for value in prices) or not stop < trigger <= entry < target:
            reasons.append('invalid_price_contract')
        rebound = None
        if 'signal_rebound' in row:
            rebound = _verified_rebound(row)
            if rebound is None:
                reasons.append('invalid_signal_rebound')
            elif (rebound['reason'] == 'positive_net'
                  and Decimal(str(rebound['edge']['cost_bps'])) < round_trip_cost_bps):
                # Keep the signed rule on a filled-only revision when current costs rise.
                reasons.append('signal_rebound_cost_increased')
        positive_net = (
            rebound is not None and rebound['reason'] == 'positive_net' and score_floor == LEGACY_MIN_ENTRY_SCORE_10
        )
        if entry_score is None or not 0 <= entry_score <= 10:
            reasons.append('invalid_confidence')
        elif entry_score == 0 or (entry_score < score_floor and not positive_net):
            reasons.append('observation_only_confidence')
        if row.get('entry_closed') is True:
            reasons.append('entry_family_closed')
        if not account_ready:
            reasons.append('account_snapshot_unavailable')
        item = {'row': row, 'filled': filled, 'pending': pending, 'reasons': reasons, 'warnings': warnings,
                'rebound': rebound}
        prepared.append(item)
        if reasons:
            continue
        net_return = (target / entry - 1) * 100
        if row.get('expected_return_pct') is not None:
            supplied_return = _decimal(row['expected_return_pct'])
            if supplied_return is None:
                warnings.append('invalid_expected_return_ignored')
            else:
                net_return = min(net_return, supplied_return)
        net_return -= round_trip_cost_bps / 100
        if net_return <= 0:
            reasons.append('nonpositive_net_expected_return')
            continue
        risk_distance = entry - stop
        if row.get('atr_pct_14') is not None:
            volatility = _decimal(row['atr_pct_14'])
            if volatility is None or volatility <= 0:
                warnings.append('invalid_volatility_ignored')
            else:
                risk_distance = max(risk_distance, entry * volatility / 100)
        liquidity = _decimal(row.get('max_safe_notional_krw'))
        if row.get('max_safe_notional_krw') is not None and (liquidity is None or liquidity < 0):
            warnings.append('invalid_liquidity_cap_ignored')
            liquidity = None
        baseline_weight = entry_score / 10 * net_return / (risk_distance / entry * 100)
        multiplier, expectancy = _expectancy_adjustment(row, round_trip_cost_bps)
        weight = baseline_weight * multiplier
        item.update(entry=entry, net_return=net_return, risk_distance=risk_distance,
                    weight=weight, baseline_weight=baseline_weight, liquidity=liquidity,
                    expectancy=expectancy, expectancy_multiplier=multiplier)
        weights[row['symbol']] += weight
        own_reservations[row['symbol']] += pending * entry
        filled_notionals[row['symbol']] += filled * entry
        if liquidity is not None:
            liquidity_limits[row['symbol']] = min(liquidity, liquidity_limits.get(row['symbol'], liquidity))

    total_weight = sum(weights.values(), Decimal(0))
    baseline_weight = sum((item.get('baseline_weight', Decimal(0)) for item in prepared), Decimal(0))
    utilization = min(total_weight / baseline_weight, Decimal(1)) if baseline_weight > 0 else Decimal(1)
    available_portfolio_risk = portfolio_risk
    if portfolio_risk is not None:
        portfolio_risk *= utilization
    total_remaining = max(total_buy_cap - committed_notional, Decimal(0)) if total_buy_cap is not None else None
    portfolio_remaining = max(portfolio_risk - pending_risk, Decimal(0)) if portfolio_risk is not None else None
    total_filled = sum(all_filled_notionals.values(), Decimal(0))
    pending_cost_reserve = (
        sum(all_pending_notionals.values(), Decimal(0)) * round_trip_cost_bps / 10000
        if portfolio_risk is not None else Decimal(0)
    )
    allocation_cash = max(cash - pending_cost_reserve, Decimal(0)) * utilization if cash is not None else None
    result = []
    for item in prepared:
        row, reasons = item['row'], item['reasons']
        filled, pending = item['filled'], item['pending']
        quantity = filled
        audit = {
            'schema_version': 'core_quantity_sizing_v2' if portfolio_risk is not None else 'core_quantity_sizing_v1',
            'risk_fraction': str(risk_fraction), 'max_symbol_fraction': str(max_symbol_fraction),
            'round_trip_cost_bps': str(round_trip_cost_bps),
            'min_entry_score_10': str(score_floor),
            'max_symbol_notional_krw': str(absolute_symbol_cap) if absolute_symbol_cap is not None else None,
            'max_total_buy_notional_krw': str(total_buy_cap) if total_buy_cap is not None else None,
            'warnings': item['warnings'], 'reasons': reasons,
            'expectancy_budget_utilization': str(utilization),
        }
        if item['rebound'] is not None:
            audit['signal_rebound'] = item['rebound']
        if total_buy_cap is not None and not total_commitment_known:
            reasons.append('total_buy_commitments_unproven')
        if portfolio_risk is not None:
            audit.update({
                'available_portfolio_risk_krw': str(available_portfolio_risk),
                'allocation_portfolio_risk_krw': str(portfolio_risk),
                'pending_portfolio_risk_krw': str(pending_risk),
                'portfolio_risk_headroom_krw': str(max(available_portfolio_risk - pending_risk, Decimal(0))),
                'allocation_portfolio_risk_headroom_krw': str(portfolio_remaining),
                'available_cash_before_pending_cost_reserve_krw': str(cash) if cash is not None else None,
                'pending_buy_cost_reserve_krw': str(pending_cost_reserve),
                'allocation_cash_krw': str(allocation_cash) if allocation_cash is not None else None,
            })
            if not risk_commitment_known:
                reasons.append('portfolio_risk_commitments_unproven')
        if not reasons:
            symbol = row['symbol']
            exposure = _decimal((symbol_exposure_krw or {}).get(symbol, 0))
            reserved = _decimal((reserved_buy_notional_by_symbol or {}).get(symbol, 0))
            if exposure is None or exposure < 0 or reserved is None or reserved < 0:
                reasons.append('invalid_symbol_exposure')
            else:
                entry, weight = item['entry'], item['weight']
                cash_price = entry * (1 + round_trip_cost_bps / 10000) if portfolio_risk is not None else entry
                risk_budget = equity * risk_fraction
                unrelated_reserved = max(reserved - own_reservations[symbol], Decimal(0))
                symbol_cap = equity * max_symbol_fraction
                if absolute_symbol_cap is not None:
                    symbol_cap = min(symbol_cap, absolute_symbol_cap)
                symbol_remaining = max(symbol_cap - exposure - unrelated_reserved, Decimal(0))
                cash_share = allocation_cash * weight / total_weight
                symbol_share = symbol_remaining * weight / weights[symbol]
                existing_quantity = filled + pending
                limits = {
                    'cash_quantity': existing_quantity + int((cash_share / cash_price).to_integral_value(rounding=ROUND_DOWN)),
                    'symbol_quantity': filled + int((symbol_share / entry).to_integral_value(rounding=ROUND_DOWN)),
                    'risk_quantity': int((risk_budget / item['risk_distance']).to_integral_value(rounding=ROUND_DOWN)),
                }
                if portfolio_risk is not None:
                    loss_per_share = item['risk_distance'] + entry * round_trip_cost_bps / 10000
                    limits['portfolio_risk_quantity'] = filled + int((
                        portfolio_risk * weight / total_weight / loss_per_share
                    ).to_integral_value(rounding=ROUND_DOWN))
                    limits['portfolio_new_risk_quantity'] = existing_quantity + int((
                        portfolio_remaining * weight / total_weight / loss_per_share
                    ).to_integral_value(rounding=ROUND_DOWN))
                    limits['fee_inclusive_risk_quantity'] = filled + int((
                        max(risk_budget - filled * item['risk_distance'], Decimal(0)) / loss_per_share
                    ).to_integral_value(rounding=ROUND_DOWN))
                    symbol_headroom = max(
                        symbol_cap - exposure - max(reserved, all_pending_notionals[symbol]), Decimal(0),
                    )
                    limits['symbol_new_quantity'] = existing_quantity + int((
                        symbol_headroom * weight / weights[symbol] / entry
                    ).to_integral_value(rounding=ROUND_DOWN))
                    audit.update({
                        'cash_cost_per_additional_share_krw': str(cash_price),
                        'portfolio_risk_per_additional_share_krw': str(loss_per_share),
                    })
                    item.update(cash_price=cash_price, loss_per_share=loss_per_share)
                if total_remaining is not None:
                    limits['total_budget_quantity'] = existing_quantity + int((
                        total_remaining * weight / total_weight / entry
                    ).to_integral_value(rounding=ROUND_DOWN))
                    if portfolio_risk is not None:
                        limits['total_target_quantity'] = filled + int((
                            max(total_buy_cap - total_filled, Decimal(0))
                            * weight / total_weight / entry
                        ).to_integral_value(rounding=ROUND_DOWN))
                if symbol in liquidity_limits:
                    liquidity_remaining = max(
                        liquidity_limits[symbol]
                        - (all_filled_notionals[symbol] if portfolio_risk is not None else filled_notionals[symbol])
                        - unrelated_reserved, Decimal(0),
                    )
                    limits['liquidity_quantity'] = filled + int((
                        liquidity_remaining * weight / weights[symbol] / entry
                    ).to_integral_value(rounding=ROUND_DOWN))
                    if portfolio_risk is not None:
                        liquidity_headroom = max(
                            liquidity_limits[symbol] - all_filled_notionals[symbol]
                            - max(reserved, all_pending_notionals[symbol]), Decimal(0),
                        )
                        limits['liquidity_new_quantity'] = existing_quantity + int((
                            liquidity_headroom * weight / weights[symbol] / entry
                        ).to_integral_value(rounding=ROUND_DOWN))
                quantity = max(filled, min(limits.values()))
                audit.update({
                    'sizing_price': str(entry), 'net_expected_return_pct': str(item['net_return']),
                    'net_expected_return_basis': 'target_upside_less_cost',
                    'risk_distance': str(item['risk_distance']), 'risk_budget_krw': str(risk_budget),
                    'allocation_weight': str(weight), 'cash_share_krw': str(cash_share),
                    'symbol_remaining_krw': str(symbol_remaining), 'quantity_limits': limits,
                    'held_quantity_preserved': filled > min(limits.values()),
                })
                if item['expectancy'] is not None:
                    audit.update(entry_expectancy=item['expectancy'],
                                 expectancy_allocation_multiplier=str(item['expectancy_multiplier']),
                                 target_upside_less_cost_pct=str(item['net_return']))
                    if item['expectancy'].get('status') == 'available':
                        audit['net_expected_return_pct'] = str(item['expectancy']['expected_net_return_pct'])
                        audit['net_expected_return_basis'] = 'probability_weighted_outcomes'
                        audit['allocation_method'] = 'probability_weighted_net_expectancy_v1'
        remaining = max(quantity - filled, 0)
        result.append({
            'core_plan_item_id': row.get('core_plan_item_id'), 'symbol': row.get('symbol'),
            'decision_agent_name': row.get('decision_agent_name'),
            'status': 'observation_only' if reasons or remaining == 0 else 'ready',
            'target_quantity': quantity, 'remaining_buy_quantity': remaining,
            'additional_buy_quantity': max(remaining - pending, 0),
            'pending_buy_quantity_to_reduce': max(pending - remaining, 0),
            'audit': audit,
        })
    if portfolio_risk is not None:
        eligible = [(item, row) for item, row in zip(prepared, result) if not row['audit']['reasons']]
        target_notionals = defaultdict(Decimal)
        additional_notionals = defaultdict(Decimal)
        cash_used = new_risk_used = target_risk_used = Decimal(0)
        for item, row in eligible:
            symbol = row['symbol']
            target_notionals[symbol] += row['remaining_buy_quantity'] * item['entry']
            additional_notionals[symbol] += row['additional_buy_quantity'] * item['entry']
            cash_used += row['additional_buy_quantity'] * item['cash_price']
            new_risk_used += row['additional_buy_quantity'] * item['loss_per_share']
            target_risk_used += row['remaining_buy_quantity'] * item['loss_per_share']
        target_notional = sum(target_notionals.values(), Decimal(0))
        additional_notional = sum(additional_notionals.values(), Decimal(0))

        def capacity(amount: Decimal, per_share: Decimal) -> int:
            return int((max(amount, Decimal(0)) / per_share).to_integral_value(rounding=ROUND_DOWN))

        # Only existing configured weights order residuals; no per-share search or projected cancellation refunds.
        for item, row in sorted(eligible, key=lambda pair: (-pair[0]['weight'], str(pair[1]['core_plan_item_id']))):
            entry, symbol = item['entry'], row['symbol']
            quantity = row['target_quantity']
            restorable = max(item['filled'] + item['pending'] - quantity, 0)
            exposure = _decimal((symbol_exposure_krw or {}).get(symbol, 0))
            reserved = _decimal((reserved_buy_notional_by_symbol or {}).get(symbol, 0))
            unrelated_reserved = max(reserved - own_reservations[symbol], Decimal(0))
            symbol_cap = equity * max_symbol_fraction
            if absolute_symbol_cap is not None:
                symbol_cap = min(symbol_cap, absolute_symbol_cap)
            limits = [
                capacity(equity * risk_fraction, item['risk_distance']) - quantity,
                row['audit']['quantity_limits']['fee_inclusive_risk_quantity'] - quantity,
                capacity(portfolio_risk - target_risk_used, item['loss_per_share']),
                restorable + capacity(portfolio_remaining - new_risk_used, item['loss_per_share']),
                restorable + capacity(allocation_cash - cash_used, item['cash_price']),
                capacity(symbol_cap - exposure - unrelated_reserved - target_notionals[symbol], entry),
                restorable + capacity(
                    symbol_cap - exposure - max(reserved, all_pending_notionals[symbol])
                    - additional_notionals[symbol], entry,
                ),
            ]
            if total_buy_cap is not None:
                limits.extend([
                    capacity(total_buy_cap - total_filled - target_notional, entry),
                    restorable + capacity(total_buy_cap - committed_notional - additional_notional, entry),
                ])
            if symbol in liquidity_limits:
                limits.extend([
                    capacity(liquidity_limits[symbol] - all_filled_notionals[symbol]
                             - unrelated_reserved - target_notionals[symbol], entry),
                    restorable + capacity(liquidity_limits[symbol] - all_filled_notionals[symbol]
                                         - max(reserved, all_pending_notionals[symbol])
                                         - additional_notionals[symbol], entry),
                ])
            extra = max(min(limits), 0)
            new_extra = max(extra - restorable, 0)
            row['target_quantity'] += extra
            row['remaining_buy_quantity'] += extra
            row['additional_buy_quantity'] += new_extra
            row['pending_buy_quantity_to_reduce'] = max(item['pending'] - row['remaining_buy_quantity'], 0)
            row['status'] = 'ready' if row['remaining_buy_quantity'] else 'observation_only'
            target_notionals[symbol] += extra * entry
            additional_notionals[symbol] += new_extra * entry
            target_notional += extra * entry
            additional_notional += new_extra * entry
            cash_used += new_extra * item['cash_price']
            new_risk_used += new_extra * item['loss_per_share']
            target_risk_used += extra * item['loss_per_share']
            row['audit'].update({
                'initial_target_quantity': quantity,
                'redistributed_target_quantity': extra,
                'redistributed_additional_quantity': new_extra,
                'quantity_limits_basis': 'initial_weighted_allocation',
                'additional_cash_committed_krw': str(row['additional_buy_quantity'] * item['cash_price']),
                'additional_portfolio_risk_krw': str(row['additional_buy_quantity'] * item['loss_per_share']),
            })
        for row in result:
            row['audit'].update({
                'portfolio_risk_commitments_known': risk_commitment_known,
                'portfolio_target_risk_committed_krw': str(target_risk_used),
                'portfolio_additional_risk_committed_krw': str(new_risk_used),
                'portfolio_additional_cash_committed_krw': str(cash_used),
                'pending_risk_over_budget_krw': str(max(pending_risk - available_portfolio_risk, Decimal(0))),
                'redistribution_method': 'one_pass_weight_then_plan_item_id',
            })
    return result
