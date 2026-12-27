"""Validate Exec inventory evidence against broker truth; never fetch or trade."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from app.market.symbol_codes import is_canonical_krx_short_code
from app.orders.core_quantity_sizing import _decimal, _whole


def entry_risk_per_share(entry: Any, stop: Any, distance: Any, cost_rate: Decimal) -> Decimal:
    entry, stop, distance = _decimal(entry), _decimal(stop), _decimal(distance)
    if entry is None or stop is None or not 0 < stop < entry or distance is None or distance <= 0:
        raise ValueError('quantity_portfolio_entry_risk_unproven')
    # The full configured round-trip reserve bounds both legs without guessing a commission split.
    return max(entry - stop, distance) + entry * cost_rate


def portfolio_risk_headroom(
    evidence: Any, *, account_reference: str, positions: list[dict],
    current_entries: dict[tuple[str, str], dict], known_entries: dict[tuple[str, str], dict],
    equity: Any, risk_fraction: Decimal, cost_rate: Decimal, now: datetime,
) -> dict:
    """Return net downside headroom and liabilities outside the known Core cohort.

    Lifetime BUY fills are deliberately never treated as held inventory. Existing
    holdings use their current broker mark and future selling cost; conditional
    and pending BUYs use immutable entry ceilings and the full round-trip cost.
    Every simultaneously exercisable commitment counts, irrespective of its score.
    """
    if not isinstance(evidence, dict) or (
        evidence.get('schema_version') != 'core_quantity_portfolio_risk_v1'
        or evidence.get('status') != 'complete' or evidence.get('account_reference') != account_reference
    ):
        raise ValueError('quantity_portfolio_evidence_unproven')
    try:
        at = datetime.fromisoformat(str(evidence.get('as_of')).replace('Z', '+00:00'))
    except ValueError as exc:
        raise ValueError('quantity_portfolio_evidence_stale') from exc
    if at.tzinfo is None or not timedelta(0) <= now - at.astimezone(timezone.utc) <= timedelta(seconds=300):
        raise ValueError('quantity_portfolio_evidence_stale')
    held = evidence.get('positions')
    commitments = evidence.get('commitments')
    if not isinstance(held, list) or not isinstance(commitments, list) or len(held) > 1000 or len(commitments) > 1000:
        raise ValueError('quantity_portfolio_evidence_incomplete')
    broker = {}
    for item in positions:
        symbol = item.get('symbol')
        quantity, amount = _whole(item.get('quantity')), _decimal(item.get('market_value'))
        if not is_canonical_krx_short_code(symbol) or symbol in broker or quantity is None or amount is None or amount < 0:
            raise ValueError('quantity_portfolio_broker_position_unproven')
        if quantity:
            if amount <= 0:
                raise ValueError('quantity_portfolio_broker_mark_unproven')
            broker[symbol] = (quantity, amount)
        elif amount:
            raise ValueError('quantity_portfolio_broker_position_unproven')
    seen_symbols, seen_families = set(), set()
    held_risk = Decimal(0)
    for item in held:
        if not isinstance(item, dict):
            raise ValueError('quantity_portfolio_position_unproven')
        symbol = item.get('symbol')
        quantity = _whole(item.get('quantity'))
        if symbol in seen_symbols or symbol not in broker or quantity != broker[symbol][0]:
            raise ValueError('quantity_portfolio_position_mismatch')
        seen_symbols.add(symbol)
        families = item.get('families')
        if not isinstance(families, list) or not families or len(families) > 1000:
            raise ValueError('quantity_portfolio_inventory_unproven')
        mark = broker[symbol][1] / quantity
        covered = 0
        for family in families:
            if not isinstance(family, dict):
                raise ValueError('quantity_portfolio_inventory_unproven')
            key = family.get('entry_family_key')
            units = _whole(family.get('held_quantity'))
            if not isinstance(key, str) or not key or key in seen_families or units is None or units <= 0:
                raise ValueError('quantity_portfolio_inventory_unproven')
            if family.get('risk_basis') == 'quarantined_full_mark':
                # A legacy buy fence cannot prove a protective sell will execute.
                protective = _decimal(family.get('protective_stop_price'))
                if family.get('stop_loss_price') is not None or protective is None or protective <= 0:
                    raise ValueError('quantity_portfolio_inventory_unproven')
                downside = mark
            else:
                stop = _decimal(family.get('stop_loss_price'))
                if 'risk_basis' in family or 'protective_stop_price' in family or stop is None or stop <= 0:
                    raise ValueError('quantity_portfolio_inventory_unproven')
                downside = max(mark - stop, Decimal(0))
            seen_families.add(key)
            covered += units
            held_risk += units * (downside + mark * cost_rate)
        if covered != quantity:
            raise ValueError('quantity_portfolio_inventory_mismatch')
    if seen_symbols != set(broker):
        raise ValueError('quantity_portfolio_position_mismatch')

    outside_risk = Decimal(0)
    extra_virtual = {}
    extra_pending = {}
    extra_target = Decimal(0)
    seen, current_seen, known_seen = set(), set(), set()
    for item in commitments:
        if not isinstance(item, dict):
            raise ValueError('quantity_portfolio_commitment_unproven')
        key = item.get('commitment_key')
        symbol = item.get('symbol')
        quantities = [_whole(item.get(k)) for k in ('filled_quantity', 'open_quantity', 'unsubmitted_quantity')]
        if not isinstance(key, str) or not key or key in seen or not is_canonical_krx_short_code(symbol) or any(q is None for q in quantities):
            raise ValueError('quantity_portfolio_commitment_unproven')
        seen.add(key)
        filled, pending, virtual = quantities
        risk = entry_risk_per_share(item.get('sizing_price'), item.get('stop_loss_price'), item.get('risk_distance'), cost_rate)
        identity = (item.get('execution_plan_id'), item.get('core_item_key'))
        if identity in known_entries:
            if identity in known_seen:
                raise ValueError('quantity_portfolio_commitment_duplicate')
            known_seen.add(identity)
            execution = known_entries[identity]
            if pending != execution['open_quantity'] or filled != execution['filled_quantity']:
                raise ValueError('quantity_portfolio_execution_snapshot_changed')
        if identity in current_entries:
            execution = current_entries[identity]
            if pending != execution['open_quantity'] or filled != execution['filled_quantity']:
                raise ValueError('quantity_portfolio_execution_snapshot_changed')
            if identity in current_seen:
                raise ValueError('quantity_portfolio_commitment_duplicate')
            current_seen.add(identity)
            continue
        if identity in known_entries and virtual != known_entries[identity]['expected_unsubmitted_quantity']:
            raise ValueError('quantity_portfolio_virtual_commitment_changed')
        outside_risk += (pending + virtual) * risk
        if identity not in known_entries:
            price = _decimal(item['sizing_price'])
            extra_virtual[symbol] = extra_virtual.get(symbol, Decimal(0)) + virtual * price
            extra_pending[symbol] = extra_pending.get(symbol, Decimal(0)) + pending * price
            extra_target += (filled + pending + virtual) * price
    if any(state['open_quantity'] and identity not in current_seen for identity, state in current_entries.items()):
        raise ValueError('quantity_portfolio_pending_coverage_unproven')
    if any(state['open_quantity'] and identity not in known_seen for identity, state in known_entries.items()):
        raise ValueError('quantity_portfolio_pending_coverage_unproven')
    equity = _decimal(equity)
    if equity is None or equity <= 0:
        raise ValueError('quantity_portfolio_equity_unproven')
    budget = equity * risk_fraction
    return {
        'available_risk_krw': max(budget - held_risk - outside_risk, Decimal(0)),
        'extra_virtual_by_symbol': extra_virtual, 'extra_target_notional_krw': extra_target,
        'extra_pending_by_symbol': extra_pending,
        'audit': {
            'portfolio_risk_budget_krw': str(budget), 'portfolio_held_risk_krw': str(held_risk),
            'portfolio_outside_commitment_risk_krw': str(outside_risk),
            'portfolio_committed_risk_over_budget': held_risk + outside_risk > budget,
        },
    }
