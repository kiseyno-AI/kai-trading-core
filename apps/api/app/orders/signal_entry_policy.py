"""Bind a verified KRX signal watch to one snapshot, trading date and exit geometry."""

from datetime import date
from typing import Any

from app.core.numbers import finite_float
from app.core.settings import settings
from app.orders.entry_expectancy_observations import holding_horizon_sessions
from app.orders.entry_pattern_entry_score import (
    resolve_snapshot_entry_selection,
    uses_individual_wait_score,
)

MODEL = 'signal_rebound_v1'


def valid_edge(edge, *, snapshot_id, score, symbol, trigger, chase_limit, target, stop, cost_bps) -> bool:
    if not isinstance(edge, dict) or type(snapshot_id) is not int or type(edge.get('snapshot_id')) is not int:
        return False
    cost, charged, net = (finite_float(v) for v in (cost_bps, edge.get('cost_bps'), edge.get('net_pct')))
    return bool(
        edge['snapshot_id'] == snapshot_id
        and edge.get('symbol') == symbol
        and type(edge.get('source_dates')) is int
        and edge['source_dates'] >= 3
        and net is not None
        and net > 0
        and charged is not None
        and cost is not None
        and 0 <= cost <= charged < 10000
        and charged >= 50
        and all(
            finite_float(v) is not None and finite_float(edge.get(k)) == finite_float(v)
            for k, v in {'score': score, 'trigger': trigger, 'chase_limit': chase_limit, 'target': target, 'stop': stop}.items()
        )
    )


def signal_policy(snapshot: Any, selection: dict, *, target_date: date, edge: dict | None) -> dict | None:
    from app.orders.next_open_execution import (
        _is_krx_next_open_snapshot,
        _uses_exec_agent_sizing_for_dispatch,
    )

    if not (
        settings.signal_rebound_enabled
        and snapshot.agent_name == 'signal-decider'
        and _uses_exec_agent_sizing_for_dispatch(snapshot.agent_name)
        and _is_krx_next_open_snapshot(snapshot)
        and uses_individual_wait_score(selection)
        and selection.get('status') == 'scored'
        and selection.get('trigger_direction') == 'at_or_below'
        and snapshot.next_day_open_action == 'wait'
    ):
        return None
    day = snapshot.request_payload.get('symbol_day_context')
    tech = day.get('technical_snapshot') if isinstance(day, dict) else None
    if not isinstance(tech, dict) or (
        tech.get('symbol') != snapshot.symbol or tech.get('market_date') != snapshot.market_date.isoformat()
    ):
        return None
    atr = finite_float(tech.get('atr_14'))
    score = finite_float(selection.get('entry_score_10'))
    floor = finite_float(settings.signal_decider_next_open_min_confidence_score_10)
    if atr is None or atr <= 0 or score is None or floor is None or not 0 < score <= 10:
        return None
    policy = {'model': MODEL, 'atr': str(atr)}
    if score >= floor:
        return {**policy, 'reason': 'score'}
    levels = selection['price_contract']
    if (
        floor == 6
        and isinstance(edge, dict)
        and holding_horizon_sessions(snapshot) == 5
        and valid_edge(
            edge,
            snapshot_id=snapshot.id,
            symbol=snapshot.symbol,
            score=score,
            trigger=levels['trigger_price'],
            chase_limit=levels['chase_limit_price'],
            target=levels['target_price'],
            stop=levels['stop_loss_price'],
            cost_bps=settings.signal_decider_next_open_non_spread_round_trip_cost_bps,
        )
        and edge.get('entry_session') == target_date.isoformat()
        and (edge.get('source_day') == snapshot.market_date.isoformat() and edge.get('holding_sessions') == 5)
    ):
        return {**policy, 'reason': 'positive_net', 'edge': edge}
    return None


def rebuild_policy(row: Any, snapshot: Any) -> dict | None:
    """Revalidate the stored evidence at sizing time without observing a later outcome."""
    original = (row.validation_payload or {}).get('signal_rebound')
    if not isinstance(original, dict) or (
        row.decision_snapshot_id != snapshot.id
        or row.decision_agent_name != snapshot.agent_name
        or row.symbol != snapshot.symbol
        or row.source_market_date != snapshot.market_date
    ):
        return None
    expected = signal_policy(
        snapshot,
        resolve_snapshot_entry_selection(snapshot),
        target_date=row.target_trade_date,
        edge=original.get('edge'),
    )
    return expected if original == expected else None
