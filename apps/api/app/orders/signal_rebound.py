"""Point-in-time, net-of-cost evidence for five-session KRX signal watches."""

from collections import defaultdict
from datetime import date, datetime, timedelta
from math import isfinite
from statistics import mean
from typing import Any

from app.core.numbers import finite_float
from app.core.settings import settings
from app.orders.entry_expectancy_observations import (
    _load_inputs,
    _moment,
    _usable_bar,
    load_entry_expectancy_observations,
)

# Frozen KIS sample commissions and tax plus 15 bps slippage each way, compounded.
_COST_FLOOR_BPS = 50.577560420740355


def _proven_miss(old: dict, bars: dict, cutoff: datetime) -> bool:
    """A missing subsequent session cannot change a proven day-one miss."""
    if old.get('censored_reason') != 'missing_usable_horizon_bar' or old.get('buy_direction') != 'at_or_below':
        return False
    bar = bars.get((old['symbol'], old['entry_session']))
    return bar is not None and _usable_bar(bar, as_of=cutoff) and bar.low_price > old['trigger_price']


def _edge(
    row: dict,
    history: list[dict],
    scores: dict,
    bars: dict,
    cost_bps: float,
    loaded_start: str,
) -> dict | None:
    cutoff = _moment(row['source_created_at'])
    score = scores[row['source_snapshot_id']]
    if (
        cutoff is None
        or cutoff.date().isoformat() < row['source_day']
        or score is None
        or not 0 < score <= 10
        or row.get('buy_direction') != 'at_or_below'
    ):
        return None
    start = max(settings.agent_generation_start_date, cutoff.date() - timedelta(days=48)).isoformat()
    if loaded_start > start:
        return None
    trigger, target, stop = row['trigger_price'], row['target_price'], row['stop_loss_price']
    upside = target / trigger - 1
    risk = 1 - stop / trigger
    daily: dict[str, list[tuple[float, bool, float]]] = defaultdict(list)
    for old in history:
        if not start <= old['source_day'] < row['source_day']:
            continue
        maturity = _moment(old.get('horizon_end_at'))
        if maturity is not None and maturity > cutoff:
            continue
        earlier_score = scores[old['source_snapshot_id']]
        if earlier_score is None or not 0 <= earlier_score <= 10:
            return None
        if int(earlier_score) != int(score):
            continue
        if maturity is None:
            return None  # Never drop an unknown outcome from a matching cohort.
        published = _moment(old['source_created_at'])
        if published is None or published.date().isoformat() < old['source_day'] or published > cutoff:
            return None
        if _proven_miss(old, bars, cutoff):
            continue
        known = _moment(old['outcome_known_at'])
        if known is None or known > cutoff:
            return None
        if old['outcome'] == 'not_entered':
            continue
        if old['outcome'] not in {'target_first', 'stop_first', 'timeout'}:
            return None
        units = (old['exit_price'] - old['entry_price']) / (old['entry_price'] - old['stop_loss_price'])
        hit_target = old['outcome'] == 'target_first'
        payoff = upside if hit_target else min(upside, units * risk)
        daily[old['source_day']].append((payoff, hit_target, units))
    if len(daily) < 3:
        return None
    # Give each entered date one vote, with ten prior dates at zero gross edge.
    denominator = len(daily) + 10
    gross = sum(mean(payoff for payoff, _, _ in group) for group in daily.values()) / denominator
    net = 100 * ((1 + gross) * (1 - cost_bps / 10_000) - 1)
    if not isfinite(net) or net <= 0:
        return None
    # Exec can reprice targets and losses at the new ask and stop, without inflating timeout gains.
    target_weight = loss_units = gain_pct = 0.0
    for group in daily.values():
        weight = 1 / (len(group) * denominator)
        for payoff, hit_target, units in group:
            if hit_target:
                target_weight += weight
            elif units < 0:
                loss_units -= weight * units
            else:
                gain_pct += weight * payoff * 100
    return {
        'net_pct': net,
        'target_weight': target_weight,
        'loss_units': loss_units,
        'gain_pct': gain_pct,
        'cost_bps': cost_bps,
        'source_dates': len(daily),
        'snapshot_id': row['source_snapshot_id'],
        'symbol': row['symbol'],
        'score': score,
        'trigger': trigger,
        'stop': stop,
        'target': target,
        'chase_limit': row['chase_limit_price'],
        'holding_sessions': 5,
        'entry_session': row['entry_session'],
        'source_day': row['source_day'],
        'source_created_at': row['source_created_at'],
        'history_start': start,
    }


def load_signal_edges(*, as_of: datetime, target_trade_date: date) -> dict[int, dict]:
    """Return positive conditional payoffs keyed by the exact original WAIT decision."""
    configured = finite_float(settings.signal_decider_next_open_non_spread_round_trip_cost_bps)
    if configured is None or not 0 <= configured < 10_000:
        return {}
    scores: dict[int, float | None] = {}
    bars: dict[tuple[str, str], Any] = {}

    def capture(**kwargs):
        data = _load_inputs(**kwargs)
        snapshots = [s for s in data['snapshots'] if s.agent_name == 'signal-decider']
        for snapshot in snapshots:
            payload = snapshot.response_payload
            scores[snapshot.id] = (
                finite_float(payload.get('confidence_score_10')) if isinstance(payload, dict) else None
            )
        bars.update(((b.symbol, b.trade_date.isoformat()), b) for b in data['bars'])
        return {'snapshots': snapshots, 'bars': data['bars']}

    result = load_entry_expectancy_observations(as_of=as_of, lookback_days=60, loader=capture)
    if not result['population_complete']:
        return {}
    history = [
        row
        for row in result['observations']
        if row['decision_agent_name'] == 'signal-decider' and row['holding_horizon_sessions'] == 5
    ]
    edges = {}
    for row in history:
        if row['entry_session'] != target_trade_date.isoformat():
            continue
        edge = _edge(row, history, scores, bars, max(configured, _COST_FLOOR_BPS), result['audit']['source_start'])
        if edge is not None:
            edges[row['source_snapshot_id']] = edge
    return edges
