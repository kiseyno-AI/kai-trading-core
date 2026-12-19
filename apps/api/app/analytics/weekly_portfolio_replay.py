"""Offline sensitivity analysis on closed WAIT simulations only."""

from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, DecimalException

from app.agent_context.model_identity import DECIDER_ROLES
from app.analytics.monitor_learning import _number
from app.market.clock import KST
from app.market.session import KRX_EXCHANGE_CALENDAR
from app.market.symbol_codes import is_canonical_krx_short_code

_HINDSIGHT = 'hindsight_winners_only'
_ALL = 'all_eligible'


@dataclass(frozen=True)
class _Quote:
    as_of: datetime
    received: datetime
    size: int


def _quote(event: dict) -> _Quote:
    moment = datetime.fromisoformat(event['price_as_of'])
    received = datetime.fromisoformat(event['price_received_at'])
    if (moment.tzinfo is None or received.tzinfo is None
            or not timedelta(0) <= received - moment <= timedelta(seconds=30)):
        raise ValueError('invalid quote time')
    session = moment.astimezone(KST).date().isoformat()
    if not (KRX_EXCHANGE_CALENDAR.session_open(session) <= moment
            and received <= KRX_EXCHANGE_CALENDAR.session_close(session)):
        raise ValueError('outside observed session')
    return _Quote(moment, received, event['size'])


@dataclass(frozen=True)
class _Trip:
    key: int
    role: str
    score: Decimal | None
    symbol: str
    quantity: int
    ask: _Quote
    bid: _Quote
    debit: Decimal
    net: Decimal


def _validate_parameters(week_start: date, score_field: str) -> None:
    if (type(week_start) is not date or week_start.weekday() != 0
            or score_field not in ('confidence_score_10', 'entry_score_10', 'shadow_score_10')):
        raise ValueError('expected a supported score field and Monday week_start')


def _matches_price_rules(row: dict, buy: Decimal, sell: Decimal) -> bool:
    trigger, chase = _number(row.get('trigger_price')), _number(row.get('chase_limit_price'))
    stop, target = _number(row.get('stop_loss_price')), _number(row.get('target_price'))
    if trigger is None or chase is None or stop is None or target is None:
        return False
    if not (0 < stop < trigger < target and stop < buy < target and buy <= chase):
        return False
    direction = row.get('buy_direction')
    if not ((direction == 'at_or_above' and buy >= trigger) or (direction == 'at_or_below' and buy <= trigger)):
        return False
    reason = 'target' if sell >= target else 'stop' if sell <= stop else None
    return reason is not None and row.get('exit_status') == reason and row['status'] == f'{reason}_exited'


def _trip(row: dict, week_start: date, score_field: str, extra_cost_bps: int = 0) -> _Trip | str:
    key, role, symbol = row.get('decision_snapshot_id'), row.get('decision_agent_name'), row.get('symbol')
    if (type(key) is not int or key <= 0 or not isinstance(role, str) or role not in DECIDER_ROLES
            or not is_canonical_krx_short_code(symbol)):
        return 'invalid_identity'
    week_end = week_start + timedelta(days=4)
    try:
        enrolled = date.fromisoformat(row.get('market_date', ''))
    except (TypeError, ValueError):
        return 'invalid_time'
    if row['market_date'] != enrolled.isoformat():
        return 'invalid_time'
    if not week_start <= enrolled <= week_end:
        return 'outside_cohort'
    if row.get('coverage') != 'complete' or row.get('retrospective'):
        return 'incomplete_path'
    if row.get('status') not in ('target_exited', 'stop_exited'):
        return 'not_closed'
    entry, exit_quote = row.get('entry'), row.get('exit')
    if not isinstance(entry, dict) or not isinstance(exit_quote, dict):
        return 'unverified_liquidity'
    for event, side in ((entry, 'ask'), (exit_quote, 'bid')):
        if (event.get('kind') != side or event.get('liquidity_verified') is not True
                or event.get('execution_model') != f'top_{side}_simulation'):
            return 'unverified_liquidity'
        if type(event.get('size')) is not int or event['size'] <= 0:
            return 'invalid_quantity'
    try:
        ask, bid = _quote(entry), _quote(exit_quote)
        started = datetime.fromisoformat(row['tracking_started_at'])
        if (enrolled != ask.as_of.astimezone(KST).date()
                or bid.as_of.astimezone(KST).date() > week_end or not started <= ask.as_of < bid.as_of
                or ask.received > bid.as_of or ask.received >= bid.received):
            return 'invalid_time'
    except (KeyError, ValueError, TypeError, OverflowError):
        return 'invalid_time'

    quantity, requested = _number(row.get('filled_quantity')), _number(row.get('quantity'))
    if (quantity is None or requested is None or quantity <= 0 or quantity != quantity.to_integral_value()
            or requested != requested.to_integral_value() or quantity != min(requested, ask.size) or quantity > bid.size
            or _number(entry.get('requested_quantity')) != requested
            or _number(entry.get('quantity')) != quantity or _number(exit_quote.get('quantity')) != quantity):
        return 'invalid_quantity'
    buy, sell = _number(entry.get('price')), _number(exit_quote.get('price'))
    bps = _number(row.get('round_trip_cost_bps'))
    if (buy is None or sell is None or min(buy, sell) <= 0 or bps is None or not 0 <= bps < 20000
            or _number(entry.get('round_trip_cost_bps')) != bps):
        return 'unverified_net_pnl'
    try:
        gross = (sell - buy) * quantity
        cost = (buy + sell) * quantity * bps / 20000
        net = gross - cost
        debit = buy * quantity * (1 + bps / 20000)
    except DecimalException:
        return 'unverified_net_pnl'
    if (net != _number(row.get('realized_net_pnl_krw')) or gross != _number(row.get('realized_gross_pnl_krw'))
            or cost != _number(row.get('cost_krw'))):
        return 'unverified_net_pnl'
    if extra_cost_bps:
        if bps + extra_cost_bps >= 20000:
            return 'invalid_stressed_cost'
        debit += buy * quantity * extra_cost_bps / 20000
        net -= (buy + sell) * quantity * extra_cost_bps / 20000
    if not _matches_price_rules(row, buy, sell):
        return 'invalid_price_path'
    score = _number(row.get(score_field))
    if score is not None and not 0 <= score <= 10:
        score = None
    if score_field == 'confidence_score_10' and score != _number(entry.get(score_field)):
        score = None
    return _Trip(key, role, score, str(symbol).strip(), int(quantity), ask, bid, debit, net)


def exclusion_reason(row: dict, *, week_start: date, score_field: str = 'confidence_score_10') -> str | None:
    """An unknown score still permits a verified round trip in unscored diagnostics."""
    _validate_parameters(week_start, score_field)
    result = _trip(row, week_start, score_field)
    if isinstance(result, str):
        return result
    return 'unknown_score' if result.score is None else None


def _scenario(trips: list[_Trip], scenario: str, baseline: Decimal, challenger: Decimal, cash: int) -> dict:
    events = []
    blocked: Counter[str] = Counter()
    for trip in trips:
        threshold = challenger if scenario == trip.role else baseline
        if scenario == _HINDSIGHT:
            if trip.net <= 0:
                blocked['non_winner'] += 1
                continue
        elif scenario != _ALL:
            if trip.score is None:
                blocked['unknown_score'] += 1
                continue
            if trip.score < threshold:
                blocked['below_score'] += 1
                continue
        # Entries precede exits at equal receipt times so proceeds cannot fund simultaneous buys.
        events.append((trip.ask.received, False, trip.key, trip))
        events.append((trip.bid.received, True, trip.key, trip))

    balance = Decimal(cash)
    held: set[int] = set()
    consumed: Counter[tuple[str, bool, datetime]] = Counter()
    executed = 0
    for _, is_exit, key, trip in sorted(events):
        if is_exit and key not in held:
            continue
        quote = trip.bid if is_exit else trip.ask
        book = (trip.symbol, is_exit, quote.as_of)
        if consumed[book] + trip.quantity > quote.size:
            blocked['shared_bid_depth' if is_exit else 'shared_ask_depth'] += 1
            continue
        if is_exit:
            balance += trip.debit + trip.net
            held.remove(key)
            executed += 1
        else:
            if trip.debit > balance:
                blocked['cash'] += 1
                continue
            balance -= trip.debit
            held.add(key)
        consumed[book] += trip.quantity
    priced = len(trips) > blocked['unknown_score'] and not held
    return {
        'executed_count': executed,
        'unresolved_count': len(held),
        'net_return_pct': round(float((balance - cash) / cash * 100), 6) if priced else None,
        'blocked_counts': dict(blocked),
    }


def replay_week(
    paper_trades: list[dict], *, week_start: date, starting_cash_krw: int,
    baseline_min_score: float = 6.0, score_field: str = 'confidence_score_10',
) -> dict:
    """Compare the same closed cohort, changing one role's score floor at a time."""
    _validate_parameters(week_start, score_field)
    baseline = _number(baseline_min_score)
    if baseline is None or not 0 <= baseline <= 10:
        raise ValueError('expected a finite score floor between 0 and 10')
    if type(starting_cash_krw) is not int or starting_cash_krw <= 0:
        raise ValueError('expected positive whole simulated starting cash in KRW')
    challenger = max(Decimal(0), baseline - Decimal('0.5'))
    ids = Counter(row['decision_snapshot_id'] for row in paper_trades if type(row.get('decision_snapshot_id')) is int)
    trips = []
    excluded: Counter[str] = Counter()
    for row in paper_trades:
        result = _trip(row, week_start, score_field)
        if isinstance(result, str):
            excluded[result] += 1
        elif ids[result.key] > 1:
            excluded['duplicate_decision'] += 1
        else:
            trips.append(result)
    return {
        'promotion_allowed': False,
        'basis': 'closed_only_ask_bid_simulation',
        'limitations': [
            'Closed-only selection bias: unresolved trades may have consumed cash or exited at losses.',
            'Flat start, no prior commitments, immediate proceeds after observed exits, displayed size only.',
            'No account, order queue, impact or execution risk gates are simulated.',
            'Winners-only uses hindsight. It is neither a tradable rule nor a maximum.',
        ],
        'baseline_min_score': float(baseline),
        'challenger_min_score': float(challenger),
        'score_field': score_field,
        'eligible_count': len(trips),
        'excluded_counts': dict(excluded),
        'scenarios': {
            name: _scenario(trips, name, baseline, challenger, starting_cash_krw)
            for name in ('baseline', *sorted(DECIDER_ROLES), _ALL, _HINDSIGHT)
        },
    }


def replay_exclusion(
    paper_trades: list[dict], *, excluded_ids: set[int], week_start: date,
    starting_cash_krw: int, extra_cost_bps: int,
) -> dict:
    """Compare a fixed closed cohort with and without the proposed exclusions."""
    _validate_parameters(week_start, 'confidence_score_10')
    if (type(starting_cash_krw) is not int or starting_cash_krw <= 0
            or type(extra_cost_bps) is not int or not 0 < extra_cost_bps < 20000):
        raise ValueError('expected positive whole cash and stress in bps')
    if (not isinstance(paper_trades, list) or not paper_trades
            or not all(isinstance(row, dict) for row in paper_trades)
            or not isinstance(excluded_ids, set) or any(type(key) is not int for key in excluded_ids)):
        raise ValueError('expected a non-empty cohort and a set of decision IDs')

    def run(trips: list[_Trip]) -> float:
        if not trips:
            return 0.0
        result = _scenario(trips, _ALL, Decimal(0), Decimal(0), starting_cash_krw)
        if result['executed_count'] != len(trips) or _number(result['net_return_pct']) is None:
            raise ValueError('incomplete paired replay')
        return result['net_return_pct']

    returns = {}
    for prefix, extra in (('', 0), ('stress_', extra_cost_bps)):
        trips = []
        for row in paper_trades:
            trip = _trip(row, week_start, 'confidence_score_10', extra)
            if isinstance(trip, str):
                raise ValueError(trip)
            trips.append(trip)
        ids = {trip.key for trip in trips}
        if len(ids) != len(trips) or not excluded_ids <= ids:
            raise ValueError('duplicate or unknown decision ID')
        returns[prefix + 'baseline_pct'] = run(trips)
        returns[prefix + 'candidate_pct'] = run([t for t in trips if t.key not in excluded_ids])
    return returns
