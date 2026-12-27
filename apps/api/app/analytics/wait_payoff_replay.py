"""Read-only KRX WAIT research. No plan writes, model calls or order authority."""

import argparse
import json
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from statistics import mean

from app.analytics.numeric_costs import (
    ADDITIONAL_STRESS_BPS,
    BUY_COMMISSION_PCT,
    PaperCosts,
)
from app.analytics.weekly_portfolio_replay import _quote
from app.market.clock import KST
from app.market.session import KRX_EXCHANGE_CALENDAR
from app.orders.entry_expectancy import estimate_entry_expectancy
from app.orders.entry_expectancy_observations import (
    _load_inputs,
    _usable_bar,
    load_entry_expectancy_observations,
)

_COSTS = PaperCosts()
_EXITS = ('target_first', 'stop_first', 'timeout')


def calibration(rows):
    """Descriptive results on fully matured entries. Never feed these full-period figures to the policy."""
    by_score = defaultdict(list)
    for row in rows:
        if row['outcome'] in _EXITS:
            by_score[str(int(row['score']))].append(row)
    result = {}
    for band, entries in sorted(by_score.items()):
        counts = Counter(r['outcome'] for r in entries)
        returns = [100 * (r['exit_price'] / r['entry_price'] * _COSTS.multiplier() - 1) for r in entries]
        result[band] = {
            'entries': len(entries),
            'mean_score': mean(r['score'] for r in entries),
            **{label: counts[label] for label in _EXITS},
            'net_wins': sum(value > 0 for value in returns),
            'net_pct': mean(returns),
        }
    return result


def _worst_entry(row):
    trigger, limit = row['trigger_price'], row['chase_limit_price']
    if row['buy_direction'] not in ('at_or_above', 'at_or_below') or not (
        0 < row['stop_loss_price'] < trigger <= limit < row['target_price']
    ):
        raise ValueError('unsupported WAIT levels')
    return trigger if row['buy_direction'] == 'at_or_below' else limit


def break_even(row):
    """Target-first probability required under the two-exit assumption. Above one means impossible."""
    stop = row['stop_loss_price']
    return (_worst_entry(row) / _COSTS.multiplier() - stop) / (row['target_price'] - stop)


def forecast(row, history):
    """Match role, holding window, pre-entry score band and comparable geometry at decision time."""
    cutoff = datetime.fromisoformat(row['source_created_at'])
    score = row['score']
    if not 0 <= score <= 10 or not cutoff < datetime.fromisoformat(row['entry_session_open_at']):
        raise ValueError('invalid score or late publication')
    comparable = [
        old
        for old in history
        if old['decision_agent_name'] == row['decision_agent_name']
        and old['holding_horizon_sessions'] == row['holding_horizon_sessions']
        and int(old['score']) == int(score)
        and old['source_day'] < row['source_day']
        and datetime.fromisoformat(old['horizon_end_at']) <= cutoff
    ]
    base = {'break_even': break_even(row), 'raw_positive': score / 10 > break_even(row)}
    # Reject an incompletely published cohort before inspecting even the historical fill geometry.
    if any(
        not old.get('outcome_known_at')
        or datetime.fromisoformat(old['outcome_known_at']) > cutoff
        or old['outcome'] == 'censored'
        for old in comparable
    ):
        return {**base, 'band_net_pct': None, 'dates': None, 'net_pct': None, 'reasons': ['unavailable_at_decision']}
    # Supply contractual prices only, even when replay already knows the actual simulated entry.
    estimate = estimate_entry_expectancy(
        row | {'entry_price': _worst_entry(row)},
        comparable,
        as_of=cutoff,
        population_complete=True,
        round_trip_cost_bps=0,
    )
    gross = estimate['expected_net_return_pct']
    # The estimator returns a gross percentage with zero bps. Apply the two-sided costs once.
    net = None if gross is None else (100 + gross) * _COSTS.multiplier() - 100
    return {
        **base,
        'band_net_pct': _band_expectancy(row, comparable),
        'dates': estimate['evidence']['source_dates'],
        'net_pct': net,
        'reasons': estimate['reasons'],
    }


def _band_expectancy(row, comparable):
    """Diagnostic without geometry matching. Apply earlier outcomes to the proposed payoff.

    Each date contributes one mean regardless of candidate count. Shrink toward zero gross
    edge with ten neutral dates. Three dates suffice to explore, never to authorize orders.
    """
    price = _worst_entry(row)
    upside = row['target_price'] / price - 1
    risk = 1 - row['stop_loss_price'] / price
    daily = defaultdict(list)
    for old in comparable:
        if old['outcome'] == 'not_entered':
            continue
        if old['outcome'] not in _EXITS:
            raise ValueError('unsupported outcome')
        # Carry through realized losses beyond the stop. Scale timeouts in stop-risk units.
        units = (old['exit_price'] - old['entry_price']) / (old['entry_price'] - old['stop_loss_price'])
        payoff = upside if old['outcome'] == 'target_first' else min(upside, units * risk)
        daily[old['source_day']].append(payoff)
    if len(daily) < 3:
        return None
    gross = sum(mean(group) for group in daily.values()) / (len(daily) + 10)
    return 100 * ((1 + gross) * _COSTS.multiplier() - 1)


def entry_price(row, bar):
    """Conservative daily proxy for the original one-session trigger. No proof of a fill."""
    opened, high, low, _ = bar
    trigger = row['trigger_price']
    limit = _worst_entry(row)
    if low > limit:
        return None
    if row['buy_direction'] == 'at_or_above':
        return min(limit, max(trigger, opened)) if high >= trigger else None
    return min(opened, trigger) if opened > row['stop_loss_price'] else None


def exit_price(row, bar, entry, day):
    """Apply the stored replay's stop-first ambiguity rule and adverse overnight gaps."""
    opened, high, low, close = bar
    stop, target = row['stop_loss_price'], row['target_price']
    later = day > row['entry_session']
    if later and opened >= target:
        # The opening print resolves the order. Do not credit improvement on the limit.
        return target, 'target_first'
    if low <= stop:
        return (min(opened, stop) if later else stop), 'stop_first'
    if high >= target and (later or opened <= entry or close >= target):
        return target, 'target_first'
    if day == row['horizon_end_at'][:10]:
        return close, 'timeout'
    return None


@dataclass(frozen=True)
class QuoteEntry:
    price: float
    quantity: int
    same_day_exit: tuple[float, str] | None = None
    ask_size: int | None = None
    bid_size: int | None = None
    exit_bids: tuple[tuple[int, float, str], ...] = ()

    def exit_for(self, quantity):
        """Use the first sufficient bid for the holding actually funded."""
        for size, price, reason in self.exit_bids:
            if size >= quantity:
                return price, reason
        return self.same_day_exit if quantity <= (self.bid_size or self.quantity) else None


def observed_exit(row, prices, entry, day, quote, qty, *, adverse=False):
    """Resolve a first exit and flag an entry-day extreme that may predate the ask."""
    if quote is not None and day == row['entry_session']:
        timed = quote.exit_for(qty)
        if timed:
            return timed, False
        _, high, low, close = prices
        if close <= row['stop_loss_price']:
            return (close, 'stop_first'), False
        if low <= row['stop_loss_price'] or high >= row['target_price']:
            if adverse and low <= row['stop_loss_price']:
                return (row['stop_loss_price'], 'stop_first'), True
            return exit_price(row, (close,) * 4, entry, day), True
    return exit_price(row, prices, entry, day), False


def portfolio(
    accepted,
    sessions,
    bars,
    *,
    stress=False,
    asks=None,
    adverse=False,
    displayed=False,
    fill_ids=None,
    quote_stage='observed',
    pricing=None,
    size_weights=None,
    reference_stops=None,
    original_exits=False,
    funded_ids=None,
):
    """One role per account. Reserve cash and stop risk before learning who actually enters."""
    if quote_stage not in ('price', 'quantity', 'observed'):
        raise ValueError('invalid quote stage')
    if pricing is not None and (asks is None or quote_stage != 'observed'):
        raise ValueError('pricing requires observed entries')
    extra = ADDITIONAL_STRESS_BPS if stress else 0
    paid = (1 + (_COSTS.buy_slippage_bps + extra) / 10000) * (1 + BUY_COMMISSION_PCT / 100)
    received = paid * _COSTS.multiplier(extra)
    if reference_stops is not None and (
        asks is None or quote_stage != 'observed' or pricing is not None or size_weights is not None
    ):
        raise ValueError('stop comparison requires plain observed entries')
    if original_exits and reference_stops is None:
        raise ValueError('original exits need reference stops')
    max_fraction = 0.0
    initial = cash = nav = peak = 10_000_000.0
    drawdown = 0.0
    holdings: dict[str, tuple[dict, float, int]] = {}
    counts: Counter[str] = Counter()
    by_day = defaultdict(list)
    for row in accepted:
        by_day[row['entry_session']].append(row)

    def bar(symbol, day):
        if (symbol, day) not in bars:
            raise ValueError(f'missing daily mark for {symbol} on {day}')
        return bars[symbol, day]

    for day in sessions:
        new = [r for r in by_day[day] if r['symbol'] not in holdings]
        reserved = sum(
            max(
                entry * paid - r['stop_loss_price'] * received,
                float(pricing[r['source_snapshot_id']].unit_risk) if pricing is not None else 0,
            )
            * qty
            for r, entry, qty in holdings.values()
        )
        per_order = min(nav * 0.10, cash / max(1, len(new)))
        risk = max(0, nav * 0.015 - reserved) / max(1, len(new))
        for row in new:
            symbol = row['symbol']
            plan = pricing[row['source_snapshot_id']] if pricing is not None else None
            ceiling = plan.cap if plan is not None else _worst_entry(row)
            if not ceiling:
                continue
            cap = ceiling * paid
            sizing_stop = (
                row['stop_loss_price'] if reference_stops is None else reference_stops[row['source_snapshot_id']]
            )
            if reference_stops is not None and not 0 < row['stop_loss_price'] <= sizing_stop < ceiling:
                raise ValueError('invalid reference stop')
            qty = int(min(per_order / cap, risk / (cap - sizing_stop * received)))
            if plan is not None:
                qty = min(qty, plan.quantity(cash=per_order, risk=risk))
            if size_weights is not None:
                fraction = size_weights.get(row['source_snapshot_id'], 1)
                if not 0 <= fraction <= 1:
                    raise ValueError('paper sizing cannot expand a reservation')
                qty = int(qty * fraction)
            # Attribution filters are known only after sizing. Never redistribute missed reservations.
            if qty <= 0 or (fill_ids is not None and row['source_snapshot_id'] not in fill_ids):
                continue
            if asks is None:
                entry = entry_price(row, bar(symbol, day))
                if entry is None:
                    continue
            else:
                quote = asks.get(row['source_snapshot_id'])
                if not quote:
                    counts['without_ask'] += 1
                    continue
                entry = quote.price
                if plan is not None and not plan.stop < entry <= ceiling:
                    raise ValueError('fill outside pricing plan')
                if quote_stage != 'price':
                    qty = min(qty, quote.ask_size if displayed and quote.ask_size else quote.quantity)
            if reference_stops is not None:
                # Compare to what could have been funded at this same book, including limited depth.
                if not sizing_stop < entry <= ceiling:
                    raise ValueError('invalid reference ask')
                original = qty
                stop = row['stop_loss_price']
                baseline_loss = qty * (entry * paid - sizing_stop * received)
                unit_loss = entry * paid - stop * received
                if stop < sizing_stop:
                    qty = int(min(baseline_loss / unit_loss, risk / (cap - stop * received)))
                if not qty:
                    counts['zero_after_resize'] += 1
                    continue
                if qty > original or qty * unit_loss > min(baseline_loss, risk) + 1e-6:
                    raise ValueError('stop risk increased')
                max_fraction = max(max_fraction, qty * unit_loss / baseline_loss)
                counts['downsized'] += int(qty < original)
            if original_exits:
                row = row | {'stop_loss_price': sizing_stop}
            if funded_ids is not None:
                funded_ids.add(row['source_snapshot_id'])
            holdings[symbol] = (row, entry, qty)
            counts['entries'] += 1
            cash -= entry * paid * qty
        if cash < -1e-6:
            raise ValueError('cash overdraw')
        marked = 0
        for symbol, (row, entry, qty) in list(holdings.items()):
            prices = bar(symbol, day)
            # Hold daily chronology fixed when isolating the effects of ask price and size.
            proxy = None
            if quote_stage != 'observed' and day == row['entry_session']:
                proxy = entry_price(row, prices)
            quote = asks[row['source_snapshot_id']] if asks is not None and quote_stage == 'observed' else None
            exit_event, ambiguous = observed_exit(
                row, prices, proxy if proxy is not None else entry, day, quote, qty, adverse=adverse
            )
            if ambiguous:
                counts['ambiguous'] += 1
            if exit_event is None:
                marked += prices[3] * received * qty
            else:
                sell, reason = exit_event
                cash += sell * received * qty
                del holdings[symbol]
                counts[reason] += 1
        nav = cash + marked
        peak = max(peak, nav)
        drawdown = max(drawdown, 1 - nav / peak)
    return {
        **{key: counts[key] for key in ('entries', *_EXITS)},
        'open': len(holdings),
        'ambiguous': counts['ambiguous'],
        'without_ask': counts['without_ask'],
        'return_pct': (nav / initial - 1) * 100,
        'max_drawdown_pct': drawdown * 100,
        **(
            {
                'risk': {
                    'max_fraction': max_fraction,
                    'downsized': counts['downsized'],
                    'zero': counts['zero_after_resize'],
                }
            }
            if reference_stops is not None
            else {}
        ),
    }


def _shares(value):
    whole, _, fraction = str(value).partition('.')
    if not whole.isdecimal() or fraction.strip('0') or int(whole) < 1:
        raise ValueError('expected positive whole shares')
    return int(whole)


def quoted_entry(row, record, bar):
    """Verify stored top-of-book simulations. Missing evidence does not establish a missed touch."""
    try:
        if (
            record['decision_snapshot_id'] != row['source_snapshot_id']
            or record['market_date'] != row['entry_session']
            or record['source_market_date'] != row['source_day']
            or any(record[key] != row[key] for key in ('symbol', 'decision_agent_name', 'buy_direction'))
            or any(
                float(record[key]) != row[key]
                for key in ('trigger_price', 'chase_limit_price', 'target_price', 'stop_loss_price')
            )
        ):
            return None
        entry = record['entry']
        ask = _quote(entry)
        price, quantity = float(entry['price']), _shares(entry['quantity'])
        requested = _shares(entry['requested_quantity'])
        started = datetime.fromisoformat(record['tracking_started_at'])
        if (
            entry['kind'] != 'ask'
            or entry['liquidity_verified'] is not True
            or entry['execution_model'] != 'top_ask_simulation'
            or ask.as_of.astimezone(KST).date().isoformat() != row['entry_session']
            or record.get('retrospective')
            or not datetime.fromisoformat(row['source_created_at']) <= started <= ask.as_of
            or type(ask.size) is not int
            or quantity != min(requested, ask.size)
            or quantity != _shares(record['filled_quantity'])
            or requested != _shares(record['quantity'])
            or not bar[2] <= price <= bar[1]
            or not row['stop_loss_price'] < price <= _worst_entry(row)
            or row['buy_direction'] == 'at_or_above'
            and price < row['trigger_price']
        ):
            return None
    except (KeyError, ValueError, TypeError, OverflowError):
        return None
    observed = QuoteEntry(price, quantity, ask_size=ask.size)
    try:
        event = record['exit']
        bid = _quote(event)
        sell = float(event['price'])
        if (
            event['kind'] == 'bid'
            and event['liquidity_verified'] is True
            and event['execution_model'] == 'top_bid_simulation'
            and record['coverage'] == 'complete'
            and type(bid.size) is int
            and bid.size >= quantity
            and _shares(event['quantity']) == quantity
            and ask.received < bid.as_of
            and bar[2] <= sell <= bar[1]
            and bid.as_of.astimezone(KST).date() == ask.as_of.astimezone(KST).date()
        ):
            if record['status'] == 'stop_exited' and sell <= row['stop_loss_price']:
                return QuoteEntry(price, quantity, (sell, 'stop_first'), ask.size, bid.size)
            if record['status'] == 'target_exited' and sell >= row['target_price']:
                return QuoteEntry(price, quantity, (sell, 'target_first'), ask.size, bid.size)
    except (KeyError, ValueError, TypeError, OverflowError):
        pass
    return observed


def compare(rows, sessions, bars, asks):
    """One rolling comparison per role. All policies see the same capital, sessions and prices."""
    if len({r['decision_agent_name'] for r in rows}) > 1:
        raise ValueError('separate roles required')
    by_policy: dict[str, list[dict]] = {'six': [], 'raw': [], 'band': [], 'matched': []}
    for row in rows:
        f = forecast(row, rows)
        if row['score'] >= 6:
            by_policy['six'].append(row)
        if f['raw_positive']:
            by_policy['raw'].append(row)
        if (f['band_net_pct'] or 0) > 0:
            by_policy['band'].append(row)
        if (f['net_pct'] or 0) > 0:
            by_policy['matched'].append(row)
    return {
        policy: {
            'future_candidates': dict(
                Counter(r['entry_session'] for r in accepted if r['entry_session'] > sessions[-1])
            ),
            'daily': portfolio(accepted, sessions, bars),
            'observed': portfolio(accepted, sessions, bars, asks=asks),
            'displayed': portfolio(accepted, sessions, bars, asks=asks, displayed=True),
            'mature': portfolio(
                [r for r in accepted if r['horizon_end_at'][:10] <= sessions[-1]], sessions, bars, asks=asks
            ),
            'adverse': portfolio(accepted, sessions, bars, asks=asks, adverse=True),
            'stress': portfolio(accepted, sessions, bars, asks=asks, stress=True),
        }
        for policy, accepted in by_policy.items()
    }


def verify_miss(row, bar, captured):
    """A suspension after a proven day-one miss cannot affect that expired entry."""
    if row.get('censored_reason') == 'missing_usable_horizon_bar' and (
        bar[2] > _worst_entry(row) or row['buy_direction'] == 'at_or_above' and bar[1] < row['trigger_price']
    ):
        known = max(datetime.fromisoformat(row['horizon_end_at']), datetime.fromisoformat(captured))
        return row | {'outcome': 'not_entered', 'outcome_known_at': known.isoformat(), 'censored_reason': None}
    return row


def load_panel(as_of: datetime, ledger: Path, lookback_days: int, *, capture_times=None):
    """Load the same dated population used by Core, independently of live allocation."""
    if as_of.utcoffset() is None:
        raise ValueError('provide a timezone-aware cutoff')
    as_of = as_of.astimezone(KST)
    source = {}

    def capture(**kwargs):
        source.update(_load_inputs(**kwargs))
        return source

    result = load_entry_expectancy_observations(as_of=as_of, lookback_days=lookback_days, loader=capture)
    if not result['population_complete'] or not result['observations'] or not ledger.is_dir():
        raise ValueError('missing population or ledger directory')
    scores = {s.id: s.response_payload['confidence_score_10'] for s in source['snapshots']}
    raw = {(b.symbol, b.trade_date.isoformat()): b for b in source['bars'] if _usable_bar(b, as_of=as_of)}
    bars = {key: (b.open_price, b.high_price, b.low_price, b.close_price) for key, b in raw.items()}
    days = KRX_EXCHANGE_CALENDAR.sessions_in_range(result['audit']['source_start'], as_of.date().isoformat())
    sessions = [str(day.date()) for day in days if KRX_EXCHANGE_CALENDAR.session_close(day) <= as_of]
    if not sessions:
        raise ValueError('no closed sessions')
    groups = defaultdict(list)
    asks = {}
    for row in result['observations']:
        uid = row['source_snapshot_id']
        score = scores[uid]
        if isinstance(score, bool) or not row.get('buy_direction') or not row.get('holding_horizon_sessions'):
            raise ValueError('unsupported WAIT evidence')
        row = row | {'score': float(score)}
        key = row['symbol'], row['entry_session']
        if key in bars:
            row = verify_miss(row, bars[key], raw[key].captured_at.isoformat())
            path = ledger / row['entry_session'] / f'{int(uid)}.json'
            if path.is_file():
                quote = quoted_entry(row, json.loads(path.read_bytes()), bars[key])
                if quote:
                    asks[uid] = quote
        groups[row['decision_agent_name']].append(row)
    if capture_times is not None:
        capture_times.update((k, bar.captured_at) for k, bar in raw.items())
    return groups, sessions, bars, asks, result['audit'], source['snapshots']


def replay(as_of: datetime, ledger: Path, lookback_days: int):
    groups, sessions, bars, asks, audit, _ = load_panel(as_of, ledger, lookback_days)
    return {
        'start': sessions[0],
        'through': sessions[-1],
        'costs': _COSTS.describe(),
        'eligible_ask_records': len(asks),
        'late_exclusions': audit['late_publication_excluded_count'],
        'roles': {
            role: {
                'candidates': len(rows),
                'outcomes': dict(Counter(r['outcome'] for r in rows)),
                'calibration': calibration(rows),
                'policies': compare(rows, sessions, bars, asks),
            }
            for role, rows in groups.items()
        },
    }


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--as-of', type=datetime.fromisoformat, required=True)
    parser.add_argument('--ledger', type=Path, required=True)
    parser.add_argument('--lookback-days', type=int, default=180)
    args = parser.parse_args()
    print(json.dumps(replay(args.as_of, args.ledger, args.lookback_days), allow_nan=False))
