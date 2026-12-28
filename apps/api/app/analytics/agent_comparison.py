"""Matched paper comparisons on stored, point-in-time KRX stock snapshots only."""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from functools import lru_cache
from itertools import groupby
from math import isfinite
from typing import TypeGuard

from app.analytics.numeric_costs import BUY_COMMISSION_PCT, PaperCosts
from app.market.session import KRX_EXCHANGE_CALENDAR as KRX
from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN

_DEFAULT_COSTS = PaperCosts()
HORIZONS = {'short-term-decider': (3,), 'signal-decider': (5, 20, 60)}
MAX_DELAY = timedelta(seconds=3)


@lru_cache(maxsize=512)
def sessions_for(session: date, horizon: int) -> tuple[date, ...]:
    """Count the entry date as trading day one."""
    if type(session) is not date or type(horizon) is not int or horizon <= 0:
        raise ValueError('Expected entry session and positive horizon')
    return tuple(day.date() for day in KRX.sessions_window(session.isoformat(), horizon))


@lru_cache(maxsize=512)
def entry_window(session: date) -> tuple[datetime, datetime]:
    opened = KRX.session_open(session.isoformat()).to_pydatetime()
    return opened + timedelta(minutes=5), opened + timedelta(minutes=10)


@lru_cache(maxsize=512)
def mark_window(session: date) -> tuple[datetime, datetime]:
    closed = KRX.session_close(session.isoformat()).to_pydatetime()
    return closed - timedelta(minutes=20), closed - timedelta(minutes=10)


@dataclass(frozen=True)
class Book:
    as_of: datetime
    received: datetime
    bid: int
    ask: int
    bid_size: int
    ask_size: int
    symbol: str | None = None


@dataclass(frozen=True)
class Candidate:
    """All signals are higher-is-better. decision_at is the latest input availability."""
    symbol: str
    session: date
    decision_at: datetime
    numeric: float
    eod: float | None
    technical: float | None
    fundamental: float | None
    decider: float | None
    entry: Book | None
    marks: tuple[Book | None, ...]


# Leave summaries out only where the downstream decider is absent.
_ARMS = {
    'EQ': '', 'N': 'N', 'NE': 'NE', 'NT': 'NT', 'NF': 'NF', 'NS': 'NETF',
    'NS-E': 'NTF', 'NS-T': 'NEF', 'NS-F': 'NET', 'D': 'D', 'ND': 'ND', 'NSD': 'NETFD',
}
_FIELDS = {'N': 'numeric', 'E': 'eod', 'T': 'technical', 'F': 'fundamental', 'D': 'decider'}


def _weights(rows: list[Candidate], missing: Counter) -> tuple[dict[str, dict[str, float]], set[str]]:
    ranks: dict[str, dict[str, float]] = {}
    for code, name in _FIELDS.items():
        values = {r.symbol: getattr(r, name) for r in rows}
        known = sorted(v for v in values.values() if v is not None)
        if len(known) < len(rows):
            missing[name] += len(rows) - len(known)
        # A constant or absent factor must not silently pull a comparison back toward equal weight.
        if len(known) < 2 or known[0] == known[-1]:
            continue
        ranks[code] = {
            symbol: 0.5 if v is None else
            (bisect_left(known, v) + bisect_right(known, v) - 1) / (2 * (len(known) - 1))
            for symbol, v in values.items()
        }
    active = {arm: [c for c in keys if c in ranks] for arm, keys in _ARMS.items()}
    # Half to one and a half equal slots. Average ties and neutral missing values preserve gross budget.
    return {
        r.symbol: {
            arm: (0.5 + sum(ranks[k][r.symbol] for k in keys) / len(keys) if keys else 1) / len(rows)
            for arm, keys in active.items()
        } for r in rows
    }, {_FIELDS[k] for k in ranks}


def _aware(t: datetime) -> bool:
    return isinstance(t, datetime) and t.utcoffset() is not None


def _on_tick(price: int) -> bool:
    tier = bisect_right((2_000, 5_000, 20_000, 50_000, 200_000, 500_000), price)
    return price % (1, 5, 10, 50, 100, 500, 1000)[tier] == 0


def valid_book(book: Book | None, symbol: str, window: tuple[datetime, datetime]) -> TypeGuard[Book]:
    start, end = window
    return (
        book is not None
        and book.symbol in (None, symbol)
        and _aware(book.as_of) and _aware(book.received)
        and start <= book.as_of <= book.received < end
        and book.received - book.as_of <= MAX_DELAY
        and all(type(n) is int and n > 0 for n in (book.bid, book.ask, book.ask_size, book.bid_size))
        and book.bid < book.ask and _on_tick(book.bid) and _on_tick(book.ask)
    )


def _available(group: Iterable[Candidate], opened: datetime, excluded: Counter) -> list[Candidate]:
    seen = set()
    rows = []
    for row in group:
        if not KRX_SHORT_CODE_PATTERN.fullmatch(row.symbol) or row.symbol in seen:
            raise ValueError('Expected one preselected decision per KRX symbol per session')
        seen.add(row.symbol)
        if not _aware(row.decision_at) or row.decision_at >= opened:
            excluded['unavailable_decision'] += 1
        elif row.numeric is None or any(
            v is not None and (type(v) not in (float, int) or not isfinite(v))
            for v in (row.numeric, row.eod, row.technical, row.fundamental, row.decider)
        ):
            excluded['invalid_signal'] += 1
        else:
            rows.append(row)
    return rows


def compare(
    rows: Iterable[Candidate], *, role: str, horizon: int, as_of: datetime,
    capital_krw: int = 10_000_000, costs: PaperCosts = _DEFAULT_COSTS,
) -> dict:
    """Compare identical books on independent non-overlapping windows, never placing orders."""
    if type(horizon) is not int or horizon not in HORIZONS.get(role, ()):
        raise ValueError('Unsupported decider horizon')
    if type(capital_krw) is not int or capital_krw <= 0 or not _aware(as_of):
        raise ValueError('Expected positive KRW capital and a timezone-aware cutoff')
    costs = PaperCosts.restore(costs.describe())
    pay = (1 + costs.buy_slippage_bps / 10_000) * (1 + BUY_COMMISSION_PCT / 100)
    take = pay * costs.multiplier()
    paths = {arm: [float(capital_krw)] for arm in _ARMS}
    excluded: Counter = Counter()
    pending = []
    reserved_through = date.min
    missing: Counter = Counter()
    variation: Counter = Counter(dict.fromkeys(_FIELDS.values(), 0))
    fills: list[dict] = []
    completed = 0
    ordered = sorted(rows, key=lambda r: (r.session, r.symbol))
    for session, group in groupby(ordered, key=lambda r: r.session):
        opened = KRX.session_open(session.isoformat()).to_pydatetime()
        cohort = _available(group, min(opened, as_of), excluded)
        if not cohort:
            continue
        if session <= reserved_through:
            excluded['overlap'] += len(cohort)
            continue
        days = sessions_for(session, horizon)
        # Reserve the window before observing any outcomes, including incomplete ones.
        reserved_through = days[-1]
        if as_of < KRX.session_close(days[-1].isoformat()).to_pydatetime():
            pending.append({'session': str(session), 'reason': 'immature', 'rows': len(cohort)})
            continue
        weights, varying = _weights(cohort, missing)
        eligible: list[tuple[Candidate, Book, dict[str, int]]] = []
        budget = min(values[-1] for values in paths.values()) * 0.9
        for row in cohort:
            entry = row.entry
            if not valid_book(entry, row.symbol, entry_window(session)):
                excluded['invalid_entry'] += 1
                continue
            paid = entry.ask * pay
            qty = {k: min(entry.ask_size, int(budget * w / paid)) for k, w in weights[row.symbol].items()}
            if min(qty.values()) < 1:
                excluded['unaffordable'] += 1
                continue
            eligible.append((row, entry, qty))

        # Outcomes cannot change sizing or the set of eligible entries.
        delta = {arm: [0.0] * horizon for arm in _ARMS}
        matched: list[dict] = []
        for row, buy, qty in eligible:
            marks = [book for day, book in zip(days, row.marks) if valid_book(book, row.symbol, mark_window(day))]
            if len(row.marks) != horizon or len(marks) != horizon:
                pending.append({'session': str(session), 'reason': 'incomplete_marks', 'rows': len(eligible)})
                break
            if marks[-1].bid_size < max(qty.values()):
                pending.append({'session': str(session), 'reason': 'exit_depth', 'rows': len(eligible)})
                break
            for index, book in enumerate(marks):
                for arm in _ARMS:
                    delta[arm][index] += qty[arm] * (book.bid * take - buy.ask * pay)
            matched.append({
                'symbol': row.symbol, 'session': str(session), 'quantities': qty,
                'entry_price': buy.ask, 'entry_at': buy.received.isoformat(),
                'exit_price': marks[-1].bid, 'exit_at': marks[-1].received.isoformat(),
            })
        if not matched or len(matched) != len(eligible):
            continue
        variation.update(varying)
        fills.extend(matched)
        for arm, path in paths.items():
            opening = path[-1]
            path.extend(opening + change for change in delta[arm])
        completed += 1

    arms = {}
    for arm, path in paths.items():
        peak = path[0]
        drawdown = 0.0
        for equity in path:
            peak = max(peak, equity)
            drawdown = min(drawdown, equity / peak - 1)
        arms[arm] = {
            'trades': len(fills),
            'net_equity_krw': path[-1] if completed else None,
            'return_pct': 100 * (path[-1] / capital_krw - 1) if completed else None,
            'mdd_pct': 100 * drawdown if completed else None,
            'excess_vs_numeric_pp': 100 * (path[-1] - paths['N'][-1]) / capital_krw if completed else None,
        }
    return {
        'role': role, 'horizon': horizon, 'as_of': as_of.isoformat(), 'capital_krw': capital_krw,
        'costs': costs.describe(), 'arms': arms, 'missing': dict(missing), 'pending': pending,
        'excluded': dict(excluded), 'fills': fills, 'completed_cohorts': completed, 'causal': False,
        'varying_cohorts': dict(variation),
        'interpretation': (
            'Fully observed cohorts only. The decider already saw summaries. Marks are net best bids. '
            'Price returns exclude corporate actions and distributions. Verify them before drawing conclusions.'
        ),
    }
