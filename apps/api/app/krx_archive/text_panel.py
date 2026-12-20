"""Time-bounded event aggregation shared by offline replay and shadow reports."""
from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

from .text_events import classify_event, normalize_title

KST = ZoneInfo('Asia/Seoul')


@dataclass(frozen=True, slots=True)
class Observation:
    symbol: str
    title: str
    known: datetime
    identity: str


@dataclass(slots=True)
class Evidence:
    count: int = 0
    risk: float = 0.0
    direction: float = 0.0
    kinds: set[str] = field(default_factory=set)

    def vector(self):
        return (min(1., self.count / 5), self.risk, self.direction / self.count,
                float('contract' in self.kinds), float('financing' in self.kinds),
                float(bool({'collateral', 'collateral_execution'} & self.kinds)))


def daily_events(rows: Iterable[Observation], sessions: list[date]) -> dict[date, dict[str, Evidence]]:
    """Assign a first observation to one morning. Never replay a late reprint."""
    if sessions != sorted(set(sessions)):
        raise ValueError('sessions must be strictly increasing')
    cutoffs = [datetime.combine(d, time(8), KST) for d in sessions]
    result: dict[date, dict[str, Evidence]] = {d: {} for d in sessions}
    seen: defaultdict[str, dict[str, datetime]] = defaultdict(dict)
    for row in sorted(rows, key=lambda r: r.known):
        if not row.symbol or not row.identity or not row.title or row.known.utcoffset() is None:
            raise ValueError('incomplete observation')
        i = bisect_right(cutoffs, row.known)
        if i == len(cutoffs) or cutoffs[i] - row.known > timedelta(days=7):
            continue
        title = normalize_title(row.title)
        if not title:
            continue
        prior = seen[row.symbol]
        # Limit headline deduplication so recurring disclosures can be new events.
        if title in prior and row.known - prior[title] <= timedelta(days=7):
            continue
        prior[title] = row.known
        event = classify_event(row.title)
        if event.kind in {'unknown', 'commentary', 'denial', 'correction'}:
            continue
        evidence = result[sessions[i]].setdefault(row.symbol, Evidence())
        evidence.count += 1
        evidence.kinds.add(event.kind)
        evidence.risk = max(evidence.risk, event.risk * event.confidence)
        evidence.direction += event.direction * event.confidence
    return result


def stock_features(events: dict[date, dict[str, Evidence]]) -> dict[date, dict[str, list[float]]]:
    """Retain the strongest contribution on each axis over five sessions."""
    result = {}
    trailing: list[dict[str, Evidence]] = []
    for day in sorted(events):
        trailing.insert(0, events[day])
        del trailing[5:]
        current: dict[str, list[float]] = {}
        for age, cohort in enumerate(trailing):
            for symbol, evidence in cohort.items():
                vector = evidence.vector()
                scores = current.setdefault(symbol, [0.] * len(vector))
                for i, value in enumerate(vector):
                    weighted = value * .75 ** age
                    if abs(weighted) > abs(scores[i]):
                        scores[i] = weighted
        result[day] = current
    return result


def asof_series(rows: Iterable[dict], dates: list[date], names: tuple[str, ...]):
    """Mean of the latest seven published observations, using only eligible vintages."""
    from math import isfinite

    updates = []
    for row in rows:
        if row['series'] in names:
            released = date.fromisoformat(row['available_day'])
            measured = date.fromisoformat(row['day'])
            value = float(row['value'])
            if not isfinite(value) or released < measured:
                raise ValueError('invalid historical series')
            updates.append((released, measured, row['series'], value))
    updates.sort(reverse=True)
    history: dict[str, dict[date, float]] = {k: {} for k in names}
    out = {}
    for day in sorted(dates):
        while updates and updates[-1][0] <= day:
            _, measured, k, value = updates.pop()
            history[k][measured] = value
        result: dict[str, float | None] = {}
        for k, series in history.items():
            newest = sorted(series)[-7:]
            if not newest or day - newest[-1] > timedelta(days=21):
                result[k] = None
            else:
                result[k] = sum(series[d] for d in newest) / len(newest)
            history[k] = {d: series[d] for d in newest}
        out[day] = result
    return out
