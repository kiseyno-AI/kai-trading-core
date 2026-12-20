"""Retrospective audit of KIND proposed changes against observed share counts."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import date
import json
from pathlib import Path

from .history import read_archive
from .sessions import FIRST_DAY, trading_days


def reconcile(prices: Path, kind: list[Path]) -> dict:
    issues = []
    for path in kind:
        with read_archive(path) as source:
            issues.extend(source.execute(
                'SELECT symbol, proposed_day, share_change, reason FROM kind_issues'
            ))
    if not issues:
        raise ValueError('no KIND issues')
    days = [str(d) for d in trading_days(FIRST_DAY, date.fromisoformat(max(row[1] for row in issues)))]
    previous = dict(zip(days[1:], days[:-1]))
    occurrences = Counter((symbol, day) for symbol, day, *_ in issues)
    counts: Counter[str] = Counter()
    observations = []
    with read_archive(prices) as db:
        def lookup(day: str, symbol: str) -> list:
            return db.execute("""
                SELECT market, name, shares FROM prices
                WHERE day=? AND series='stock' AND market IN ('KOSPI','KOSDAQ') AND symbol=?
            """, (day, symbol)).fetchall()

        for symbol, day, change, reason in sorted(issues):
            if occurrences[symbol, day] != 1:
                counts['ambiguous'] += 1
                continue
            if not change:
                counts['zero_change'] += 1
                continue
            if day not in previous:
                counts['missing'] += 1
                continue
            before, after = lookup(previous[day], symbol), lookup(day, symbol)
            if len(before) != 1 or len(after) != 1:
                counts['missing'] += 1
                continue
            market, name, shares = after[0]
            old_market, old_name, prior = before[0]
            if (market, name) != (old_market, old_name) or not name:
                counts['identity_conflict'] += 1
            elif any(not isinstance(value, int) or value <= 0 for value in (prior, shares)):
                counts['invalid_shares'] += 1
            elif shares - prior != change:
                counts['different'] += 1
            else:
                counts['matched'] += 1
                observations.append(dict(symbol=symbol, market=market, proposed_day=day,
                                         prior_day=previous[day], prior_shares=prior,
                                         shares=shares, reason=reason))
    return {'retrospective_only': True, 'counts': dict(counts), 'observations': observations}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--prices', type=Path, required=True)
    parser.add_argument('--kind', type=Path, nargs='+', required=True)
    args = parser.parse_args()
    print(json.dumps(reconcile(args.prices, args.kind), ensure_ascii=False))
