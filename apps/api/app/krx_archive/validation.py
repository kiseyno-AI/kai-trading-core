"""Offline directional comparison on a common, time-eligible panel. No order or profit estimates."""

from __future__ import annotations

import argparse
import json
import os
from collections import Counter
from datetime import date
from itertools import groupby
from pathlib import Path

from .history import read_archive
from .times import final_flow_available, source_time


def _known_before(stamp: str, entry: str) -> bool:
    try:
        return source_time(stamp).date().isoformat() < entry
    except (TypeError, ValueError, OverflowError):
        return False


def _ranks(values):
    ordered = sorted(values.items(), key=lambda item: item[1])
    result = {}
    for _, group in groupby(ordered, key=lambda item: item[1]):
        ties = list(group)
        average = len(result) + (len(ties) + 1) / 2
        result.update((key, average) for key, _ in ties)
    return result


def _outcome(db, symbol, close, entry, exit_day):
    # Evaluate only after ranking. A missing or locked auction leaves the original selection unresolved.
    prices = {
        day: (opened, last) for day, opened, last in db.execute(
            'SELECT day, open, close FROM bars WHERE symbol=? AND day IN (?,?) AND usable=1',
            (symbol, entry, exit_day),
        )
    }
    opened, ref = prices.get(entry, (None, None))
    if not opened or not 0.695 <= opened / close < 1.295:
        return 'missing_entry'
    last, _ = prices.get(exit_day, (None, None))
    if not last or not 0.705 < last / ref <= 1.305:
        return 'missing_exit'
    return 'up' if last > opened else 'not_up'


def _summary(totals):
    summary = {}
    for name, counts in totals.items():
        known = counts['up'] + counts['not_up']
        summary[name] = dict(
            selected=sum(counts.values()), known=known, up=counts['up'],
            missing_entry=counts['missing_entry'], missing_exit=counts['missing_exit'],
            up_share=counts['up'] / known if known else None,
        )
    return summary


def validate(archive: Path) -> dict:
    with read_archive(archive / 'bars.sqlite3') as bars, read_archive(archive / 'flow.sqlite3') as flow:
        left, right = (db.execute('SELECT snapshot FROM archive_metadata').fetchall() for db in (bars, flow))
        if len(left) != 1 or not left[0][0] or left != right:
            raise ValueError('archive snapshot mismatch')
        # Keep the global session calendar even when all prices on a date were quarantined.
        days = [r[0] for r in bars.execute('SELECT DISTINCT day FROM bars ORDER BY day')]
        sessions = dict(zip(days, zip(days[1:], days[2:])))
        signals = flow.execute("""
            SELECT market_date,symbol,net_volume,available_date,captured_at
            FROM flow_investors WHERE symbol IS NOT NULL AND source='pykrx' AND investor='외국인'
            ORDER BY market_date,captured_at
        """)
        totals: dict[str, Counter] = {key: Counter() for key in ('price', 'flow', 'blend')}
        skipped: Counter[str] = Counter()
        monthly: dict[str, dict] = {}
        eligible = 0
        for day, rows in groupby(signals, key=lambda r: r[0]):
            if day not in sessions:
                skipped['no_session_pair'] += sum(1 for _ in rows)
                continue
            entry, exit_day = sessions[day]
            signal_day, entry_day = date.fromisoformat(day), date.fromisoformat(entry)
            panel = {}
            for _, symbol, net, available, seen in rows:
                if not available or available > entry or not final_flow_available(seen, signal_day, entry_day):
                    skipped['not_available'] += 1
                    continue
                bar = bars.execute(
                    'SELECT open,close,volume,captured_at FROM bars WHERE symbol=? AND day=? AND usable=1',
                    (symbol, day),
                ).fetchone()
                if not bar or net is None:
                    skipped['missing_input'] += 1
                    continue
                opened, close, volume, captured = bar
                if not _known_before(captured, entry):
                    skipped['not_available'] += 1
                    continue
                panel[symbol] = (close / opened, net / volume, close)
            if len(panel) < 5:
                skipped['thin_sessions'] += 1
                continue
            price = _ranks({s: v[0] for s, v in panel.items()})
            flow_rank = _ranks({s: v[1] for s, v in panel.items()})
            blend = {s: price[s] + flow_rank[s] for s in panel}
            groups = {k: sorted(scores, key=lambda s: (-scores[s], s))[:len(panel) // 5]
                      for k, scores in (('price', price), ('flow', flow_rank), ('blend', blend))}
            labels = {s: _outcome(bars, s, panel[s][2], entry, exit_day)
                      for s in set().union(*groups.values())}
            eligible += len(panel)
            month = monthly.setdefault(entry[:7], {'sessions': 0, 'models': {k: Counter() for k in totals}})
            month['sessions'] += 1
            for key, selection in groups.items():
                counts = Counter(labels[s] for s in selection)
                totals[key].update(counts)
                month['models'][key].update(counts)
        for month in monthly.values():
            month['models'] = _summary(month['models'])
        n = sum(m['sessions'] for m in monthly.values())
        return {
            'status': 'insufficient_history' if n < 252 else 'descriptive_only',
            'sessions': n, 'eligible': eligible, 'excluded': dict(skipped),
            'models': _summary(totals), 'by_entry_month': monthly,
            'scope': 'Top fifth by intraday return, foreign net volume share or equal ranks. '
                     'Next two archived session opens. Excludes missing opens, entry gaps >= +29.5% '
                     'or < -30.5%, exit gaps <= -29.5% or > +30.5% from known directions. '
                     'No costs or trade claims.',
        }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', required=True, type=Path)
    print(json.dumps(validate(parser.parse_args(argv).archive), sort_keys=True))


if __name__ == '__main__':
    os.nice(10)
    main()
