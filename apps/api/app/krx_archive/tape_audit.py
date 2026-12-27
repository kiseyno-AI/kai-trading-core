"""Aggregate coverage of a closed Core KRX tape, even on days with no orders."""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import date, timedelta
import json
from pathlib import Path

from app.market.symbol_codes import is_canonical_krx_short_code

from .execution_evidence import MAX_BOOK_AGE, read_closed_tape
from .sessions import xkrx
from .times import source_time


def audit(tape: Path, day: date) -> dict:
    if tape.is_symlink() or not tape.is_dir():
        raise ValueError('expected a closed tape directory')
    session = day.isoformat()
    opened = xkrx().session_open(session).to_pydatetime()
    auction = xkrx().session_close(session).to_pydatetime() - timedelta(minutes=10)
    sources: Counter[str] = Counter()
    exchange_ahead: Counter[str] = Counter()
    books: set[str] = set()
    trades: set[str] = set()
    fresh = bars = prints = gaps = breaks = 0
    path = tape / f'krx-{session}.sqlite3'
    with read_closed_tape(path) as db:
        if db is None:
            raise FileNotFoundError(path)
        for source, symbol, observed, received, minute, *book in db.execute("""
                SELECT source, symbol, observed_at, received_at, minute_kst, bid, ask, bid_size, ask_size
                FROM observations"""):
            if source not in ('rest', 'rest_book', 'H0STASP0', 'H0STCNT0') or not is_canonical_krx_short_code(symbol):
                raise ValueError('unsupported observation')
            sources[source] += 1
            seen = source_time(received)
            if seen.date() != day:
                raise ValueError('wrong receipt session')
            if source == 'rest':
                continue
            at = source_time(observed)
            if at.date() != day or minute != at.replace(second=0, microsecond=0).isoformat():
                raise ValueError('wrong exchange session or minute')
            if at > seen:
                exchange_ahead[source] += 1
            if (source == 'H0STASP0' and opened <= at <= seen < auction and seen - at <= MAX_BOOK_AGE
                    and all(type(n) is int and n > 0 for n in book) and book[0] < book[1]):
                fresh += 1
                books.add(symbol)

        for symbol, count, gap in db.execute('SELECT symbol, trade_count, volume_gap FROM minute_bars'):
            trades.add(symbol)
            bars += 1
            prints += count
            gaps += gap != 0

        # A gap at a minute boundary is invisible to the per-minute view.
        previous: dict[str, int] = {}
        for symbol, start, stop in db.execute("""
                SELECT symbol, min(cumulative_volume - volume), max(cumulative_volume)
                FROM observations WHERE source = 'H0STCNT0' AND price > 0 AND volume > 0
                  AND cumulative_volume >= volume AND COALESCE(halted, 0) = 0
                GROUP BY symbol, minute_kst ORDER BY symbol, minute_kst"""):
            breaks += previous.get(symbol, start) != start
            previous[symbol] = stop
    return dict(day=session, sources=dict(sources), fresh_books=fresh, fresh_book_symbols=len(books),
                prints=prints, minute_bars=bars, trade_symbols=len(trades), gapped_minutes=gaps,
                cross_minute_breaks=breaks, joint_symbols=len(books & trades),
                exchange_ahead=dict(exchange_ahead))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tape', type=Path, required=True)
    parser.add_argument('--day', type=date.fromisoformat, required=True)
    args = parser.parse_args(argv)
    print(json.dumps(audit(args.tape, args.day), sort_keys=True))


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        raise SystemExit(f'Unable to validate closed tape ({type(exc).__name__})') from None
