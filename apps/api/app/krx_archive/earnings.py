"""Point-in-time earnings comparisons from sealed KRX research archives."""

from __future__ import annotations

import argparse
from calendar import monthrange
from collections import Counter
from datetime import date
from decimal import Decimal
from itertools import groupby
import json
from operator import itemgetter
import os
from pathlib import Path
import sqlite3

from .filings import require_verified_schema
from .history import read_archive
from .times import source_time


def _same_day(rows):
    # DART provides the receipt date only. Never resolve contradictory
    # same-day amounts by assuming receipt numbers encode publication order.
    current = next(rows)
    fields = itemgetter('actual', 'prior', 'currency', 'statement_currency')
    if not current['currency'] or current['currency'] != current['statement_currency']:
        return None
    multiple = False
    for other in rows:
        if fields(other) != fields(current):
            return None
        multiple |= current['receipt_no'] != other['receipt_no']
    return dict(current, same_day_multiple=multiple)


def _estimates(path, day, source):
    # Freeze on the final KST day of the accounting period. Estimates made
    # before filing can already reflect preliminary earnings after period end.
    estimates = {}
    with read_archive(path) as db:
        for symbol, metric, period, unit, amount, stamp in db.execute("""
            SELECT symbol, metric, period_end, unit, value, known_at FROM consensus
            WHERE source = ? AND period_end < ? ORDER BY known_at
        """, (source, day.isoformat())):
            if source_time(stamp).date() > date.fromisoformat(period):
                continue
            key = (symbol, metric, period)
            # A withdrawn estimate or a change in units supersedes the old revision.
            old = estimates.get(key)
            value = Decimal(amount) if amount is not None else None
            change = None
            if value is not None and old and old[0] == unit and old[1] is not None:
                change = value - old[1]
            estimates[key] = (unit, value, change, stamp)
    return estimates


def earnings_as_of(archive: Path, day: date, *, source: str | None = None, supplements: Path | None = None):
    """Read one version per issuer, accounting scope, period and income metric."""
    estimates = _estimates(supplements or archive / 'supplements.sqlite3', day, source) if source else {}
    with read_archive(archive / 'filings.sqlite3') as db:
        require_verified_schema(db)
        db.row_factory = sqlite3.Row
        rows = db.execute("""
            SELECT symbol, corp_code, business_year, period_end_month, report_code, fs_div,
                   metric_key, snapshot_id, receipt_no, receipt_date, is_amendment, currency, statement_currency,
                   available_from,
                   CASE report_code WHEN '11011' THEN current_amount ELSE current_cumulative_amount END AS actual,
                   CASE report_code WHEN '11011' THEN prior_amount ELSE prior_cumulative_amount END AS prior
            FROM filing_metrics
            WHERE symbol IS NOT NULL AND available_from <= ?
              AND metric_key IN ('revenue', 'operating_income', 'net_income')
            ORDER BY symbol, corp_code, business_year, period_end_month, report_code, fs_div,
                     metric_key, receipt_date DESC, available_from DESC, receipt_no DESC, snapshot_id DESC
        """, (day.isoformat(),))
        identity = itemgetter('symbol', 'corp_code', 'business_year', 'period_end_month', 'report_code',
                              'fs_div', 'metric_key')
        for _, versions in groupby(rows, identity):
            dates = groupby(versions, itemgetter('receipt_date'))
            current = _same_day(next(dates)[1])
            if current is None:
                continue
            year, month = current['business_year'], current['period_end_month']
            if not month or current['actual'] is None:
                continue
            end = date(year, month, monthrange(year, month)[1]).isoformat()
            if end >= current['receipt_date']:
                continue
            amendment = prior_receipt = None
            earlier = next(dates, None)
            previous = _same_day(earlier[1]) if earlier else None
            if (current['is_amendment'] and not current['same_day_multiple']
                    and previous and not previous['same_day_multiple'] and previous['actual'] is not None
                    and previous['currency'] == current['currency'] and previous['receipt_date'] > end
                    and previous['available_from'] <= current['receipt_date']):
                prior_receipt = previous['receipt_no']
                amendment = current['actual'] - previous['actual']
            prior = current['prior']
            change = current['actual'] - prior if prior is not None else None
            metric = ':'.join(current[k] for k in ('corp_code', 'fs_div', 'report_code', 'metric_key'))
            forecast = estimates.get((current['symbol'], metric, end))
            estimate = revision = stamp = surprise = None
            if (forecast and forecast[0] == current['currency'] and forecast[1] is not None
                    and not current['is_amendment'] and not current['same_day_multiple'] and earlier is None):
                _, estimate, revision, stamp = forecast
                surprise = current['actual'] - estimate
            yield dict(
                current, period_end=end, prior_receipt_no=prior_receipt, amendment_change=amendment, yoy_change=change,
                yoy_pct=change * 100 / prior if change is not None and prior and prior > 0 else None,
                estimate_source=source if stamp else None, estimate_known_at=stamp, estimate=estimate,
                estimate_change=revision, surprise=surprise,
                surprise_pct=surprise * 100 / estimate if surprise is not None and estimate and estimate > 0 else None,
            )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', required=True, type=Path)
    parser.add_argument('--as-of', required=True, type=date.fromisoformat)
    parser.add_argument('--source', help='one licensed consensus series')
    parser.add_argument('--supplements', type=Path, help='optional supplements.sqlite3 path')
    parser.add_argument('--rows', action='store_true', help='emit individual observations in JSON Lines')
    args = parser.parse_args(argv)
    if args.supplements and not args.source:
        parser.error('--supplements requires --source')
    counts = Counter(facts=0, yoy_comparable=0, yoy_pct=0, amendments=0, same_day_multiple=0, comparable_amendments=0,
                     changed_amendments=0, surprises=0)
    symbols = set()
    for row in earnings_as_of(args.archive, args.as_of, source=args.source, supplements=args.supplements):
        if args.rows:
            print(json.dumps(row, default=str))
            continue
        symbols.add(row['symbol'])
        counts['facts'] += 1
        counts['yoy_comparable'] += row['yoy_change'] is not None
        counts['yoy_pct'] += row['yoy_pct'] is not None
        counts['amendments'] += row['is_amendment'] and not row['same_day_multiple']
        counts['same_day_multiple'] += row['same_day_multiple']
        counts['comparable_amendments'] += row['amendment_change'] is not None
        counts['changed_amendments'] += bool(row['amendment_change'])
        counts['surprises'] += row['surprise'] is not None
    if not args.rows:
        print(json.dumps(dict(counts, as_of=args.as_of.isoformat(), symbols=len(symbols), source=args.source)))


if __name__ == '__main__':
    os.nice(15)
    main()
