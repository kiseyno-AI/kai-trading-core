"""Prepare an offline sample consensus from reviewed annual analyst reports."""

from __future__ import annotations

import argparse
import csv
import re
import sys
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from statistics import median
from typing import TextIO
from urllib.parse import urlsplit

from app.market.symbol_codes import is_canonical_krx_short_code

from .times import source_time

_FIELDS = 'broker,reference,published_on,seen_at,symbol,corp_code,period_end,scope,metric,amount_krw'


def annual_panel(stream: TextIO, as_of: datetime):
    """Emit one observation per issuer, year and metric from at least two brokerages."""
    cutoff = source_time(as_of.isoformat())
    rows = csv.reader(stream, strict=True)
    if next(rows, None) != _FIELDS.split(','):
        raise ValueError('unexpected annual estimates header')
    panels: dict[tuple[str, ...], dict[str, dict[date, Decimal]]] = defaultdict(dict)
    owners: dict[str, str] = {}
    dates: dict[str, date] = {}
    for broker, link, published, observed, symbol, corp, period, scope, metric, amount in rows:
        url = urlsplit(link)
        if (not re.fullmatch(r'[a-z][a-z0-9_-]{0,47}', broker)
                or url.scheme != 'https' or not url.hostname or url.username is not None
                or not is_canonical_krx_short_code(symbol) or not re.fullmatch(r'[0-9]{8}', corp)
                or scope != 'CFS' or metric not in ('revenue', 'operating_income')
                or not re.fullmatch(r'[0-9]{4}-12-31', period)
                or not re.fullmatch(r'-?[0-9]{1,19}', amount)):
            raise ValueError(f'invalid annual forecast on line {rows.line_num}')
        issued, seen = date.fromisoformat(published), source_time(observed)
        if issued > seen.date():
            raise ValueError('cannot observe a future report')
        # Inputs are reviewed first-party reports. Never increase coverage
        # by assigning several broker names to the same publisher.
        if owners.setdefault(url.hostname, broker) != broker:
            raise ValueError('publisher assigned to multiple brokers')
        if dates.setdefault(url._replace(fragment='').geturl(), issued) != issued:
            raise ValueError('document assigned multiple issue dates')
        if seen > cutoff or date.fromisoformat(period) < cutoff.date() or (cutoff.date() - issued).days > 90:
            continue
        reports = panels[symbol, corp, period, metric].setdefault(broker, {})
        value = Decimal(amount)
        if reports.setdefault(issued, value) != value:
            raise ValueError('conflicting same-day forecasts')

    for (symbol, corp, period, metric), panel in sorted(panels.items()):
        if len(panel) < 2:
            continue
        estimate = median(revisions[max(revisions)] for revisions in panel.values())
        source = 'sample-median:' + '+'.join(sorted(panel))
        yield (symbol, f'{corp}:CFS:11011:{metric}', period, str(estimate), 'KRW', cutoff.isoformat(), source)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--reports', required=True, type=Path)
    parser.add_argument('--as-of', required=True, type=datetime.fromisoformat)
    args = parser.parse_args(argv)
    if args.reports.is_symlink() or not args.reports.is_file() or args.reports.stat().st_size > 64 * 1024**2:
        parser.error('expected a regular file of at most 64 MiB')
    with args.reports.open(encoding='utf-8-sig', newline='') as stream:
        rows = list(annual_panel(stream, args.as_of))
    if not rows:
        parser.error('no eligible multi-broker estimates')
    writer = csv.writer(sys.stdout)
    writer.writerow(['symbol', 'metric', 'period_end', 'value', 'unit', 'known_at', 'source'])
    writer.writerows(rows)


if __name__ == '__main__':
    main()
