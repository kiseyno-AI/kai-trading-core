"""Offline Korean OECD monthly editions to point-in-time industry supplements."""
from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import re
from collections import defaultdict
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from tempfile import NamedTemporaryFile

_REVISIONS = 'OECD.SDD.STES:DSD_STES_REVISIONS@DF_STES_REVISIONS(4.0)'
_PRODUCTION = 'OECD.SDD.STES:DSD_STES@DF_INDSERV(4.3)'
_SERIES = {
    ('PRVM', 'IX', 'F', '2015'): ('construction', 'KOR_PRVM_F_YOY'),
    ('PRVM', 'IX', 'C', '2015'): ('manufacturing', 'KOR_PRVM_C_YOY'),
    ('PRVM', 'IX', 'BTE', '2015'): ('industry_ex_construction', 'KOR_PRVM_BTE_YOY'),
    ('TOVM', 'IX', 'G47', '2015'): ('retail_consumer', 'KOR_TOVM_G47_YOY'),
    ('IM', 'XDC', '_T', ''): ('merchandise_trade', 'KOR_IM_YOY'),
    ('EX', 'XDC', '_T', ''): ('merchandise_trade', 'KOR_EX_YOY'),
}


def _end(month: str) -> date:
    if not re.fullmatch(r'[0-9]{4}-[0-9]{2}', month):
        raise ValueError('expected YYYY-MM')
    first = date.fromisoformat(month + '-01')
    return (first + timedelta(days=31)).replace(day=1) - timedelta(days=1)


def _rows(raw: bytes, source: str, captured: datetime):
    reader = csv.DictReader(io.StringIO(raw.decode('utf-8-sig'), newline=''), strict=True)
    fields = reader.fieldnames or []
    required = {'REF_AREA', 'FREQ', 'MEASURE', 'UNIT_MEASURE', 'ACTIVITY', 'TIME_PERIOD',
                'OBS_VALUE', 'OBS_STATUS', 'UNIT_MULT', 'BASE_PER'}
    if source == _REVISIONS:
        required.update(('DATAFLOW', 'EDITION'))
    else:
        required.update(('STRUCTURE', 'STRUCTURE_ID', 'ACTION', 'ADJUSTMENT',
                         'TRANSFORMATION', 'TIME_HORIZ', 'METHODOLOGY'))
    if not required.issubset(fields) or len(set(fields)) != len(fields):
        raise ValueError('missing or duplicate OECD columns')
    groups: dict[tuple[str, str, datetime, date | None], dict[date, Decimal | None]] = defaultdict(dict)
    for r in reader:
        if (None in r or None in r.values() or r['OBS_STATUS'] not in ('A', 'E')
                or (r['REF_AREA'], r['FREQ'], r['UNIT_MULT']) != ('KOR', 'M', '0')):
            raise ValueError('unexpected OECD observation')
        key = r['MEASURE'], r['UNIT_MEASURE'], r['ACTIVITY'], r['BASE_PER']
        if key not in _SERIES:
            raise ValueError('unexpected OECD series or unit')
        sector, series = _SERIES[key]
        period = _end(r['TIME_PERIOD'])
        if source == _REVISIONS:
            if r['DATAFLOW'] != source or r['ACTIVITY'] in ('C', 'F'):
                raise ValueError('unexpected OECD revision series')
            edition = _end(r['EDITION'][:4] + '-' + r['EDITION'][4:])
            if period >= edition or edition.replace(day=1) > captured.date():
                raise ValueError('inconsistent edition dates')
            # Leave a full UTC day after month-end for time zone differences.
            boundary = datetime.combine(edition + timedelta(days=2), datetime.min.time(), UTC)
            known = min(captured, boundary)
        else:
            if (r['STRUCTURE'] != 'DATAFLOW' or r['STRUCTURE_ID'] != source or r['ACTION'] != 'I'
                    or r['MEASURE'] != 'PRVM' or r['ADJUSTMENT'] not in ('Y', 'N')
                    or (r['TRANSFORMATION'], r['TIME_HORIZ'], r['METHODOLOGY']) != ('_Z', '_Z', 'N')
                    or period >= captured.date()):
                raise ValueError('unexpected OECD production series')
            if r['ADJUSTMENT'] != 'Y' or r['ACTIVITY'] == 'BTE':
                continue
            edition = None
            known = captured
        group = groups[sector, series, known, edition]
        if period in group or not re.fullmatch(r'[0-9]+(?:\.[0-9]+)?', r['OBS_VALUE']):
            raise ValueError('duplicate or malformed OECD observation')
        group[period] = Decimal(r['OBS_VALUE']) if r['OBS_STATUS'] == 'A' else None

    # An early-month capture can predate last month's conservative cut-off.
    # In this case two editions may have the same availability. Use only the latest.
    latest = {(sector, series, known): values
              for (sector, series, known, _), values in sorted(groups.items())}
    for (sector, series, known), values in latest.items():
        # A hole inside this edition must supersede any earlier growth value.
        first, last = min(values), max(values)
        start = first.year * 12 + first.month - 1
        stop = last.year * 12 + last.month
        for index in range(start + 12, stop):
            year, month = divmod(index, 12)
            period = _end(f'{year:04d}-{month + 1:02d}')
            prior = _end(f'{year - 1:04d}-{month + 1:02d}')
            value, base = values.get(period), values.get(prior)
            change = ''
            if value is not None and base:
                change = format((value / base - 1) * 100, '.6f')
            yield sector, series, period, change, 'percent', known.isoformat(), source


def convert(raw: Path, inputs: Path, captured: datetime) -> dict:
    """Validate local OECD snapshots and publish a new industry.csv exclusively."""
    if captured.utcoffset() is None or captured > datetime.now(UTC):
        raise ValueError('expected an aware capture instant in the past')
    if any(not p.is_absolute() or p.is_symlink() or not p.is_dir() for p in (raw, inputs)):
        raise ValueError('expected private absolute input and output directories')
    digests = {}
    with NamedTemporaryFile('w', dir=inputs, newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow('industry,series,observation_date,value,unit,known_at,source'.split(','))
        count = 0
        for name, source in (('vintages.csv', _REVISIONS), ('production.csv', _PRODUCTION)):
            path = raw / name
            if path.is_symlink() or (path.exists() and not path.is_file()):
                raise ValueError('expected a regular OECD CSV')
            if not path.exists():
                continue
            with path.open('rb') as stream:
                data = stream.read(32 * 1024**2 + 1)
            if len(data) > 32 * 1024**2:
                raise ValueError('oversized OECD CSV')
            digests[name] = hashlib.sha256(data).hexdigest()
            previous = count
            for record in _rows(data, source, captured.astimezone(UTC)):
                writer.writerow(record)
                count += 1
            if count == previous:
                raise ValueError(f'no annual comparisons in {name}')
        if not count:
            raise ValueError('no annual comparisons')
        f.flush()
        os.link(f.name, inputs / 'industry.csv')
    return {'rows': count, 'captured_at': captured.isoformat(), 'sha256': digests}


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--raw', required=True, type=Path)
    parser.add_argument('--input-dir', required=True, type=Path)
    parser.add_argument('--captured-at', required=True, type=datetime.fromisoformat)
    args = parser.parse_args()
    print(json.dumps(convert(args.raw, args.input_dir, args.captured_at)))
