"""Plan market-day requests from a sealed research replay. Never open a network connection."""
from __future__ import annotations

import argparse
from collections import Counter
import csv
from datetime import date, datetime
import hashlib
import json
import os
from pathlib import Path
import tempfile
from zoneinfo import ZoneInfo

import numpy as np

from .access import PATHS
from .sessions import FIRST_DAY, trading_days


def _panel(root: Path, etfs: list[str]):
    # The replay stores first differences of float32 bit patterns along the date axis.
    manifest = {name: digest for digest, name in (
        line.split() for line in (root / 'SHA256.inputs').read_text().splitlines()
    )}
    for name in ('universe.csv', 'raw-local.npz'):
        path = root / name
        if path.is_symlink() or not path.is_file():
            raise ValueError('expected a local replay file')
        with path.open('rb') as stream:
            if hashlib.file_digest(stream, 'sha256').hexdigest() != manifest.get(name):
                raise ValueError('replay digest mismatch')
    with (root / 'universe.csv').open(encoding='utf-8-sig', newline='') as stream:
        rows = list(csv.DictReader(stream))
    codes = [r['symbol'] for r in rows]
    if not etfs or len(codes) != len(set(codes)) or len(set(etfs)) != len(etfs):
        raise ValueError('invalid or duplicate replay symbols')
    indices = [codes.index(symbol) for symbol in etfs]
    if any(rows[i]['stock'] != 'False' for i in indices):
        raise ValueError('expected explicit non-stock replay symbols')
    with np.load(root / 'raw-local.npz', allow_pickle=False) as src:
        days = [date.fromisoformat(str(d)) for d in src['dates']]
        panel = src['panel']
        if not days or sorted(set(days)) != days or panel.shape != (5, len(codes), len(days)) or panel.dtype != 'u4':
            raise ValueError('invalid replay axes')
        raw = panel[3, indices, :].cumsum(axis=1, dtype='u4')
    return days, raw.view('f4')


def build_plan(root: Path, covered_from: date, etfs: list[str]):
    days, values = _panel(root, etfs)
    if covered_from not in days or days[-1] >= datetime.now(ZoneInfo('Asia/Seoul')).date():
        raise ValueError('expected a sealed historical replay')
    calendar = trading_days(FIRST_DAY, days[-1])
    if covered_from not in calendar:
        raise ValueError('coverage must begin on a session')
    sessions = calendar[calendar.index(covered_from):]
    if sessions != days[days.index(covered_from):]:
        raise ValueError('calendar and replay disagree')
    valid = np.isfinite(values) & (values > 0)
    missing = set()
    for series in valid:
        known = {d for d, ok in zip(days, series) if ok and d >= covered_from}
        if not known:
            raise ValueError('unverified ETF history')
        missing.update(d for d in sessions if d >= min(known) and d not in known)
    result = []
    if missing:
        overlap = [d for d, ok in zip(days, valid.all(axis=0)) if covered_from <= d < min(missing) and ok]
        if not overlap:
            raise ValueError('no common ETF session before the gap')
        closes = values[:, days.index(overlap[-1])]
        if not all(float(x).is_integer() for x in closes):
            raise ValueError('expected whole-won reference closes')
        expected = json.dumps(dict(zip(etfs, map(int, closes))), sort_keys=True)
        result.append((overlap[-1].isoformat(), 'etf', 'overlap', expected))
        result.extend((d.isoformat(), 'etf', 'missing', '') for d in sorted(missing, reverse=True))
    # Admit a contiguous extension nearest the research window, never issue one call per symbol.
    result.extend((d.isoformat(), market, 'extension', '') for d in reversed(calendar)
                  if d < covered_from for market in PATHS)
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--replay', type=Path, required=True)
    parser.add_argument('--covered-from', type=date.fromisoformat, required=True)
    parser.add_argument('--etf', action='append', required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        rows = build_plan(args.replay, args.covered_from, args.etf)
    except (ValueError, OSError, KeyError, csv.Error) as exc:
        parser.error(f'cannot build plan: {exc}')
    try:
        with tempfile.NamedTemporaryFile(dir=args.output.parent, mode='w', newline='') as tmp:
            writer = csv.writer(tmp)
            writer.writerow(['day', 'market', 'reason', 'expected_closes'])
            writer.writerows(rows)
            tmp.flush()
            os.fsync(tmp.fileno())
            os.link(tmp.name, args.output)
    except FileExistsError:
        parser.error(f'--output already exists: {args.output}')
    except OSError as exc:
        parser.error(f'cannot write --output {args.output}: {exc.strerror}')
    print(json.dumps(dict(total=len(rows), reasons=Counter(row[2] for row in rows))))


if __name__ == '__main__':
    os.umask(0o077)
    os.nice(15)
    main()
