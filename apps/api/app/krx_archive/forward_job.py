"""Single-session research job. No scheduler, order, or application startup integration."""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
from datetime import datetime, time, timedelta
from pathlib import Path

from httpx import HTTPError
from sqlalchemy.exc import SQLAlchemyError

from app.internal.exact_repair_manifest import checkpoint_file_lock, write_checkpoint

from .access import KST, now
from .forward_etf import accounts, mark, participation, targets
from .forward_prices import (
    BenchmarkPriceError,
    archived_prices,
    public_prices,
    stock_closes,
)
from .openapi import idle_snapshot
from .sessions import xkrx


def _next(day):
    return xkrx().next_session(day).date()


def _load(path, seed_sha, *, benchmarks_only=False):
    selected = accounts()
    if benchmarks_only:
        selected = {k: selected[k] for k in ("hold", "hold5", "hold20")}
    if path.exists():
        book = json.loads(path.read_bytes())
        if book['version'] != 1 or book['seed'] != seed_sha or set(book['accounts']) != set(selected):
            raise ValueError('incompatible ledger')
        return book
    raw = path.with_name('seed.json').read_bytes()
    if hashlib.sha256(raw).hexdigest() != seed_sha:
        raise ValueError('wrong seed')
    seed = json.loads(raw)
    if not isinstance(seed, dict) or set(seed) != {'last', 'stocks', 'index', 'returns', 'history'}:
        raise ValueError('invalid seed fields')
    return {**seed, 'version': 1, 'seed': seed_sha, 'accounts': selected, 'records': []}


def _reserve(path, stamp, *, check_only=False):
    day = stamp.date().isoformat()
    usage = json.loads(path.read_bytes()) if path.exists() else {}
    count = usage['count'] if usage.get('day') == day else 0
    if count >= 4 or (usage and stamp - datetime.fromisoformat(usage['at']) < timedelta(minutes=30)):
        return False
    if not check_only:
        write_checkpoint(path, {'at': stamp.isoformat(), 'day': day, 'count': count + 1})
    return True


def _advance(book, day, stocks, quotes, source, excluded, *, benchmarks_only=False):
    index, opening, close, change = quotes
    above, lead = participation(book['stocks'] + [stocks])
    prices = book['index'] + [index]
    if benchmarks_only:
        if len(prices) != 201 or not all(math.isfinite(v) and v > 0 for v in prices):
            raise ValueError('incomplete market signal')
        signals = {'above': above, 'lead': lead}
    else:
        changes = book['returns'] + [change]
        if len(changes) != 20:
            raise ValueError('incomplete sector window')
        semis = math.prod(1 + r for r in changes) - prices[-1] / prices[-21]
        prior = [(a, b) for year, a, b in book['history'] if year < day.year]
        signals = targets(prices, above, lead, semis, {
            'lead': [a for a, _ in prior if a is not None],
            'semis': [b for _, b in prior if b is not None],
        })
        book['returns'] = changes[1:]
        book['history'].append([day.year, lead, semis])
    records = book['records']
    timely = book.get('timely', False)
    if timely or records:
        if book['next'] != day.isoformat():
            raise ValueError('out-of-sequence plan')
        mark(book['accounts'], len(records), book['signals'] if timely else None, opening, close)
        records.append({
            'day': day.isoformat(), 'open': opening, 'close': close, 'source': source,
            'signal_day': book['last'], 'planned_at': book['captured'], 'timely': timely,
            'inputs': book['signals'], 'excluded': book['excluded'],
            'accounts': {name: {'nav': a['nav'], 'return_pct': 100 * (a['nav'] - 1),
                                'mdd_pct': 100 * a['mdd'], 'weight': a['weight']}
                         for name, a in book['accounts'].items()},
        })
    following = _next(day.isoformat())
    captured = now()
    book.update(last=day.isoformat(), next=following.isoformat(), captured=captured.isoformat(),
                timely=captured < datetime.combine(following, time(8), KST),
                index=prices[1:], stocks=book['stocks'][1:] + [stocks],
                signals=signals, source=source, excluded=excluded)


def _publish(root, book):
    rows = book['records']
    latest = rows[-1]['accounts'] if rows else {}
    write_checkpoint(root / 'comparison.json', {
        'as_of': book['last'], 'next': book['next'], 'timely': book['timely'],
        'signals': book['signals'], 'excluded': book['excluded'], 'accounts': latest, 'daily': rows,
    })
    if 'breadth20' not in book['accounts']:
        return
    lines = ['# KODEX 200 독립 가상계좌', '',
             f"종가 기준일 {book['last']} · 평가 {len(rows)}거래일 · 다음 시가 {book['next']}",
             '분할 계좌의 비중은 그날 교체할 한 묶음에만 적용한다. 분배금과 현금 이자는 제외했다.', '']
    if not book['timely']:
        lines.append('자료 지연으로 다음 시가 비중 변경은 건너뛴다.')
    if not rows:
        lines.append('첫 평가 전이다. 수익률은 첫 거래일 종가부터 집계한다.')
    lines += ['', '| 계좌 | 누적 수익률 | 최대낙폭 | 다음 교체 비중 |', '|---|---:|---:|---:|']
    for key, title, signal in (
        ('breadth20', '20일 시장 참여도', 'breadth'), ('regime5', '5일 국면별', 'regime'),
        ('hold', '일시 보유', None), ('trend20', '기존 20일 비중 조절', 'trend'),
        ('trend5', '5일 비중 조절', 'trend'), ('hold20', '20일 분할 보유', None),
        ('hold5', '5일 분할 보유', None),
    ):
        metrics = (f"{latest[key]['return_pct']:+.3f}% | {latest[key]['mdd_pct']:.3f}%" if rows else '— | —')
        target = f"{book['signals'][signal]:.0%}" if signal else '최초 매수 후 보유'
        lines.append(f"| {title} | {metrics} | {target if book['timely'] else '건너뜀'} |")
    temp = root / '.latest.tmp'
    temp.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    temp.replace(root / 'latest.md')


def run(root: Path, live: Path, archive: Path, seed_sha: str, *, benchmarks_only=False) -> str:
    path = root / 'ledger.json'
    with checkpoint_file_lock(path) as acquired:
        if not acquired:
            return 'busy'
        stamp = now()
        book = _load(path, seed_sha, benchmarks_only=benchmarks_only)
        day = _next(book['last'])
        if day > stamp.date() or (day == stamp.date() and stamp.hour < 19):
            if path.exists():
                _publish(root, book)
            return 'current'
        if idle_snapshot(live) is None:
            return 'core_busy'
        stage = 'fsc'
        try:
            quotes = archived_prices(archive, day, benchmarks_only=benchmarks_only)
            source = 'fsc' if quotes is not None else 'fdr_naver'
            if benchmarks_only:
                # Do not spend the DB budget waiting for public prices, or vice versa.
                snapshots = root / 'snapshot-attempts.json'
                if quotes is None:
                    if not _reserve(snapshots, stamp, check_only=True) or not _reserve(root / 'attempts.json', stamp):
                        return 'backoff'
                    stage = 'public'
                    quotes = public_prices(day, benchmarks_only=True)
                if not _reserve(snapshots, stamp):
                    return 'backoff'
            elif not _reserve(root / 'attempts.json', stamp):
                return 'backoff'
            stage = 'valuations'
            stocks, excluded = stock_closes(day)
            for board in ('KOSDAQ-', 'KOSPI-'):
                if sum(k.startswith(board) for k in stocks) < .9 * sum(
                    k.startswith(board) for k in book['stocks'][-1]
                ):
                    return 'incomplete_snapshot'
            if quotes is None:
                quotes = public_prices(day)
            stage = 'transition'
            _advance(book, day, stocks, quotes, source, excluded, benchmarks_only=benchmarks_only)
        except BenchmarkPriceError as exc:
            return exc.status
        except (OSError, HTTPError, SQLAlchemyError, ValueError, TypeError, KeyError, ArithmeticError) as exc:
            # Keep provider responses, SQL and credentials out of the journal.
            return 'waiting_' + (stage + '_' if benchmarks_only else '') + type(exc).__name__
        write_checkpoint(path, book)
        _publish(root, book)
        return 'updated'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('root', 'live', 'archive'):
        parser.add_argument('--' + name, type=Path, required=True)
    parser.add_argument('--seed-sha', required=True)
    parser.add_argument('--benchmarks-only', action='store_true', help='Use a separate hold-only ledger')
    parser.add_argument('--prime', action='store_true', help='Prepare an empty ledger on a weekend')
    args = parser.parse_args()
    prime = vars(args).pop('prime')
    stamp = now()
    if prime and (stamp.weekday() < 5 or (args.root / 'ledger.json').exists()):
        raise SystemExit('initial weekend setup only')
    if not prime and not (2 <= stamp.hour < 7 or stamp.hour >= 22):
        return
    if not (args.root / 'seed.json').is_file():
        raise SystemExit('missing research volume or seed')
    os.umask(0o077)
    result = run(**vars(args))
    status = args.root / 'status.json'
    if result not in ('busy', 'backoff') or not status.exists():
        write_checkpoint(status, {'at': now().isoformat(), 'result': result})
    print(stamp.isoformat(), result)


if __name__ == '__main__':
    main()
