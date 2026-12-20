"""Independent monthly allocation accounts consuming a read-only forward ETF ledger."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from datetime import date, datetime, time, timedelta
from pathlib import Path

from httpx import HTTPError

from app.internal.exact_repair_manifest import checkpoint_file_lock, write_checkpoint

from .access import KST, now
from .balance import RISK, accounts, allocation, settle_day
from .forward_job import _next, _reserve
from .forward_prices import cd_prices
from .openapi import idle_snapshot
from .sessions import xkrx


def _initial(seed) -> dict:
    last = date.fromisoformat(seed['as_of'])
    market = seed['market']
    days = sorted(market)
    if days[-1] != last.isoformat() or days != [
        str(day.date()) for day in xkrx().sessions_in_range(days[0], days[-1])
    ]:
        raise ValueError('noncontiguous seed')
    first = _next(days[-1])
    stamp = now()
    if stamp >= datetime.combine(first, time(8), KST):
        raise ValueError('missed initial cutoff')
    # Mid-month launches inherit the preceding month-end decision, never past P&L.
    through = [day for day in days if day[:7] < first.isoformat()[:7]]
    plan = allocation([market[day] for day in through])
    plan.update(signal_day=through[-1], captured=stamp.isoformat())
    return {'last': days[-1], 'records': [], 'accounts': accounts(), 'plans': {first.isoformat(): plan}}


def _freeze_next(book, seed, source):
    day = source['last']
    upcoming = _next(day)
    key = upcoming.isoformat()
    if source['next'] != key:
        raise ValueError('invalid upstream calendar')
    if key[:7] == day[:7] or key in book['plans']:
        return False
    stamp = now()
    if not source['timely'] or stamp >= datetime.combine(upcoming, time(8), KST):
        return False
    # The upstream ledger journals the prior close inputs with each new mark.
    history = {d: (b, r) for d, (_, b, r) in seed['market'].items()}
    for row in source['records'][-20:]:
        history[row['signal_day']] = row['inputs']['breadth'], row['inputs']['regime']
    history[day] = source['signals']['breadth'], source['signals']['regime']
    days = xkrx().sessions_in_range(date.fromisoformat(day) - timedelta(days=60), day)[-20:]
    signals = [history[str(d.date())] for d in days]
    idx = source['index']
    if len(idx) != 200 or len(signals) != 20:
        raise ValueError('short market history')
    inputs = [[v, None, None] for v in idx[:-20]]
    inputs.extend([v, b, r] for v, (b, r) in zip(idx[-20:], signals, strict=True))
    plan = allocation(inputs)
    plan.update(signal_day=day, captured=stamp.isoformat())
    book['plans'][key] = plan
    return True


def _publish(root, book):
    rows = book['records']
    latest = rows[-1]['accounts'] if rows else {}
    upcoming = _next(book['last']).isoformat()
    plan = book['plans'].get(upcoming)
    write_checkpoint(root / 'comparison.json', {'as_of': book['last'], 'daily': rows, 'accounts': latest,
                                                'next': upcoming, 'plan': plan})
    lines = ['# A · B · C 독립 가상계좌', '',
             f"종가 기준 {book['last']} · 평가 {len(rows)}거래일 · 다음 거래일 {upcoming}", '',
             '| 계좌 | 누적 수익률 | 최대낙폭 | 종가 주식 비중 | 다음 시가 주식 목표 |',
             '|---|---:|---:|---:|---:|']
    for name in RISK:
        a = latest.get(name)
        data = (f"{a['return_pct']:+.3f}% | {a['mdd_pct']:.3f}% | {a['stock_pct']:.2f}%" if a else '— | — | —')
        target = f"{plan['weights'][name]:.2%}" if plan else '유지'
        lines.append(f'| {name} | {data} | {target} |')
    lines += ['', 'KODEX 200과 TIGER CD금리투자KIS(합성)로 나눠 매월 첫 거래일에 비중을 조절한다.',
              '일별 평가액은 거래한 수량의 비용만 차감한다. 실계좌와 연결되지 않는다.']
    tmp = root / '.latest.tmp'
    tmp.write_text('\n'.join(lines) + '\n', encoding='utf-8')
    tmp.replace(root / 'latest.md')


def run(root: Path, upstream: Path, live: Path, seed_sha: str) -> str:
    if root.resolve() == upstream.resolve():
        raise ValueError('separate research directories required')
    path = root / 'ledger.json'
    with checkpoint_file_lock(path) as acquired:
        if not acquired:
            return 'busy'
        if idle_snapshot(live) is None:
            return 'core_busy'
        raw = (root / 'seed.json').read_bytes()
        if hashlib.sha256(raw).hexdigest() != seed_sha:
            raise ValueError('wrong balance seed')
        seed = json.loads(raw)
        source = json.loads((upstream / 'ledger.json').read_bytes())
        if source['version'] != 1 or source['seed'] != seed['source_seed']:
            raise ValueError('unexpected upstream cohort')
        initial = not path.exists()
        if initial and (source['last'] != seed['as_of'] or not source['timely']):
            raise ValueError('stale cohort start')
        book: dict = {**_initial(seed), 'version': 1, 'seed': seed_sha} if initial else json.loads(path.read_bytes())
        if book['version'] != 1 or book['seed'] != seed_sha or source['last'] < book['last']:
            raise ValueError('incompatible checkpoint')
        if _freeze_next(book, seed, source) or initial:
            write_checkpoint(path, book)
        _publish(root, book)
        if source['last'] == book['last']:
            return 'initialized' if initial else 'current'
        day = _next(book['last'])
        key = day.isoformat()
        stamp = now()
        if day > stamp.date() or (day == stamp.date() and stamp.hour < 19):
            return 'waiting_close'
        rows = [r for r in source['records'] if r['day'] == key]
        if len(rows) != 1 or rows[0]['signal_day'] != book['last']:
            return 'missing_upstream_session'
        if not _reserve(root / 'attempts.json', stamp):
            return 'backoff'
        try:
            cd_open, cd_close = cd_prices(day)
        except (HTTPError, ValueError, TypeError, KeyError) as exc:
            return 'waiting_cd_' + type(exc).__name__
        opening = [rows[0]['open'], cd_open]
        closing = [rows[0]['close'], cd_close]
        weights = book['plans'].get(key, {}).get('weights')
        values = settle_day(book['accounts'], weights, opening, closing)
        book['records'].append({
            'day': key, 'opening': opening, 'closing': closing, 'weights': weights,
            'skipped': weights is None and key[:7] != book['last'][:7], 'accounts': values,
        })
        book['last'] = key
        write_checkpoint(path, book)
        _publish(root, book)
        return 'updated'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ('root', 'upstream', 'live'):
        parser.add_argument('--' + name, required=True, type=Path)
    parser.add_argument('--seed-sha', required=True)
    args = parser.parse_args()
    stamp = now()
    if 7 <= stamp.hour < 22:
        return
    if not (args.root / 'seed.json').is_file():
        raise SystemExit('missing research volume or seed')
    os.umask(0o077)
    if args.root.resolve() == args.upstream.resolve():
        raise SystemExit('separate research directories required')
    try:
        result = run(**vars(args))
    except Exception as exc:
        write_checkpoint(args.root / 'status.json', {'at': now().isoformat(), 'result': 'error:' + type(exc).__name__})
        raise
    if result not in ('backoff', 'busy'):
        write_checkpoint(args.root / 'status.json', {'at': now().isoformat(), 'result': result})
    print(stamp.isoformat(), result)


if __name__ == '__main__':
    main()
