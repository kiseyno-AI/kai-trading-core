"""Single-day KRX OPEN API snapshot for the offline research archive.

Use an approved, dedicated key. Opt-in weekend launches check a local snapshot
without importing the broker, the pipeline, or a database connection.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import shutil
import sys
import tempfile
from datetime import date, datetime, time, timedelta
from pathlib import Path
from time import monotonic

import httpx

from app.internal.exact_repair_manifest import checkpoint_file_lock, write_checkpoint
from app.krx_archive import access
from app.krx_archive.access import PATHS, Refused as _Refused
from app.krx_archive.openapi_import import MAX_BYTES, ProviderDenial, read_snapshot, validated_rows

_BASE = 'https://data-dbg.krx.co.kr/svc/apis/'
_MIN_INTERVAL_SECONDS = 60


def _request(market: str, day: date, key: str) -> bytes:
    start = monotonic()
    with httpx.Client(timeout=8, follow_redirects=False, trust_env=False) as client:
        with client.stream(
            'GET', _BASE + PATHS[market], params={'basDd': day.strftime('%Y%m%d')},
            headers={'AUTH_KEY': key, 'Accept': 'application/json', 'Accept-Encoding': 'identity'},
        ) as response:
            response.raise_for_status()
            if response.headers.get('content-encoding', 'identity').lower() != 'identity':
                raise _Refused('unexpected content encoding')
            data = bytearray()
            for chunk in response.iter_bytes():
                if monotonic() - start > 20 or len(data) + len(chunk) > MAX_BYTES:
                    raise _Refused('response budget exceeded')
                data.extend(chunk)
    # A denial can echo the key. Apply its lockout before rejecting any echoed success.
    validated_rows(data, day, market)
    if key.encode() in data:
        raise _Refused('unsafe response')
    return bytes(data)


def _budget() -> Path:
    return Path.home() / '.local/state/kai-krx-openapi/budget.json'


def _usage(path: Path, now: datetime, limit: int, *, auth_fixed: bool = False) -> tuple[dict, list[str]]:
    blocks = []
    if now.weekday() < 5 or not time(11) <= now.time() < time(16, 59):
        blocks.append('outside idle weekend window')
    if path.is_symlink():
        raise _Refused('invalid quota path')
    state = {'count': 0, 'failures': 0}
    if path.exists():
        saved = json.loads(path.read_bytes())
        if not isinstance(saved, dict) or any(
            type(saved.get(k)) is not int or saved[k] < 0 for k in ('count', 'failures')
        ):
            raise _Refused('invalid quota state')
        if not isinstance(saved.get('last'), str) or type(saved.get('auth_blocked', False)) is not bool:
            raise _Refused('invalid quota state')
        if saved.get('auth_blocked') and not auth_fixed:
            blocks.append('authentication requires manual correction')
        last = datetime.fromisoformat(saved['last'])
        if last.utcoffset() is None:
            raise _Refused('invalid quota timestamp')
        last = last.astimezone(access.KST)
        if now - last < timedelta(seconds=_MIN_INTERVAL_SECONDS):
            blocks.append('request interval')
        if last.date() == now.date():
            state = saved
    if state['count'] >= limit:
        blocks.append('daily limit')
    if state['failures'] >= 2:
        blocks.append('failure circuit open')
    return state, blocks


def _status() -> dict:
    now, approval = access.now(), access.approval()
    state, blocks = _usage(_budget(), now, approval.limit)
    try:
        approval.require(now.date())
    except _Refused as exc:
        blocks.insert(0, str(exc))
    return dict(
        day_kst=now.date().isoformat(), service_through=access.LAST_SERVICE_DAY.isoformat(),
        approved_markets=approval.markets, valid_until=approval.until.isoformat() if approval.until else None,
        official_daily_limit=access.OFFICIAL_DAILY_LIMIT, local_daily_limit=approval.limit,
        used_today=state['count'], remaining_today=max(0, approval.limit - state['count']),
        minimum_interval_seconds=_MIN_INTERVAL_SECONDS, blocks=blocks,
    )


def _reserve(path: Path, now: datetime, market: str, *, auth_fixed: bool = False) -> dict:
    approval = access.approval()
    approval.require(now.date(), market)
    state, blocks = _usage(path, now, approval.limit, auth_fixed=auth_fixed)
    if blocks:
        raise _Refused(blocks[0])
    # Reserve before network I/O. A crash counts as a failed request.
    state.update(last=now.isoformat(), count=state['count'] + 1, failures=state['failures'] + 1)
    write_checkpoint(path, state)
    return state


def _publish(target: Path, data: bytes) -> None:
    with tempfile.NamedTemporaryFile(dir=target.parent) as tmp:
        tmp.write(data)
        tmp.flush()
        os.fsync(tmp.fileno())
        os.link(tmp.name, target)  # No overwrite, even on an unexpected concurrent publication.


def idle_snapshot(path: Path) -> dict | None:
    """Read only the last atomic Core snapshot. Treat stale or ambiguous state as busy."""
    try:
        if not path.is_absolute() or path.is_symlink() or not path.is_file():
            return None
        with path.open('rb') as handle:
            raw = handle.read(2**20 + 1)
        if len(raw) > 2**20:
            return None
        state = json.loads(raw)
        stamp = datetime.fromisoformat(state['generated_at'])
        runs, collections = state['runs'], state['collections']
        terminal = {'completed', 'partial', 'failed', 'blocked', 'skipped', 'cancelled', 'interrupted'}
        valid = (
            state['schema_version'] == 'daily_pipeline_live_v1'
            and stamp.utcoffset() is not None
            and timedelta() <= access.now() - stamp <= timedelta(hours=72)
            and state['active'] is False and state['active_run'] is None
            and isinstance(runs, list) and bool(runs) and isinstance(collections, list)
            # The live writer emits ordered lists for runs, stage maps for collections.
            and all(run['status'] in terminal and isinstance(run['stages'], list)
                    and all(stage['status'] in terminal for stage in run['stages']) for run in runs)
            and all(isinstance(item['stages'], dict) and item['stages']
                    and all(stage['status'] in terminal for stage in item['stages'].values())
                    for item in collections)
        )
        return state if valid else None
    except (OSError, AttributeError, KeyError, ValueError, TypeError):
        return None


def _capture(args: argparse.Namespace) -> str:
    root, day, market = args.archive, args.date, args.market
    if not root.is_absolute() or not root.is_dir() or root.is_symlink():
        raise _Refused('expected existing absolute archive directory')
    from .sessions import FIRST_DAY, xkrx
    if not FIRST_DAY <= day < access.now().date() or not xkrx().is_session(day.isoformat()):
        raise _Refused('expected a closed trading session')
    path = root / 'krx-openapi' / day.isoformat() / f'{market}.json'
    if any(p.is_symlink() for p in (path.parent.parent, path.parent, path)):
        raise _Refused('unsafe destination')
    if path.exists():
        read_snapshot(path, day, market)
        return 'cached'
    if not args.fetch:
        return 'planned'
    key = os.environ.get('KRX_OPEN_API_KEY', '').strip()
    if not (args.idle_confirmed or args.when_idle) or not key:
        raise _Refused('supply idle confirmation and an approved key')
    if shutil.disk_usage(root).free < 4 * 1024**3:
        raise _Refused('research disk reserve reached')
    budget = _budget()
    with checkpoint_file_lock(budget) as acquired:
        if not acquired or path.exists():
            raise _Refused('busy or already filled')
        if args.when_idle and idle_snapshot(args.when_idle) is None:
            return 'deferred'
        state = _reserve(budget, access.now(), market, auth_fixed=args.auth_fixed)
        path.parent.parent.mkdir(mode=0o700, exist_ok=True)
        path.parent.mkdir(mode=0o700, exist_ok=True)
        try:
            data = _request(market, day, key)
        except (httpx.HTTPStatusError, ProviderDenial) as exc:
            status = exc.code if isinstance(exc, ProviderDenial) else exc.response.status_code
            if status in {401, 403, 429}:
                state['failures'] = 2
                if status in {401, 403}:
                    state['auth_blocked'] = True
                write_checkpoint(budget, state)
            raise
        _publish(path, data)
        state['failures'] = 0
        write_checkpoint(budget, state)
    return 'saved'


def _requests(path: Path):
    from .sessions import FIRST_DAY, trading_days

    if not path.is_file() or path.is_symlink() or path.stat().st_size > 2 * 1024**2:
        raise _Refused('invalid plan file')
    today = access.now().date()
    eligible = {d.isoformat() for d in trading_days(FIRST_DAY, today - timedelta(days=1))}
    requests: dict[tuple[str, str], tuple[str, dict[str, int]]] = {}
    has_anchor = False
    with path.open(encoding='utf-8', newline='') as stream:
        reader = csv.reader(stream, strict=True)
        if next(reader, None) != ['day', 'market', 'reason', 'expected_closes']:
            raise _Refused('invalid plan columns')
        for day, market, reason, reference in reader:
            if (day not in eligible or market not in PATHS or (day, market) in requests
                    or (reason != 'extension' and not (market == 'etf' and reason in ('overlap', 'missing')))):
                raise _Refused('invalid or duplicate session')
            expected = {}
            if reason == 'overlap':
                expected = json.loads(reference)
                if (requests or not isinstance(expected, dict) or not expected or any(
                    not re.fullmatch(r'[0-9A-Z]{6}', code) or type(value) is not int or value <= 0
                    for code, value in expected.items()
                )):
                    raise _Refused('invalid reference prices')
                has_anchor = True
            elif reference or (reason == 'missing' and not has_anchor):
                raise _Refused('missing or misplaced reference')
            requests[day, market] = reason, expected
    return requests


def _fingerprint(path, expected):
    stat = path.stat()
    return [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns, expected]


def _verify(path, day, market, expected):
    records = read_snapshot(path, date.fromisoformat(day), market)
    if expected:
        closes = {row[2]: row[7] for row in records}
        if any(closes.get(ticker) != close for ticker, close in expected.items()):
            raise _Refused('reference close mismatch, review the isolated response')


def _advance(args: argparse.Namespace) -> str:
    """Only new or changed local files need parsing again. Never repair by overwriting a response."""
    allowed = None
    if args.when_idle:
        status = _status()
        if status['blocks']:
            return 'deferred ' + ', '.join(status['blocks'])
        if idle_snapshot(args.when_idle) is None:
            return 'deferred no recent idle snapshot'
        allowed = status['approved_markets']
    jobs = _requests(args.plan)
    unapproved = 0
    root = args.archive
    base = root / 'krx-openapi'
    receipt = root / '.verified-market-days.json'
    if (not root.is_absolute() or not root.is_dir() or root.is_symlink()
            or base.is_symlink() or receipt.is_symlink()):
        raise _Refused('unsafe queue directory')
    verified = json.loads(receipt.read_bytes()) if receipt.exists() else {}
    if not isinstance(verified, dict):
        raise _Refused('invalid queue state')
    changed = False
    checked = set()
    for i, ((day, market), (reason, expected)) in enumerate(jobs.items(), 1):
        if allowed is not None and market not in allowed:
            unapproved += 1
            continue
        path = base / day / f'{market}.json'
        if path.parent.is_symlink() or path.is_symlink():
            raise _Refused('unsafe snapshot')
        identifier = f'{day}/{market}'
        if path.exists():
            if market not in checked:
                access.approval().require(access.now().date(), market)
                checked.add(market)
            fingerprint = _fingerprint(path, expected)
            if verified.get(identifier) != fingerprint:
                _verify(path, day, market, expected)
                verified[identifier] = fingerprint
                changed = True
            continue
        args.date, args.market = date.fromisoformat(day), market
        result = _capture(args)
        if result == 'saved':
            if expected:
                _verify(path, day, market, expected)
            verified[identifier] = _fingerprint(path, expected)
            write_checkpoint(receipt, verified)
        return f'{result} {identifier} {reason} {i}/{len(jobs)}'
    if changed and args.fetch and (args.idle_confirmed or args.when_idle):
        write_checkpoint(receipt, verified)
    if unapproved:
        return f'deferred unapproved={unapproved} verified={len(jobs) - unapproved}'
    return f'complete {len(jobs)}'


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--status', action='store_true', help='print local limits without reading a key')
    parser.add_argument('--archive', type=Path)
    parser.add_argument('--market', choices=PATHS)
    parser.add_argument('--date', type=date.fromisoformat)
    parser.add_argument('--plan', type=Path, help='process at most one missing market-day from an offline CSV')
    parser.add_argument('--fetch', action='store_true')
    parser.add_argument('--idle-confirmed', action='store_true')
    parser.add_argument('--when-idle', type=Path, help='weekend timer only, path to local pipeline current.json')
    parser.add_argument('--auth-fixed', action='store_true', help='confirm previous authentication failure corrected')
    args = parser.parse_args(argv)
    if args.when_idle and (not args.plan or not args.fetch or args.idle_confirmed or args.auth_fixed):
        parser.error('--when-idle requires --plan --fetch and disallows manual overrides')
    if args.status:
        if any(value for key, value in vars(args).items() if key != 'status'):
            parser.error('use --status alone')
    elif not args.archive:
        parser.error('--archive required')
    elif args.plan and (args.market or args.date):
        parser.error('use --plan alone or --market with --date')
    elif not args.plan and not (args.market and args.date):
        parser.error('--market and --date required without --plan')
    try:
        if args.status:
            print(json.dumps(_status(), sort_keys=True))
        else:
            print(_advance(args) if args.plan else _capture(args))
    except _Refused as exc:
        print(f'KRX capture stopped ({exc})', file=sys.stderr)
        return 1
    except httpx.HTTPStatusError as exc:
        print(f'KRX HTTP {exc.response.status_code}, stopped', file=sys.stderr)
        return 1
    except (httpx.HTTPError, OSError, ValueError, TypeError, KeyError, csv.Error) as exc:
        print(f'KRX capture stopped ({type(exc).__name__})', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
