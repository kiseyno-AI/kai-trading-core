"""Manual, single-day KRX OPEN API snapshot for the offline research archive.

No scheduler or operational dependencies. Use an approved, dedicated key.
Confirm independently that live work is idle before allowing one request.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from datetime import date, datetime, time, timedelta
from pathlib import Path
from time import monotonic
from zoneinfo import ZoneInfo

import httpx

from app.internal.exact_repair_manifest import checkpoint_file_lock, write_checkpoint
from app.krx_archive.openapi_import import MAX_BYTES, PATHS, read_snapshot, validated_rows

_KST = ZoneInfo('Asia/Seoul')
_BASE = 'https://data-dbg.krx.co.kr/svc/apis/'


class _Refused(ValueError):
    """A local preflight explanation safe to display without response content."""


def _now() -> datetime:
    return datetime.now(_KST)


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
    if key.encode() in data:
        raise _Refused('unsafe response')
    validated_rows(data, day, market)
    return bytes(data)


def _reserve(path: Path, now: datetime, *, auth_fixed: bool = False) -> dict:
    if now.weekday() < 5 or not time(11) <= now.time() < time(16, 59):
        raise _Refused('outside idle weekend window')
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
            raise _Refused('authentication requires manual correction')
        last = datetime.fromisoformat(saved['last'])
        if last.utcoffset() is None:
            raise _Refused('invalid quota timestamp')
        last = last.astimezone(_KST)
        if now - last < timedelta(minutes=1):
            raise _Refused('request interval')
        if last.date() == now.date():
            state = saved
    if state['count'] >= 60 or state['failures'] >= 2:
        raise _Refused('budget or circuit open')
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


def _capture(args: argparse.Namespace) -> str:
    root, day, market = args.archive, args.date, args.market
    if not root.is_absolute() or not root.is_dir() or root.is_symlink():
        raise _Refused('expected existing absolute archive directory')
    if not date(2010, 1, 4) <= day < _now().date() or day.weekday() >= 5:
        raise _Refused('expected a prior weekday')
    path = root / 'krx-openapi' / day.isoformat() / f'{market}.json'
    if any(p.is_symlink() for p in (path.parent.parent, path.parent, path)):
        raise _Refused('unsafe destination')
    if path.exists():
        read_snapshot(path, day, market)
        return 'cached'
    if not args.fetch:
        return 'planned'
    key = os.environ.get('KRX_OPEN_API_KEY', '').strip()
    if not args.idle_confirmed or not key:
        raise _Refused('supply idle confirmation and an approved key')
    budget = Path.home() / '.local/state/kai-krx-openapi/budget.json'
    with checkpoint_file_lock(budget) as acquired:
        if not acquired or path.exists():
            raise _Refused('busy or already filled')
        state = _reserve(budget, _now(), auth_fixed=args.auth_fixed)
        path.parent.parent.mkdir(mode=0o700, exist_ok=True)
        path.parent.mkdir(mode=0o700, exist_ok=True)
        try:
            data = _request(market, day, key)
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code in {401, 403, 429}:
                state['failures'] = 2
                if exc.response.status_code in {401, 403}:
                    state['auth_blocked'] = True
                write_checkpoint(budget, state)
            raise
        _publish(path, data)
        state['failures'] = 0
        write_checkpoint(budget, state)
    return 'saved'


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--archive', type=Path, required=True)
    parser.add_argument('--market', choices=PATHS, required=True)
    parser.add_argument('--date', type=date.fromisoformat, required=True)
    parser.add_argument('--fetch', action='store_true')
    parser.add_argument('--idle-confirmed', action='store_true')
    parser.add_argument('--auth-fixed', action='store_true', help='confirm previous authentication failure corrected')
    args = parser.parse_args(argv)
    try:
        print(_capture(args))
    except _Refused as exc:
        print(f'KRX capture stopped ({exc})', file=sys.stderr)
        return 1
    except httpx.HTTPStatusError as exc:
        print(f'KRX HTTP {exc.response.status_code}, stopped', file=sys.stderr)
        return 1
    except (httpx.HTTPError, OSError, ValueError, TypeError, KeyError) as exc:
        print(f'KRX capture stopped ({type(exc).__name__})', file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
