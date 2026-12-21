"""Sample two KRX opening auctions without registering streams or issuing tokens."""

import argparse
import json
import logging
import os
import re
from datetime import datetime, timedelta
from pathlib import Path
from time import sleep

from dotenv import dotenv_values

from app.internal.exact_repair_manifest import checkpoint_file_lock, write_checkpoint

from . import access, daily_broker
from .sessions import xkrx

_SYMBOLS = ('069500', '114260')
_SLOTS = tuple(timedelta(minutes=n) for n in (9, 5, 1))


def _nonnegative(value: str) -> int:
    if not re.fullmatch('[0-9]{1,18}', value):
        raise ValueError('invalid KIS auction value')
    return int(value)


def _observation(body: dict, symbol: str, observed_at: datetime) -> dict:
    book, expected = body['output1'], body['output2']
    if not isinstance(book, dict) or not isinstance(expected, dict):
        return {'status': 'invalid'}
    identity = {
        'stck_shrn_iscd': symbol, 'fid_cond_mrkt_div_code': 'J',
        'bsop_date': observed_at.strftime('%Y%m%d'), 'stck_bsop_date': observed_at.strftime('%Y%m%d'),
    }
    if not any('stck_shrn_iscd' in part for part in (book, expected)) or any(
        part[key] != value for part in (book, expected) for key, value in identity.items() if key in part
    ):
        return {'status': 'invalid'}

    hour = book['aspr_acpt_hour']
    if not re.fullmatch('[0-9]{6}', hour):
        return {'status': 'invalid'}
    book_at = observed_at.replace(hour=int(hour[:2]), minute=int(hour[2:4]), second=int(hour[4:]), microsecond=0)
    age = observed_at - book_at
    if age < timedelta():
        return {'status': 'invalid'}
    if age >= timedelta(minutes=1):
        return {'status': 'stale', 'aspr_acpt_hour': hour}

    quote: dict[str, int | None] = {
        k: _nonnegative(book[k]) for k in ('askp1', 'bidp1', 'askp_rsqn1', 'bidp_rsqn1')
    }
    quote.update({k: _nonnegative(expected[k]) for k in ('antc_cnpr', 'antc_vol')})
    # KIS reports anticipated volume even when anticipated matched quantity is absent.
    quantity = expected.get('antc_cnqn')
    quote['antc_cnqn'] = _nonnegative(quantity) if quantity not in (None, '') else None
    if 0 in quote.values():
        return {'status': 'incomplete', 'aspr_acpt_hour': hour, 'partial_quote': quote}
    return {'status': 'captured', 'aspr_acpt_hour': hour, 'quote': quote}


class _MissedSlot(Exception):
    pass


def _sample(symbol: str, slot: datetime) -> dict:
    deadline = slot + timedelta(minutes=1)

    def check_slot():
        if not slot <= access.now() < deadline:
            raise _MissedSlot

    params = {'FID_COND_MRKT_DIV_CODE': 'J', 'FID_INPUT_ISCD': symbol}
    try:
        body, meta = daily_broker._get('inquire-asking-price-exp-ccn', params, check_slot, before_send=check_slot)
    except _MissedSlot:
        return {'status': 'missed_slot'}
    except Exception:  # noqa: BLE001 - isolate provider faults and never expose credentials
        return {'status': 'unavailable'}

    received = datetime.fromisoformat(meta['known_at'])
    if not slot <= received < deadline:
        return {'status': 'late_response', 'observed_at': received.isoformat()}
    try:
        observation = _observation(body, symbol, received)
    except (KeyError, TypeError, ValueError):
        observation = {'status': 'invalid'}
    return dict(observation, observed_at=received.isoformat())


def _private(path: Path, *, directory: bool = True) -> None:
    if (not path.is_absolute() or path.is_symlink()
            or not (path.is_dir() if directory else path.is_file())
            or path.stat().st_uid != os.getuid() or path.stat().st_mode & 0o077):
        raise ValueError('expected private storage')


def run(root: Path, *, credentials: Path | None = None) -> dict:
    now = access.now()
    day = now.date().isoformat()
    calendar = xkrx()
    if not calendar.is_session(day):
        return {'status': 'outside_slot'}
    opening = calendar.session_open(day).to_pydatetime().astimezone(access.KST)
    slot = now.replace(second=0, microsecond=0)
    if opening - slot not in _SLOTS:
        return {'status': 'outside_slot'}

    _private(root)
    if credentials is not None:
        _private(credentials, directory=False)
        allowed = {'KIS_APP_KEY', 'KIS_APP_SECRET', 'KIS_USE_MOCK', 'KIS_BASE_URL', 'KIS_TOKEN_CACHE_DIRECTORY',
                   'KIS_MIN_REQUEST_INTERVAL_SECONDS', 'KIS_SHARED_REST_REAL_INTERVAL_SECONDS'}
        os.environ.update({k: v for k, v in dotenv_values(credentials, interpolate=False).items()
                           if k in allowed and v})
    folder = root / day
    folder.mkdir(mode=0o700, exist_ok=True)
    _private(folder)
    states: list[str] = []
    with checkpoint_file_lock(folder / 'auction') as acquired:
        if not acquired:
            return {'status': 'busy'}
        for symbol in _SYMBOLS:
            path = folder / f'{slot:%H%M}-{symbol}.json'
            if path.exists() or path.is_symlink():
                continue
            if symbol != _SYMBOLS[0]:
                sleep(2)
            # Reserve before network I/O. Even an interrupted attempt consumes its slot.
            record = {'symbol': symbol, 'market': 'J', 'slot': slot.isoformat()}
            write_checkpoint(path, dict(record, status='reserved'))
            sample = _sample(symbol, slot)
            write_checkpoint(path, dict(record, **sample))
            states.append(sample['status'])
    if not states:
        return {'status': 'reused'}
    complete = states.count('captured') == len(_SYMBOLS)
    return {'status': 'complete' if complete else 'partial', 'results': states}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--credentials', type=Path)
    args = parser.parse_args(argv)
    try:
        result = run(args.root, credentials=args.credentials)
    except Exception:  # noqa: BLE001 - keep credentials out of unattended stderr
        result = {'status': 'error'}
    print(json.dumps(result))
    return int(result['status'] in ('error', 'partial'))


if __name__ == '__main__':
    logging.disable(logging.CRITICAL)
    raise SystemExit(main())
