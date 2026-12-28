"""Opt-in research fallback for missing regular-session KRX stock books."""

from __future__ import annotations

import json
import os
import re
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from time import sleep

from app.analytics.agent_comparison import Book, entry_window, mark_window, valid_book
from app.internal.exact_repair_manifest import (
    canonical_json_sha256,
    checkpoint_file_lock,
    write_checkpoint,
)
from app.krx_archive import access, daily_broker
from app.krx_archive.preopen_auction import _nonnegative, _private
from app.market.session import KRX_EXCHANGE_CALENDAR
from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN

_CAP = {'entry': 20, 'mark': 40}
_GAP = timedelta(seconds=3)
_Window = tuple[datetime, datetime]


def _window(day: date, slot: str) -> _Window:
    if type(day) is not date or slot not in _CAP:
        raise ValueError('Expected a KRX day and entry or mark slot')
    return (entry_window if slot == 'entry' else mark_window)(day)


def _path(root: Path, day: date, slot: str) -> Path:
    _private(root)
    return root / f'{day}-{slot}.json'


def _save(path: Path, state: dict) -> None:
    # A crashed process may leave a staging file behind. Never reuse its name.
    with TemporaryDirectory(dir=path.parent) as directory:
        stage = Path(directory) / path.name
        write_checkpoint(stage, {'state': state, 'digest': canonical_json_sha256(state)})
        os.replace(stage, path)
        parent = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)


def _load(path: Path, day: date, slot: str) -> dict:
    if not path.exists() and not path.is_symlink():
        return {'day': str(day), 'slot': slot, 'attempts': {}}
    _private(path, directory=False)
    if path.stat().st_nlink != 1 or path.stat().st_size > 64_000:
        raise ValueError('Invalid capture file')
    data = json.loads(path.read_bytes())
    state = data['state']
    if (state['day'] != str(day) or state['slot'] != slot or data['digest'] != canonical_json_sha256(state)
            or not isinstance(state['attempts'], dict) or len(state['attempts']) > _CAP[slot]):
        raise ValueError('Invalid capture state')
    return state


def _book(row: dict, symbol: str, window: _Window) -> Book:
    book = Book(datetime.fromisoformat(row['as_of']), datetime.fromisoformat(row['received']),
                row['bid'], row['ask'], row['bid_size'], row['ask_size'], row['symbol'])
    if (book.symbol != symbol or not KRX_SHORT_CODE_PATTERN.fullmatch(symbol)
            or row['date_source'] not in ('receipt_day', 'broker_day')
            or not re.fullmatch('[0-9a-f]{64}', row['response_sha256'])
            or not valid_book(book, symbol, window)):
        raise ValueError('Invalid captured book')
    return book


def captured_books(root: Path, day: date, slot: str, as_of: datetime) -> dict[str, Book]:
    """Return only books actually available at the cutoff. Do not resample or backdate."""
    try:
        window = _window(day, slot)
        rows = _load(_path(root, day, slot), day, slot)['attempts']
        cutoff = min(as_of, access.now())
        return {
            symbol: _book(row, symbol, window) for symbol, row in rows.items()
            if row['status'] == 'captured' and window[0] <= datetime.fromisoformat(row['started'])
            <= datetime.fromisoformat(row['received']) <= datetime.fromisoformat(row['finished']) <= cutoff
        }
    except (OSError, KeyError, TypeError, ValueError, OverflowError):
        return {}


def _sample(symbol: str, day: date, window: _Window) -> dict:
    sent = access.now()

    def guard() -> None:
        nonlocal sent
        sent = access.now()
        if not window[0] <= sent < window[1]:
            raise RuntimeError('Outside observation window')

    params = {'FID_COND_MRKT_DIV_CODE': 'J', 'FID_INPUT_ISCD': symbol}
    body, meta = daily_broker._get('inquire-asking-price-exp-ccn', params, guard, before_send=guard)
    try:
        return _parse(body, meta, symbol, day, sent, window)
    except (ValueError, KeyError, TypeError, OverflowError):
        return {'status': 'invalid'}


def _parse(body: dict, meta: dict, symbol: str, day: date, sent: datetime, window: _Window) -> dict:
    known = datetime.fromisoformat(meta['known_at'])
    if (known.utcoffset() is None or not sent <= known <= access.now()
            or meta['request'] != {'FID_COND_MRKT_DIV_CODE': 'J', 'FID_INPUT_ISCD': symbol}
            or str(body['rt_cd']) != '0'):
        raise ValueError('Unverified KIS request')
    received = known.astimezone(access.KST)
    book, price = body['output1'], body['output2']
    parts = (book, price)
    identity = {
        'stck_shrn_iscd': symbol, 'fid_cond_mrkt_div_code': 'J',
        'bsop_date': day.strftime('%Y%m%d'), 'stck_bsop_date': day.strftime('%Y%m%d'),
    }
    if (not all(isinstance(part, dict) for part in parts)
            or not any('stck_shrn_iscd' in part for part in parts)
            or any(part[k] != v for part in parts for k, v in identity.items() if k in part)):
        raise ValueError('Unverified KIS identity')
    # FHKST01010200 generally supplies only the KST quote clock, not a business date.
    dated = any('bsop_date' in part or 'stck_bsop_date' in part for part in parts)
    stamp = book['aspr_acpt_hour']
    if not re.fullmatch('[0-9]{6}', stamp):
        raise ValueError('Invalid KIS clock')
    observed = received.replace(hour=int(stamp[:2]), minute=int(stamp[2:4]), second=int(stamp[4:]), microsecond=0)
    row = {
        'status': 'captured', 'symbol': symbol, 'date_source': 'broker_day' if dated else 'receipt_day',
        'response_sha256': meta['sha256'],
        'as_of': observed.isoformat(), 'received': received.isoformat(),
        'bid': _nonnegative(book['bidp1']), 'ask': _nonnegative(book['askp1']),
        'bid_size': _nonnegative(book['bidp_rsqn1']), 'ask_size': _nonnegative(book['askp_rsqn1']),
    }
    _book(row, symbol, window)
    return row


def capture(root: Path, day: date, slot: str, symbols: set[str], *, online: bool = False) -> dict:
    attempted = captured = 0

    def result(status: str) -> dict:
        return {'status': status, 'attempted': attempted, 'captured': captured}

    if online is not True:
        return result('offline')
    if not isinstance(symbols, set) or any(type(s) is not str or not KRX_SHORT_CODE_PATTERN.fullmatch(s) for s in symbols):
        raise ValueError('Expected canonical KRX stock codes')
    if type(day) is not date or day != access.now().date() or not KRX_EXCHANGE_CALENDAR.is_session(day.isoformat()):
        return result('outside_slot')
    window = _window(day, slot)
    if not window[0] <= access.now() < window[1]:
        return result('outside_slot')
    path = _path(root, day, slot)
    lock = path.with_name(f'.{path.name}.lock')
    if lock.exists() or lock.is_symlink():
        _private(lock, directory=False)
        if lock.stat().st_nlink != 1:
            raise ValueError('Invalid capture lock')
    with checkpoint_file_lock(path) as acquired:
        if not acquired:
            return result('busy')
        state = _load(path, day, slot)
        rows = state['attempts']
        if any(row['status'] not in ('captured', 'invalid') for row in rows.values()):
            return result('halted')
        ready_at = max((datetime.fromisoformat(row['finished']) + _GAP for row in rows.values()), default=window[0])
        for symbol in sorted(symbols - rows.keys()):
            if len(rows) >= _CAP[slot]:
                return result('limited')
            if ready_at >= window[1]:
                return result('partial' if attempted else 'outside_slot')
            remaining = (ready_at - access.now()).total_seconds()
            if remaining > _GAP.total_seconds():
                return result('halted')
            if remaining > 0:
                sleep(remaining)
            started = access.now()
            if not ready_at <= started < window[1]:
                return result('partial' if attempted else 'outside_slot')
            rows[symbol] = {'status': 'reserved', 'started': started.isoformat()}
            _save(path, state)
            attempted += 1
            try:
                sample = _sample(symbol, day, window)
            except Exception:  # noqa: BLE001 - provider faults stop the slot. Do not persist credential-bearing text.
                sample = {'status': 'halted'}
            finished = access.now()
            rows[symbol].update(sample, finished=finished.isoformat())
            _save(path, state)
            if sample['status'] == 'halted':
                return result('halted')
            captured += int(sample['status'] == 'captured')
            ready_at = finished + _GAP
    if not attempted:
        return result('reused')
    return result('complete' if attempted == captured else 'partial')
