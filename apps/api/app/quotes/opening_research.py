"""Read the optional frozen KRX event sample. No provider, model or execution calls."""

import logging
import os
import re
import stat
from datetime import datetime, timedelta
from pathlib import Path

from app.agent_cli.runner import strict_json
from app.agent_cli.shadow import digest
from app.krx_archive.times import source_time
from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN

logger = logging.getLogger(__name__)
_BENCHMARK = '069500'


def _read(root: Path, name: str, limit: int) -> dict:
    if not root.is_absolute() or root.resolve() != root:
        raise ValueError('expected absolute private panel path')
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    directory = os.open(root, flags | os.O_DIRECTORY)
    try:
        info = os.fstat(directory)
        if info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ValueError('expected private panel directory')
        fd = os.open(name, flags, dir_fd=directory)
        with os.fdopen(fd, 'rb') as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
                raise ValueError('expected private event panel')
            data = stream.read(limit + 1)
    finally:
        os.close(directory)
    if len(data) > limit:
        raise ValueError('oversized event evidence')
    return strict_json(data)


def _panel(root: Path, opening: datetime) -> tuple[dict, tuple[str, ...]]:
    """Check the same pre-open session, sample and original filings as the paper observer."""
    session = str(opening.date())
    record = _read(root, f'{session}-panel.json', 8 << 20)
    panel = record['panel']
    if (record['digest'] != digest(panel) or panel['status'] != 'available' or panel['session'] != session
            or not opening - timedelta(minutes=30) <= source_time(panel['cutoff'])
            <= source_time(panel['frozen_at']) < opening):
        raise ValueError('invalid pre-open evidence')

    from app.krx_archive.sessions import xkrx

    calendar = xkrx()
    if calendar.session_open(session) != opening or panel['source_day'] != str(calendar.previous_session(session).date()):
        raise ValueError('event session mismatch')
    symbols = panel['symbols']

    def priority(symbol):
        rows = symbols[symbol]
        single = len(rows) == 1 and not rows[0]['correction']
        return (not single, rows[0]['basis'] != 'document', digest([session, symbol]))

    if (not all(KRX_SHORT_CODE_PATTERN.fullmatch(code) for code in symbols)
            or panel['sample'] != sorted(symbols, key=priority)[:30]):
        raise ValueError('unexpected event sample')
    eligible = tuple(
        code for code in panel['sample']
        if len(rows := symbols[code]) == 1 and rows[0]['correction'] is False
        and rows[0]['basis'] == 'document' and re.fullmatch('[0-9]{8}', rows[0].get('corp_code') or '')
    )
    if len(eligible) != panel['coverage']['original_documents']:
        raise ValueError('event coverage mismatch')
    return panel, eligible


def _with_benchmark(symbols: tuple[str, ...], signal: set[str]) -> tuple[str, ...]:
    # Keep a stock ahead of its benchmark when only one pair fits.
    for i, code in enumerate(symbols, 1):
        if code in signal and _BENCHMARK not in symbols:
            return (*symbols[:i], _BENCHMARK, *symbols[i:])
    return symbols


def opening_symbols(root: Path, opening: datetime) -> tuple[str, ...]:
    panel, eligible = _panel(root, opening)
    return _with_benchmark(eligible, set(panel.get('fundamentals', {})))


def _due(root: Path, entry: datetime, today: str, lane: str, horizon: int) -> tuple[str, ...]:
    panel, eligible = _panel(root, entry)
    watch = _read(root, f'{entry.date()}-watch.json', 256 << 10)
    completed = source_time(watch['completed_at'])
    if (watch['session'] != panel['session'] or watch['advisory_only'] is not True
            or watch['panel_digest'] != digest(panel)
            or watch['digest'] != digest({k: v for k, v in watch.items() if k != 'digest'})
            or not entry + timedelta(minutes=6) <= completed < entry + timedelta(minutes=15)):
        raise ValueError('invalid event watch')
    signal = lane == 'signal'
    rows = {row['symbol']: row for row in watch[lane]}
    if len(rows) != len(watch[lane]) or rows.keys() - set(eligible):
        raise ValueError('ambiguous watch membership')
    # Membership and both digests must be unambiguous before isolating bad maturities.
    due = []
    invalid = 0
    for code, row in rows.items():
        if row.get('status') != ('relative_watch' if signal else 'up_watch'):
            continue
        try:
            available = source_time(row.get('available_at'))
        except (TypeError, ValueError, OverflowError):
            invalid += 1
            continue
        if (row.get('last_session') != today or row.get('horizon_sessions') != horizon
                or row.get('evidence_quality') != 'observed'
                or not entry + timedelta(minutes=6) <= available <= completed
                or (signal and (row.get('benchmark') != _BENCHMARK or code not in panel['fundamentals']))):
            invalid += 1
            continue
        due.append(code)
    if invalid:
        logger.warning('Skipping KRX exit rows lane=%s entry=%s invalid_rows=%d', lane, entry.date(), invalid)
    return tuple(due)


def closing_symbols(root: Path, opening: datetime, closing: datetime) -> tuple[str, ...]:
    """Only read the two entry sessions that can mature today, including the entry day."""
    from app.krx_archive.sessions import xkrx

    calendar = xkrx()
    today = str(opening.date())
    if calendar.session_open(today) != opening or calendar.session_close(today) != closing:
        raise ValueError('event session mismatch')
    due = {}
    for lane, horizon in (('short', 3), ('signal', 20)):
        day = calendar.session_offset(today, 1 - horizon)
        entry = calendar.session_open(day).to_pydatetime().astimezone(opening.tzinfo)
        try:
            due[lane] = _due(root, entry, today, lane, horizon)
        except (OSError, LookupError, TypeError, ValueError, RuntimeError, OverflowError, AttributeError) as exc:
            logger.info('Skipping optional KRX exit lane=%s entry=%s (%s)', lane, day.date(), type(exc).__name__)
            due[lane] = ()
    symbols = tuple(dict.fromkeys(due['short'] + due['signal']))
    return _with_benchmark(symbols, set(due['signal']))
