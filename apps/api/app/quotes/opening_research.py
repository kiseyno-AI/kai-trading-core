"""Read the optional frozen KRX event sample. No provider, model or execution calls."""

import os
import re
import stat
from datetime import datetime, timedelta
from pathlib import Path

from app.agent_cli.runner import strict_json
from app.agent_cli.shadow import digest
from app.krx_archive.times import source_time
from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN

_MAX_BYTES = 8 << 20


def _read_panel(root: Path, session: str) -> bytes:
    if not root.is_absolute() or root.resolve() != root:
        raise ValueError('expected absolute private panel path')
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    directory = os.open(root, flags | os.O_DIRECTORY)
    try:
        info = os.fstat(directory)
        if info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ValueError('expected private panel directory')
        fd = os.open(f'{session}-panel.json', flags, dir_fd=directory)
        with os.fdopen(fd, 'rb') as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
                raise ValueError('expected private event panel')
            return stream.read(_MAX_BYTES + 1)
    finally:
        os.close(directory)


def opening_symbols(root: Path, opening: datetime) -> tuple[str, ...]:
    """Check the same pre-open session, sample and original filings as the paper observer."""
    session = str(opening.date())
    data = _read_panel(root, session)
    if len(data) > _MAX_BYTES:
        raise ValueError('oversized event panel')
    record = strict_json(data)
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
    return eligible
