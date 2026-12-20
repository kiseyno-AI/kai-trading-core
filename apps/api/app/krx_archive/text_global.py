"""Weekly, opt-in personal GPR research archive. No trading service dependencies."""
from __future__ import annotations

import hashlib
import io
import json
import os
import stat
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic

import httpx
import numpy as np
import pandas as pd

from . import access

URL = 'https://www.matteoiacoviello.com/gpr_files/data_gpr_daily_recent.dta'
_LIMIT = 4 * 1024 * 1024
_SERIES = ['GPRD', 'GPRD_ACT', 'GPRD_THREAT']


def _rows(data: bytes, observed: datetime) -> list[dict]:
    if not 0 < len(data) <= _LIMIT or not data.startswith(b'<stata_dta>'):
        raise ValueError('invalid daily GPR file')
    frame = pd.read_stata(io.BytesIO(data), columns=['DAY', 'date', *_SERIES], convert_categoricals=False)
    days = frame['date']
    if (frame.empty or not pd.api.types.is_datetime64_any_dtype(days)
            or not days.eq(pd.date_range('1985-01-01', periods=len(days))).all()
            or not days.dt.strftime('%Y%m%d').eq(frame['DAY']).all()
            or not timedelta() <= observed.date() - days.iloc[-1].date() <= timedelta(days=14)):
        raise ValueError('incomplete or stale GPR dates')
    for column in _SERIES:
        values = frame[column]
        if (not pd.api.types.is_numeric_dtype(values) or not np.isfinite(values).all()
                or (values < 0).any() or not values.any()):
            raise ValueError('invalid daily GPR values')
    return frame[_SERIES].assign(day=days.dt.strftime('%Y-%m-%d')).to_dict('records')


def _private(path: Path, *, directory: bool = False) -> None:
    check = stat.S_ISDIR if directory else stat.S_ISREG
    info = path.lstat()
    if (not check(info.st_mode) or path.resolve() != path or info.st_uid != os.getuid()
            or info.st_mode & 0o077):
        raise ValueError('private absolute GPR archive expected')


def _download() -> bytes:
    deadline = monotonic() + 15
    body = bytearray()
    with httpx.stream('GET', URL, timeout=5, follow_redirects=False, trust_env=False,
                      headers={'Accept-Encoding': 'identity'}) as response:
        response.raise_for_status()
        if response.status_code != 200 or response.headers.get('Content-Encoding', 'identity') != 'identity':
            raise ValueError('expected an uncompressed GPR response')
        for block in response.iter_raw():
            if monotonic() > deadline or len(body) + len(block) > _LIMIT:
                raise ValueError('GPR response limit exceeded')
            body.extend(block)
    return bytes(body)


def refresh_gpr(root: Path, *, source: bytes | None = None, online: bool = False) -> Path | None:
    """Archive a complete provider vintage once per KST ISO week, retaining revisions."""
    if not root.is_absolute() or root.resolve() != root or (source is not None and online):
        raise ValueError('invalid GPR archive request')
    if not root.exists() and source is None and not online:
        return None
    root.mkdir(mode=0o700, exist_ok=True)
    _private(root, directory=True)
    now = access.now()
    week = now.strftime('%G-W%V')
    target = root / f'{week}.json'
    if target.exists():
        _private(target)
        return target
    if source is None:
        # Monday US publication. Claim before doing any I/O, including failed requests.
        if not online or (now.weekday(), now.hour) < (1, 18):
            return None
        try:
            fd = os.open(root / f'{week}.attempt', os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            return None
        with os.fdopen(fd, 'w') as claim:
            claim.write(now.isoformat())
            claim.flush()
            os.fsync(claim.fileno())
        source = _download()
    observed = access.now()
    snapshot = {'source_url': URL, 'observed_at': observed.isoformat(),
                    'sha256': hashlib.sha256(source).hexdigest(), 'rows': _rows(source, observed)}
    with TemporaryDirectory(dir=root) as temp:
        stage = Path(temp) / 'snapshot'
        stage.write_text(json.dumps(snapshot, allow_nan=False), encoding='utf-8')
        stage.chmod(0o400)
        os.link(stage, target)
    return target


def read_gpr(root: Path, *, before: datetime) -> dict | None:
    """The observation time, including for old or revised rows, is the information cutoff."""
    if before.utcoffset() is None:
        raise ValueError('aware cutoff required')
    if not root.exists():
        return None
    _private(root, directory=True)
    for path in sorted(root.glob('????-W??.json'), reverse=True):
        _private(path)
        snapshot = json.loads(path.read_bytes())
        if datetime.fromisoformat(snapshot['observed_at']) < before:
            return snapshot
    return None
