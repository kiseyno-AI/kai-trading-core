"""Local attestations of KRX permissions. No credentials or online probes."""
from __future__ import annotations

import json
import os
import stat
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

KST = ZoneInfo('Asia/Seoul')
OFFICIAL_DAILY_LIMIT = 10_000  # KRX Open API terms, Article 8(4), per key across services.
LOCAL_DAILY_LIMIT = 60
LAST_SERVICE_DAY = date(2027, 1, 29)  # KRX notice of 2026-12-14, inclusive.
PATHS = {
    'kospi': 'sto/stk_bydd_trd', 'kosdaq': 'sto/ksq_bydd_trd', 'etf': 'etp/etf_bydd_trd',
    'kospi-index': 'idx/kospi_dd_trd', 'kosdaq-index': 'idx/kosdaq_dd_trd',
}


class Refused(ValueError):
    """A local explanation safe to display without any account or response content."""


def now() -> datetime:
    return datetime.now(KST)


@dataclass(frozen=True)
class Approval:
    markets: tuple[str, ...] = ()
    until: date | None = None
    limit: int = LOCAL_DAILY_LIMIT

    def require(self, today: date, market: str | None = None) -> None:
        if today > LAST_SERVICE_DAY:
            raise Refused('service ended')
        if not self.until or not self.markets or (market and market not in self.markets):
            raise Refused('service approval unconfirmed')
        if today > self.until:
            raise Refused('access expired')


def approval() -> Approval:
    path = Path.home() / '.config/kai-krx-openapi/access.json'
    if path.resolve() != path:
        raise Refused('invalid approval path')
    try:
        info = path.stat()
    except FileNotFoundError:
        return Approval()
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o600 or info.st_size > 4096):
        raise Refused('invalid approval file')
    data = json.loads(path.read_bytes())
    if not isinstance(data, dict) or set(data) != {'approved_markets', 'valid_until', 'daily_limit'}:
        raise Refused('invalid approval settings')
    markets, until, limit = data['approved_markets'], data['valid_until'], data['daily_limit']
    if (not isinstance(markets, list) or any(m not in PATHS for m in markets)
            or type(limit) is not int or limit <= 0):
        raise Refused('invalid approval scope or limit')
    return Approval(tuple(sorted(set(markets))), date.fromisoformat(until) if until is not None else None,
                    min(limit, LOCAL_DAILY_LIMIT, OFFICIAL_DAILY_LIMIT))
