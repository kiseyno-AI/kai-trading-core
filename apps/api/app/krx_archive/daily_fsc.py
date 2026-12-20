"""Private T+1 financial public data. Never substitute the collection day for basDt."""

import json
import os
import re
import stat
from collections.abc import Callable
from datetime import date
from decimal import Decimal
from hashlib import sha256
from pathlib import Path

from dotenv import dotenv_values

from .sessions import xkrx

_BASE = 'https://apis.data.go.kr/1160100/'
_ISSUE = 'GetStocIssuInfoService_V3/'
OPERATIONS = {
    'rights': 'GetStocRighScheService_V2/getRighExerReasSche_V2',
    'issues': _ISSUE + 'getStocIssuInfo_V3',
    'release': _ISSUE + 'getLockUpRetuInfo_V3',
    'basic': _ISSUE + 'getItemBasiInfo_V3',
    'stat': _ISSUE + 'getStocIssuStat_V3',
    'etf': 'GetSecuritiesProductInfoService_V3/getETFPriceInfo_V3',
}
_FIELDS = {
    'rights': 'issuCmpyKsdCustNo stckIssuCmpyNm stckIssuRcd rgtExertRcd rgtExertSttgDt rgtExertEdDt',
    'issues': 'isinCd stckIssuCmpyNm stckIssuRcd stckIssuDt issuStckCnt',
    'release': 'isinCd stckIssuCmpyNm rsrnDt rsrnStckCnt afrsRsqtCnt',
    'basic': 'isinCd stckIssuCmpyNm itmsShrtnCd lstgDt lstgAbolDt issuStckCnt',
    'stat': 'crno stckIssuCmpyNm onskTisuCnt pfstTisuCnt',
    'etf': 'isinCd srtnCd clpr nav mkp hipr lopr trqu trPrc vs fltRt',
}
_PAGE_SIZE = 10000
_MAX_PAGES = 4


def _credential(path: Path) -> str:
    if not path.is_absolute():
        raise RuntimeError('expected absolute FSC credentials path')
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, encoding='utf-8') as stream:
            info = os.fstat(stream.fileno())
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
                raise RuntimeError('expected private FSC credentials')
            key = dotenv_values(stream=stream, interpolate=False).get('FSC_SERVICE_KEY')
    except OSError as exc:
        raise RuntimeError('FSC access unavailable') from exc
    if not key or not key.strip():
        raise RuntimeError('FSC access unavailable')
    return key.strip()


def _count(value) -> int:
    if not re.fullmatch('[0-9]{1,9}', str(value)):
        raise ValueError('invalid portal count')
    return int(value)


def _page(raw: bytes, params: dict) -> tuple[list, int, int]:
    if params['serviceKey'].encode() in raw:
        raise ValueError('credential echoed')
    # The service gateway can return an XML access error even for a JSON query.
    if raw.lstrip().startswith(b'<'):
        raise RuntimeError('FSC gateway unavailable')
    try:
        response = json.loads(raw)['response']
        code = response['header']['resultCode']
    except (TypeError, KeyError) as exc:
        raise ValueError('invalid FSC envelope') from exc
    if str(code) in {'22', '23', '30', '31', '32'}:
        raise RuntimeError('FSC access or quota unavailable')
    if str(code) not in ('00', '0'):
        raise ValueError('FSC operation unavailable')
    body = response.get('body', {})
    if not isinstance(body, dict) or 'totalCount' not in body:
        raise ValueError('invalid FSC body')
    size = _count(body.get('numOfRows'))
    total = _count(body.get('totalCount'))
    number = params['pageNo']
    if not 1 <= size <= _PAGE_SIZE or total > _MAX_PAGES * size or _count(body.get('pageNo')) != number:
        raise ValueError('invalid FSC page')
    items = body.get('items')
    if total == 0 and 'items' in body and items in (None, '', {}):
        return [], total, size
    rows = items.get('item') if isinstance(items, dict) else None
    if not isinstance(rows, list) or len(rows) != min(size, total - (number - 1) * size):
        raise ValueError('incomplete FSC page')
    return rows, total, size


def _usable(name: str, row: dict) -> bool:
    # Some stock totals are negative in the source. Keep them for review, never clip to zero.
    for key in _FIELDS[name].split():
        if key.endswith('Cnt') and not re.fullmatch('[0-9]{1,19}', row[key]):
            return False
        if key.endswith('Dt') and row[key]:
            if not re.fullmatch('[0-9]{8}', row[key]):
                return False
            try:
                date.fromisoformat(row[key])
            except ValueError:
                return False
    return name != 'etf' or validate_and_enrich_etf(row)


def validate_and_enrich_etf(row: dict) -> bool:
    """Validate a full-day print and add base_price_krw and premium_pct in place on success."""
    if (
        not all(isinstance(row.get(k), str) for k in _FIELDS['etf'].split())
        or not re.fullmatch(r'KR7[A-Z0-9]{6}[0-9]{3}', row['isinCd'])
        or row['isinCd'][3:9] != row['srtnCd']
        or not re.fullmatch(r'-?[0-9]{1,12}', row['vs'])
        or not re.fullmatch(r'-?(?:[0-9]{1,6}(?:\.[0-9]{1,2})?|\.[0-9]{1,2})', row['fltRt'])
        or not re.fullmatch('[0-9]{4}[A-Z0-9]{2}', row['srtnCd'])
        or not re.fullmatch(r'[0-9]{1,12}(?:\.[0-9]{1,8})?', row['nav'])
        or not all(re.fullmatch('[0-9]{1,19}', row[k]) for k in ('clpr', 'mkp', 'lopr', 'hipr', 'trqu', 'trPrc'))
    ):
        return False
    close, opening, low, high, volume = (int(row[k]) for k in ('clpr', 'mkp', 'lopr', 'hipr', 'trqu'))
    nav = Decimal(row['nav'])
    if not (nav > 0 and volume > 0 and 0 < low <= min(opening, close) <= max(opening, close) <= high):
        return False
    change = int(row['vs'])
    base = close - change
    if (base <= 0 or int(row['trPrc']) <= 0
            or abs(Decimal(row['fltRt']) * base - change * 100) > Decimal('0.005') * base):
        return False
    row['base_price_krw'] = base
    row['premium_pct'] = f'{(close - nav) * 100 / nav:.6f}'
    return True


def collect_fsc(directory: Path, day: date, *, name: str, credentials: Path, fetch: Callable) -> dict:
    source_day = xkrx().previous_session(day.isoformat()).date()
    key = _credential(credentials)
    params = {
        'serviceKey': key,
        'resultType': 'json',
        'numOfRows': _PAGE_SIZE,
        'basDt': source_day.strftime('%Y%m%d'),
    }
    accepted: list[dict] = []
    review: list[dict] = []
    hashes: list[str] = []
    contents: set[str] = set()
    seen: set[str] = set()
    shape = None
    for page in range(1, _MAX_PAGES + 1):
        query = dict(params, pageNo=page)
        raw = fetch(_BASE + OPERATIONS[name], query)
        rows, total, size = _page(raw, query)
        if shape is not None and shape != (total, size):
            raise ValueError('FSC pagination changed')
        shape = total, size
        payload = json.dumps(rows, ensure_ascii=False, sort_keys=True)
        if key in payload:
            raise ValueError('credential echoed')
        digest = sha256(payload.encode()).hexdigest()
        if digest in contents:
            raise ValueError('repeated FSC page')
        contents.add(digest)
        hashes.append(sha256(raw).hexdigest())
        for row in rows:
            if (
                not isinstance(row, dict)
                or row.get('basDt') != params['basDt']
                or not all(isinstance(row.get(k), str) for k in _FIELDS[name].split())
            ):
                raise ValueError('wrong FSC day or schema')
            if name in ('etf', 'basic'):
                if not re.fullmatch('[A-Z0-9]{12}', row['isinCd']) or row['isinCd'] in seen:
                    raise ValueError('missing or duplicate ISIN')
                seen.add(row['isinCd'])
            (accepted if _usable(name, row) else review).append(row)
        if page * size >= total:
            break
    if not accepted and name in ('etf', 'basic', 'stat'):
        raise ValueError('no usable FSC snapshot')
    for filename, records in [('rows.json', accepted), ('review.json', review)]:
        (directory / filename).write_text(json.dumps(records, ensure_ascii=False), encoding='utf-8')
    return {
        'source_day': source_day.isoformat(),
        'operation': OPERATIONS[name],
        'confirm_empty': not accepted and not review,
        'rows': len(accepted),
        'review': len(review),
        'pages': hashes,
    }
