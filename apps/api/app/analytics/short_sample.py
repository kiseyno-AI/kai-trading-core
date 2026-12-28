"""Single opt-in KIS batch for research. No exchange timestamp or execution evidence."""

import json
import os
import re
from datetime import date, datetime, timedelta
from pathlib import Path

from app.agent_cli.runner import strict_json
from app.analytics.short_reaction import _stock_price
from app.internal.exact_repair_manifest import canonical_json_sha256
from app.krx_archive import access, daily_broker
from app.krx_archive.openapi import _publish
from app.krx_archive.preopen_auction import _nonnegative, _private
from app.krx_archive.sessions import xkrx
from app.krx_archive.text_documents import _read
from app.krx_archive.times import source_time
from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN


def _params(symbols: set[str]) -> dict:
    if (not isinstance(symbols, set) or not 1 <= len(symbols) <= 30
            or any(type(s) is not str or not KRX_SHORT_CODE_PATTERN.fullmatch(s) for s in symbols)):
        raise ValueError('Expected 1..30 canonical KRX symbols')
    params = {}
    for index, symbol in enumerate(sorted(symbols), 1):
        params[f'FID_COND_MRKT_DIV_CODE_{index}'] = 'J'
        params[f'FID_INPUT_ISCD_{index}'] = symbol
    return params


def _save(path: Path, data: dict) -> None:
    _publish(path, json.dumps({'data': data, 'digest': canonical_json_sha256(data)}).encode())
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _load(path: Path) -> dict:
    record = strict_json(_read(path, 32_768))
    data = record['data']
    if not isinstance(data, dict) or record['digest'] != canonical_json_sha256(data):
        raise ValueError('Corrupt sample')
    return data


def _slot(day: date) -> tuple[datetime, datetime]:
    start = xkrx().session_open(day.isoformat()).to_pydatetime() + timedelta(minutes=5)
    return start, start + timedelta(minutes=1)


def _rows(output: list, symbols: set[str], day: date) -> dict:
    result: dict[str, list[int | None]] = {}
    seen = set()
    for row in output:
        if not isinstance(row, dict):
            continue
        code = row.get('inter_shrn_iscd')
        if not isinstance(code, str) or code not in symbols:
            continue
        if code in seen:
            result.pop(code, None)
            continue
        seen.add(code)
        actions = ''.join(f"{row.get('mrkt_trtm_cls_name', '')} {row.get('hour_cls_code', '')}".split())
        if (('trht_yn' in row and row['trht_yn'] != 'N')
                or any(tag in actions for tag in ('정지', '정리매매', '단일가', '장종료', '시간외', '휴장'))):
            continue
        supplied_dates = [row[k] for k in ('stck_bsop_date', 'bsop_date') if k in row]
        if any(value != day.strftime('%Y%m%d') for value in supplied_dates):
            continue
        try:
            values = [_nonnegative(row[k]) for k in ('inter2_oprc', 'inter2_prpr', 'inter2_bidp', 'inter2_askp')]
            volume = _nonnegative(row['acml_vol'])
            if not all(map(_stock_price, values)) or values[2] >= values[3] or not volume:
                continue
            prior = _nonnegative(row.get('inter2_prdy_clpr') or '0')
            result[code] = [*values, prior if _stock_price(prior) else None, volume,
                            'trht_yn' not in row, not supplied_dates]
        except (KeyError, TypeError, ValueError):
            continue
    return result


def capture_sample(root: Path, session: date, symbols: set[str]) -> dict:
    """Reserve one attempt per private root and session, even on a crash."""
    _private(root)
    if root.resolve() != root:
        raise ValueError('Expected physical sample path')
    params = _params(symbols)
    now = access.now()
    outside = {'status': 'outside_slot', 'captured': 0}
    if type(session) is not date or session != now.date() or not xkrx().is_session(str(session)):
        return outside
    start, end = _slot(session)
    if not start <= now < end:
        return outside
    claim = {'session': str(session), 'request': params, 'reserved_at': now.isoformat()}
    destination = root / f'short-{session}.json'
    try:
        if destination.exists() or destination.is_symlink():
            return {'status': 'reserved', 'captured': 0}
        _save(destination.with_suffix('.reserved'), claim)
    except FileExistsError:
        return {'status': 'reserved', 'captured': 0}

    sent = now

    def guard():
        nonlocal sent
        sent = access.now()
        if not now <= sent < end:
            raise ValueError('Expired sample')

    try:
        body, meta = daily_broker._get('intstock-multprice', params, guard, before_send=guard)
        at = source_time(meta['known_at'])
        if (not sent <= at <= access.now() or at >= end or meta['request'] != params
                or not re.fullmatch('[0-9a-f]{64}', meta['sha256'])
                or str(body['rt_cd']) != '0' or not isinstance(body['output'], list)):
            raise ValueError('Invalid sample response')
        rows = _rows(body['output'], symbols, session)
        _save(destination, {'claim': canonical_json_sha256(claim), 'received_at': at.isoformat(),
                            'response_sha256': meta['sha256'], 'rows': rows})
    except Exception:  # noqa: BLE001 - provider diagnostics can contain secrets
        return {'status': 'unavailable', 'captured': 0}
    return {'status': 'captured' if len(rows) == len(symbols) else 'partial', 'captured': len(rows)}


def load_sample(root: Path, session: date, symbols: set[str], cutoff: datetime) -> dict[str, dict]:
    """Expose only the original roster's receipt-time sample, strictly before cutoff."""
    if type(session) is not date or cutoff.utcoffset() is None:
        return {}
    try:
        _private(root)
        path = root / f'short-{session}.json'
        claim = _load(path.with_suffix('.reserved'))
        data = _load(path)
        start, end = _slot(session)
        at = source_time(data['received_at'])
        rows = data['rows']
        if (claim['session'] != str(session) or claim['request'] != _params(symbols)
                or data['claim'] != canonical_json_sha256(claim)
                or not re.fullmatch('[0-9a-f]{64}', data['response_sha256'])
                or not start <= source_time(claim['reserved_at']) <= at < end or at >= cutoff
                or not isinstance(rows, dict) or not rows.keys() <= symbols):
            return {}
        result = {}
        for code, (opening, last, bid, ask, prior, volume, unknown_halt, unknown_day) in rows.items():
            if (not all(map(_stock_price, (opening, last, bid, ask))) or bid >= ask
                    or type(volume) is not int or volume <= 0
                    or type(unknown_halt) is not bool or type(unknown_day) is not bool
                    or (prior is not None and not _stock_price(prior))):
                return {}
            result[code] = {
                'status': 'receipt_only', 'received_at': at.isoformat(),
                'halt_status_unverified': unknown_halt, 'business_day_unverified': unknown_day,
                'open_to_snapshot_bps': round((last - opening) * 10000 / opening, 4),
                'quoted_spread_bps': round((ask - bid) * 20000 / (ask + bid), 4),
                'gap_bps': round((opening - prior) * 10000 / prior, 4) if prior else None,
            }
        return result
    except (OSError, KeyError, TypeError, ValueError, OverflowError, RecursionError):
        return {}
