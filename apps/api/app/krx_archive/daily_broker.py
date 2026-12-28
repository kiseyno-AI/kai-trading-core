"""Research-only KIS market observations. No token issuance, retries or account access."""
import asyncio
import json
import re
from collections.abc import Callable
from datetime import date, timedelta
from hashlib import sha256
from pathlib import Path

import httpx

from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN

from .access import now

# A long invest-opinion window returned 100 rows covering only the final
# months, with no continuation header. Treat this as an observed boundary.
_PAGE_LIMIT = 100
_HOST = 'https://openapi.koreainvestment.com:9443'
_APIS = {
    'intstock-multprice': ('quotations', 'FHKST11300006'),
    'inquire-asking-price-exp-ccn': ('quotations', 'FHKST01010200'),
    'merger-split': ('ksdinfo', 'HHKDB669104C0'),
    'invest-opinion': ('quotations', 'FHKST663300C0'),
    'estimate-perform': ('quotations', 'HHKST668300C0'),
}
_SCHEDULE = ('record_date sht_cd opp_cust_cd opp_cust_nm cust_cd cust_nm merge_type merge_rate '
             'td_stop_dt list_dt odd_amt_pay_dt tot_issue_stk_qty issue_stk_qty seq')


class BrokerUnavailable(RuntimeError):
    retryable = True


def _get(
    api: str, params: dict, guard: Callable[[], None], *, before_send: Callable[[], None] | None = None,
) -> tuple[dict, dict]:
    # Load settings only in the opt-in collector after selecting its environment.
    from app.brokers.kis.client import KISClient
    from app.core.settings import settings

    client = KISClient()
    if client.use_mock or client.base_url != _HOST or not settings.kis_app_key or not settings.kis_app_secret:
        raise RuntimeError('KIS market access unavailable')
    section, transaction = _APIS[api]
    guard()
    cache = client._token_store().load_token()
    if not cache:
        raise BrokerUnavailable('KIS cached access unavailable')
    headers = {
        'authorization': 'Bearer ' + cache.access_token, 'tr_id': transaction, 'custtype': 'P',
        'appkey': settings.kis_app_key, 'appsecret': settings.kis_app_secret,
        'content-type': 'application/json; charset=utf-8', 'accept-encoding': 'identity',
    }
    url = f'{_HOST}/uapi/domestic-stock/v1/{section}/{api}'
    with httpx.Client(timeout=6, follow_redirects=False, trust_env=False) as http:
        asyncio.run(client._wait_for_shared_request_slot(timeout_seconds=1.5))
        if before_send is not None:
            before_send()
        with http.stream('GET', url, params=params, headers=headers) as response:
            if response.status_code != 200 and not response.is_server_error:
                raise RuntimeError('KIS request refused')
            if response.headers.get('tr_cont', '').strip() in ('M', 'F'):
                raise ValueError('incomplete KIS page')
            if response.headers.get('content-encoding', 'identity') != 'identity':
                raise ValueError('unexpected KIS encoding')
            raw = bytearray()
            for chunk in response.iter_bytes():
                raw.extend(chunk)
                if len(raw) > 2**20:
                    raise ValueError('oversized KIS page')
    if response.is_server_error:
        # KIS can signal a quota refusal in an HTTP 500 response.
        if b'EGW00201' in raw:
            raise RuntimeError('KIS rate limit reached')
        raise BrokerUnavailable('KIS server unavailable')
    body = json.loads(raw)
    if not isinstance(body, dict) or str(body.get('rt_cd')) != '0':
        raise RuntimeError('KIS market request unsuccessful')
    decoded = json.dumps(body, ensure_ascii=False)
    if any(secret in decoded for secret in (settings.kis_app_key, settings.kis_app_secret, cache.access_token)):
        raise ValueError('unsafe KIS page')
    return body, {'known_at': now().isoformat(), 'request': params, 'sha256': sha256(raw).hexdigest()}


def _fields(row: object, keys: str) -> dict:
    if not isinstance(row, dict):
        raise ValueError('invalid KIS row')  # noqa: TRY004 - malformed provider data
    fields = {key: row[key] for key in keys.split() if key in row}
    if any(not isinstance(value, str) for value in fields.values()):
        raise ValueError('invalid KIS field')
    return fields


def _rows(raw: object, keys: str, date_field: str, start: date, end: date) -> list[dict]:
    if not isinstance(raw, list) or len(raw) >= _PAGE_LIMIT:
        raise ValueError('missing or possibly truncated KIS rows')
    rows = [_fields(row, keys) for row in raw]
    for row in rows:
        stamp = row.get(date_field, '')
        if not re.fullmatch('[0-9]{8}', stamp) or not start <= date.fromisoformat(stamp) <= end:
            raise ValueError('out-of-window KIS observation')
    return rows


def _save(directory: Path, api: str, data: dict) -> None:
    with (directory / f'{api}.json').open('x', encoding='utf-8') as out:
        json.dump(data, out, ensure_ascii=False)


def collect_mergers(directory: Path, day: date, guard: Callable[[], None]) -> dict:
    """Capture the previous 60 calendar days by record date. Dates are schedules only."""
    start = day - timedelta(days=59)
    body, meta = _get('merger-split', {
        'F_DT': start.strftime('%Y%m%d'), 'T_DT': day.strftime('%Y%m%d'), 'SHT_CD': '', 'CTS': '',
    }, guard)
    rows = _rows(body.get('output1', body.get('output')), _SCHEDULE, 'record_date', start, day)
    if any(not KRX_SHORT_CODE_PATTERN.fullmatch(row.get('sht_cd', '')) for row in rows):
        raise ValueError('invalid KIS schedule identity')
    _save(directory, 'merger-split', dict(meta, schedules=rows))
    return {'schedules': len(rows)}


def _estimate(body: dict, symbol: str) -> dict:
    head = _fields(body.get('output1'), 'sht_cd item_kor_nm estdate rcmd_name capital forn_item_lmtrt')
    if head.get('sht_cd') and head['sht_cd'] not in (symbol, 'A' + symbol):
        raise ValueError('wrong KIS estimate symbol')
    tables: dict[str, list[dict]] = {}
    for key in ('output2', 'output3', 'output4'):
        value = body.get(key)
        if not isinstance(value, list):
            raise ValueError('missing KIS estimate table')  # noqa: TRY004 - malformed provider data
        tables[key] = value
    if all(value == [] for value in tables.values()):
        return dict(output1=head, **tables)
    if not head.get('sht_cd'):
        raise ValueError('missing KIS estimate symbol')
    # Some issuers return dated columns with both numeric matrices explicitly empty.
    financials = (('output2', (6,)), ('output3', (3, 8))) if tables['output2'] or tables['output3'] else ()
    for key, sizes in (*financials, ('output4', (5,))):
        keys = 'dt' if key == 'output4' else 'data1 data2 data3 data4 data5'
        if len(tables[key]) not in sizes:
            raise ValueError('unexpected KIS estimate layout')
        tables[key] = [_fields(row, keys) for row in tables[key]]
        if any(len(row) != len(keys.split()) for row in tables[key]):
            raise ValueError('missing KIS estimate column')
    periods = [row['dt'] for row in tables['output4']]
    if len(set(periods)) != 5 or not all(re.fullmatch(r'[0-9]{4}\.(0[1-9]|1[0-2])E?', p) for p in periods):
        raise ValueError('invalid KIS reporting periods')
    return dict(output1=head, **tables)


def collect_opinions(directory: Path, day: date, symbol: str, guard: Callable[[], None]) -> dict:
    """Capture seven calendar days of dated opinions by broker."""
    if not KRX_SHORT_CODE_PATTERN.fullmatch(symbol):
        raise ValueError('invalid equity code')
    parts: list[dict] = []
    rows: list[dict] = []

    def collect(start: date, end: date) -> None:
        body, opinion = _get('invest-opinion', {
            'FID_COND_MRKT_DIV_CODE': 'J', 'FID_COND_SCR_DIV_CODE': '16633', 'FID_INPUT_ISCD': symbol,
            'FID_INPUT_DATE_1': start.strftime('%Y%m%d'), 'FID_INPUT_DATE_2': end.strftime('%Y%m%d'),
        }, guard)
        raw = body.get('output')
        if isinstance(raw, list) and len(raw) == _PAGE_LIMIT and start < end:
            midpoint = start + timedelta(days=(end - start).days // 2)
            collect(start, midpoint)
            collect(midpoint + timedelta(days=1), end)
            return
        rows.extend(_rows(raw, 'stck_bsop_date mbcr_name invt_opnn invt_opnn_cls_code '
                          'rgbf_invt_opnn rgbf_invt_opnn_cls_code hts_goal_prc stck_prdy_clpr',
                          'stck_bsop_date', start, end))
        parts.append(opinion)

    collect(day - timedelta(days=6), day)
    if any(not row.get('mbcr_name', '').strip() for row in rows):
        raise ValueError('missing KIS broker identity')
    meta = parts[0] if len(parts) == 1 else {'known_at': parts[-1]['known_at'], 'parts': parts}
    _save(directory, 'invest-opinion', dict(meta, opinions=rows))
    return {'opinions': len(rows)}


def collect_estimate(directory: Path, day: date, symbol: str, guard: Callable[[], None]) -> dict:
    """Capture the latest KIS snapshot. The job day never overrides the observation time."""
    if not KRX_SHORT_CODE_PATTERN.fullmatch(symbol):
        raise ValueError('invalid equity code')
    body, estimate = _get('estimate-perform', {'SHT_CD': symbol}, guard)
    tables = _estimate(body, symbol)
    _save(directory, 'estimate-perform', dict(estimate, **tables))
    labels = tables['output4'] if tables['output2'] else []
    return {'estimated_periods': sum(r['dt'].endswith('E') for r in labels)}
