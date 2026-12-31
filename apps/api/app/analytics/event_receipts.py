"""Pre-open, read-only issuer mapping for original DART documents missing from Core."""

import asyncio
import re
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

import httpx
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.agent_cli.runner import strict_json
from app.agent_cli.shadow import digest, publish
from app.analytics.short_disclosures import _clock, _terms
from app.integrations.dart.client import DartClient
from app.krx_archive import access
from app.krx_archive.filing_documents import event_kind, material_events
from app.krx_archive.preopen_auction import _private
from app.krx_archive.sessions import xkrx
from app.krx_archive.text_documents import _read
from app.krx_archive.times import source_time
from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN


def _documents(archive, day, cutoff):
    folder = archive / 'daily' / str(day)
    observed, clocks = _clock(folder / 'dart', day, cutoff)
    counts = Counter(c['corp_code'] for c in clocks.values() if c.get('report_name'))
    for event in material_events(list(clocks.values()), day, set()):
        if event['correction'] or counts[event['corp_code']] != 1:
            continue
        terms = _terms(folder, event, event['report_name'], cutoff, observed)
        if terms.get('basis') == 'document':
            yield event['receipt_no'], dict(event, document=terms['document_sha256'])


def _present(numbers):
    from app.db import isolated_engine

    with isolated_engine.begin() as db:
        db.exec_driver_sql('SET TRANSACTION READ ONLY')
        db.exec_driver_sql("SET LOCAL statement_timeout = '4s'")
        query = text('SELECT rcept_no FROM dart_disclosure_events WHERE rcept_no = ANY(:numbers)')
        return set(db.scalars(query, {'numbers': list(numbers)}))


def _match(page, event, day, session):
    rows = page['list']
    if (page['status'] != '000' or str(page['page_no']) != '1'
            or str(page['page_count']) != '100' or str(page.get('total_page', 1)) != '1'
            or not isinstance(rows, list) or not 1 <= len(rows) <= 100
            or str(page['total_count']) != str(len(rows))):
        return None
    match = None
    identity = None
    seen = set()
    for row in rows:
        symbol, issuer, title = row.get('stock_code'), row.get('corp_name'), row['report_nm']
        remark = row.get('rm')
        if remark is None:
            remark = ''
        number = row['rcept_no']
        if (row['corp_code'] != event['corp_code'] or row['corp_cls'] not in ('Y', 'K')
                or not isinstance(symbol, str) or not KRX_SHORT_CODE_PATTERN.fullmatch(symbol) or symbol == '000000'
                or number in seen or not re.fullmatch('[0-9]{14}', number)
                or not isinstance(issuer, str) or not issuer.strip() or len(issuer) > 120
                or not title.strip() or not day <= row['rcept_dt'] <= session or number[:8] != row['rcept_dt']
                or not isinstance(remark, str) or any(tag in remark for tag in ('정', '철'))
                or identity not in (None, (symbol, issuer, row['corp_cls']))):
            return None
        identity = symbol, issuer, row['corp_cls']
        seen.add(number)
        if number == event['receipt_no']:
            if row['rcept_dt'] != day or title != event['report_name']:
                return None
            match = {'stock_code': symbol, 'corp_name': issuer, 'remark': remark}
        elif event_kind(title) or any(tag in title for tag in ('정정', '철회', '취소', '해지')):
            return None
    return match


async def _collect(client, missing, day, session, deadline, found):
    for index, (number, event) in enumerate(missing.items()):
        if index:
            await asyncio.sleep(1)
        if access.now() >= deadline:
            break
        page = await client.fetch_disclosure_list(
            corp_code=event['corp_code'], bgn_de=day, end_de=session,
            page_count=100, page_no=1, last_reprt_at='N',
        )
        observed = access.now()
        if observed >= deadline:
            break
        row = _match(page, event, day, session)
        if row and not any(client.api_key in value for value in row.values()):
            found[number] = dict(row, observed_at=observed.isoformat())


def prepare(root: Path, archive: Path, session: date) -> dict:
    """Request at most one list page per eligible issuer, once per session."""
    now = access.now()
    calendar = xkrx()
    if now.date() != session or not calendar.is_session(str(session)):
        return {'status': 'outside_slot'}
    opening = calendar.session_open(str(session)).to_pydatetime()
    deadline = opening - timedelta(minutes=30)
    if not opening - timedelta(minutes=45) <= now < deadline:
        return {'status': 'outside_slot'}
    day = calendar.previous_session(str(session)).date()
    path = root / f'{session}.json'
    try:
        if root.resolve() != root or archive.resolve() != archive:
            raise ValueError('unexpected archive path')
        root.mkdir(mode=0o700, exist_ok=True)
        _private(root)
        if path.exists() or path.with_suffix('.reserved').exists():
            return {'status': 'already_attempted'}
        docs = dict(_documents(archive, day, now))
        if not docs:
            return {'status': 'no_documents'}
        # Keep the request bound independent of future changes to material_events.
        if len(docs) > 20:
            return {'status': 'invalid_document_batch'}
        present = _present(docs)
        missing = {n: event for n, event in docs.items() if n not in present}
        if not missing:
            return {'status': 'covered'}
        client = DartClient()
        if not client.api_key or client.base_url != 'https://opendart.fss.or.kr/api':
            return {'status': 'provider_unavailable'}
        claim = {'session': str(session), 'started_at': now.isoformat(), 'documents': digest(docs)}
        publish(path.with_suffix('.reserved'), claim)
        rows: dict = {}
        try:
            asyncio.run(asyncio.wait_for(_collect(
                client, missing, day.strftime('%Y%m%d'), session.strftime('%Y%m%d'), deadline, rows,
            ), timeout=90))
        except (OSError, httpx.HTTPError, RuntimeError, ValueError, KeyError, TypeError,
                AttributeError, OverflowError, RecursionError):
            # Stop at the failed page. Earlier issuers already have independent receipt evidence.
            if not rows:
                return {'status': 'unavailable'}
        data = {'claim': claim, 'rows': rows}
        publish(path, {'data': data, 'digest': digest(data)})
        return {'status': 'completed' if len(rows) == len(missing) else 'partial', 'captured': len(rows)}
    except FileExistsError:
        return {'status': 'already_attempted'}
    except (OSError, SQLAlchemyError, httpx.HTTPError, RuntimeError, ValueError, KeyError, TypeError,
            AttributeError, OverflowError, RecursionError):
        # Provider and database errors may contain private URLs or credentials.
        return {'status': 'unavailable'}


def supplement(root: Path, archive: Path, session: date, cutoff: datetime, rows: list[dict]) -> list[dict]:
    """Retain all original database vintages, including conflicting or corrected rows."""
    path = root / f'{session}.json'
    try:
        if not path.exists():
            return rows
        _private(root)
        saved = strict_json(_read(path, 65536))
        claim = strict_json(_read(path.with_suffix('.reserved'), 2048))
        data = saved['data']
        start = source_time(claim['started_at'])
        opening = xkrx().session_open(str(session)).to_pydatetime()
        if (saved['digest'] != digest(data) or data['claim'] != claim or claim['session'] != str(session)
                or not opening - timedelta(minutes=45) <= start < cutoff <= opening):
            return rows
        day = xkrx().previous_session(str(session)).date()
        docs = dict(_documents(archive, day, start))
        if digest(docs) != claim['documents']:
            return rows
        additions = []
        for number, row in data['rows'].items():
            observed = source_time(row['observed_at'])
            event = docs[number]
            symbol, corp = row['stock_code'], event['corp_code']
            if not (start <= observed < opening - timedelta(minutes=30) and observed < cutoff):
                continue
            if any(r['rcept_no'] == number or ((r['corp_code'] == corp) != (r['stock_code'] == symbol))
                   for r in rows):
                continue
            additions.append({
                'rcept_no': number, 'receipt_date': day, 'report_nm': event['report_name'],
                'stock_code': symbol, 'corp_code': corp, 'corp_name': row['corp_name'], 'remark': row['remark'],
                'created_at': observed, 'updated_at': observed,
            })
        symbols = Counter(r['stock_code'] for r in additions)
        return rows + [r for r in additions if symbols[r['stock_code']] == 1]
    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError, RecursionError):
        return rows
