"""As-of DART observations for the independent three-session experiment."""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

from app.agent_cli.runner import strict_json
from app.krx_archive.access import KST
from app.krx_archive.filing_documents import event_kind
from app.krx_archive.sessions import xkrx
from app.krx_archive.text_documents import _read, read_filing
from app.krx_archive.times import source_time
from app.market.symbol_codes import is_canonical_krx_short_code


def verified_issuer(event: dict) -> str | None:
    code = event.get('corp_code')
    return code if isinstance(code, str) and re.fullmatch('[0-9]{8}', code) else None


def _clock(folder: Path, day: date, cutoff: datetime) -> tuple[datetime, dict]:
    receipt = strict_json(_read(folder / 'receipt.json', 65536))
    captured = source_time(receipt['observed_at'])
    if receipt['session'] != str(day) or captured >= cutoff or captured.date() < day:
        raise ValueError('clock unavailable')
    data = strict_json(_read(folder / 'clock.json', 4 << 20))
    entries = {item['receipt_no']: item for item in data['clocks']}
    if len(entries) != receipt['clocks'] or len(entries) != len(data['clocks']):
        raise ValueError('inconsistent clock size')
    for key in data['spac_receipts']:
        entries.pop(key, None)
    return captured, entries


def _terms(folder: Path, item: dict, title: str, cutoff: datetime, known: datetime) -> dict:
    """Never guess a ratio from surrounding amounts or amendment comparison tables."""
    directory = folder / ('material-' + item['receipt_no'])
    if not directory.exists():
        return {}
    try:
        ref, doc = read_filing(directory, date.fromisoformat(folder.name))
        if (
            doc['report_name'] != title
            or ref['corp_code'] != item['corp_code']
            or doc['displayed_minute_kst'] != item['displayed_minute_kst']
        ):
            return {'document_status': 'mismatch'}
        captured = source_time(ref['known_at'])
        if captured >= cutoff:
            return {}
    except (ValueError, OSError, KeyError, TypeError, OverflowError):
        return {'document_status': 'invalid'}
    body = doc['text']
    ratio = None
    if ref['kind'] == 'contract' and not ref['correction']:
        lines = [''.join(line.split()) for line in body.splitlines()]
        labels = [i for i, t in enumerate(lines) if t in ('매출액대비(%)', '최근매출액대비(%)')]
        if len(labels) == 1 and labels[0] + 1 < len(lines):
            value = lines[labels[0] + 1]
            if re.fullmatch(r'[0-9]{1,6}(?:\.[0-9]{1,6})?', value) and float(value) > 0:
                ratio = value
    return {
        'basis': 'document',
        'excerpt': body[:3000],
        'truncated': len(body) > 3000,
        'sales_pct': ratio,
        'document_sha256': ref['sha256'],
        'known_at': max(captured, known).astimezone(KST).isoformat(),
    }


def disclosure_panel(
    daily: Path,
    session: date,
    cutoff: datetime,
    rows: Iterable[Mapping[str, Any]],
) -> dict:
    """Match by issuer and receipt. A mutable row is usable only in its observed vintage."""
    calendar = xkrx()
    day = calendar.previous_session(str(session)).date()
    if cutoff.utcoffset() is None or not calendar.session_close(str(day)) < cutoff <= calendar.session_open(
        str(session)
    ):
        raise ValueError('expected a pre-open cutoff')
    result = {
        'session': str(session),
        'source_day': str(day),
        'cutoff': cutoff.astimezone(KST).isoformat(),
        'status': 'available',
        'symbols': {},
        'skipped': {},
    }
    folder = daily / str(day)
    try:
        observed, clocks = _clock(folder / 'dart', day, cutoff)
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        return {**result, 'status': 'clock_unavailable'}
    events = defaultdict(list)
    skipped: Counter[str] = Counter()
    # Legacy clocks lack titles. For newer ones also require reverse coverage:
    # an absent DB row must not conceal a correction already seen on the public list.
    unmatched = {n: item['corp_code'] for n, item in clocks.items() if item.get('report_name')}
    start = calendar.session_offset(str(day), -20).date()
    history: dict[tuple[str, str, str], set[tuple[date, str]]] = defaultdict(set)
    conflicts: set[str] = set()
    for row in rows:
        created, updated = row['created_at'], row['updated_at']
        if isinstance(created, datetime) and created.utcoffset() is not None and created >= cutoff:
            continue
        if row['receipt_date'] is None:
            continue
        # A later sync can change the title, including amendment markers.
        if (
            not all(isinstance(t, datetime) and t.utcoffset() is not None for t in (created, updated))
            or not created <= updated < cutoff
        ):
            if day <= row['receipt_date'] <= session:
                skipped['vintage'] += 1
                if row['rcept_no'] in clocks:
                    conflicts.add(clocks[row['rcept_no']]['corp_code'])
            continue
        title = row['report_nm']
        kind = event_kind(title)
        if start <= row['receipt_date'] < day:
            if (kind and not title.startswith('[')
                    and re.fullmatch(row['receipt_date'].strftime('%Y%m%d') + '[0-9]{6}', row['rcept_no'])):
                key = row['corp_code'], row['stock_code'], kind
                history[key].add((row['receipt_date'], row['rcept_no']))
            continue
        if day < row['receipt_date'] <= session:
            if kind or any(tag in title for tag in ('정정', '철회', '취소', '해지')):
                conflicts.add(row['corp_code'])
            continue
        if not kind or row['receipt_date'] != day:
            continue
        number, corp, symbol = row['rcept_no'], row['corp_code'], row['stock_code']
        item = clocks.get(number)
        if (
            not item
            or not re.fullmatch(day.strftime('%Y%m%d') + '[0-9]{6}', number)
            or not re.fullmatch('[0-9]{8}', corp)
            or corp != item.get('corp_code')
            or not is_canonical_krx_short_code(symbol)
            or symbol != symbol.strip()
            or item.get('report_name', title) != title
        ):
            conflicts.add(corp)
            skipped['identity'] += 1
            continue
        stamp = item.get('displayed_minute_kst')
        if not isinstance(stamp, str) or not re.fullmatch(rf'{day}T(?:[01][0-9]|2[0-3]):[0-5][0-9]\+09:00', stamp):
            conflicts.add(corp)
            skipped['release'] += 1
            continue
        released = source_time(stamp)
        if released > created or released >= observed:
            conflicts.add(corp)
            skipped['vintage'] += 1
            continue
        if any(tag in (row.get('remark') or '') for tag in ('정', '철')):
            conflicts.add(corp)
            skipped['superseded'] += 1
            continue
        known = max(observed, updated, released + timedelta(minutes=1))
        if known >= cutoff:
            conflicts.add(corp)
            skipped['vintage'] += 1
            continue
        phase = 'after_close' if released >= calendar.session_close(str(day)) else 'before_close'
        event = {
            'receipt_no': number,
            'corp_code': corp,
            'title': title,
            'kind': kind,
            'phase': phase,
            'correction': title.startswith('['),
            'basis': 'title',
            'displayed_minute_kst': stamp,
            'known_at': known.astimezone(KST).isoformat(),
        }
        if row.get('corp_name'):
            event['issuer'] = row['corp_name']
        event.update(_terms(folder, item, title, cutoff, known))
        unmatched.pop(number, None)
        events[symbol].append(event)
    conflicts.update(unmatched.values())
    for symbol in list(events):
        if any(event['corp_code'] in conflicts for event in events[symbol]):
            skipped['conflict'] += len(events.pop(symbol))
            continue
        for event in events[symbol]:
            seen = history.get((event['corp_code'], symbol, event['kind']))
            event['prior_same_kind_20'] = None
            if seen:
                last, number = max(seen)
                event['prior_same_kind_20'] = {'observed': len(seen), 'last_date': str(last),
                                               'last_receipt': number}
    return {
        **result,
        'status': 'partial' if skipped else 'available',
        'symbols': dict(events),
        'skipped': dict(skipped),
    }
