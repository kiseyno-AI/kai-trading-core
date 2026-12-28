"""Bounded, private evidence from OpenDART. Filing text is untrusted data."""

import re
from collections import Counter
from datetime import date
from hashlib import sha256
from html.parser import HTMLParser

from .daily_distributions import _source

_KINDS = {
    '단일판매ㆍ공급계약체결': 'contract',
    '단일판매ㆍ공급계약해지': 'termination',
    '유상증자결정': 'financing',
    '전환사채권발행결정': 'financing',
    '신주인수권부사채권발행결정': 'financing',
    '자기주식취득결정': 'buyback',
    '자기주식처분결정': 'disposal',
    '주식소각결정': 'cancellation',
}


def event_kind(title: str) -> str | None:
    """Match the whole filing name, never a rumour or a subsidiary's notice."""
    name = re.sub(r'^\[(?:기재|첨부)?정정\]', '', title)
    if name.startswith('주요사항보고서(') and name.endswith(')'):
        name = name[len('주요사항보고서('):-1]
    return _KINDS.get(name.replace('·', 'ㆍ'))


def material_events(clocks: list[dict], day: date, spac_receipts: set[str]) -> list[dict]:
    """Only checked same-session notices. Preserve separate revision receipts."""
    if not isinstance(clocks, list):
        raise ValueError('missing disclosure clocks')
    selected: dict[str, dict] = {}
    keys = ('receipt_no', 'corp_code', 'displayed_minute_kst', 'report_name')
    for row in clocks:
        if not isinstance(row, dict):
            raise ValueError('invalid disclosure clock')
        if 'report_name' not in row:  # Includes earlier archives. Never recreate titles.
            continue
        if not all(isinstance(row.get(k), str) for k in keys):
            raise ValueError('invalid event fields')
        number, corp, stamp, title = (row[k] for k in keys)
        kind = event_kind(title)
        if (not re.fullmatch(day.strftime('%Y%m%d') + '[0-9]{6}', number)
                or not re.fullmatch('[0-9]{8}', corp)
                or not re.fullmatch(fr'{day}T(?:[01][0-9]|2[0-3]):[0-5][0-9]\+09:00', stamp)
                or number in spac_receipts or not kind):
            raise ValueError('invalid event identity')
        event = dict(receipt_no=number, corp_code=corp, displayed_minute_kst=stamp,
                     report_name=title, kind=kind, correction=title.startswith('['))
        if selected.setdefault(number, event) != event:
            raise ValueError('conflicting event receipts')
    # Keep a broad hash sample first. On busy days prefer single originals in
    # the remaining slots, without using later price moves or adding requests.
    ordered = sorted(selected.values(), key=lambda event: sha256(event['receipt_no'].encode()).digest())
    if len(ordered) > 20:
        counts = Counter(event['corp_code'] for event in ordered)
        ordered[10:] = sorted(
            ordered[10:], key=lambda event: event['correction'] or counts[event['corp_code']] != 1
        )
    return ordered[:20]


class _Text(HTMLParser):
    """Extract text, never follow links or resolve external entities."""

    def __init__(self, corp: str):
        super().__init__()
        self.corp = corp
        self.parts: list[str] = []
        self.hidden = False

    def handle_starttag(self, tag, attrs):
        if tag in ('style', 'script'):
            self.hidden = True
        if tag == 'company-name':
            for name, value in attrs:
                if name == 'aregcik' and value and value != self.corp:
                    raise ValueError('filing issuer mismatch')

    def handle_endtag(self, tag):
        if tag in ('style', 'script'):
            self.hidden = False

    def handle_data(self, data):
        if not self.hidden and (part := ' '.join(data.split())):
            self.parts.append(part)


def material_document(raw: bytes, event: dict) -> dict:
    source = _source(raw, event['receipt_no'])
    if re.search(r'<!ENTITY', source, re.I) or not re.search(r'<(?:html|document)\b', source, re.I):
        raise ValueError('invalid filing markup')
    parser = _Text(event['corp_code'])
    parser.feed(source)
    parser.close()
    text = '\n'.join(parser.parts)
    if not text or len(text.encode()) > 1024**2:
        raise ValueError('invalid filing text size')
    return dict(event, sha256=sha256(raw).hexdigest(), text=text)
