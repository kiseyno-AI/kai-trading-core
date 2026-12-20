"""Read the displayed minute from a saved DART recent disclosures list."""

from __future__ import annotations

import argparse
from collections import Counter
from collections.abc import Iterable
from datetime import date
from hashlib import sha256
from html.parser import HTMLParser
import json
from pathlib import Path
import re

from .history import read_archive
from .sessions import FIRST_DAY, trading_days, xkrx

_COLUMNS = ['시간', '공시대상회사', '보고서명', '제출인', '접수일자', '비고']


class _DisclosureList(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.rows: list[list[str]] = []
        self.cell = ''
        self.in_table = False
        self.closed = False
        self.link = ''

    def handle_starttag(self, tag, attrs):
        if tag == 'table' and dict(attrs).get('class') == 'tbList':
            if self.rows:
                raise ValueError('multiple disclosure tables')
            self.in_table = True
        if not self.in_table:
            return
        if tag == 'tr':
            self.rows.append([])
        elif tag in ('th', 'td', 'a') and not self.rows:
            raise ValueError('unscoped disclosure cell')
        elif tag in ('th', 'td'):
            self.cell = self.link = ''
        elif tag == 'a' and len(self.rows[-1]) in (1, 2):
            self.link += dict(attrs).get('href') or ''

    def handle_data(self, data):
        if self.in_table:
            self.cell += data

    def handle_endtag(self, tag):
        if not self.in_table:
            return
        if tag in ('th', 'td'):
            if not self.rows:
                raise ValueError('unscoped disclosure cell')
            self.rows[-1].append(self.link or self.cell.strip())
        elif tag == 'table':
            self.closed = True
            self.in_table = False


def _read_page(raw: bytes):
    markup = raw.decode('utf-8')
    parser = _DisclosureList()
    parser.feed(markup)
    parser.close()
    if not parser.closed or not parser.rows or parser.rows[0] != _COLUMNS:
        raise ValueError('unexpected disclosure table')
    titles = re.findall(r'<h4>\s*(전체|5%ㆍ임원보고)\s*(?:&nbsp;)?<span[^>]*>([0-9,]+)</span>건\s*'
                        r'\(([0-9]{4})년 ([0-9]{1,2})월 ([0-9]{1,2})일\)\s*</h4>', markup)
    if len(titles) != 1:
        raise ValueError('missing disclosure list date')
    section, total, year, month, day = titles[0]
    if not re.fullmatch(r'[1-9][0-9]*(?:,[0-9]{3})*', total):
        raise ValueError('invalid disclosure count')
    count = int(total.replace(',', ''))
    footer = re.findall(r'<div class="pageInfo">\[([0-9]+)/([0-9]+)\] \[총 ([0-9,]+)건\]</div>', markup)
    if len(footer) != 1:
        raise ValueError('missing page number')
    index, pages = map(int, footer[0][:2])
    expected = min(100, count - (index - 1) * 100)
    if (total != footer[0][2] or pages != (count + 99) // 100 or not 1 <= index <= pages
            or len(parser.rows) - 1 != expected):
        raise ValueError('inconsistent disclosure page size')
    return section, date(int(year), int(month), int(day)), count, index, parser.rows[1:]


def _previous_session_prefix(receipt: str, day: date, hm: str) -> bool:
    if hm != '07:30':
        return False
    try:
        prior = date.fromisoformat(receipt[:8])
    except ValueError:
        return False
    return (FIRST_DAY <= prior < day <= xkrx().last_session.date()
            and trading_days(prior, day) == [prior, day])


def audit_clocks(archive: Path, pages: Iterable[Path]) -> dict:
    """Match times to sealed filing identities without updating any financial data."""
    matches = []
    skipped: Counter[str] = Counter()
    sources = []
    seen = set()
    page_keys = set()
    sizes: dict[tuple[str, date], int] = {}
    with read_archive(archive / 'filings.sqlite3') as db:
        for page in pages:
            if page.is_symlink() or not page.is_file() or page.stat().st_size > 2 * 1024**2:
                raise ValueError('invalid disclosure page')
            raw = page.read_bytes()
            section, day, total, index, rows = _read_page(raw)
            if (section, day, index) in page_keys:
                raise ValueError('duplicate disclosure page')
            page_keys.add((section, day, index))
            if sizes.setdefault((section, day), total) != total:
                raise ValueError('disclosure count changed within batch')
            sources.append(dict(section=section, day=day.isoformat(), total=total, page=index, rows=len(rows),
                                sha256=sha256(raw).hexdigest()))
            for hm, company, report, _, received, _ in rows:
                corp = re.match(r"javascript:openCorpInfoNew\('([0-9]{8})',", company)
                number = re.fullmatch(r'/dsaf001/main\.do\?rcpNo=([0-9]{14})', report)
                if not corp or not number:
                    raise ValueError('invalid disclosure identifiers')
                if not re.fullmatch(r'(?:[01][0-9]|2[0-3]):[0-5][0-9]', hm):
                    raise ValueError('invalid disclosure time')
                receipt = number[1]
                if receipt in seen:
                    raise ValueError('duplicate receipt')
                seen.add(receipt)
                previous = not receipt.startswith(day.strftime('%Y%m%d'))
                if (received != day.strftime('%Y.%m.%d')
                        or (previous and not _previous_session_prefix(receipt, day, hm))):
                    skipped['date_conflict'] += 1
                    continue
                event = db.execute(
                    'SELECT symbol FROM filing_events WHERE receipt_no=? AND corp_code=? AND receipt_date=?',
                    (receipt, corp[1], day.isoformat()),
                ).fetchone()
                if not event or not event[0]:
                    skipped['unmatched'] += 1
                    continue
                matches.append(dict(receipt_no=receipt, corp_code=corp[1], symbol=event[0],
                                    displayed_minute_kst=f'{day}T{hm}+09:00'))
                if previous:
                    matches[-1]['previous_session_prefix'] = True
    return dict(matches=matches, skipped=dict(skipped), pages=sources)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', type=Path, required=True)
    parser.add_argument('pages', type=Path, nargs='+')
    args = parser.parse_args()
    print(json.dumps(audit_clocks(args.archive, args.pages), ensure_ascii=False))
