"""Read the displayed minute from a saved DART recent disclosures list."""

from __future__ import annotations

import argparse
import json
import re
from collections import Counter
from collections.abc import Iterable
from datetime import date
from hashlib import sha256
from html.parser import HTMLParser
from pathlib import Path

from .filing_documents import event_kind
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
        self.spac_issuer = False
        self.spac_links: set[str] = set()
        self.report_names: dict[str, str] = {}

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
            if len(self.rows[-1]) == 1:
                issuer = ''.join(self.cell.split())
                self.spac_issuer = bool(re.search(r'(?:기업인수목적|스팩)(?:[0-9]+호)?(?:주식회사)?$', issuer))
            elif len(self.rows[-1]) == 2:
                title = ''.join(self.cell.split())
                if event_kind(title):
                    self.report_names[self.link] = title
                elif self.spac_issuer and re.fullmatch(
                    r'(?:\[[^]]*정정\])?(?:사업|반기|분기)보고서(?:\([0-9]{4}\.[0-9]{2}\))?', title,
                ):
                    self.spac_links.add(self.link)
            self.rows[-1].append(self.link or self.cell.strip())
        elif tag == 'table':
            self.closed = True
            self.in_table = False


def _read_page(raw: bytes, parser: _DisclosureList, requested_day: date | None):
    markup = raw.decode('utf-8')
    parser.feed(markup)
    parser.close()
    if not parser.closed or not parser.rows or parser.rows[0] != _COLUMNS:
        raise ValueError('unexpected disclosure table')
    # The official empty response has no date or footer. Only the requesting collector
    # can bind it to a day. Never infer that date for arbitrary archived HTML.
    if requested_day and parser.rows[1:] == [['검색된 자료가 없습니다.']]:
        empty = re.findall(r'<h4>\s*(전체|5%ㆍ임원보고)\s*(?:&nbsp;)?<span[^>]*>0</span>건\s*</h4>', markup)
        totals = re.findall(r'<input[^>]*name="totalCnt"[^>]*value="([^"]*)"', markup)
        if len(empty) == 1 and totals == ['0'] and 'class="pageInfo"' not in markup:
            return empty[0], requested_day, 0, 1, []
        raise ValueError('unconfirmed empty disclosure section')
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


def read_clock_page(
    raw: bytes, seen: set[str], *, requested_day: date | None = None,
) -> tuple[dict, list[dict], list[str]]:
    """Validate one list against the batch's receipt IDs, retaining no submitter names."""
    if len(raw) > 2 * 1024**2:
        raise ValueError('invalid disclosure page')
    parser = _DisclosureList()
    spac_receipts = []
    section, day, total, index, rows = _read_page(raw, parser, requested_day)
    source = {'section': section, 'day': day.isoformat(), 'total': total, 'page': index, 'rows': len(rows),
              'sha256': sha256(raw).hexdigest()}
    clocks: list[dict] = []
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
            continue
        clocks.append({'receipt_no': receipt, 'corp_code': corp[1], 'displayed_minute_kst': f'{day}T{hm}+09:00'})
        if previous:
            clocks[-1]['previous_session_prefix'] = True
        elif report in parser.report_names:
            clocks[-1]['report_name'] = parser.report_names[report]
        if report in parser.spac_links:
            spac_receipts.append(receipt)
    return source, clocks, spac_receipts


def audit_clocks(archive: Path, pages: Iterable[Path]) -> dict:
    """Match times to sealed filing identities without updating any financial data."""
    matches = []
    skipped: Counter[str] = Counter()
    sources = []
    seen: set[str] = set()
    page_keys = set()
    sizes: dict[tuple[str, str], int] = {}
    with read_archive(archive / 'filings.sqlite3') as db:
        for page in pages:
            if page.is_symlink() or not page.is_file() or page.stat().st_size > 2 * 1024**2:
                raise ValueError('invalid disclosure page')
            raw = page.read_bytes()
            source, clocks, _ = read_clock_page(raw, seen)
            section, day, index = source['section'], source['day'], source['page']
            if (section, day, index) in page_keys:
                raise ValueError('duplicate disclosure page')
            page_keys.add((section, day, index))
            if sizes.setdefault((section, day), source['total']) != source['total']:
                raise ValueError('disclosure count changed within batch')
            sources.append(source)
            if len(clocks) < source['rows']:
                skipped['date_conflict'] += source['rows'] - len(clocks)
            for clock in clocks:
                event = db.execute(
                    'SELECT symbol FROM filing_events WHERE receipt_no=? AND corp_code=? AND receipt_date=?',
                    (clock['receipt_no'], clock['corp_code'], day),
                ).fetchone()
                if not event or not event[0]:
                    skipped['unmatched'] += 1
                    continue
                matches.append(dict(clock, symbol=event[0]))
    return {'matches': matches, 'skipped': dict(skipped), 'pages': sources}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--archive', type=Path, required=True)
    parser.add_argument('pages', type=Path, nargs='+')
    args = parser.parse_args()
    print(json.dumps(audit_clocks(args.archive, args.pages), ensure_ascii=False))
