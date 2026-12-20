"""Bounded public snapshots in a fresh private staging directory, published by the caller."""

import json
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from urllib.parse import urlencode

from .actions import archive_actions
from .disclosure_clock import read_clock_page
from .history import read_archive

_MAX_DART_PAGES = 64


def collect_kind(directory: Path, day: date, get: Callable[[str], bytes]) -> dict:
    """Refresh overlapping windows so a delayed listing can be reconciled with its exit."""
    start = day - timedelta(days=29)
    exports = {
        'listings.xls': ('listinvstg/listingcompany', {
            'method': 'searchListingTypeSub', 'forward': 'listingtype_down',
            'listTypeArrStr': '01|02|03|04|05|', 'secuGrpArrStr': '0|ST|FS|MF|SC|RT|IF|DR|'}),
        'delisting.xls': ('investwarn/delcompany', {'method': 'searchDelCompanySub', 'forward': 'delcompany_down'}),
        'changes.xls': ('corpgeneral/stockissuelist', {
            'method': 'searchStockIssueList', 'forward': 'download', 'listingType': '3', 'marketType': 'all'}),
    }
    for name, (path, params) in exports.items():
        query = urlencode(dict(params, fromDate=start, toDate=day, currentPageSize=3000, pageIndex=1))
        raw = get(f'https://kind.krx.co.kr/{path}.do?{query}')
        with (directory / name).open('xb') as out:
            out.write(raw)
    with read_archive(archive_actions(directory, directory)) as db:
        if db.execute("""
            SELECT 1 FROM (
                SELECT effective_date AS d FROM actions UNION ALL
                SELECT day FROM kind_transfers UNION ALL
                SELECT proposed_day FROM kind_issues
            ) WHERE d NOT BETWEEN ? AND ? LIMIT 1
        """, (start.isoformat(), day.isoformat())).fetchone():
            raise ValueError('KIND data outside requested window')
        return json.loads(db.execute('SELECT counts FROM archive_metadata').fetchone()[0])


def collect_dart(directory: Path, day: date, get: Callable[[str], bytes]) -> dict:
    """Require complete lists before writing the observed minutes for later issuer matching."""
    pages: list[dict] = []
    clocks: list[dict] = []
    spac_receipts: list[str] = []
    seen: set[str] = set()
    for section, group in [('전체', ''), ('5%ㆍ임원보고', 'O')]:
        total = None
        index = 1
        while total is None or (index - 1) * 100 < total:
            query = urlencode({
                'selectDate': day.strftime('%Y.%m.%d'), 'currentPage': index,
                'pageGrouping': group, 'sort': '', 'series': '', 'mdayCnt': 0,
            })
            url = f'https://dart.fss.or.kr/dsac001/search.ax?{query}'
            page, rows, reports = read_clock_page(get(url), seen, requested_day=day)
            if (page['day'], page['section'], page['page']) != (day.isoformat(), section, index):
                raise ValueError('unexpected DART session, section or page')
            if total is None:
                total = page['total']
                reserve = 1 if section == '전체' else 0  # Include at least the first ownership page.
                if len(pages) + (total + 99) // 100 + reserve > _MAX_DART_PAGES:
                    raise ValueError('DART list exceeds daily page budget')
            elif total != page['total']:
                raise ValueError('DART count changed within batch')
            pages.append(dict(page, url=url))
            clocks.extend(rows)
            spac_receipts.extend(reports)
            index += 1
    with (directory / 'clock.json').open('x', encoding='utf-8') as out:
        json.dump({'pages': pages, 'clocks': clocks, 'spac_receipts': sorted(spac_receipts)}, out, ensure_ascii=False)
    return {'pages': len(pages), 'clocks': len(clocks), 'date_conflicts': len(seen) - len(clocks)}
