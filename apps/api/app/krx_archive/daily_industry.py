"""Weekly, research-only copies of published Korean industry evidence."""

from __future__ import annotations

import csv
import json
import re
from calendar import monthrange
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx

from . import industry, sector_trade
from .actions import _Sheet

_EU = ('https://ec.europa.eu/eurostat/api/comext/dissemination/sdmx/2.1/data/DS-045409/'
       'M.EU27_2020.KR.2710+3002+3004+3304+7208+8471+8507+8541+8542+8703+8708+8901.1.VALUE_IN_EUROS')
_OECD = ('https://sdmx.oecd.org/public/rest/data/OECD.SDD.STES,DSD_STES@DF_INDSERV,4.3/'
         'KOR.M.PRVM.IX.....')
_FIELDS = ['industry', 'series', 'observation_date', 'value', 'unit', 'known_at', 'source']
_SOFT_ERRORS = (httpx.HTTPError, OSError, ValueError, csv.Error)


_ENARA = 'https://www.index.go.kr/unity/potal/eNara/sub/showStblGams3.do'
_REGIONS = '합계 중동 아시아 미주태평양 중남미 아프리카 유럽'
_TABLES = {
    '106601': ('상품무역', '억불, %', '수출 전년동월대비수출증감률 수입 전년동월대비수입증감률 무역수지',
               '100M_USD percent 100M_USD percent 100M_USD'),
    '115101': ('조선', '억불', '무역수지 수출 수입', '100M_USD'),
    '115102': ('조선', '만CGT', '수주량 건조량 수주잔량', '10K_CGT'),
    '115301': ('석유화학', '천톤', '생산출하 내수 수출 수입', '1K_t'),
    '115401': ('일반기계', '(생산및내수:십억원, 수출입:십억불)', '생산 내수 수출 수입', '1B_KRW 1B_KRW 1B_USD 1B_USD'),
    '115601': ('항공제조', '백만불', '생산 내수 수출 수입', '1M_USD'),
    '122102': ('해외건설수주건수', '건', _REGIONS, 'contracts'),
    '122103': ('해외건설수주액', '백만불(월별:천불)', _REGIONS, '1M_USD'),
}


def _enara_urls(day: date):
    last = day.replace(day=1) - timedelta(days=1)
    for code in ('106601', '115101', '115102'):
        yield code, 'M', f'{day.year - 3}01%3A{last:%Y%m}'
    if day.isocalendar().week % 4 == 0:
        for code in sorted(_TABLES.keys() - {'106601'}):
            yield code, 'Y', f'{day.year - 5}%3A{day.year - 1}'


def _consistent(code: str, values: list[str]) -> bool:
    # Published figures are rounded. Exclude contradictory totals, never repair them.
    if code not in {'106601', '115101', '122102', '122103'}:
        return True
    if '-' in values:
        return False
    numbers = [Decimal(value) for value in values]
    if code == '106601':
        return abs(numbers[0] - numbers[2] - numbers[4]) <= 1
    if code == '115101':
        return abs(numbers[1] - numbers[2] - numbers[0]) <= Decimal('0.1')
    return abs(sum(numbers[1:]) - numbers[0]) <= (0 if code == '122102' else 3)


def _parse_enara(data: bytes, code: str, freq: str, day: date, observed: str):
    sector, unit, labels, units = _TABLES[code]
    text = data.decode('utf-8')
    if f'<table id="t_Table_{code}"' not in text or f'[단위 : {unit}]' not in text:
        raise ValueError('unrecognized indicator or unit')
    sheet = _Sheet()
    sheet.feed(text)
    sheet.close()
    keys = labels.split()
    if not sheet.closed_table or len(sheet.rows) != 2 + len(keys):
        raise ValueError('truncated indicator table')
    header, blank, *body = sheet.rows
    size = len(header) - 1
    if size < 1 or len(blank) != size or any(blank):
        raise ValueError('invalid date columns')
    for i, row in enumerate(body):
        expected = size + (2 if code == '115401' and i in (0, 2) else 1)
        if len(row) != expected or re.sub('[^가-힣]', '', row[-size - 1]) != keys[i]:
            raise ValueError('invalid indicator row')
    unit_list = units.split() if ' ' in units else [units] * len(body)
    previous = None
    rows, rejected = [], []
    missing = 0
    for index, title in enumerate(header[1:], -size):
        match = re.fullmatch(r'([0-9]{4})(?:([0-9]{2})월)?(?: p[)])?', title)
        if not match or bool(match[2]) != (freq == 'M'):
            raise ValueError('wrong frequency')
        year, month = int(match[1]), int(match[2] or '12')
        end = date(year, month, monthrange(year, month)[1])
        begin = date(year, month if freq == 'M' else 1, 1)
        if end >= day or (previous is not None and begin - previous != timedelta(days=1)):
            raise ValueError('nonconsecutive or unclosed period')
        previous = end
        values = [row[index] for row in body]
        if any(cell != '-' and not re.fullmatch(r'-?[0-9]{1,3}(?:,[0-9]{3})*(?:[.][0-9]+)?', cell)
               for cell in values):
            raise ValueError('unexpected indicator value')
        values = [v.replace(',', '') for v in values]
        missing += values.count('-')
        if not _consistent(code, values):
            rejected.append(f'{code}{freq}:{end}')
            continue
        for label, value, measure in zip(keys, values, unit_list, strict=True):
            if value != '-':
                rows.append((sector, f'ENARA_{code}_{label}_{freq}', end, value, measure, observed, 'e-나라지표'))
    return rows, rejected, missing


def _report_url(provider: str, data: bytes) -> str:
    text = data.decode('utf-8')
    if provider == 'mods':
        link = re.search(
            r'href="(/boardDownload[.]es[?]bid=216&list_no=[0-9]+&seq=[0-9]+)"\s+class="bf_pdf">'
            r'<span class="hdn">20[0-9]{2}년\s*[0-9]{1,2}월[^<]*산업활동동향', text,
        )
        if link:
            return 'https://mods.go.kr' + link[1]
    else:
        item = text.partition('<li class="board-item">')[2].partition('</li>')[0]
        link = re.search(r"front_file_download[(]'irDataMonth', '([0-9_a-f-]+[.]pdf)'", item)
        if link and re.search(r'board-content subject">[A-Za-z]+, 20[0-9]{2} - IR News<', item):
            return 'https://hd-hhi.com/upload/irDataMonth/' + link[1]
    raise ValueError('unrecognized report index')


def _reuse(previous: Path, receipt: dict, name: str, url: str) -> tuple[bytes, str] | None:
    source = receipt['sources'].get(name)
    path = previous / name
    if not source or name in receipt['failed'] or source.get('url') != url or path.is_symlink():
        return None
    try:
        stamp = source['observed_at']
        observed = datetime.fromisoformat(stamp)
        if observed.utcoffset() is None or observed > datetime.now(UTC) or path.stat().st_size > 16 * 1024**2:
            return None
        data = path.read_bytes()
        if sha256(data).hexdigest() != source['sha256']:
            return None
        # A report may fail after its index succeeded. Never reuse an error page.
        if name in ('mods.html', 'hd.html'):
            _report_url(path.stem, data)
    except (OSError, KeyError, TypeError, ValueError):
        return None
    return data, stamp


def collect_industry(
    directory: Path, day: date, get: Callable[[str], bytes], previous: Path | None = None,
) -> dict:
    """Keep observed vintages separate from session dates and isolate provider outages."""
    if not directory.is_absolute() or directory.is_symlink() or any(directory.iterdir()):
        raise ValueError('expected an empty private directory')
    sources: dict[str, dict] = {}
    failed: dict[str, str] = {}
    rows: list = []

    receipt = json.loads((previous / 'receipt.json').read_bytes()) if previous else {}

    def capture(name: str, url: str, *, offline: bool = False) -> bytes:
        cached = _reuse(previous, receipt, name, url) if previous else None
        if cached:
            data, stamp = cached
        else:
            if offline:
                raise OSError('provider unavailable')
            data, stamp = get(url), datetime.now(UTC).isoformat()
        if name.endswith('.pdf') and not (data.startswith(b'%PDF-') and data.rstrip().endswith(b'%%EOF')):
            raise ValueError('invalid or truncated report')
        with (directory / name).open('xb') as f:
            f.write(data)
        sources[name] = {
            'url': url, 'sha256': sha256(data).hexdigest(), 'observed_at': stamp,
        }
        return data

    start = f'?startPeriod={day.year - 3}-01&format='
    for name, url, convert in (
        ('eurostat.csv', _EU + start + 'SDMX-CSV', sector_trade.convert),
        ('production.csv', _OECD + start + 'csvfilewithlabels', industry.convert),
    ):
        try:
            capture(name, url)
            with TemporaryDirectory(dir=directory) as tmp:
                convert(directory, Path(tmp), datetime.fromisoformat(sources[name]['observed_at']))
                with (Path(tmp) / 'industry.csv').open(encoding='utf-8', newline='') as f:
                    rows.extend(list(csv.reader(f))[1:])
        except _SOFT_ERRORS as exc:
            failed[name] = type(exc).__name__

    rejected: list[str] = []
    missing = 0
    offline = False
    for code, freq, period in _enara_urls(day):
        name = f'{code}{freq}.html'
        try:
            url = f'{_ENARA}?freq={freq}&idx_cd={code[:4]}&period={period}&stts_cd={code}'
            data = capture(name, url, offline=offline)
            accepted, invalid, unknown = _parse_enara(data, code, freq, day, sources[name]['observed_at'])
            rows.extend(accepted)
            rejected.extend(invalid)
            missing += unknown
            if not accepted:
                failed[name] = 'NoConsistentPeriods'
        except (OSError, httpx.HTTPError) as exc:
            failed[name] = type(exc).__name__
            offline = True  # Keep revalidating cached tables without querying an unavailable host.
        except ValueError as exc:
            failed[name] = type(exc).__name__

    # These tables require layout and unit checks. Do not turn a PDF download into observations.
    reports = []
    for provider, index in (
        ('mods', 'https://mods.go.kr/board.es?mid=a10301050100&bid=216'),
        ('hd', 'https://hd-hhi.com/en/investors/ir-data/monthly'),
    ):
        try:
            url = _report_url(provider, capture(provider + '.html', index))
            capture(provider + '.pdf', url)
            reports.append(provider + '.pdf')
        except _SOFT_ERRORS as exc:
            failed[provider] = type(exc).__name__

    if rows:
        with (directory / 'industry.csv').open('x', encoding='utf-8', newline='') as f:
            writer = csv.writer(f)
            writer.writerow(_FIELDS)
            writer.writerows(rows)
    return {
        'rows': len(rows), 'sources': sources, 'failed': failed, 'incomplete': bool(failed) or not rows,
        'rejected_periods': rejected, 'unreported': missing, 'raw_reports': reports,
    }
