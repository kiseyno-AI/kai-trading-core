"""Retrospective OpenDART document evidence. No forecast or trading inputs."""

import re
from hashlib import sha256
from pathlib import Path
from xml.etree import ElementTree as ET

from app.krx_archive.daily_distributions import _source

_LIMIT = 8 * 1024 * 1024


def _common_dps(text: str, evidence: dict) -> dict:
    labels = re.finditer(r'주당\s*현금배당금\s*\(원\)', text)
    label = next(labels, None)
    if label is None or next(labels, None):
        return {}
    start = label.start()
    # DART originals can have broken tags elsewhere. Parse only the bounded extraction table.
    first = max(text.rfind('<TABLE ', 0, start), text.rfind('<TABLE>', 0, start))
    last = text.find('</TABLE>', start)
    if first < 0 or last < 0 or last - first > 100_000:
        return {}
    try:
        table = ET.fromstring(text[first : last + 8])
    except ET.ParseError:
        return {}

    def cells(row):
        return [''.join(''.join(item.itertext()).split()) for item in row]

    header = [cells(row) for row in table.findall('./THEAD/TR')]
    if len(header) != 2 or header[0] != [
        '구분',
        '주식의종류',
        '당기',
        '전기',
        '전전기',
    ]:
        return {}
    if len(header[1]) != 3 or not all(re.fullmatch(r'제[0-9]{1,4}기', label) for label in header[1][1:]):
        return {}
    term = re.fullmatch(r'제([0-9]{1,4})기(?:[13]?분기|반기)?', header[1][0])
    if not term or header[1][1:] != [f'제{int(term[1]) - i}기' for i in (1, 2)]:
        return {}
    rows = [
        row
        for row in table.findall('./TBODY/TR')
        if row.find("TE[@ACODE='X33']") is not None and any(cell in ('보통주', '보통주식') for cell in cells(row))
    ]
    if len(rows) != 1:
        return {}
    row = rows[0]
    values = cells(row)
    if len(values) != 5 or values[0] != '주당현금배당금(원)' or values[1] not in ('보통주', '보통주식'):
        return {}
    for i, cell in enumerate(row[2:], 1):
        if cell.tag != 'TE' or cell.get('ACODE') != 'X33' or cell.get('ADELIM') != str(i):
            return {}
        if len(cell) or (cell.text or '').strip() != values[i + 1]:
            return {}
    if not all(re.fullmatch(r'0|[1-9][0-9]{0,8}|[1-9][0-9]{0,2}(?:,[0-9]{3}){1,2}', v) for v in values[3:]):
        return {}
    evidence['common_dps'] = {
        'line': text.count('\n', 0, start) + 1,
        'extract': ' '.join(header[1] + values),
    }
    return {
        'previous_common_dps_krw': int(values[3].replace(',', '')),
        'preprevious_common_dps_krw': int(values[4].replace(',', '')),
    }


def _usd_sensitivity(text: str, title: str, paragraph: re.Match[str]) -> dict:
    """One specific pretax profit disclosure. Read both shocks directly from the USD row."""
    scenario = re.fullmatch(
        r'보고기간(?:종료일|말)현재다른모든변수가일정하고각외화에(?:대한|따른)원화의환율10%변동시'
        r'환율변동이(법인세(?:비용)?차감전순이익)에미치는영향은다음과같습니다\.',
        ''.join(paragraph[1].split()),
    )
    following = text[paragraph.end() : paragraph.end() + 25_000].lstrip()
    if not scenario or not re.match(r'<TABLE\b', following) or '</TABLE>' not in following:
        return {}
    try:
        table = ET.fromstring(following[: following.index('</TABLE>') + 8])
    except ET.ParseError:
        return {}
    header = table.findall('./THEAD/TR')
    if [len(row) for row in header] != [1, 3, 4]:
        return {}
    unit, periods, shocks = [[''.join((cell.text or '').split()) for cell in row] for row in header]
    current = '당반기' if title == '반기보고서' else '당분기'
    if (
        unit[0] not in ('(단위:천원)', '(단위:원)')
        or periods not in (['구분', current, '전기'], ['구분', current + '말', '전기말'])
        or shocks != ['10%상승시', '10%하락시'] * 2
        or any(cell.tag != 'TH' or len(cell) for row in header for cell in row)
        or [cell.get('COLSPAN', '1') for row in header for cell in row] != ['5', '1', '2', '2'] + ['1'] * 4
        or [cell.get('ROWSPAN', '1') for row in header for cell in row] != ['1', '2'] + ['1'] * 6
    ):
        return {}
    rows = table.findall('./TBODY/TR')
    if any(
        len(row) != 5
        or any(cell.tag != 'TD' or len(cell) or 'COLSPAN' in cell.attrib or 'ROWSPAN' in cell.attrib for cell in row)
        for row in rows
    ):
        return {}
    usd = [row for row in rows if (row[0].text or '').strip() == 'USD']
    if len(usd) != 1:
        return {}
    scale = 1000 if '천원' in unit[0] else 1
    raw = [(cell.text or '').strip() for cell in usd[0][1:3]]
    amounts = []
    for value in raw:
        negative = value.startswith('(') and value.endswith(')')
        number = value[1:-1] if negative else value
        if not re.fullmatch(r'0|[1-9][0-9]{0,2}(?:,[0-9]{3}){0,3}', number):
            return {}
        amounts.append(int(number.replace(',', '')) * scale * (-1 if negative else 1))
    return {
        'reported_usd_sensitivity': {
            'line': text.count('\n', 0, paragraph.start()) + 1,
            'extract': ' '.join(['USD', *raw]),
            'period': periods[1],
            'profit_basis': scenario[1],
            'source_unit': '천원' if scale == 1000 else '원',
            'shock_pct': 10,
            'up_krw': amounts[0],
            'down_krw': amounts[1],
        }
    }


def _note_leads(text: str, title: str, metrics: dict) -> dict:
    """Candidate paragraphs only. Silence cannot establish a lack of exposure."""
    terms = {
        'fx_sensitivity': r'외화\s*민감도|환율.{0,24}(?:민감도|%\s*(?:변동|상승|하락))',
        'interest_sensitivity': r'(?:금리|이자율).{0,28}(?:민감도|(?:%|bp)\s*(?:포인트)?\s*(?:변동|상승|하락))',
        'maturity_schedule': r'금융부채.{0,70}만기\s*(?:별|분석|구간)',
    }
    leads: dict = dict.fromkeys(terms)
    scenarios = []
    for paragraph in re.finditer(r'<P(?:\s[^<>]*)?>(.{0,4000}?)</P>', text, re.DOTALL):
        value = ' '.join(re.sub(r'<[^>]*>', ' ', paragraph[1]).split())
        if not value:
            continue
        if '원화' in value and '환율' in value and '%' in value:
            scenarios.append(paragraph)
        for name, pattern in terms.items():
            if leads[name] is not None or not (match := re.search(pattern, value, re.IGNORECASE)):
                continue
            excerpt = value[max(0, match.start() - 35) : match.end() + 95]
            if name == 'fx_sensitivity':
                if '원화' not in value:
                    continue
                usd = r'USD|미국?\s*달러|미화'
                if not re.search(usd, excerpt, re.IGNORECASE):
                    # The currency may be in a row header immediately after the scenario.
                    following = text[paragraph.end() : paragraph.end() + 12_000].split('</TABLE>', 1)[0]
                    table = re.match(r'\s*<TABLE\b', following)
                    currency = re.search(rf'>\s*({usd})\s*<', following, re.IGNORECASE)
                    if not table or not currency:
                        continue
                    excerpt += ' … ' + currency[1]
            leads[name] = {
                'line': text.count('\n', 0, paragraph.start()) + 1,
                'extract': excerpt,
            }
        if len(scenarios) > 1 and all(leads.values()):
            break
    # Consolidated and separate statements can both disclose different sensitivities.
    if len(scenarios) == 1:
        metrics.update(_usd_sensitivity(text, title, scenarios[0]))
    return leads


def filing_notes(path: Path, receipt: str) -> dict:
    """Inspect one receipt-bound ZIP. Unavailable or ambiguous amounts stay absent."""
    result: dict = {'status': 'invalid', 'sha256': None, 'metrics': {}, 'evidence': {}}
    if not re.fullmatch('[0-9]{14}', receipt) or path.name != f'{receipt}.zip' or path.is_symlink():
        return result
    try:
        if not path.exists():
            result['status'] = 'missing'
            return result
        if not path.is_file() or path.stat().st_size > _LIMIT:
            return result
        with path.open('rb') as stream:
            raw = stream.read(_LIMIT + 1)
        result['sha256'] = sha256(raw).hexdigest()
        text = _source(raw, receipt)
    except (OSError, ValueError):
        return result
    titles = re.findall(r'<DOCUMENT-NAME\b[^>]*>([^<]+)</DOCUMENT-NAME>', text)
    if (
        len(titles) != 1
        or ''.join(titles[0].split()) not in ('분기보고서', '반기보고서')
        or '<!' in text
        or not re.match(r'\s*(?:<\?xml[^>]*>\s*)?<DOCUMENT(?:\s|>)', text)
        or not text.rstrip().endswith('</DOCUMENT>')
    ):
        return result
    metrics: dict = {}
    evidence = {
        'receipt': receipt,
        'member': f'{receipt}.xml',
        'common_dps': None,
        **_note_leads(text, ''.join(titles[0].split()), metrics),
    }
    return {
        'status': 'available',
        'sha256': result['sha256'],
        'metrics': {**_common_dps(text, evidence), **metrics},
        'evidence': evidence,
    }
