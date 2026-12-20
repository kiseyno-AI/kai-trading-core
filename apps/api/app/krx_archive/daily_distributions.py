"""SPAC dissolution disclosures, never a credit to a particular account."""

import re
from datetime import date
from html.parser import HTMLParser
from io import BytesIO
from zipfile import ZIP_DEFLATED, ZIP_STORED, BadZipFile, ZipFile
from zlib import error as DeflateError

_AMOUNT = '주당예치금분배금액'


class _Report(HTMLParser):
    """Keep the unit before the table and its footnotes, including layout tables."""

    def __init__(self) -> None:
        super().__init__()
        self.parts: list[str] = []
        self.tables: list[tuple[int, int, list[list[str]]]] = []
        self.rows: list[list[str]] = []
        self.start = 0
        self.cell: int | None = None

    def check_closed(self) -> None:
        if self.rows and _AMOUNT in self.rows[0]:
            raise ValueError('unclosed distribution table')

    def handle_data(self, data: str) -> None:
        self.parts.append(''.join(data.split()))

    def handle_starttag(self, tag: str, attrs) -> None:
        if tag == 'table':
            self.check_closed()
            self.start = len(self.parts)
            self.rows = []
        elif tag == 'tr':
            self.rows.append([])
        elif tag in ('th', 'td', 'tu', 'te'):
            self.cell = len(self.parts)

    def handle_endtag(self, tag: str) -> None:
        if tag in ('th', 'td', 'tu', 'te') and self.rows and self.cell is not None:
            self.rows[-1].append(''.join(self.parts[self.cell:]))
            self.cell = None
        elif tag == 'table' and self.rows and _AMOUNT in self.rows[0]:
            self.tables.append((self.start, len(self.parts), self.rows))
            self.rows = []


def _distribution(name: str, amount: str, notes: str) -> dict:
    if amount in ('', '-', '0', '0원') or re.fullmatch(r'\(주[0-9]+\)', amount):
        value = None
    elif re.fullmatch(r'(?:[1-9][0-9]{0,8}|[1-9][0-9]{0,2}(?:,[0-9]{3}){1,2})원?', amount):
        value = int(amount.removesuffix('원').replace(',', ''))
    else:
        raise ValueError('invalid per-share distribution')
    if value is None:
        status = 'unconfirmed'
    elif '분배예상금액' in notes or '분배예정' in notes:
        status = 'estimated'
    elif re.search(r'공모주주(?:를대상으로|에게)분배된주당예치금분배금액(?:입니다|을기재하였)', notes):
        status = 'distribution_reported'
    else:
        status = 'amount_only'
    start = None
    if status == 'distribution_reported':
        label = r'(?<!\w)' + re.escape(name) + r'의분배금지급개시일은'
        dates = re.findall(label + r'(\d{4})년(\d{1,2})월(\d{1,2})일입니다', notes)
        if len(dates) == 1:
            start = date(*map(int, dates[0])).isoformat()
    return {'as_filed': name, 'disclosed_krw_per_share': value, 'distribution_start': start, 'status': status}


def _source(document: bytes, receipt_no: str | None) -> str:
    limit = 8 * 1024 * 1024
    if len(document) > limit:
        raise ValueError('oversized distribution file')
    if receipt_no is not None or document.startswith(b'PK'):
        try:
            with ZipFile(BytesIO(document)) as archive:
                entries = archive.infolist()
                main = [item for item in entries if re.fullmatch(r'(?:[0-9]{14}|document)\.xml', item.filename)]
                if (len(entries) > 32 or len(main) != 1 or main[0].file_size > limit
                        or main[0].compress_type not in (ZIP_STORED, ZIP_DEFLATED)):
                    raise ValueError('invalid distribution archive')
                if receipt_no is not None and main[0].filename != f'{receipt_no}.xml':
                    raise ValueError('distribution receipt mismatch')
                with archive.open(main[0]) as stream:
                    document = stream.read(limit + 1)
        except (BadZipFile, RuntimeError, DeflateError) as exc:
            raise ValueError('invalid distribution archive') from exc
    try:
        text = document.decode('utf-8-sig')
    except UnicodeDecodeError:
        text = document.decode('cp949')
    if not re.search(r'</(?:html|document)>', text, re.IGNORECASE):
        raise ValueError('incomplete distribution document')
    return text


def distribution_rows(document: bytes, *, receipt_no: str | None = None) -> list[dict]:
    """Read observed facts from one OpenDART document ZIP or KIND report."""
    report = _Report()
    report.feed(_source(document, receipt_no))
    report.close()
    report.check_closed()
    results = []
    for start, end, rows in report.tables:
        header = rows[0]
        if (header[:-4] not in (['회사명'], ['회사명', '해산등기일'])
                or header[-4] not in ('모집총액', '모집(매출)총액')
                or header[-3:] != ['가중평균발행가격', '합병시도횟수', _AMOUNT]):
            raise ValueError('unexpected distribution columns')
        caption = ''.join(report.parts[max(0, start - 40):start])
        prefix, _, unit = caption.rpartition('(단위:')
        if unit not in ('원)', '원,건)', '원,회)', '원,회,원)'):
            raise ValueError('unverified distribution unit')
        context = ''.join(report.parts[end:end + 256])[:480]
        notes = re.split('해산현황|금융투자업자의과거|단위:', context, maxsplit=1)[0]
        omission = '기업인수목적회사가없어기재를생략합니다.'
        _, heading, suffix = prefix.rpartition('해산현황')
        if not heading:
            raise ValueError('missing dissolution heading')
        if rows[1:] == [['-'] * len(header)] and (suffix.endswith(omission) or omission in notes):
            continue
        if suffix not in ('', '>', '>##업데이트'):
            raise ValueError('unverified distribution caption')
        for index, row in enumerate(rows[1:]):
            if index and row == ['-'] * len(header):
                continue
            if len(row) != len(header) or row[0] == '-' or not 0 < len(row[0]) <= 120:
                raise ValueError('misaligned distribution row')
            # An unlabelled dissolution date can shift the attempt count into the last column.
            aligned = (all(re.fullmatch(r'[0-9,]+원?', value) for value in row[-4:-2])
                       and re.fullmatch(r'-|[0-9]{1,2}', row[-2]))
            results.append(_distribution(row[0], row[-1] if aligned else '', notes))
    return results
