"""Seal public KIND Excel exports without inferring prices or publication dates."""

from __future__ import annotations

import argparse
import csv
from datetime import UTC, date, datetime
from hashlib import sha256
from html.parser import HTMLParser
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

from app.market.symbol_codes import is_canonical_krx_short_code

from .history import build, read_archive
from .supplements import import_supplements

_HEADERS = {
    'listings.xls': '회사명,종목코드,상장일,상장유형,증권구분,업종,국적,상장주선인/지정자문인',
    'delisting.xls': '번호,회사명,종목코드,폐지일자,폐지사유,비고',
    'changes.xls': '회사명,종목코드,상장(예정)일,상장방식,발행주식수,액면가,발행사유',
}
_TRANSFERS = {'코스닥시장 이전상장', '코스닥시장 상장', '유가증권시장 상장', '유가증권시장 이전상장'}


class _Sheet(HTMLParser):
    """KIND exports EUC-KR HTML tables with a .xls extension."""

    def __init__(self):
        super().__init__()
        self.rows = []
        self.closed_table = False
        self.cell = None

    def handle_starttag(self, tag, attrs):
        if tag == 'tr':
            self.rows.append([])
        if tag in ('th', 'td'):
            self.cell = ''

    def handle_data(self, data):
        if self.cell is not None:
            self.cell += data

    def handle_endtag(self, tag):
        if tag == 'table':
            self.closed_table = True
        if tag in ('th', 'td'):
            if self.cell is None or not self.rows:
                raise ValueError('malformed KIND cell')
            self.rows[-1].append(self.cell.strip())
            self.cell = None


def _load(db, files):
    now = datetime.now(UTC)
    observed = now.isoformat(timespec='microseconds')
    today = now.astimezone(ZoneInfo('Asia/Seoul')).date()
    sheets = {}
    for name, data in files.items():
        sheet = _Sheet()
        sheet.feed(data.decode('euc-kr'))
        sheet.close()
        fields = _HEADERS[name].split(',')
        if not sheet.rows or sheet.rows[0] != fields:
            raise ValueError(f'unexpected header in {name}')
        rows = sheet.rows[1:]
        if not sheet.closed_table or not 0 < len(rows) < 3000:
            raise ValueError('empty, truncated or capped KIND export')
        seen = set()
        code_index = fields.index('종목코드')
        for row in rows:
            if len(row) != len(fields):
                raise ValueError('wrong column count')
            code, day = row[code_index:code_index + 2]
            effective = date.fromisoformat(day)
            if not is_canonical_krx_short_code(code) or effective.isoformat() != day or effective > today:
                raise ValueError('invalid symbol or day')
            if name != 'changes.xls':
                if (code, day) in seen:
                    raise ValueError('ambiguous same-day KIND records')
                seen.add((code, day))
        sheets[name] = rows

    db.execute('CREATE TABLE kind_details(event_id TEXT PRIMARY KEY, issuer TEXT, description TEXT, remark TEXT)')
    db.execute('CREATE TABLE kind_transfers(symbol TEXT, day TEXT, reason TEXT, known_at TEXT)')
    db.execute('CREATE TABLE kind_issues(symbol TEXT, proposed_day TEXT, share_change INTEGER, '
               'face_value TEXT, reason TEXT, known_at TEXT)')
    moves = set()
    events = []
    for issuer, symbol, day, kind, *_ in sheets['listings.xls']:
        if kind == '이전상장':
            moves.add((symbol, day))
        elif kind in ('신규상장', '재상장'):
            events.append((symbol, day, 'listing', issuer, kind, ''))
        else:
            raise ValueError('unknown KIND listing type')
    transfer_count = len(moves)
    exits = sheets['delisting.xls']
    for index, (sequence, issuer, symbol, day, reason, remark) in enumerate(exits):
        if sequence != str(len(exits) - index) or not reason:
            raise ValueError('missing delisting evidence')
        if reason in _TRANSFERS:
            if (symbol, day) not in moves:
                raise ValueError('unmatched market transfer')
            moves.remove((symbol, day))
            db.execute('INSERT INTO kind_transfers VALUES (?,?,?,?)', (symbol, day, reason, observed))
        elif '이전상장' in reason or reason.endswith('시장 상장'):
            raise ValueError('unknown market transfer')
        else:
            events.append((symbol, day, 'delisting', issuer, reason, remark))
    if moves:
        raise ValueError('unmatched market transfer')

    # The exchange labels this field a proposed day. It is never an effective date.
    for _, symbol, day, kind, units, face, reason in sheets['changes.xls']:
        if kind != '변경상장' or not reason or not re.fullmatch(r'-?[0-9]{1,3}(,[0-9]{3})*', units):
            raise ValueError('unexpected issue change')
        db.execute('INSERT INTO kind_issues VALUES (?,?,?,?,?,?)',
                   (symbol, day, int(units.replace(',', '')), face, reason, observed))

    # Reuse the revision-safe supplemental schema and its cutoff-aware reader.
    with TemporaryDirectory() as tmp:
        with (Path(tmp) / 'actions.csv').open('w', newline='', encoding='utf-8') as out:
            writer = csv.writer(out)
            writer.writerow('event_id,symbol,event,effective_date,index_code,value,known_at,source'.split(','))
            for symbol, day, event, issuer, description, remark in events:
                event_id = f'{symbol}-{day}-{event}'
                db.execute('INSERT INTO kind_details VALUES (?,?,?,?)', (event_id, issuer, description, remark))
                writer.writerow([event_id, symbol, event, day, '', '', observed, 'KIND'])
        counts = import_supplements(db, Path(tmp))
    return dict(actions=counts['actions'], transfers=transfer_count, proposed_changes=len(sheets['changes.xls']))


def archive_actions(source: Path, archive: Path) -> Path:
    if source.is_symlink() or not source.is_absolute() or not source.is_dir():
        raise ValueError('expected an absolute directory')
    files = {}
    for name in _HEADERS:
        path = source / name
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 8 * 1024**2:
            raise ValueError('expected a regular KIND export up to 8 MiB')
        files[name] = path.read_bytes()
    snapshot = json.dumps({name: sha256(data).hexdigest() for name, data in files.items()}, sort_keys=True)
    return build(archive, 'actions', _load, files, 'kind-v1/' + snapshot)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input-dir', type=Path, required=True)
    parser.add_argument('--archive', type=Path, required=True)
    args = parser.parse_args()
    with read_archive(archive_actions(args.input_dir, args.archive)) as db:
        print(db.execute('SELECT counts FROM archive_metadata').fetchone()[0])
