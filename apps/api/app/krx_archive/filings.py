"""Point-in-time DART facts from one immutable, offline PostgreSQL dump."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from datetime import UTC, date, datetime, timedelta
import json
import re
import sqlite3
from zoneinfo import ZoneInfo

from app.market.symbol_codes import is_canonical_krx_short_code

_Row = dict[str, str | None]
_KST = ZoneInfo('Asia/Seoul')
_CATEGORIES = {'annual_report', 'quarterly_report', 'semiannual_report', 'other'}
_REPORTS = {'11011', '11012', '11013', '11014'}
_AMOUNTS = (
    'current_amount', 'prior_amount', 'current_cumulative_amount', 'prior_cumulative_amount',
    'pre_prior_amount',
)
# Keep the archive independent of the live DART client and settings.
_ACCOUNTS = {
    'revenue', 'gross_profit', 'operating_income', 'profit_before_tax', 'net_income',
    'total_assets', 'current_assets', 'cash_and_cash_equivalents', 'inventories',
    'total_liabilities', 'current_liabilities', 'total_equity',
    'operating_cash_flow', 'investing_cash_flow', 'financing_cash_flow',
}
_RATIOS = {
    'gross_margin', 'operating_margin', 'net_margin', 'return_on_assets', 'return_on_equity',
    'debt_ratio', 'liabilities_to_assets', 'current_ratio', 'cash_ratio',
    'operating_cash_flow_to_net_income', 'operating_cash_flow_to_operating_income',
    'operating_cash_flow_margin',
}
_NOTICES = (
    ('delisting', ('상장폐지',)),
    ('resumption', ('매매거래재개', '매매거래정지해제')),
    ('suspension', ('매매거래정지', '거래정지결정')),
    ('stock_split', ('주식분할', '액면분할')),
    ('reverse_split', ('주식병합', '액면병합')),
    ('capital_reduction', ('감자결정', '자본감소')),
    ('combined_issue', ('유무상증자',)),
    ('rights_issue', ('유상증자',)),
    ('bonus_issue', ('무상증자',)),
    ('demerger', ('회사분할', '인적분할', '물적분할')),
    ('merger', ('합병',)),
    ('dividend', ('배당결정', '배당락', '배당기준일')),
    ('treasury_stock', ('자기주식취득', '자기주식처분', '주식소각')),
)

_DDL = (
    """CREATE TABLE IF NOT EXISTS filing_events (
        receipt_no TEXT PRIMARY KEY, event_id INTEGER UNIQUE NOT NULL, symbol TEXT, corp_code TEXT NOT NULL,
        receipt_date TEXT, available_from TEXT, category TEXT NOT NULL, is_amendment INTEGER NOT NULL,
        action_notice TEXT
    )""",
    'CREATE INDEX IF NOT EXISTS filing_date ON filing_events(symbol, available_from)',
    """CREATE TABLE IF NOT EXISTS filing_snapshots (
        snapshot_id INTEGER PRIMARY KEY, receipt_no TEXT NOT NULL REFERENCES filing_events(receipt_no),
        business_year INTEGER, report_code TEXT, fs_div TEXT, period_end_month INTEGER,
        currency TEXT, captured_at TEXT, available_from TEXT, response_scope TEXT
    )""",
    'CREATE INDEX IF NOT EXISTS snapshot_receipt ON filing_snapshots(receipt_no)',
    """CREATE TABLE IF NOT EXISTS filing_highlights (
        snapshot_id INTEGER NOT NULL REFERENCES filing_snapshots(snapshot_id), metric_key TEXT NOT NULL,
        current_amount INTEGER, prior_amount INTEGER, current_cumulative_amount INTEGER,
        prior_cumulative_amount INTEGER, pre_prior_amount INTEGER, ratio_value TEXT,
        currency TEXT, available_from TEXT, PRIMARY KEY(snapshot_id, metric_key)
    ) WITHOUT ROWID""",
    """CREATE VIEW IF NOT EXISTS filing_metrics AS
       SELECT e.receipt_no, e.symbol, e.corp_code, e.receipt_date, e.is_amendment,
              s.business_year, s.report_code, s.fs_div, s.period_end_month,
              s.currency AS statement_currency, s.captured_at, h.*
       FROM filing_events e JOIN filing_snapshots s USING (receipt_no)
       JOIN filing_highlights h USING (snapshot_id) WHERE s.response_scope IS NOT NULL""",
)


def _number(value: str | None) -> int | None:
    if not value or not re.fullmatch(r'-?[0-9]{1,19}', value):
        return None
    n = int(value)
    return n if -(2**63) <= n < 2**63 else None


def _timestamp(value: str | None) -> datetime | None:
    try:
        ts = datetime.fromisoformat(value or '')
        return ts.astimezone(UTC) if ts.utcoffset() is not None else None
    except (ValueError, OverflowError):
        return None


def _after(day: str | None, stamp: datetime | None) -> str | None:
    if day is None or stamp is None:
        return None
    # The source includes a receipt day, not the public release time. A late
    # recapture can include restatements unknown on the original receipt day.
    try:
        next_day = stamp.astimezone(_KST).date() + timedelta(days=1)
    except OverflowError:
        return None
    return max(day, next_day.isoformat())


def _known_from(day: str | None, row: _Row) -> str | None:
    for field in ('created_at', 'updated_at'):
        if row.get(field):
            day = _after(day, _timestamp(row[field]))
    return day


def _currency(value: str | None) -> str | None:
    return value if value and re.fullmatch('[A-Z]{3}', value) else None


def _events(rows: Iterable[_Row]):
    for row in rows:
        receipt, corp = row.get('rcept_no') or '', row.get('corp_code') or ''
        key = _number(row.get('id'))
        if not key or not re.fullmatch('[0-9]{14}', receipt) or not re.fullmatch('[0-9]{8}', corp):
            continue
        try:
            day = date.fromisoformat(row.get('receipt_date') or '')
        except ValueError:
            day = None
        available = None
        if day and day < date.max and day.strftime('%Y%m%d') == receipt[:8]:
            available = (day + timedelta(days=1)).isoformat()
        title = ''.join((row.get('report_nm') or '').split())
        # A later correction can change the original receipt's remark. Use
        # only this filing's own title to identify an amendment.
        amended = '정정' in title
        notice = next((tag for tag, words in _NOTICES if any(w in title for w in words)), None)
        symbol = (row.get('stock_code') or '').strip()
        category = row.get('filing_category')
        yield (
            receipt, key, symbol if is_canonical_krx_short_code(symbol) else None, corp,
            day.isoformat() if day else None, available,
            category if category in _CATEGORIES else 'other', amended, notice,
        )


def require_verified_schema(db: sqlite3.Connection) -> None:
    if not any(c[1] == 'response_scope' for c in db.execute('PRAGMA table_info(filing_snapshots)')):
        raise ValueError('unverified filing archive, rebuild from the sealed dump in a new directory')


def _response_scope(row: _Row) -> str | None:
    # A later amendment can match the period and issuer but have a different receipt.
    if row.get('source_status') != '000':
        return None
    try:
        payload = json.loads(row.get('response_payload') or '')
    except (ValueError, RecursionError):
        return None
    expected = (row.get('rcept_no'), row.get('corp_code'), row.get('report_code'), row.get('business_year'))
    if not isinstance(payload, dict) or not all(expected):
        return None

    def matches(statement: object) -> bool:
        if not isinstance(statement, dict) or statement.get('status') != '000':
            return False
        items = statement.get('list')
        return isinstance(items, list) and bool(items) and all(
            isinstance(item, dict)
            and (item.get('rcept_no'), item.get('corp_code'), item.get('reprt_code'), item.get('bsns_year')) == expected
            for item in items
        )

    if set(payload) == {'fnlttSinglAcntAll', 'fnlttSinglAcnt', 'fnlttSinglIndx'}:
        # The separate ratio endpoint lacks receipt numbers.
        if matches(payload['fnlttSinglAcntAll']) and matches(payload['fnlttSinglAcnt']):
            return 'bundle'
    elif set(payload) <= {'status', 'message', 'list'} and matches(payload):
        return 'statement'
    return None


def _snapshots(db: sqlite3.Connection, rows: Iterable[_Row]):
    for row in rows:
        key = _number(row.get('id'))
        if not key:
            continue
        receipt = row.get('rcept_no') or ''
        event = db.execute("""
            SELECT available_from, symbol FROM filing_events
            WHERE event_id = ? AND receipt_no = ? AND corp_code = ?
        """, (_number(row.get('disclosure_event_id')), receipt, row.get('corp_code'))).fetchone()
        if not event or (row.get('stock_code') and row['stock_code'] != event[1]):
            continue
        report, fs = row.get('report_code'), row.get('fs_div')
        year, month = _number(row.get('business_year')), _number(row.get('period_end_month'))
        captured = _timestamp(row.get('captured_at'))
        available = _known_from(_after(event[0], captured), row)
        scope = _response_scope(row)
        if (
            not scope or report not in _REPORTS or fs not in ('CFS', 'OFS')
            or not year or not 1900 <= year <= int(receipt[:4])
        ):
            available = None
        yield (
            key, receipt, year, report if report in _REPORTS else None, fs if fs in ('CFS', 'OFS') else None,
            month if month and 1 <= month <= 12 else None, _currency(row.get('currency')),
            captured.isoformat() if captured else None, available, scope,
        )


def _highlights(db: sqlite3.Connection, rows: Iterable[_Row]):
    availability = {
        key: (day, scope) for key, day, scope in db.execute(
            'SELECT snapshot_id, available_from, response_scope FROM filing_snapshots'
        )
    }
    for row in rows:
        snapshot = _number(row.get('snapshot_id'))
        metric = row.get('metric_key')
        if snapshot not in availability or (metric not in _ACCOUNTS and metric not in _RATIOS):
            continue
        day, scope = availability[snapshot]
        if scope == 'bundle' and row.get('source_api') not in ('fnlttSinglAcntAll', 'fnlttSinglAcnt'):
            day = None
        available = _known_from(day, row)
        ratio = row.get('ratio_value')
        if metric not in _RATIOS or not re.fullmatch(r'-?[0-9]{1,14}(?:\.[0-9]{1,4})?', ratio or ''):
            ratio = None
        amounts = tuple(_number(row.get(k)) if metric in _ACCOUNTS else None for k in _AMOUNTS)
        if ratio is None and all(n is None for n in amounts):
            available = None  # Keep a sparse row for coverage audits only.
        yield snapshot, metric, *amounts, ratio, _currency(row.get('currency')), available


def import_filings(db: sqlite3.Connection, rows: Callable[[str], Iterable[_Row]]) -> dict[str, int]:
    """Load receipt versions without inferring corporate actions or owning the transaction."""
    for ddl in _DDL:
        db.execute(ddl)
    require_verified_schema(db)
    db.executemany(
        'INSERT INTO filing_events VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING',
        _events(rows('dart_disclosure_events')),
    )
    db.executemany(
        'INSERT INTO filing_snapshots VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING',
        _snapshots(db, rows('dart_fundamentals_snapshots')),
    )
    db.executemany(
        'INSERT INTO filing_highlights VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING',
        _highlights(db, rows('dart_fundamentals_highlights')),
    )
    counts = {
        name: db.execute(f'SELECT count(*) FROM {name}').fetchone()[0]
        for name in ('filing_events', 'filing_snapshots', 'filing_highlights')
    }
    counts['action_notices'] = db.execute(
        'SELECT count(*) FROM filing_events WHERE action_notice IS NOT NULL'
    ).fetchone()[0]
    counts['eligible_highlights'] = db.execute(
        'SELECT count(*) FROM filing_highlights WHERE available_from IS NOT NULL'
    ).fetchone()[0]
    counts['unverified_responses'] = db.execute(
        'SELECT count(*) FROM filing_snapshots WHERE response_scope IS NULL'
    ).fetchone()[0]
    return counts


def filing_metrics_as_of(db: sqlite3.Connection, symbol: str, market_date: date) -> sqlite3.Cursor:
    """Return all then-eligible receipt versions, including separately filed amendments."""
    require_verified_schema(db)
    return db.execute("""
        SELECT * FROM filing_metrics WHERE symbol = ? AND available_from <= ?
        ORDER BY available_from, receipt_no, snapshot_id, metric_key
    """, (symbol, market_date.isoformat()))
