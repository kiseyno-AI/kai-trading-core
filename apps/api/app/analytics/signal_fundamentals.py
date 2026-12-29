"""Read-only research evidence for a dated signal cohort. No provider or pipeline calls."""

import re
import sqlite3
from calendar import monthrange
from contextlib import ExitStack
from datetime import UTC, date, datetime
from decimal import Decimal, DecimalException
from pathlib import Path
from zoneinfo import ZoneInfo

from app.krx_archive.filings import filing_metrics_as_of
from app.krx_archive.history import read_archive
from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN

_KST = ZoneInfo('Asia/Seoul')
_FILINGS = 'verify-1220/final/filings.sqlite3'
_CONSENSUS = 'expand-1220/consensus/v2/archive/supplements.sqlite3'
_SOURCE = 'sample-median:hana+mirae'
_METRICS = ('revenue', 'operating_income')


def _sealed(stack, path):
    if path.is_symlink() or not path.is_file():
        return None
    db = stack.enter_context(read_archive(path))
    if not db.execute('SELECT 1 FROM archive_metadata WHERE length(snapshot) > 0').fetchone():
        raise ValueError('missing archive vintage')
    db.row_factory = sqlite3.Row
    return db


def _change(value, prior):
    return 100 * (value - prior) / prior if value is not None and prior is not None and prior > 0 else None


def _record(filing, estimate):
    missing = []
    if not filing:
        missing.append('filing')
    else:
        for metric in _METRICS:
            field = f'{metric}_yoy_pct'
            filing[field] = _change(filing[f'{metric}_krw'], filing[f'prior_{metric}_krw'])
            if filing[field] is None:
                missing.append(field)
        cash, income = filing['operating_cash_flow_krw'], filing['operating_income_krw']
        filing['cash_to_operating_income'] = cash / income if cash is not None and income and income > 0 else None
        if filing['cash_to_operating_income'] is None:
            missing.append('cash_to_operating_income')
    if not estimate or estimate['revision_pct'] is None:
        missing.append('estimate_revision')
    return {'filing': filing, 'estimate': estimate, 'missing': missing}


def _filing(db, symbol, corp, day):
    # Keep a single latest period, prefer consolidated data and never fill holes
    # from a previous receipt. DART receipt numbers do not order same-day filings.
    versions: dict[tuple, list] = {}
    for row in filing_metrics_as_of(db, symbol, day):
        if row['corp_code'] != corp or not row['period_end_month']:
            continue
        year, month = row['business_year'], row['period_end_month']
        end = date(year, month, monthrange(year, month)[1]).isoformat()
        if end < row['receipt_date']:
            key = (end, row['fs_div'] == 'CFS', row['receipt_date'])
            versions.setdefault(key, []).append(row)
    if not versions:
        return None
    latest = max(versions)
    rows = versions[latest]
    first = rows[0]
    if first['statement_currency'] != 'KRW' or len({r['snapshot_id'] for r in rows}) != 1:
        return None
    facts = {r['metric_key']: r for r in rows if r['currency'] == 'KRW'}
    annual = first['report_code'] == '11011'
    filing = {
        k: first[k]
        for k in (
            'symbol',
            'corp_code',
            'receipt_no',
            'receipt_date',
            'report_code',
            'fs_div',
        )
    }
    filing.update(period_end=latest[0], available_from=max(r['available_from'] for r in rows))
    for metric in _METRICS:
        row = facts.get(metric)
        for prefix, amount in (('', 'current'), ('prior_', 'prior')):
            field = f'{amount}_amount' if annual else f'{amount}_cumulative_amount'
            filing[f'{prefix}{metric}_krw'] = row[field] if row else None
    # CF current_amount already spans the reporting period, including interim YTD.
    cf = facts.get('operating_cash_flow')
    cash = cf['current_amount'] if cf else None
    filing['operating_cash_flow_krw'] = cash if cf and cf['current_cumulative_amount'] in (None, cash) else None
    return filing if any(filing[f'{metric}_krw'] is not None for metric in _METRICS) else None


def _won(row):
    if not row or row['unit'] != 'KRW' or row['value'] is None:
        return None
    value = Decimal(row['value'])
    if value.is_finite() and value == value.to_integral_value() and abs(value) < 2**63:
        return int(value)
    return None


def _estimate(db, symbol, corp, cutoff):
    # The import normalizes known_at to UTC with microseconds. Rank revisions
    # before checking unit and withdrawals. Never bridge missing observations.
    metric = f'{corp}:CFS:11011:operating_income'
    rows = db.execute(
        """
        SELECT period_end, value, unit, known_at FROM consensus
        WHERE source = ? AND symbol = ? AND metric = ? AND period_end >= ? AND known_at <= ?
        ORDER BY period_end, known_at DESC LIMIT 2
    """,
        (
            _SOURCE,
            symbol,
            metric,
            cutoff.astimezone(_KST).date().isoformat(),
            cutoff.astimezone(UTC).isoformat(timespec='microseconds'),
        ),
    ).fetchall()
    if not rows:
        return None
    latest = rows[0]
    value = _won(latest)
    if value is None:
        return None
    old = rows[1] if len(rows) > 1 and rows[1]['period_end'] == latest['period_end'] else None
    prior = _won(old)
    return _forecast(
        symbol,
        metric,
        latest['period_end'],
        latest['known_at'],
        value,
        old['known_at'] if old and prior is not None else None,
        prior,
    )


def _forecast(symbol, metric, period, stamp, value, previous, prior):
    return {
        'symbol': symbol,
        'metric': metric,
        'source': _SOURCE,
        'unit': 'KRW',
        'period_end': period,
        'known_at': stamp,
        'previous_known_at': previous,
        'value': value,
        'previous_value': prior,
        'revision_pct': _change(value, prior),
    }


def read_fundamentals(archive: Path, issuers: dict[str, str], cutoff: datetime) -> dict[str, dict]:
    """Only pair exact KRX and DART identities. Missing observations remain explicit."""
    if cutoff.utcoffset() is None:
        raise ValueError('timezone required')
    day = cutoff.astimezone(_KST).date()
    results = {}
    with ExitStack() as stack:
        statements = _sealed(stack, archive / _FILINGS)
        try:
            forecasts = _sealed(stack, archive / _CONSENSUS)
        except (sqlite3.Error, ValueError, OSError):
            forecasts = None
        for symbol, corp in issuers.items():
            filing = estimate = None
            if KRX_SHORT_CODE_PATTERN.fullmatch(symbol) and re.fullmatch(r'[0-9]{8}', corp or ''):
                if statements:
                    filing = _filing(statements, symbol, corp, day)
                if forecasts:
                    try:
                        estimate = _estimate(forecasts, symbol, corp, cutoff)
                    except (sqlite3.Error, DecimalException, ValueError, TypeError, OverflowError):
                        estimate = None
            results[symbol] = _record(filing, estimate)
    return results


def _valid_amount(value):
    return value is None or (type(value) is int and -(2**63) <= value < 2**63)


def _forecast_time(stamp):
    observed = datetime.fromisoformat(stamp)
    if observed.utcoffset() is None or observed.astimezone(UTC).isoformat(timespec='microseconds') != stamp:
        raise ValueError('invalid archive observation time')
    return observed


def _replay_estimate(estimate, corp, symbol, cutoff):
    if not estimate:
        return None
    value, prior = estimate['value'], estimate['previous_value']
    known = _forecast_time(estimate['known_at'])
    previous = estimate['previous_known_at']
    period = date.fromisoformat(estimate['period_end'])
    if not (
        known <= cutoff
        and cutoff.date() <= period
        and value is not None
        and _valid_amount(value)
        and _valid_amount(prior)
        and ((prior is None and previous is None) or (prior is not None and _forecast_time(previous) < known))
    ):
        return None
    return _forecast(
        symbol, f'{corp}:CFS:11011:operating_income', period.isoformat(), estimate['known_at'], value, previous, prior
    )


def safe_fundamentals(record, corp_code, cutoff, *, symbol=None):
    """Validate replay inputs before use. Do not pass through unknown fields or supplied ratios."""
    try:
        if cutoff.utcoffset() is None or not re.fullmatch(r'[0-9]{8}', corp_code):
            return None
        local = cutoff.astimezone(_KST)
        filing = record['filing']
        code = filing['symbol']
        if not KRX_SHORT_CODE_PATTERN.fullmatch(code) or (symbol is not None and symbol != code):
            return None
        received = date.fromisoformat(filing['receipt_date'])
        period = date.fromisoformat(filing['period_end'])
        available = date.fromisoformat(filing['available_from'])
        if not (
            period < received < available <= local.date()
            and period.day == monthrange(period.year, period.month)[1]
            and filing['corp_code'] == corp_code
            and filing['fs_div'] in ('CFS', 'OFS')
            and filing['report_code'] in ('11011', '11012', '11013', '11014')
            and re.fullmatch(received.strftime('%Y%m%d') + r'[0-9]{6}', filing['receipt_no'])
        ):
            return None
        amounts = (
            'revenue_krw',
            'prior_revenue_krw',
            'operating_income_krw',
            'prior_operating_income_krw',
            'operating_cash_flow_krw',
        )
        if not all(_valid_amount(filing[key]) for key in amounts):
            return None
        if all(filing[f'{metric}_krw'] is None for metric in _METRICS):
            return None
        fields = (
            'symbol',
            'corp_code',
            'receipt_no',
            'report_code',
            'fs_div',
            *amounts,
        )
        normalized = {k: filing[k] for k in fields}
        normalized.update(
            receipt_date=received.isoformat(),
            period_end=period.isoformat(),
            available_from=available.isoformat(),
        )
        estimate = _replay_estimate(record['estimate'], corp_code, code, local)
        result = _record(normalized, estimate)
        return result if result == record else None
    except (AttributeError, KeyError, TypeError, ValueError, OverflowError):
        return None
