"""Point-in-time DART statement pairs, independent of model-authored quality labels."""

import re
from collections import defaultdict
from datetime import UTC, date, datetime

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.dart.service import CANONICAL_FACT_MATCHERS, REPORT_CODE_METADATA
from app.db_models import DartDisclosureEvent as Event
from app.db_models import DartFundamentalsRow as Row
from app.db_models import DartFundamentalsSnapshot as Snapshot
from app.market.business_lines import BUSINESS_LINES
from app.market.clock import KST

_PROFIT = CANONICAL_FACT_MATCHERS['net_income']['account_ids']
_CASH = CANONICAL_FACT_MATCHERS['operating_cash_flow']['account_ids']
_ASSETS = CANONICAL_FACT_MATCHERS['total_assets']['account_ids']


def _aware(t):
    return t if t.tzinfo else t.replace(tzinfo=UTC)


def load_statements(db: Session, windows: set[tuple[str, date, datetime]]) -> dict:
    """Only dated originals. Keep subsequent corrections distinct and guard row timestamps too."""
    if not windows:
        return {}
    symbols = {symbol for symbol, _, _ in windows}
    days = {day for _, day, _ in windows}
    start, through = min(days), max(days)
    query = (
        select(
            Snapshot.id,
            Snapshot.stock_code,
            Snapshot.fs_div,
            Snapshot.rcept_no,
            Snapshot.business_year,
            Snapshot.report_code,
            Snapshot.period_type,
            Snapshot.period_end_month,
            Snapshot.currency,
            Event.report_nm,
            Event.receipt_date,
            Event.created_at,
            Snapshot.captured_at,
            Snapshot.created_at,
            Snapshot.updated_at,
        )
        .join(Event, Event.id == Snapshot.disclosure_event_id)
        .where(
            Snapshot.stock_code.in_(symbols),
            Snapshot.source_status == '000',
            Snapshot.business_year.between(start.year - 1, through.year),
            Snapshot.fs_div.in_(('CFS', 'OFS')),
            Snapshot.currency.is_not(None),
            Event.stock_code == Snapshot.stock_code,
            Event.corp_code == Snapshot.corp_code,
            Event.rcept_no == Snapshot.rcept_no,
            Event.receipt_date <= through,
        )
        .order_by(
            Snapshot.business_year.desc(),
            Snapshot.period_end_month.desc(),
            Event.receipt_date.desc(),
            Snapshot.rcept_no.desc(),
            Snapshot.fs_div,
        )
    )
    history = defaultdict(list)
    for row in db.execute(query):
        meta = REPORT_CODE_METADATA.get(row.report_code)
        if (
            not meta
            or row.period_type != meta['period']
            or not row.period_end_month
            or not 1 <= row.period_end_month <= 12
            or (
                row.period_end_month != 3 * int(str(meta['quarter']))
                and f'({row.business_year}.{row.period_end_month:02d})' not in row.report_nm
            )
            or not re.fullmatch('[0-9]{14}', row.rcept_no)
            or row.rcept_no[:8] != row.receipt_date.strftime('%Y%m%d')
            or (row.business_year, row.period_end_month) >= (row.receipt_date.year, row.receipt_date.month)
        ):
            continue
        # Event metadata is refreshed on later syncs. Identity/date are verified against the
        # captured receipt. Use the snapshot and actual statement version times for facts.
        filing = {'header': row, 'known': max(map(_aware, row[-4:])), 'facts': []}
        history[row.stock_code].append(filing)

    # Select before reading the large statement rows. One filing often serves dozens of decisions.
    selected = {}
    for symbol, day, cutoff in windows:
        if cutoff.utcoffset() is None:
            raise ValueError('Expected an aware decision cutoff')
        eligible = next(
            (
                f
                for f in history[symbol]
                if f['known'] < cutoff
                and f['header'].receipt_date <= day
                and f['header'].receipt_date < cutoff.astimezone(KST).date()
            ),
            None,
        )
        if eligible:
            selected[symbol, day, cutoff] = eligible
    by_id = {f['header'].id: f for f in selected.values()}
    facts = select(
        Row.snapshot_id,
        Row.statement_type,
        Row.account_id,
        Row.current_amount,
        Row.current_cumulative_amount,
        Row.prior_amount,
        Row.current_period_name,
        Row.receipt_number,
        Row.currency,
        Row.business_year,
        Row.report_code,
        Row.created_at,
        Row.updated_at,
    ).where(
        Row.statement_type.in_(('IS', 'CIS', 'CF', 'BS')),
        Row.account_id.in_(_PROFIT | _CASH | _ASSETS),
        Row.account_detail.is_(None) | Row.account_detail.in_(('', '-')),
    )
    ids = sorted(by_id)
    for i in range(0, len(ids), 64):
        for fact in db.execute(facts.where(Row.snapshot_id.in_(ids[i : i + 64]))):
            by_id[fact.snapshot_id]['facts'].append(fact)
    return selected


def cash_flow_review(filing, *, day: date, cutoff: datetime, industry: str | None) -> dict:
    """Use cumulative income against the same filing's cash flows. Never infer a quarterly YTD income."""
    if cutoff.utcoffset() is None:
        raise ValueError('Expected an aware decision cutoff')
    result = {'status': 'missing_filing', 'evidence': {}, 'metrics': {}}
    if (
        not filing
        or filing['known'] >= cutoff
        or filing['header'].receipt_date > day
        or filing['header'].receipt_date >= cutoff.astimezone(KST).date()
    ):
        return result
    h = filing['header']
    evidence = result['evidence'] = {
        'symbol': h.stock_code,
        'rcept_no': h.rcept_no,
        'fs_div': h.fs_div,
        'currency': h.currency,
        'received': h.receipt_date.isoformat(),
        'known_at': filing['known'].isoformat(),
        'period': f'{h.business_year}-{h.period_end_month:02d}',
        'report_code': h.report_code,
    }
    values = defaultdict(set)
    assets = set()
    labels = defaultdict(set)
    known = filing['known']
    for row in filing['facts']:
        if (
            row.receipt_number != h.rcept_no
            or row.currency != h.currency
            or row.report_code != h.report_code
            or row.business_year != str(h.business_year)
            or max(_aware(row.created_at), _aware(row.updated_at)) >= cutoff
        ):
            continue
        known = max(known, _aware(row.created_at), _aware(row.updated_at))
        evidence['known_at'] = known.isoformat()
        amt = row.current_amount
        if row.statement_type in ('IS', 'CIS') and row.account_id in _PROFIT:
            key = 'profit'
            if h.period_type != 'annual':
                amt = row.current_cumulative_amount
        elif row.statement_type == 'CF' and row.account_id in _CASH:
            key = 'cash'
            if row.current_cumulative_amount not in (None, amt):
                result['status'] = 'conflicting_cash_basis'
                return result
        elif row.statement_type == 'CF' and row.account_id in _PROFIT:
            key = 'cross_check'
        elif row.statement_type == 'BS' and row.account_id in _ASSETS:
            assets.add((amt, row.prior_amount))
            continue
        else:
            continue
        if amt is not None:
            values[key].add(amt)
            labels[key].add(''.join((row.current_period_name or '').split()))
    if any(len(values[k]) != 1 for k in ('cash', 'profit')):
        result['status'] = 'missing_or_ambiguous_pair'
        return result
    profit, cash = next(iter(values['profit'])), next(iter(values['cash']))
    if values['cross_check'] and values['cross_check'] != {profit}:
        result['status'] = 'inconsistent_cash_statement_profit'
        return result
    if labels['profit'] != labels['cash'] or len(labels['cash']) != 1 or '' in labels['cash']:
        result['status'] = 'period_mismatch'
        return result
    evidence['cf_profit_reconciled'] = bool(values['cross_check'])
    evidence['income_basis'] = 'annual' if h.period_type == 'annual' else 'cumulative'
    result['status'] = 'matched'
    metrics = result['metrics'] = {'net_income': profit, 'operating_cash_flow': cash}
    if industry not in BUSINESS_LINES or industry in {
        'banks',
        'other_financials',
        'securities',
        'insurance',
        'other',
    }:
        result['status'] = 'sector_excluded'
        return result
    if (day.year - h.business_year) * 12 + day.month - h.period_end_month > 6:
        result['status'] = 'old_period'
        return result
    if len(assets) == 1:
        end, opening = next(iter(assets))
        if end and opening and min(end, opening) > 0:
            metrics['accruals_to_average_assets'] = 2 * (profit - cash) / (end + opening)
    if profit > 0:
        metrics['conversion'] = cash / profit
    return result
