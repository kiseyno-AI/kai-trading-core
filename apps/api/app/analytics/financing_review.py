"""Offline refinancing sensitivity for exact, dated DART statements."""

from datetime import UTC, datetime

from sqlalchemy import String, cast, select
from sqlalchemy.orm import Session

from app.dart.service import CANONICAL_FACT_MATCHERS, REPORT_CODE_METADATA
from app.db_models import DartDisclosureEvent as Event
from app.db_models import DartFundamentalsRow as Row
from app.db_models import DartFundamentalsSnapshot as Snapshot
from app.market.business_lines import BUSINESS_LINES
from app.market.clock import KST

_INCOME = ('IS', 'CIS')
_FACTS = {
    'profit': (_INCOME, CANONICAL_FACT_MATCHERS['operating_income']['account_ids']),
    'expense': (
        _INCOME,
        {
            'ifrs-full_InterestExpense',
            'ifrs_InterestExpense',
            'dart_InterestExpenseFinanceExpense',
        },
    ),
    'cash': (
        ('CF',),
        {
            'ifrs-full_InterestPaidClassifiedAsOperatingActivities',
            'ifrs-full_InterestPaidClassifiedAsFinancingActivities',
            'ifrs-full_InterestPaidClassifiedAsInvestingActivities',
        },
    ),
    'debt': (
        ('BS',),
        {
            'ifrs-full_ShorttermBorrowings',
            'dart_CurrentLoansReceived',
            'ifrs-full_CurrentBorrowingsAndCurrentPortionOfNoncurrentBorrowings',
            'ifrs-full_CurrentLoansReceivedAndCurrentPortionOfNoncurrentLoansReceived',
        },
    ),
}
_ACCOUNTS = {
    (statement, account): name
    for name, (statements, ids) in _FACTS.items()
    for statement in statements
    for account in ids
}
_PROFIT_SHOCK_PCT = 20
_RATE_SHOCK_BPS = 200


def load_financing(db: Session, filings: set[tuple[str, str, str]]) -> dict:
    """Read narrow statement rows once. One filing may serve several different cutoffs."""
    if not filings:
        return {}
    timestamps = (
        Event.created_at,
        Snapshot.captured_at,
        Snapshot.created_at,
        Snapshot.updated_at,
        Row.created_at,
        Row.updated_at,
    )
    query = (
        select(
            Snapshot.stock_code,
            Snapshot.rcept_no,
            Snapshot.fs_div,
            Snapshot.id,
            Snapshot.business_year,
            Snapshot.report_code,
            Snapshot.period_type,
            Event.receipt_date,
            Row.statement_type,
            Row.account_id,
            Row.current_amount,
            Row.current_cumulative_amount,
            *timestamps,
        )
        .execution_options(autoflush=False)
        .select_from(Snapshot)
        .join(Event, Event.id == Snapshot.disclosure_event_id)
        .join(Row, Row.snapshot_id == Snapshot.id)
        .where(
            Snapshot.rcept_no.in_({receipt for _, receipt, _ in filings}),
            Snapshot.source_status == '000',
            Snapshot.fs_div.in_(('CFS', 'OFS')),
            Snapshot.currency == 'KRW',
            Event.rcept_no == Snapshot.rcept_no,
            Event.stock_code == Snapshot.stock_code,
            Event.corp_code == Snapshot.corp_code,
            Event.receipt_date.is_not(None),
            Row.receipt_number == Snapshot.rcept_no,
            Row.currency == 'KRW',
            Row.business_year == cast(Snapshot.business_year, String),
            Row.report_code == Snapshot.report_code,
            Row.account_id.in_({account for _, account in _ACCOUNTS}),
            Row.account_detail.is_(None) | Row.account_detail.in_(('', '-')),
        )
    )
    records: dict[tuple[str, str, str], dict] = {}
    for row in db.execute(query):
        key = (row.stock_code, row.rcept_no, row.fs_div)
        name = _ACCOUNTS.get((row.statement_type, row.account_id))
        period = REPORT_CODE_METADATA.get(row.report_code)
        if (
            key not in filings
            or not name
            or not period
            or row.period_type != period['period']
            or row.rcept_no[:8] != row.receipt_date.strftime('%Y%m%d')
        ):
            continue
        # SQLite test storage discards the UTC offset.
        known = max(t if t.tzinfo else t.replace(tzinfo=UTC) for t in row[-len(timestamps) :])
        record = records.setdefault(
            key,
            {
                'known': known,
                'receipt_date': row.receipt_date,
                'facts': {},
                'evidence': {
                    'symbol': row.stock_code,
                    'rcept_no': row.rcept_no,
                    'fs_div': row.fs_div,
                    'snapshot_id': row.id,
                    'business_year': row.business_year,
                    'period': row.period_type,
                    'months': int(str(period['quarter'])) * 3,
                    'report_code': row.report_code,
                    'receipt_date': row.receipt_date.isoformat(),
                    'currency': 'KRW',
                },
            },
        )
        record['known'] = max(record['known'], known)
        if record['evidence']['snapshot_id'] != row.id:
            record['ambiguous'] = True
            continue
        # Interim IS/CIS amounts describe one quarter. CF and BS carry the
        # year-to-date outflow and closing balance in current_amount.
        amount = row.current_amount
        if row.statement_type in _INCOME and row.period_type != 'annual':
            amount = row.current_cumulative_amount
        record['facts'].setdefault(name, []).append((row.account_id, amount))
    return records


def financing_review(record: dict | None, *, cutoff: datetime, industry: str | None) -> dict:
    """Stress operating profit as an EBIT proxy and only the observed current borrowings."""
    result: dict = {'status': 'missing', 'evidence': {}, 'metrics': {}, 'gaps': []}
    if industry in {'banks', 'insurance', 'securities', 'other_financials'}:
        result['status'] = 'financial_sector'
        return result
    if industry not in BUSINESS_LINES or industry == 'other':
        result['status'] = 'unknown_industry'
        return result
    if not record:
        result['gaps'].append('missing_filing')
        return result
    if (
        cutoff.utcoffset() is None
        or record['known'] >= cutoff
        or record['receipt_date'] >= cutoff.astimezone(KST).date()
    ):
        result['status'] = 'late'
        return result
    if record.get('ambiguous'):
        result.update(status='ambiguous', gaps=['ambiguous_snapshot'])
        return result
    # Interest paid on the cash flow statement may differ materially from the
    # accrued expense. Use a single cash-flow line only if the P&L line is absent.
    facts = record['facts'].copy()
    if 'expense' in facts:
        facts.pop('cash', None)
    evidence = result['evidence'] = dict(record['evidence'], known_at=record['known'].isoformat())
    ambiguous_debt = len(facts.get('debt', ())) > 1
    if ambiguous_debt:
        del facts['debt']
    result['gaps'] = sorted(f'ambiguous_{name}' for name, rows in facts.items() if len(rows) > 1)
    if result['gaps']:
        result['status'] = 'ambiguous'
        return result
    evidence['accounts'] = {name: rows[0][0] for name, rows in facts.items()}
    amounts = {name: rows[0][1] for name, rows in facts.items()}
    profit, debt = amounts.get('profit'), amounts.get('debt')
    interest = amounts.get('expense') if 'expense' in amounts else abs(amounts.get('cash') or 0)
    if profit is None:
        result['gaps'].append('missing_operating_profit')
    if interest is None or interest <= 0:
        result['gaps'].append('missing_positive_interest')
    if profit is None or interest is None or interest <= 0:
        return result
    stressed = profit - abs(profit) * _PROFIT_SHOCK_PCT / 100
    evidence.update(
        interest_basis='interest_expense' if 'expense' in amounts else 'cash_interest_paid_proxy',
        profit_basis='operating_income_proxy',
        profit_shock_pct=_PROFIT_SHOCK_PCT,
        annual_shock_bps=_RATE_SHOCK_BPS,
    )
    metrics = result['metrics'] = {
        'operating_income_krw': profit,
        'interest_krw': interest,
        'coverage': profit / interest,
        'earnings_stress_coverage': stressed / interest,
        'current_debt_krw': None,
        'extra_interest_krw': None,
        'stressed_coverage': None,
    }
    if debt is None or debt < 0:
        result['status'] = 'partial'
        result['gaps'].append('ambiguous_debt' if ambiguous_debt else 'missing_current_borrowings')
        return result
    # Assume only the observed balance reprices for the whole reporting period.
    extra = debt * _RATE_SHOCK_BPS / 10_000 * evidence['months'] / 12
    metrics.update(
        current_debt_krw=debt,
        extra_interest_krw=extra,
        stressed_coverage=stressed / (interest + extra),
    )
    result['status'] = 'available'
    return result
