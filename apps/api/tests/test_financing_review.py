from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.analytics.financing_review import financing_review, load_financing
from app.db_models import Base
from app.db_models import DartDisclosureEvent as Event
from app.db_models import DartFundamentalsRow as Row
from app.db_models import DartFundamentalsSnapshot as Snapshot

KEY = ('005930', '20261116000123', 'CFS')
OPEN = datetime(2026, 11, 17, tzinfo=UTC)
BEFORE = OPEN - timedelta(hours=1)


@pytest.fixture
def db():
    engine = create_engine('sqlite://')
    Base.metadata.create_all(engine, tables=[model.__table__ for model in (Event, Snapshot, Row)])
    symbol, receipt, scope = KEY
    common = {
        'stock_code': symbol,
        'rcept_no': receipt,
        'corp_code': '00000001',
        'corp_name': 'Example',
        'created_at': BEFORE,
        'updated_at': BEFORE,
    }
    with Session(engine) as session:
        session.add(
            Event(
                id=1,
                receipt_date=date(2026, 11, 16),
                report_nm='Q3',
                payload={},
                **common,
            )
        )
        session.add(
            Snapshot(
                id=1,
                disclosure_event_id=1,
                business_year=2026,
                report_code='11014',
                period_type='q3',
                filing_category='quarterly',
                fs_div=scope,
                statement_type='consolidated',
                currency='KRW',
                source_status='000',
                captured_at=BEFORE,
                request_payload={},
                response_payload={},
                **common,
            )
        )
        session.add_all(
            [
                fact('CIS', 'dart_OperatingIncomeLoss', 30, 120),
                fact('CF', 'ifrs-full_InterestPaidClassifiedAsOperatingActivities', -20),
                fact('BS', 'ifrs-full_ShorttermBorrowings', 800),
            ]
        )
        session.flush()
        yield session


def fact(statement, account, amount, ytd=None):
    return Row(
        snapshot_id=1,
        row_key=account,
        receipt_number=KEY[1],
        report_code='11014',
        business_year='2026',
        statement_type=statement,
        account_id=account,
        account_detail='-',
        current_amount=amount,
        current_cumulative_amount=ytd,
        currency='KRW',
        payload={},
        created_at=BEFORE,
        updated_at=BEFORE,
    )


def review(db, *, cutoff=OPEN, industry='machinery'):
    record = load_financing(db, {KEY}).get(KEY)
    return financing_review(record, cutoff=cutoff, industry=industry)


def test_stress_uses_ytd_profit_cash_interest_and_nine_month_rate_cost(db):
    result = review(db)
    assert result['status'] == 'available'
    assert result['evidence']['interest_basis'] == 'cash_interest_paid_proxy'
    assert result['metrics']['coverage'] == 6
    assert result['metrics']['earnings_stress_coverage'] == 4.8
    assert result['metrics']['extra_interest_krw'] == 12
    assert result['metrics']['stressed_coverage'] == 3


def test_income_statement_expense_supersedes_cash_proxy_and_losses_worsen(db):
    db.add(fact('IS', 'ifrs-full_InterestExpense', 5, 15))
    db.query(Row).filter_by(statement_type='CIS').update({'current_cumulative_amount': -90, 'updated_at': BEFORE})
    db.flush()
    result = review(db)
    assert result['evidence']['interest_basis'] == 'interest_expense'
    assert result['metrics']['coverage'] == -6
    assert result['metrics']['earnings_stress_coverage'] == -7.2
    assert result['metrics']['stressed_coverage'] == -4


@pytest.mark.parametrize('amount', [0, -10])
def test_invalid_expense_is_never_replaced_with_cash_or_scored_as_infinite(db, amount):
    db.add(fact('IS', 'ifrs-full_InterestExpense', 5, amount))
    db.flush()
    assert review(db)['metrics'] == {}


@pytest.mark.parametrize('industry', ['banks', 'securities', 'insurance', 'other_financials', None, 'other'])
def test_unsupported_industry_has_no_coverage(db, industry):
    assert review(db, industry=industry)['metrics'] == {}


@pytest.mark.parametrize(
    ('code', 'period', 'extra'),
    [('11011', 'annual', 16), ('11012', 'half', 8), ('11013', 'q1', 4)],
)
def test_operating_income_and_rate_shock_cover_the_same_period(db, code, period, extra):
    db.query(Snapshot).update({'report_code': code, 'period_type': period, 'updated_at': BEFORE})
    db.query(Row).update({'report_code': code, 'updated_at': BEFORE})
    result = review(db)
    assert result['metrics']['operating_income_krw'] == (30 if period == 'annual' else 120)
    assert result['metrics']['extra_interest_krw'] == extra


@pytest.mark.parametrize(
    'change',
    [
        {'receipt_number': '20261116000999'},
        {'currency': 'USD'},
        {'statement_type': 'CF'},
        {'business_year': '2025'},
        {'report_code': '11012'},
        {'current_amount': -10},
    ],
)
def test_unmatched_debt_keeps_only_earnings_stress(db, change):
    db.query(Row).filter_by(statement_type='BS').update(dict(updated_at=BEFORE, **change))
    result = review(db)
    assert result['status'] == 'partial'
    assert result['metrics']['earnings_stress_coverage'] == 4.8
    assert result['metrics']['stressed_coverage'] is None
    assert result['metrics']['extra_interest_krw'] is None


def test_reject_wrong_scope_duplicate_debt_and_ambiguous_cash(db):
    assert load_financing(db, {(KEY[0], KEY[1], 'OFS'), ('000000', KEY[1], KEY[2])}) == {}
    db.add(fact('BS', 'dart_CurrentLoansReceived', 100))
    db.flush()
    result = review(db)
    assert result['status'] == 'partial'
    assert result['gaps'] == ['ambiguous_debt']
    assert result['metrics']['current_debt_krw'] is None
    db.add(fact('CF', 'ifrs-full_InterestPaidClassifiedAsFinancingActivities', 10))
    db.flush()
    assert review(db)['status'] == 'ambiguous'


@pytest.mark.parametrize('model', [Snapshot, Row])
def test_reuse_never_includes_late_updates(db, model):
    db.query(model).update({'updated_at': OPEN})
    record = load_financing(db, {KEY})[KEY]
    assert financing_review(record, cutoff=OPEN, industry='machinery')['status'] == 'late'
    assert (
        financing_review(record, cutoff=OPEN + timedelta(hours=1), industry='machinery')['status'] == 'available'
    )


def test_no_estimate_for_unknown_quarterly_basis_or_unusable_filing(db):
    db.query(Row).filter_by(statement_type='CIS').update({'current_cumulative_amount': None, 'updated_at': BEFORE})
    assert review(db)['gaps'] == ['missing_operating_profit']
    db.query(Snapshot).update({'source_status': '013', 'updated_at': BEFORE})
    assert load_financing(db, {KEY}) == {}


def test_never_combine_accounts_across_snapshot_periods(db):
    db.add(
        Snapshot(
            id=2,
            stock_code=KEY[0],
            rcept_no=KEY[1],
            fs_div=KEY[2],
            corp_code='00000001',
            corp_name='Example',
            disclosure_event_id=1,
            business_year=2026,
            report_code='11012',
            period_type='half',
            filing_category='half',
            statement_type='consolidated',
            currency='KRW',
            source_status='000',
            created_at=BEFORE,
            updated_at=BEFORE,
            captured_at=BEFORE,
            request_payload={},
            response_payload={},
        )
    )
    db.flush()
    db.query(Row).filter_by(statement_type='BS').update(
        {'snapshot_id': 2, 'report_code': '11012', 'updated_at': BEFORE}
    )
    result = review(db)
    assert result['status'] == 'ambiguous'
    assert result['gaps'] == ['ambiguous_snapshot']
    assert result['metrics'] == {}
