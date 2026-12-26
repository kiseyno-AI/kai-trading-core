from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.analytics.cash_flow_review import cash_flow_review, load_statements
from app.db_models import Base
from app.db_models import DartDisclosureEvent as Event
from app.db_models import DartFundamentalsRow as Row
from app.db_models import DartFundamentalsSnapshot as Snapshot

DAY = date(2026, 11, 16)
CUTOFF = datetime(2026, 11, 16, 16, tzinfo=UTC)
KNOWN = CUTOFF - timedelta(hours=2)
RECEIPT = '20261116000123'
SYMBOL = '005930'


def amount(section, code, value, cumulative=None, prior=None):
    return Row(
        snapshot_id=1,
        row_key=section + code,
        receipt_number=RECEIPT,
        report_code='11014',
        business_year='2026',
        statement_type=section,
        account_id='ifrs-full_' + code,
        account_detail='-',
        current_period_name='제 12 기 3분기',
        current_amount=value,
        current_cumulative_amount=cumulative,
        prior_amount=prior,
        currency='KRW',
        payload={},
        created_at=KNOWN,
        updated_at=KNOWN,
    )


@pytest.fixture
def db():
    engine = create_engine('sqlite://')
    Base.metadata.create_all(engine, tables=[model.__table__ for model in (Event, Snapshot, Row)])
    common = {
        'stock_code': SYMBOL,
        'rcept_no': RECEIPT,
        'corp_code': '00000001',
        'corp_name': 'Example',
        'created_at': KNOWN,
        'updated_at': KNOWN,
    }
    with Session(engine) as session:
        session.add(Event(id=1, receipt_date=DAY, report_nm='Q3', payload={}, **common))
        session.add(
            Snapshot(
                id=1,
                disclosure_event_id=1,
                business_year=2026,
                report_code='11014',
                period_type='q3',
                filing_category='quarterly',
                period_end_month=9,
                fs_div='CFS',
                statement_type='consolidated',
                currency='KRW',
                source_status='000',
                captured_at=KNOWN,
                request_payload={},
                response_payload={},
                **common,
            )
        )
        session.add_all(
            [
                amount('IS', 'ProfitLoss', 30, 100),
                amount('CF', 'CashFlowsFromUsedInOperatingActivities', 60),
                amount('CF', 'ProfitLoss', 100),
                amount('BS', 'Assets', 1200, prior=800),
            ]
        )
        session.flush()
        yield session


def review(db, cutoff=CUTOFF, industry='machinery'):
    db.flush()
    key = SYMBOL, DAY, cutoff
    filing = load_statements(db, {key}).get(key)
    return cash_flow_review(filing, day=DAY, cutoff=cutoff, industry=industry)


def test_joint_cash_conversion_and_accruals_use_cumulative_profit(db):
    result = review(db)
    assert result['status'] == 'matched'
    assert result['evidence']['rcept_no'] == RECEIPT
    assert result['metrics']['conversion'] == 0.6
    assert result['metrics']['accruals_to_average_assets'] == 0.04


@pytest.mark.parametrize(
    'field,bad',
    [
        ('currency', 'EUR'),
        ('receipt_number', '20261116000099'),
        ('report_code', '11012'),
        ('updated_at', CUTOFF),
        ('business_year', '2025'),
        ('current_cumulative_amount', None),
    ],
)
def test_single_quarter_or_mismatched_profit_cannot_replace_ytd(db, field, bad):
    profit = db.query(Row).filter_by(statement_type='IS').one()
    setattr(profit, field, bad)
    if field != 'updated_at':
        profit.updated_at = KNOWN + timedelta(seconds=1)
    assert review(db)['status'] == 'missing_or_ambiguous_pair'


def test_conflicting_profit_from_cash_statement_is_not_an_earnings_warning(db):
    db.add(amount('CIS', 'ProfitLoss', 30, 100))
    db.query(Row).filter_by(statement_type='CF', account_id='ifrs-full_ProfitLoss').update(
        {'current_amount': 30, 'updated_at': KNOWN}
    )
    assert review(db)['status'] == 'inconsistent_cash_statement_profit'


def test_excludes_late_receipts_financials_and_stale_inputs(db):
    assert review(db, cutoff=KNOWN)['status'] == 'missing_filing'
    assert review(db, industry='banks')['status'] == 'sector_excluded'
    assert review(db, industry=None)['metrics'] == {
        'net_income': 100,
        'operating_cash_flow': 60,
    }
    key = SYMBOL, DAY, CUTOFF
    filing = load_statements(db, {key})[key]
    old = cash_flow_review(
        filing,
        day=date(2027, 5, 3),
        cutoff=CUTOFF + timedelta(days=180),
        industry='machinery',
    )
    assert old['status'] == 'old_period'
    assert 'conversion' not in old['metrics']


def test_cash_conversion_is_not_inferred_for_loss(db):
    db.query(Row).filter_by(statement_type='IS').update({'current_cumulative_amount': -10, 'updated_at': KNOWN})
    db.query(Row).filter_by(statement_type='CF', account_id='ifrs-full_ProfitLoss').delete()
    result = review(db)
    assert result['status'] == 'matched'
    assert 'conversion' not in result['metrics']
    assert result['metrics']['accruals_to_average_assets'] == -0.07


def test_registry_refresh_does_not_hide_immutable_rows_and_receipt_day_must_match(db):
    db.query(Event).update({'updated_at': CUTOFF + timedelta(days=12)})
    assert review(db)['status'] == 'matched'
    db.query(Event).update({'receipt_date': DAY - timedelta(days=1)})
    assert review(db)['status'] == 'missing_filing'


def test_non_calendar_fiscal_quarter_uses_actual_period_end(db):
    db.query(Snapshot).update({'period_end_month': 8, 'updated_at': KNOWN})
    db.query(Event).update({'report_nm': '분기보고서 (2026.08)'})
    result = review(db)
    assert result['status'] == 'matched'
    assert result['evidence']['period'] == '2026-08'
    db.query(Event).update({'report_nm': '분기보고서 (2026.07)'})
    assert review(db)['status'] == 'missing_filing'


def test_replay_keeps_the_old_missing_label_separate_from_recovered_cash_and_corrections(db):
    from app.analytics.financial_evidence_review import review as audit
    from app.db_models import SignalDeciderDecisionSnapshot as Decision
    from app.db_models import SymbolIndustryProfile as Industry

    Base.metadata.create_all(db.get_bind(), tables=[Decision.__table__, Industry.__table__])
    db.add(
        Industry(
            symbol=SYMBOL,
            business_line='machinery',
            line_source='ksic',
            effective_from=DAY,
            created_at=KNOWN - timedelta(days=1),
            last_verified_at=KNOWN,
        )
    )
    # This correction precedes the next open, but arrived after the source cutoff of the decision.
    late = CUTOFF + timedelta(hours=1)
    common = {
        'stock_code': SYMBOL,
        'corp_code': '00000001',
        'corp_name': 'Example',
        'rcept_no': '20261116000124',
        'created_at': late,
        'updated_at': late,
    }
    db.add(Event(id=2, receipt_date=DAY, report_nm='Correction', payload={}, **common))
    db.add(
        Snapshot(
            id=2,
            disclosure_event_id=2,
            business_year=2026,
            report_code='11014',
            period_type='q3',
            filing_category='quarterly',
            period_end_month=9,
            fs_div='CFS',
            statement_type='consolidated',
            currency='KRW',
            source_status='000',
            captured_at=late,
            request_payload={},
            response_payload={},
            **common,
        )
    )
    for index, preferred in enumerate((False, True), start=1):
        symbol = '005935' if preferred else SYMBOL
        db.add(
            Decision(
                id=index,
                market_date=DAY,
                symbol=symbol,
                agent_name='signal-decider',
                created_at=late,
                updated_at=late,
                decision_action='wait',
                confidence_score_10=8,
                conviction_score_10=8,
                thesis_summary='',
                supporting_evidence_payload=[],
                decision_risks_payload=[],
                invalidation_conditions_payload=[],
                data_quality_warnings_payload=[],
                specialist_disagreement_payload={},
                traceability_payload={},
                input_feature_snapshot_payload={},
                response_payload={},
                response_summary_payload={},
                request_payload={
                    'symbol_day_context': {'symbol': symbol, 'company': {'is_preferred_share': preferred}},
                    'source_revalidation_request': {'knowledge_cutoff_at': CUTOFF.isoformat()},
                    'upstream_summaries': {
                        'fundamental-summarizer': {
                            'symbol': symbol,
                            'response_contract_valid': True,
                            'market_date': str(DAY),
                            'details': {'house_view': {'earnings_quality': 'unverified'}},
                            'risk_flags': [],
                        }
                    },
                },
            )
        )
    db.flush()
    result = audit(db, start=DAY, through=DAY)
    assert result['coverage']['original_unknown'] == 2
    assert result['coverage']['unknown_matched'] == 1
    first, second = result['observations']
    assert first['cash_flow']['evidence']['rcept_no'] == RECEIPT
    assert first['recorded']['quality'] == 'unverified'
    assert second['cash_flow']['status'] == 'preferred_share'
    assert result['promotion_allowed'] is False
    assert not db.dirty and not db.new
