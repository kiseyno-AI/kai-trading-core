from datetime import date

import pytest

from app.analytics.earnings_quality_review import compare_baskets
from app.analytics.numeric_costs import REFERENCE


def test_match_warnings_without_reusing_slots_or_selecting_on_returns():
    # Five frozen slots. Replace one warning in the same business line, leave one in cash.
    candidates = [
        (1, 'autos', True),
        (2, 'autos', True),
        (3, 'autos', False),
        (4, 'it', False),
        (5, 'autos', None),
        (6, 'it', False),
        (7, 'autos', None),
        (8, 'autos', False),
        (9, 'autos', True),
    ]
    gross = {1: -0.01, 2: 0.02, 3: 0.0, 4: 0.0, 5: 0.0, 6: 0.5, 7: 0.6, 8: 0.04}
    result = compare_baskets(candidates, gross)
    assert result['baseline'] == [1, 2, 3, 4, 5]
    assert result['screened'] == [8, None, 3, 4, 5]
    assert result['unknown'] == 2
    assert result['replacement_bps'] == pytest.approx(100 * REFERENCE.multiplier())
    assert result['cash_bps'] == pytest.approx((1 - 1.02 * REFERENCE.multiplier()) * 2000)
    assert result['delta_bps'] == pytest.approx(result['replacement_bps'] + result['cash_bps'])
    # The same invested capital in the original five earns 4/5 of its original net.
    assert result['matched_delta_bps'] == pytest.approx(result['screened_bps'] - 0.8 * result['baseline_bps'])
    assert result['stress_delta_bps'] > result['delta_bps']
    with pytest.raises(ValueError, match='Duplicate'):
        compare_baskets(candidates + [candidates[0]], gross)
    del gross[8]
    missing = compare_baskets(candidates, gross)
    assert missing['screened'] == result['screened']
    assert missing['delta_bps'] is None
    assert missing['matched_delta_bps'] is None


def test_matched_exposure_removes_mechanical_cash_savings_in_a_partial_basket():
    partial = [(1, 'autos', True), (2, 'it', False)]
    row = compare_baskets(partial, {1: -0.1, 2: -0.1})
    assert row['delta_bps'] > 0.0
    assert row['matched_delta_bps'] == pytest.approx(0.0)


def test_read_only_study_separates_roles_and_snapshots_and_keeps_calendar_gaps():
    from datetime import UTC, datetime, timedelta

    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from app.analytics.earnings_quality_review import review
    from app.db_models import (
        Base,
        DailyCompositeFactorResult,
        DailyPriceBar,
        DailyTechnicalSnapshot,
        SignalDeciderDecisionSnapshot,
        Symbol,
        SymbolIndustryProfile,
    )

    day = date(2026, 12, 11)
    opening = datetime(2026, 12, 14, tzinfo=UTC)
    prior = opening - timedelta(hours=1)
    short, general = 'short-term-decider', 'signal-decider'
    engine = create_engine('sqlite://')
    tables = [
        Symbol,
        DailyPriceBar,
        DailyCompositeFactorResult,
        DailyTechnicalSnapshot,
        SignalDeciderDecisionSnapshot,
        SymbolIndustryProfile,
    ]
    Base.metadata.create_all(engine, tables=[model.__table__ for model in tables])

    def decision(key, symbol, *, flags=(), quality='mixed', role=short, action='wait', at=prior):
        return SignalDeciderDecisionSnapshot(
            id=key,
            market_date=day,
            symbol=symbol,
            agent_name=role,
            created_at=at,
            updated_at=at,
            decision_action=action,
            confidence_score_10=9,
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
                'upstream_summaries': {
                    'fundamental-summarizer': {
                        'symbol': symbol,
                        'response_contract_valid': True,
                        'market_date': str(day),
                        'details': {} if quality is None else {'house_view': {'earnings_quality': quality}},
                        'risk_flags': flags,
                    }
                }
            },
        )

    with Session(engine) as db:
        for key in range(1, 10):
            code = f'{key:06d}'
            db.add(Symbol(id=key, symbol=code, market='KOSPI', name_ko='test'))
            db.add(
                SymbolIndustryProfile(
                    symbol=code,
                    effective_from=day,
                    created_at=prior,
                    business_line='autos',
                    line_source='ksic',
                    last_verified_at=prior,
                )
            )
            db.add(decision(key, code, flags=['low_earnings_quality: check'] if key == 1 else []))
            for offset in (0, 1, 2, 3):
                if offset == 2 and key == 1:
                    continue
                moment = opening + timedelta(days=offset, hours=9)
                db.add(
                    DailyPriceBar(
                        symbol_id=key,
                        trade_date=moment.date(),
                        captured_at=moment,
                        source='pykrx',
                        open_price=110 if key == 6 and offset else 100,
                        high_price=200,
                        low_price=90,
                        close_price=150,
                        volume=5,
                        turnover=550,
                    )
                )
        db.add(decision(12, '000007', flags=['cash_flow_missing: check'], at=prior + timedelta(minutes=1)))
        db.add(decision(13, '000008', quality='unverified', at=prior + timedelta(minutes=1)))
        db.add(decision(14, '000001', action='reject', at=opening))
        db.add(decision(10, '000001', role=general))
        db.add(decision(11, '000002', action='reject', at=prior + timedelta(minutes=1)))
        db.commit()

        report = review(db, start=day, through=date(2026, 12, 17))
        assert report['promotion_allowed'] is False
        row = report['roles'][short]['days'][0]
        assert row['baseline'] == [1, 3, 4, 5, 6]
        assert row['screened'] == [9, 3, 4, 5, 6]
        assert row['unknown'] == 2
        assert report['roles'][short]['replacements'] == 1
        assert report['roles'][short]['cash_instead'] == 0
        assert report['roles'][short]['matched']['mean_bps'] == 0.0
        assert row['delta_bps'] == 0.0
        assert row['baseline_bps'] > 0
        assert report['roles'][general]['days'][0]['baseline'] == [10]
        assert report['roles'][general]['days'][0]['delta_bps'] is None
        assert report['roles'][general]['net']['sessions'] == 0

        # An accepted summary can omit the assessment entirely.
        db.add(decision(15, '000009', quality=None, at=prior + timedelta(minutes=1)))
        db.commit()
        changed = review(db, start=day, through=date(2026, 12, 17))['roles'][short]
        assert changed['days'][0]['screened'] == [None, 3, 4, 5, 6]
        assert changed['days'][0]['unknown'] == 3
        assert changed['replacements'] == 0
        assert changed['cash_instead'] == 1
    engine.dispose()
