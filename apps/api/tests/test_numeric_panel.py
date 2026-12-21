from datetime import UTC, date, datetime

import pandas as pd
import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.analytics.numeric_outcomes import numeric_outcomes
from app.analytics.numeric_panel import load_numeric_panel
from app.db_models import (
    Base,
    DailyCompositeFactorResult,
    DailyPriceBar,
    DailyTechnicalSnapshot,
    Symbol,
)

FRIDAY = date(2026, 12, 11)
MONDAY_OPEN = datetime(2026, 12, 14, tzinfo=UTC)
EVENING = datetime(2026, 12, 11, 12, tzinfo=UTC)


@pytest.fixture
def db():
    engine = create_engine('sqlite://')
    tables = [Symbol, DailyPriceBar, DailyTechnicalSnapshot, DailyCompositeFactorResult]
    Base.metadata.create_all(engine, tables=[model.__table__ for model in tables])
    with Session(engine) as session:
        yield session
    engine.dispose()


def _bar(db, symbol_id, symbol='005930', market='KOSPI'):
    db.add(Symbol(id=symbol_id, symbol=symbol, market=market, name_ko='fixture'))
    bar = DailyPriceBar(
        symbol_id=symbol_id,
        trade_date=FRIDAY,
        source='pykrx',
        open_price=100,
        high_price=110,
        low_price=95,
        close_price=105,
        volume=100,
        turnover=10500,
        captured_at=EVENING,
    )
    db.add(bar)
    return bar


def _features(db, symbol_id):
    times = {
        'symbol_id': symbol_id,
        'market_date': FRIDAY,
        'captured_at': EVENING,
        'created_at': EVENING,
        'updated_at': EVENING,
    }
    tech = DailyTechnicalSnapshot(
        **times,
        source='pykrx',
        close_price=105,
        volume=100,
        return_5d=0,
        return_20d=-8,
        volume_ratio_20d=1.5,
        atr_pct_14=2,
        signal_payload={},
    )
    factors = DailyCompositeFactorResult(
        **times,
        source='composite_v1',
        momentum_input=0.3,
        value_input=0.1,
        advanced_value_input=0.2,
        low_risk_input=0.4,
        low_beta_input=0.5,
        composite_score=0.31,
        factor_payload={},
        has_required_inputs=True,
    )
    db.add_all([tech, factors])
    return tech, factors


def test_staged_friday_snapshot_ready_over_weekend_enters_monday_screen(db):
    _bar(db, 1)
    tech, _ = _features(db, 1)
    tech.source = 'stage_orchestrator'
    tech.captured_at = tech.updated_at = datetime(2026, 12, 13, 23, 59, tzinfo=UTC)
    db.commit()

    panel = load_numeric_panel(db, through=FRIDAY, sessions=1)
    assert numeric_outcomes(panel, through=FRIDAY).entry_day.tolist() == [MONDAY_OPEN.date()]


def test_panel_keeps_price_outcomes_when_inputs_are_missing(db):
    _bar(db, 1, '1234A0', 'KOSDAQ')
    _bar(db, 2)
    tech, _ = _features(db, 2)
    tech.captured_at = tech.updated_at = datetime(2026, 12, 13, 23, 59, tzinfo=UTC)
    db.commit()

    panel = load_numeric_panel(db, through=date(2026, 12, 13), sessions=1)
    assert panel.symbol.tolist() == ['005930', '1234A0']
    assert panel.day.tolist() == [FRIDAY, FRIDAY]
    assert panel.close.tolist() == [105, 105]
    assert panel.available.all()
    assert panel.iloc[0][['r5', 'r20', 'volume_ratio', 'atr_pct']].tolist() == [0, -8, 1.5, 2]
    assert panel.iloc[0][
        ['momentum', 'value', 'advanced_value', 'low_risk', 'low_beta', 'composite']
    ].tolist() == [
        0.3,
        0.1,
        0.2,
        0.4,
        0.5,
        0.31,
    ]
    assert pd.isna(panel.iloc[1].composite) and pd.isna(panel.iloc[1].r5)


def test_late_price_can_only_be_used_after_it_was_known(db):
    _bar(db, 1).captured_at = MONDAY_OPEN
    _features(db, 1)
    db.commit()

    before = load_numeric_panel(db, through=FRIDAY, sessions=1)
    assert before.empty and 'bar_known_open' in before
    after = load_numeric_panel(db, through=MONDAY_OPEN.date(), sessions=2)
    assert len(after) == 1
    row = after.iloc[0]
    assert row.bar_known_open == date(2026, 12, 15)
    assert not row.available and row.close == 105
    assert pd.isna(row.r20) and pd.isna(row.momentum) and pd.isna(row.composite)


@pytest.mark.parametrize(
    ('target', 'field', 'value'),
    [
        ('tech', 'captured_at', MONDAY_OPEN),
        ('tech', 'updated_at', MONDAY_OPEN),
        ('tech', 'close_price', 99),
        ('tech', 'volume', 120),
        ('tech', 'source', 'wrong'),
        ('factor', 'created_at', MONDAY_OPEN),
        ('factor', 'updated_at', MONDAY_OPEN),
        ('factor', 'captured_at', MONDAY_OPEN),
        ('factor', 'is_hard_excluded', True),
        ('factor', 'has_required_inputs', False),
        ('factor', 'source', 'wrong'),
    ],
)
@pytest.mark.parametrize('source', ['pykrx', 'stage_orchestrator'])
def test_unsafe_source_cannot_erase_outcomes_or_other_features(db, target, field, value, source):
    _bar(db, 1)
    tech, factors = _features(db, 1)
    tech.source = source
    setattr(tech if target == 'tech' else factors, field, value)
    db.commit()
    row = load_numeric_panel(db, through=FRIDAY, sessions=1).iloc[0]
    assert row.available and row.close == 105
    assert row.bar_known_open == MONDAY_OPEN.date()
    assert pd.isna(row.r5) == (target == 'tech')
    assert pd.isna(row.value) == pd.isna(row.composite) == (target == 'factor')


def test_panel_rejects_invalid_prices_and_keeps_missing_inputs_distinct_from_zero(db):
    _bar(db, 1).turnover = 0
    tech, factors = _features(db, 1)
    tech.return_20d, tech.volume_ratio_20d, tech.atr_pct_14 = -100, 21, -1
    factors.advanced_value_input, factors.value_input = 2, 0
    _bar(db, 2, '123450').volume = 0
    _bar(db, 3, '123451').high_price = 100
    _bar(db, 4, '123452').source = 'wrong'
    _bar(db, 5, '123453', 'KONEX')
    _bar(db, 6, 'abcdef')
    _bar(db, 7, '123455').trade_date = date(2026, 12, 10)
    db.commit()

    # Unrelated pending work on a caller-owned session must not be flushed.
    pending = Symbol(name_ko='pending')
    db.add(pending)
    panel = load_numeric_panel(db, through=FRIDAY, sessions=1)
    assert pending in db.new
    assert len(panel) == 1
    row = panel.iloc[0]
    assert row.r5 == 0 and row.value == 0 and row.close == 105
    assert row[['r20', 'volume_ratio', 'atr_pct', 'advanced_value', 'turnover']].isna().all()


def test_revised_bar_invalidates_inputs_computed_before_the_revision(db):
    _bar(db, 1).captured_at = datetime(2026, 12, 11, 14, tzinfo=UTC)
    _features(db, 1)
    db.commit()
    row = load_numeric_panel(db, through=FRIDAY, sessions=1).iloc[0]
    assert row.available and row.close == 105
    assert pd.isna(row.composite) and pd.isna(row.r5)
