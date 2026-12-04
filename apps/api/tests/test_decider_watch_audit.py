from datetime import date, datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.agent_context.decider_watch_audit import build_decider_watch_audit
from app.db_models import (
    AgentContextFeedbackFailure,
    Base,
    DailyPriceBar,
    SignalDeciderDecisionSnapshot,
    SignalDeciderExecutionPlanItem,
    Symbol,
)


def test_audit_separates_observed_watches_from_failed_decisions_and_paper_profit():
    engine = create_engine('sqlite://')
    Base.metadata.create_all(engine, tables=[
        model.__table__ for model in (
            Symbol, DailyPriceBar, SignalDeciderDecisionSnapshot,
            SignalDeciderExecutionPlanItem, AgentContextFeedbackFailure,
        )
    ])
    source_date = date(2026, 11, 9)
    target_date = date(2026, 11, 10)
    latest_date = date(2026, 11, 11)
    preopen = datetime(2026, 11, 9, 23, tzinfo=timezone.utc)
    after_open = datetime(2026, 11, 10, 1, tzinfo=timezone.utc)
    with Session(engine) as db:
        for symbol in ('005930', '000660', '035760', '033560'):
            master = Symbol(symbol=symbol, name_ko=symbol, market='KOSPI')
            db.add(master)
            db.flush()
            db.add_all([
                DailyPriceBar(
                    symbol_id=master.id, trade_date=trade_date,
                    open_price=100, high_price=125, low_price=95,
                    close_price=110, volume=1000, turnover=100000,
                )
                for trade_date in (target_date, latest_date)
            ])
        for symbol, observed_at, stop in (
            ('005930', preopen, 90),
            ('035760', after_open, 90),
            ('033560', preopen, 97),
        ):
            db.add(SignalDeciderDecisionSnapshot(
                market_date=source_date, symbol=symbol, agent_name='signal-decider',
                entry_price_basis='trigger_limit', target_price=120, stop_loss_price=stop,
                thesis_summary='test', supporting_evidence_payload=[], decision_risks_payload=[],
                invalidation_conditions_payload=[], data_quality_warnings_payload=[],
                specialist_disagreement_payload=[], traceability_payload={},
                input_feature_snapshot_payload={}, request_payload={'symbol_day_context': {'market': 'KOSPI'}},
                response_payload={'trigger_price': 105, 'chase_limit_price': 108},
                response_summary_payload={}, created_at=observed_at, feedback_received_at=observed_at,
            ))
        db.flush()
        snapshot = db.query(SignalDeciderDecisionSnapshot).filter_by(symbol='005930').one()
        db.add(SignalDeciderExecutionPlanItem(
            source_market_date=source_date, target_trade_date=target_date,
            decision_snapshot_id=snapshot.id, symbol='005930', policy_version='v1',
            account_reference='private-account', allocation_budget_krw=1000,
            eligibility_status='monitor_candidate', traceability_payload={},
            submission_payload={'exec_dispatch': {'readback': {
                'last_synced_at': after_open.isoformat(),
                'derived_state': {'plan_item_status_counts': {'watch_monitoring_active': 1}},
            }}},
        ))
        db.add(AgentContextFeedbackFailure(
            market_date=source_date, symbol='000660', agent_name='short-term-decider',
            run_id='child-run-643', failure_kind='dependency_missing_upstream',
            summary_payload={'error': 'missing_decider_upstream_summaries:eod-summarizer'},
            received_at=after_open,
        ))
        db.add(Symbol(symbol='AAPL', name_ko='Apple', market='NASDAQ', currency_code='USD'))
        db.add(AgentContextFeedbackFailure(
            market_date=source_date, symbol='AAPL', agent_name='short-term-decider',
            failure_kind='dependency_missing_upstream', summary_payload={},
            received_at=after_open,
        ))
        db.flush()
        report = build_decider_watch_audit(
            db, as_of_market_date=latest_date,
            observed_at=datetime(2026, 11, 11, 14, tzinfo=timezone.utc),
            next_session=lambda day: day + timedelta(days=1),
        )
    items = {item['symbol']: item for item in report['items']}
    assert 'AAPL' not in items
    watched = items['005930']
    assert watched['plans'][0]['exec_monitoring_observed_at'] == after_open.isoformat()
    assert 'private-account' not in str(report)
    assert watched['simulation']['buy_direction'] == 'at_or_below'
    assert watched['simulation']['buy_direction_basis'] == 'current_snapshot_resolver'
    assert report['assumptions']['entry_direction'] == 'current_snapshot_resolver_not_historical_execution_proof'
    assert watched['simulation']['gross_pnl_krw_per_share'] == 20
    assert watched['simulation']['exit_reason'] == 'target'
    assert items['033560']['simulation']['exit_reason'] == 'stop_first_same_bar'
    assert items['033560']['simulation']['gross_pnl_krw_per_share'] == -3
    late = items['035760']
    assert late['simulation']['trade_date'] == latest_date.isoformat()
    assert late['simulation']['original_session_unobservable'] is True
    failed = items['000660']
    assert failed['failure_kind'] == 'dependency_missing_upstream'
    assert failed['simulation']['scenario'] == 'missing_decision_open_to_close'
    assert failed['simulation']['gross_pnl_krw_per_share'] == 10
    assert failed['plans'] == []


def _watch_report(*, opening, high, low, close, role='signal-decider', tactical_action=None, next_action='wait'):
    engine = create_engine('sqlite://')
    Base.metadata.create_all(engine, tables=[
        model.__table__ for model in (
            Symbol, DailyPriceBar, SignalDeciderDecisionSnapshot,
            SignalDeciderExecutionPlanItem, AgentContextFeedbackFailure,
        )
    ])
    source_date, trade_date = date(2026, 11, 9), date(2026, 11, 10)
    known_at = datetime(2026, 11, 9, 23, tzinfo=timezone.utc)
    with Session(engine) as db:
        master = Symbol(symbol='005930', name_ko='test', market='KOSPI')
        db.add(master)
        db.flush()
        db.add(DailyPriceBar(
            symbol_id=master.id, trade_date=trade_date, volume=1000, turnover=100000,
            open_price=opening, high_price=high, low_price=low, close_price=close,
        ))
        response = {'trigger_price': 105, 'chase_limit_price': 108}
        if tactical_action is not None:
            response['tactical_action'] = tactical_action
        db.add(SignalDeciderDecisionSnapshot(
            market_date=source_date, symbol='005930', agent_name=role,
            next_day_open_action=next_action, decision_action=next_action,
            entry_price_basis='trigger_limit', target_price=120, stop_loss_price=90,
            thesis_summary='test', supporting_evidence_payload=[], decision_risks_payload=[],
            invalidation_conditions_payload=[], data_quality_warnings_payload=[],
            specialist_disagreement_payload=[], traceability_payload={},
            input_feature_snapshot_payload={}, request_payload={'symbol_day_context': {'market': 'KOSPI'}},
            response_payload=response, response_summary_payload={},
            created_at=known_at, feedback_received_at=known_at,
        ))
        db.flush()
        report = build_decider_watch_audit(
            db, as_of_market_date=trade_date,
            observed_at=datetime(2026, 11, 10, 14, tzinfo=timezone.utc),
            next_session=lambda day: day + timedelta(days=1),
        )
    engine.dispose()
    return report


def test_watch_audit_does_not_buy_a_pullback_that_opens_below_its_stop():
    report = _watch_report(opening=85, high=100, low=80, close=95)
    simulation = report['items'][0]['simulation']
    assert simulation['status'] == 'no_entry'
    assert simulation['exit_reason'] == 'opened_at_or_below_stop'
    assert simulation['gross_pnl_krw_per_share'] == 0


@pytest.mark.parametrize(('close', 'exit_price', 'exit_reason'), [
    (110, 110, 'session_close_target_order_unknown'),
    (121, 120, 'target'),
])
def test_watch_audit_requires_proof_that_a_pullback_target_follows_entry(close, exit_price, exit_reason):
    report = _watch_report(opening=110, high=125, low=100, close=close)
    simulation = report['items'][0]['simulation']
    assert simulation['entry_price'] == 105
    assert simulation['exit_price'] == exit_price
    assert simulation['exit_reason'] == exit_reason


@pytest.mark.parametrize(('low', 'close', 'status', 'entry', 'exit_price', 'exit_reason'), [
    (109, 110, 'no_entry', None, None, 'opened_above_chase_limit'),
    (104, 110, 'simulated', 108, 110, 'session_close_target_order_unknown'),
    (104, 121, 'simulated', 108, 120, 'target'),
])
def test_watch_audit_requires_a_later_price_in_range_after_opening_above_chase(
    low, close, status, entry, exit_price, exit_reason,
):
    simulation = _watch_report(
        role='short-term-decider', tactical_action='watch_for_trigger',
        opening=111, high=125, low=low, close=close,
    )['items'][0]['simulation']
    assert simulation['buy_direction'] == 'at_or_above'
    assert simulation['status'] == status
    assert simulation.get('entry_price') == entry
    assert simulation.get('exit_price') == exit_price
    assert simulation['exit_reason'] == exit_reason


@pytest.mark.parametrize(('role', 'action', 'prices', 'direction', 'status', 'entry', 'exit_reason'), [
    ('signal-decider', None, (107, 118, 106, 110), 'at_or_below', 'no_entry', None, 'trigger_not_touched'),
    ('short-term-decider', 'wait', (107, 118, 106, 110), 'at_or_above', 'simulated', 107, 'session_close'),
    ('short-term-decider', 'watch_for_trigger', (100, 118, 97, 110), 'at_or_above', 'simulated', 105, 'session_close'),
    ('signal-decider', None, (111, 118, 104, 110), 'at_or_below', 'simulated', 105, 'session_close'),
    ('short-term-decider', 'watch_for_trigger', (111, 118, 104, 110), 'at_or_above', 'simulated', 108, 'session_close'),
    ('short-term-decider', 'wait', (100, 104, 97, 102), 'at_or_above', 'no_entry', None, 'trigger_not_touched'),
    ('signal-decider', None, (100, 125, 85, 110), 'at_or_below', 'simulated', 100, 'stop_first_same_bar'),
    ('short-term-decider', 'wait', (100, 125, 85, 110), 'at_or_above', 'simulated', 105, 'stop_first_same_bar'),
])
def test_watch_audit_uses_the_canonical_wait_direction(role, action, prices, direction, status, entry, exit_reason):
    opening, high, low, close = prices
    simulation = _watch_report(
        role=role, tactical_action=action, opening=opening, high=high, low=low, close=close,
    )['items'][0]['simulation']
    assert simulation['buy_direction'] == direction
    assert simulation['buy_direction_basis'] == 'current_snapshot_resolver'
    assert simulation['status'] == status
    assert simulation.get('entry_price') == entry
    assert simulation['exit_reason'] == exit_reason
    if exit_reason == 'stop_first_same_bar':
        assert simulation['exit_price'] == 90


def test_watch_audit_keeps_unresolvable_legacy_watch_direction_unknown():
    simulation = _watch_report(
        role='short-term-decider', tactical_action='watch_for_trigger', next_action='buy',
        opening=100, high=125, low=95, close=110,
    )['items'][0]['simulation']
    assert simulation['status'] == 'unknown_watch_direction'
    assert simulation['buy_direction'] is None
    assert simulation['buy_direction_basis'] == 'unavailable'
    assert simulation['gross_pnl_krw_per_share'] is None
