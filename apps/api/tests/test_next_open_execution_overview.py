from contextlib import contextmanager
from datetime import date
from unittest.mock import patch

import pytest

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, event
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from app.api import routes_trading
from app.db_models import SignalDeciderExecutionPlanItem
from app.orders.next_open_execution import SignalDeciderNextOpenExecutionService


def test_overview_returns_small_plan_without_full_evidence_or_broker_reads():
    engine = create_engine('sqlite://', connect_args={'check_same_thread': False}, poolclass=StaticPool)
    SignalDeciderExecutionPlanItem.__table__.create(engine)
    with Session(engine) as session:
        for index in range(60):
            session.add(SignalDeciderExecutionPlanItem(
                decision_snapshot_id=1, source_market_date=date(2026, 11, 9),
                target_trade_date=date(2026, 11, 10), account_reference='private-account',
                symbol=f'{index:06d}', policy_version='test', allocation_budget_krw=1000,
                planned_quantity=2, estimated_reference_price=100,
                eligibility_status='eligible' if index < 20 else 'monitor_candidate' if index < 40 else 'blocked',
                execution_status='planned' if index < 20 else 'awaiting_trigger' if index < 40 else 'blocked',
                traceability_payload={
                    'raw_action': 'wait' if index else None, 'tactical_action': 'watch_for_trigger',
                    'entry_score_10': 7.024378913613376 if index == 0 else None,
                    'model_confidence_score_10': 4.6 if index == 0 else None,
                    'entry_selection': {'status': 'matched', 'score_basis': 'stressed_closed_cash_profit_share'} if index in (0, 40) else None,
                    'trigger_price': 100, 'chase_limit_price': 105,
                    'target_price': 120, 'stop_loss_price': 90,
                    'response_summary': {'large_private_evidence': 'x' * 100_000},
                },
                validation_payload={'private_validation': 'y' * 50_000},
                submission_payload={'private_submission': 'z' * 10_000},
            ))
        session.commit()

    @contextmanager
    def session_scope():
        with Session(engine) as session:
            yield session

    statements = []
    event.listen(engine, 'before_cursor_execute', lambda connection, cursor, statement, *args: statements.append(statement))
    service = SignalDeciderNextOpenExecutionService()
    app = FastAPI()
    app.include_router(routes_trading.router)
    with (
        patch.object(routes_trading, 'signal_decider_next_open_execution_service', service),
        patch('app.orders.next_open_execution.session_scope', session_scope),
        patch.object(service, '_resolve_target_trade_date', return_value=date(2026, 11, 10)),
        patch('app.orders.next_open_execution._previous_trading_day', return_value=date(2026, 11, 9)),
        patch.object(service, 'list_plan_items', side_effect=AssertionError('full plan read')),
        patch.object(service, 'refresh_plan_items', side_effect=AssertionError('plan mutation')),
        patch('app.orders.next_open_execution.load_order_request', side_effect=AssertionError('broker lookup')),
    ):
        client = TestClient(app)
        response = client.get('/trading/orders/next-open-execution/overview?target_trade_date=2026-11-10')

    assert response.status_code == 200
    body = response.json()
    assert body['summary'] == {
        'target_trade_date': '2026-11-10', 'source_market_date': '2026-11-09',
        'items_total': 60, 'planned_count': 20, 'blocked_count': 20, 'awaiting_trigger_count': 20,
    }
    assert len(body['items']) == 60
    item = next(row for row in body['items'] if row['symbol'] == '000000')
    assert item['trigger_price'] == 100
    assert item['target_price'] == 120
    assert item['stop_loss_price'] == 90
    assert item['raw_action'] == 'watch_for_trigger'
    assert set(item) == {
        'symbol', 'decision_agent_name', 'raw_action', 'eligibility_status', 'execution_status',
        'trigger_price', 'chase_limit_price', 'target_price', 'stop_loss_price',
        'entry_score_10', 'model_confidence_score_10', 'entry_selection',
    }
    assert item['entry_score_10'] == pytest.approx(7.024378913613376, rel=0, abs=1e-12)
    assert item['model_confidence_score_10'] == 4.6
    assert item['entry_selection']['status'] == 'matched'
    assert (item['eligibility_status'], item['execution_status']) == ('eligible', 'planned')
    candidates = [row for row in body['items']
                  if row['eligibility_status'] == 'monitor_candidate' and row['execution_status'] == 'awaiting_trigger']
    assert [row['symbol'] for row in candidates] == [f'{index:06d}' for index in range(20, 40)]
    assert len(candidates) == body['summary']['awaiting_trigger_count']
    assert all(row['eligibility_status'] == 'blocked' and row['execution_status'] == 'blocked'
               for row in body['items'] if int(row['symbol']) >= 40)
    assert next(row for row in body['items'] if row['symbol'] == '000040')['entry_selection']['status'] == 'matched'
    assert len(response.content) < 100_000
    assert 'private' not in response.text
    assert 'response_summary' not in response.text
    assert len(statements) == 1
    assert all('validation_payload' not in statement for statement in statements)
    assert all('submission_payload' not in statement for statement in statements)
    engine.dispose()


def test_overview_validates_queries_and_redacts_read_failures():
    app = FastAPI()
    app.include_router(routes_trading.router)
    client = TestClient(app)
    assert client.get('/trading/orders/next-open-execution/overview?target_trade_date=bad').status_code == 422
    with patch.object(
        routes_trading.signal_decider_next_open_execution_service,
        'list_plan_overview', side_effect=ValueError('invalid resolved date'),
    ):
        assert client.get('/trading/orders/next-open-execution/overview').status_code == 400
    with patch.object(
        routes_trading.signal_decider_next_open_execution_service,
        'list_plan_overview', side_effect=RuntimeError('private database detail'),
    ):
        response = client.get('/trading/orders/next-open-execution/overview')
    assert response.status_code == 500
    assert response.json() == {'detail': 'Next-open execution overview read failed'}


@pytest.mark.parametrize('dispatch', [None, 'accepted', 'pending_remote_ack'])
def test_blocked_replan_never_presents_an_unsent_prior_quantity_as_current(dispatch):
    row = SignalDeciderExecutionPlanItem(
        id=1, client_order_id='preallocated', planned_quantity=4, estimated_notional_krw=400,
        source_market_date=date(2026, 12, 18), target_trade_date=date(2026, 12, 21),
        decision_agent_name='signal-decider', eligibility_status='blocked', execution_status='planned',
        traceability_payload={'handoff_active': True, 'exec_monitoring_active': True,
                              'approval_state': 'pending_exec_agent'},
        validation_payload={'blocking_reasons': [{'code': 'confidence_below_threshold'}]},
        submission_payload={
            'exec_dispatch': {'dispatch_status': dispatch},
            'core_quantity_sizing': {'policy': {'type': 'core_sized', 'target_quantity': 4,
                                                'sizing_inputs': {'sizing_price': '100'}}},
        },
    )
    with (
        patch('app.orders.next_open_execution.load_order_request', return_value=None),
        patch('app.orders.next_open_execution.load_broker_order', return_value=None),
    ):
        item = SignalDeciderNextOpenExecutionService()._serialize_row(row)
    if dispatch:
        assert item['planned_quantity'] == '4'
        assert item['handoff_active']
    else:
        assert item['approval_state'] == 'blocked'
        assert not item['handoff_active'] and not item['exec_monitoring_active']
        assert item['planned_quantity'] is None and 'quantity_basis' not in item
    assert row.submission_payload['core_quantity_sizing']['policy']['target_quantity'] == 4
