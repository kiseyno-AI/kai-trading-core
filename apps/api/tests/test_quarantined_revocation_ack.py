from contextlib import contextmanager
from copy import deepcopy
from datetime import date, datetime, timezone

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from app.db_models import SignalDeciderExecutionPlanItem
from app.orders import next_open_execution
from app.orders.execution_handoff_contract import (
    EXECUTION_HANDOFF_CONTRACT_VERSION,
    EXECUTION_REVOCATION_CAPABILITY,
    EXECUTION_REVOCATION_SCHEMA_VERSION,
    serialize_execution_revocation_payload,
)


@pytest.fixture
def quarantined_revocation(monkeypatch):
    engine = create_engine('sqlite://', poolclass=StaticPool)
    SignalDeciderExecutionPlanItem.__table__.create(engine)
    sessions = sessionmaker(engine, expire_on_commit=False)

    @contextmanager
    def session_scope():
        with sessions.begin() as session:
            yield session

    monkeypatch.setattr(next_open_execution, 'session_scope', session_scope)
    service = next_open_execution.SignalDeciderNextOpenExecutionService()
    now = datetime(2026, 12, 8, 3, 1, tzinfo=timezone.utc)
    with session_scope() as session:
        row = SignalDeciderExecutionPlanItem(
            decision_snapshot_id=7, target_trade_date=date(2026, 12, 8),
            source_market_date=date(2026, 12, 7), account_reference='KIS:12345678-01',
            symbol='140430', policy_version='test-policy', allocation_budget_krw=100000,
            traceability_payload={'raw_action': 'watch_for_trigger'},
            validation_payload={}, execution_status=next_open_execution.EXECUTION_STATUS_SUBMITTED,
        )
        session.add(row)
        session.flush()
        session.refresh(row)
        links = [
            {
                'core_item_key': f'core-{row.id}:{intent}', 'intent': intent,
                'side': 'buy' if intent == 'intraday_watch_buy' else 'sell',
                'exec_plan_id': 'exec-plan', 'exec_plan_item_id': f'exec-{intent}',
                'remote_status': 'accepted',
            }
            for intent in ('intraday_watch_buy', 'target_sell', 'stop_sell')
        ]
        row.submission_payload = {
            'exec_dispatch': {'plan_id': 'original-plan', 'dispatch_status': 'accepted', 'item_links': links},
        }
        service.stage_exec_contract_quarantine_retirement(
            row=row, item_links=links[:1], quarantine_observed_at=now.isoformat(),
            trigger='test_quarantine', now=now,
        )
        revocation = deepcopy(row.submission_payload['revocation'])
        row_id = row.id
    request = serialize_execution_revocation_payload({
        'schema_version': EXECUTION_REVOCATION_SCHEMA_VERSION,
        'contract_version': EXECUTION_HANDOFF_CONTRACT_VERSION,
        'required_capability': EXECUTION_REVOCATION_CAPABILITY,
        'plan_id': revocation['plan_id'], 'requested_at': revocation['requested_at'],
        'reason_code': revocation['reason_code'], 'replacement_action': 'reject',
        'replacement_decision_snapshot_id': revocation['replacement_decision_snapshot_id'],
        'items': [
            {'core_item_key': x['core_item_key'], 'execution_plan_item_id': x['exec_plan_item_id'],
             'decision_snapshot_id': revocation['prior_decision_snapshot_id']}
            for x in links
        ],
    })

    def response(status, reason):
        return {
            'plan_id': 'original-plan', 'execution_plan_id': 'exec-plan',
            'contract_ack': {
                'schema_version': EXECUTION_REVOCATION_SCHEMA_VERSION,
                'contract_version': EXECUTION_HANDOFF_CONTRACT_VERSION,
                'capability': EXECUTION_REVOCATION_CAPABILITY,
                'plan_id': 'original-plan', 'status': status,
            },
            'item_acks': [
                {'core_item_key': x['core_item_key'], 'execution_plan_id': 'exec-plan',
                 'execution_plan_item_id': x['exec_plan_item_id'], 'status': status}
                for x in links
            ],
            'reason_code': reason, 'revoked_item_count': 3 if status == 'revoked' else 0,
            'manual_review_item_count': 0 if status == 'revoked' else 3,
            'preserved_item_count': 0,
        }

    manual = response('manual_review_required', 'persisted_v4_contract_not_proven')
    service.apply_exec_revocation_ack(
        row_id=row_id, request_payload=request, response_payload=manual,
        ack_status='manual_review_required',
    )
    yield service, row_id, request, response('revoked', 'exec_contract_quarantined'), sessions
    engine.dispose()


def test_exact_repaired_quarantine_ack_retires_authority_and_preserves_prior_failure(quarantined_revocation):
    service, row_id, request, response, sessions = quarantined_revocation
    with sessions() as session:
        before = deepcopy(session.get(SignalDeciderExecutionPlanItem, row_id).submission_payload)

    result = service.apply_exec_revocation_ack(
        row_id=row_id, request_payload=request, response_payload=response, ack_status='revoked',
    )

    assert result['execution_status'] == 'revoked'
    assert result['eligibility_status'] == 'blocked'
    assert result['submission']['revocation']['status'] == 'acknowledged'
    assert result['submission']['revocation_history'][:-1] == before['revocation_history']
    assert result['submission']['revocation_history'][-1]['response'] == response
    assert result['submission']['exec_dispatch'] == before['exec_dispatch']
    assert result['decision_snapshot_id'] == 7
    with sessions() as session:
        assert session.get(SignalDeciderExecutionPlanItem, row_id).execution_status == 'revoked'


@pytest.mark.parametrize('invalid', [
    'other_revocation_reason', 'changed_snapshot', 'changed_authority', 'changed_request',
    'missing_history', 'possible_exposure', 'partial_ack', 'wrong_ack_reason',
    'wrong_ack_plan', 'wrong_ack_item', 'duplicate_ack', 'forged_ack_status',
    'protected_exit', 'actionable_replacement', 'other_observation', 'nonterminal_status',
])
def test_manual_review_cannot_be_cleared_by_unproven_or_unrelated_ack(quarantined_revocation, invalid):
    service, row_id, original_request, original_response, sessions = quarantined_revocation
    request, response = deepcopy(original_request), deepcopy(original_response)
    ack_status = 'revoked'
    with sessions.begin() as session:
        row = session.get(SignalDeciderExecutionPlanItem, row_id)
        submission = deepcopy(row.submission_payload)
        if invalid == 'other_revocation_reason':
            submission['revocation']['reason_code'] = 'candidate_removed'
        elif invalid == 'changed_snapshot':
            row.decision_snapshot_id = 8
        elif invalid == 'changed_authority':
            row.planned_quantity = 1
        elif invalid == 'changed_request':
            request['requested_at'] = '2026-12-08T03:02:00+00:00'
        elif invalid == 'missing_history':
            submission['revocation_history'] = []
        elif invalid == 'possible_exposure':
            submission['revocation_history'][-1]['response']['reason_code'] = 'broker_commit_or_exposure_possible'
        elif invalid == 'partial_ack':
            response['item_acks'].pop()
            response['revoked_item_count'] = 2
        elif invalid == 'wrong_ack_reason':
            response['reason_code'] = 'latest_snapshot_replaced'
        elif invalid == 'wrong_ack_plan':
            response['execution_plan_id'] = 'other-plan'
        elif invalid == 'wrong_ack_item':
            response['item_acks'][0]['execution_plan_item_id'] = 'other-item'
        elif invalid == 'duplicate_ack':
            response['item_acks'][1] = deepcopy(response['item_acks'][0])
        elif invalid == 'forged_ack_status':
            response['contract_ack']['status'] = 'manual_review_required'
        elif invalid == 'protected_exit':
            response['item_acks'][1]['status'] = 'preserved_protective_exit'
            response.update(revoked_item_count=2, preserved_item_count=1)
        elif invalid == 'actionable_replacement':
            submission['revocation']['replacement_actionable'] = True
        elif invalid == 'other_observation':
            submission['revocation']['replacement_decision_snapshot_id'] = 'observation:other:test'
        else:
            ack_status = 'manual_review_required'
        row.submission_payload = submission
    with sessions() as session:
        before = deepcopy(session.get(SignalDeciderExecutionPlanItem, row_id).submission_payload)

    with pytest.raises(ValueError):
        service.apply_exec_revocation_ack(
            row_id=row_id, request_payload=request, response_payload=response, ack_status=ack_status,
        )

    with sessions() as session:
        row = session.get(SignalDeciderExecutionPlanItem, row_id)
        assert row.execution_status == 'revocation_manual_review'
        assert row.eligibility_status == 'blocked'
        assert row.submission_payload == before
