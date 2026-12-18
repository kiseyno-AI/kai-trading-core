from datetime import datetime

import pytest

from app.orders.rejected_watch_history import verified_newer_watch_quantity


@pytest.fixture
def watch():
    return {
        'now': datetime.fromisoformat('2026-12-18T10:22:00+09:00'),
        'symbol': '005930',
        'sizing': {
            'policy': {'calculated_at': '2026-12-18T10:20:00+09:00', 'revision': 4, 'target_quantity': 2},
            'last_ack_at': '2026-12-18T10:20:01+09:00',
        },
        'link': {'core_item_key': 'entry', 'exec_plan_item_id': 'item'},
        'current': {
            'status': 'watch_monitoring_pending', 'terminal': False, 'updated_at': '2026-12-18T10:20:02+09:00',
            'side': 'buy', 'intent': 'intraday_watch_buy',
            'core_quantity_state': {'remaining_quantity': 2, 'target_quantity': 2, 'revision': 4},
        },
        'orders': [{
            'broker_order_pk': 'old', 'execution_plan_item_id': 'item',
            'source_identity': {'source_plan_item_id': 'entry'},
            'symbol': '005930', 'side': 'buy', 'broker_name': 'kis', 'venue': 'kis', 'asset_class': 'stock',
            'status': 'rejected', 'broker_order_id': None, 'submitted_at': None,
            'last_error_code': 'APBK1943', 'last_error_retryable': False,
            'last_error_classification': 'broker_rejected', 'last_broker_sync_at': '2026-12-18T00:30:00Z',
            'request_metadata': {'metadata': {'core_quantity_revision': 3}},
        }],
    }


def test_confirmed_rejection_predates_rearmed_watch(watch):
    assert verified_newer_watch_quantity(**watch)
    watch['orders'][0]['last_error_code'] = 'APBK3001'
    assert verified_newer_watch_quantity(**watch)
    watch['orders'].clear()
    assert not verified_newer_watch_quantity(**watch)


@pytest.mark.parametrize('override', [
    {'broker_order_pk': ' '}, {'broker_order_pk': 'old'}, {'execution_plan_item_id': 'other'},
    {'symbol': '111111'}, {'side': 'sell'},
    {'broker_name': 'other'}, {'asset_class': 'us_equity'}, {'source_identity': {}},
    {'source_identity': {'source_plan_item_id': 'other'}}, {'status': 'manual_review_required'},
    {'last_error_classification': 'submit_outcome_unknown'}, {'last_error_retryable': True},
    {'last_error_code': 'APBK1943X'}, {'last_error_code': 'APBK１２３４'}, {'last_error_code': 'EGW02007'},
    {'broker_order_id': '1234'}, {'submitted_at': '2026-12-18T10:00:00+09:00'},
    {'last_broker_sync_at': None}, {'last_broker_sync_at': '2026-12-18T09:30:00'},
    {'last_broker_sync_at': '2026-12-17T14:59:59Z'}, {'last_broker_sync_at': '2026-12-18T01:20:00Z'},
    {'last_broker_sync_at': '2026-12-18T01:20:01Z'}, {'request_metadata': {}},
    *({'request_metadata': {'metadata': {'core_quantity_revision': revision}}}
      for revision in (0, True, '3', 4, 5)),
])
def test_every_order_must_be_a_proven_older_rejection(watch, override):
    watch['orders'].append({**watch['orders'][0], 'broker_order_pk': 'second', **override})
    assert not verified_newer_watch_quantity(**watch)


@pytest.mark.parametrize('field', ['broker_order_id', 'submitted_at'])
def test_absent_submission_field_is_not_explicit_null(watch, field):
    del watch['orders'][0][field]
    assert not verified_newer_watch_quantity(**watch)


@pytest.mark.parametrize('override', [
    {'status': 'watch_buy_triggered'}, {'terminal': True}, {'side': 'sell'}, {'intent': 'next_open_buy'},
    {'updated_at': None}, {'updated_at': '2026-12-18T10:19:59+09:00'},
    {'updated_at': '2026-12-18T10:22:01+09:00'},
    *({'core_quantity_state': {'remaining_quantity': value, 'target_quantity': 2}}
      for value in (None, 0, 1, 3, True, '2')),
])
def test_requires_a_current_fully_unconsumed_watch(watch, override):
    watch['current'].update(override)
    assert not verified_newer_watch_quantity(**watch)


@pytest.mark.parametrize('previous_warning', [False, True])
def test_only_the_appended_watch_warning_can_be_removed_after_terminal_sync(previous_warning):
    from app.db_models import SignalDeciderExecutionPlanItem
    from app.orders.exec_integration import SignalDeciderExecIntegrationService, _row_dispatch_revision_fingerprint

    warning = {'code': 'current_live_market_buy_authority_delegated_to_exec_watch'}
    validation = {'blocking_reasons': [], 'warnings': [warning] if previous_warning else []}
    trace = {'handoff_active': True, 'exec_monitoring_active': True, 'approval_state': 'pending_exec_agent'}
    row = SignalDeciderExecutionPlanItem(planned_side='buy', validation_payload=validation, traceability_payload=trace)
    fingerprint = _row_dispatch_revision_fingerprint(row)
    audit = {'terminal_status': 'broker_order_rejected'}
    reason = {**audit, 'code': 'broker_order_rejected', 'source': 'exec_item_state'}
    row.traceability_payload = {
        'exec_terminal_state_sync': audit, 'handoff_active': False, 'exec_monitoring_active': False,
        'exec_agent_approved': False, 'exec_agent_reason_code': 'broker_order_rejected', 'approval_state': 'rejected',
    }
    row.validation_payload = {
        'exec_terminal_state_sync': audit, 'blocking_reasons': [reason], 'warnings': [warning],
    }
    restore = SignalDeciderExecIntegrationService._watch_source_before_rejection
    assert restore(row, fingerprint) == (validation, trace)
    for blocks in (None, {}, ['unexpected'], [reason, reason], [{**reason, 'source': 'unrelated'}]):
        row.validation_payload = {**row.validation_payload, 'blocking_reasons': blocks}
        assert restore(row, fingerprint) is None
