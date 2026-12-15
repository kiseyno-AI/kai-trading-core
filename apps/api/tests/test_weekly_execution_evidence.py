from datetime import date
import hashlib
import json

import pytest

from app.analytics.weekly_execution_evidence import execution_evidence


WEEK = date(2026, 12, 7)
SCHEMA = 'weekly-trade-review-v2'


def signed(**changes):
    body = {
        'schema_version': SCHEMA, 'runtime_mode': 'live',
        'generated_at': '2026-12-12T01:00:00+09:00',
        'provenance': {'producer': 'kai-trading-exec', 'runtime_mode': 'live',
                       'artifact_type': 'weekly_trade_review', 'query_contract': SCHEMA,
                       'generated_at': '2026-12-12T01:00:00+09:00'},
        'range': {'start_at': '2026-12-06T15:00:00+00:00', 'end_at': '2026-12-11T15:00:00+00:00',
                  'end_exclusive': True},
        'learning_evidence': {'schema_version': 'weekly-learning-evidence-v1'},
        'truncated': dict.fromkeys(('fills', 'weekly_orders', 'execution_failures',
                                    'linked_broker_order_events', 'closed_trades'), False),
        'weekly_order_samples': [], 'fills': [], 'linked_broker_orders': [],
        'strategy_closed_trades': [], 'execution_failures': [],
        **changes,
    }
    body.setdefault('counts', {
        'weekly_order_sample_count': len(body['weekly_order_samples']),
        'fill_count': len(body['fills']), 'linked_broker_order_count': len(body['linked_broker_orders']),
        'execution_failure_count': len(body['execution_failures']),
        'strategy_closed_trade_count': len(body['strategy_closed_trades']),
    })
    digest = hashlib.sha256(json.dumps(body, sort_keys=True, separators=(',', ':'),
                                       ensure_ascii=False).encode()).hexdigest()
    body['integrity'] = {'algorithm': 'sha256', 'canonicalization': 'json-sort-keys-compact-utf8-v1',
                         'payload_sha256': digest}
    return body


def test_only_a_verified_empty_live_week_establishes_zero_activity():
    doc = signed()
    result = execution_evidence(doc, week_start=WEEK)
    assert result == {'sha256': doc['integrity']['payload_sha256'], 'orders': 0, 'fills': 0,
                      'unattributed': False, 'unattributed_fills': False, 'by_decision': {}}
    doc['counts']['fill_count'] = 1
    with pytest.raises(ValueError):
        execution_evidence(doc, week_start=WEEK)
    for invalid in (signed(runtime_mode='paper'), signed(provenance={}), signed(truncated={}),
                    signed(truncated={**doc['truncated'], 'fills': True}),
                    signed(counts=doc['counts']), signed(learning_evidence={}),
                    signed(range={**doc['range'], 'end_at': '2026-12-11T15:00:00'})):
        with pytest.raises(ValueError):
            execution_evidence(invalid, week_start=WEEK)
    with pytest.raises(ValueError):
        execution_evidence(signed(), week_start=date(2026, 12, 14))


ORDER = {'id': 'order', 'execution_plan_item_id': 'item', 'symbol': '005930',
         'side': 'buy', 'broker_name': 'kis', 'submitted_at': '2026-12-07T10:00:00+09:00'}
FILL = {'id': 'fill', 'broker_order_pk': 'order', 'symbol': '005930', 'side': 'buy',
        'mode': 'live', 'broker_name': 'kis', 'filled_at': '2026-12-07T10:00:01+09:00',
        'decision_lineage_status': 'complete', 'decision_lineage_source': 'order_snapshot',
        'execution_plan_item_id': 'item', 'decision_execution_plan_id': 'plan',
        'decision_external_plan_id': 'external', 'source_plan_item_id': 'source',
        'decision_agent_name': 'signal-decider', 'decision_snapshot_id': '52',
        'decision_run_id': 'run', 'execution_plan_source': 'kai-trading-core', 'strategy_run_id': 'run',
        'source_market_date': '2026-12-04', 'target_market_date': '2026-12-07',
        'quantity': 345, 'price': '100', 'broker_order_submitted_at': ORDER['submitted_at'], 'payload': {'account_number': 'private'}}


def test_partial_fills_count_one_order_but_unfilled_samples_lack_immutable_lineage():
    doc = signed(weekly_order_samples=[ORDER, {**ORDER, 'id': 'unfilled'}],
                 fills=[FILL, {**FILL, 'id': 'second'}],
                 linked_broker_orders=[{**ORDER, 'mode': 'live'}])
    result = execution_evidence(doc, week_start=WEEK)
    assert (result['orders'], result['fills'], result['unattributed']) == (2, 2, True)
    assert result['unattributed_fills'] is False
    assert result['by_decision'] == {'52': {'orders': 1, 'buy_fills': 2, 'sell_fills': 0,
                                            'decision_agent_name': 'signal-decider', 'symbol': '005930',
                                            'source_market_date': '2026-12-04',
                                            'target_market_date': '2026-12-07',
                                            'closed_net_outcome': None}}


@pytest.mark.parametrize('changes', [{'decision_lineage_status': 'legacy_degraded'},
                                     {'decision_lineage_source': 'mutable'},
                                     {'execution_plan_source': 'external'}, {'quantity': 0}, {'price': -1},
                                     {'quantity': 0.5}, {'filled_at': '2026-12-07T09:59:00+09:00'},
                                     {'source_market_date': '2030-12-07'}, {'target_market_date': '2030-12-08'},
                                     {'strategy_run_id': 'other'}, {'source_market_date': None},
                                     {'broker_name': 'other'}, {'symbol': '000660'},
                                     {'decision_snapshot_id': '0'}, {'decision_snapshot_id': '052'}])
def test_unproven_fill_is_unknown(changes):
    doc = signed(weekly_order_samples=[ORDER], fills=[{**FILL, **changes}],
                 linked_broker_orders=[{**ORDER, 'mode': 'live'}])
    result = execution_evidence(doc, week_start=WEEK)
    assert result['by_decision'] == {} and result['unattributed'] and result['unattributed_fills']


def test_unfilled_order_keeps_zero_fills_proven():
    result = execution_evidence(signed(weekly_order_samples=[ORDER]), week_start=WEEK)
    assert result['unattributed'] and not result['unattributed_fills'] and result['fills'] == 0


@pytest.mark.parametrize('change', [{'source_market_date': '2026-12-03'}, {'target_market_date': '2026-12-06'}])
def test_conflicting_market_dates_cannot_be_joined_for_one_decision(change):
    doc = signed(weekly_order_samples=[ORDER], fills=[FILL, {**FILL, 'id': 'second', **change}],
                 linked_broker_orders=[{**ORDER, 'mode': 'live'}])
    with pytest.raises(ValueError, match='Conflicting'):
        execution_evidence(doc, week_start=WEEK)


@pytest.mark.parametrize('fills', [[FILL, FILL], [{**FILL, 'filled_at': '2026-12-12T00:00:00+09:00'}]])
def test_duplicate_or_out_of_window_fills_invalidate_totals(fills):
    with pytest.raises(ValueError):
        execution_evidence(signed(fills=fills), week_start=WEEK)


def test_closed_family_net_follows_original_buy_decision_only_when_cost_and_scope_are_known():
    sell = {**FILL, 'side': 'sell', 'decision_snapshot_id': '81'}
    feedback = {'status': 'ready', 'consumer_eligible': True, 'blocked_reasons': [],
                'pnl_attribution_basis': 'strategy_virtual_entry_family', 'closed_trade_count': 1,
                'cost_basis_coverage': 'complete', 'transaction_cost_coverage': 'complete',
                'settlement_currency_coverage': 'complete', 'fill_decision_lineage_coverage': 'complete'}
    lot = {'quantity': 345, 'strategy_family_requested_quantity': '345',
           'strategy_family_unmatched_quantity': '0', 'sell_fill_id': 'fill', 'sell_broker_order_pk': 'order', 'sell_filled_at': sell['filled_at'],
           'decision_lineage_status': 'complete', 'decision_lineage_source': 'fill_snapshot',
           'decision_execution_plan_id': 'plan', 'decision_external_plan_id': 'external',
           'source_plan_item_id': 'source', 'source_execution_plan_item_id': 'buy-item',
           'decision_run_id': 'run', 'decision_strategy_run_id': 'run', 'decision_plan_source': 'kai-trading-core',
           'decision_source_market_date': '2026-12-03', 'decision_target_market_date': '2026-12-04',
           'decision_snapshot_id': '52', 'decision_agent_name': 'signal-decider', 'symbol': '005930',
           'execution_scope': {'provider': 'kis', 'asset_class': 'stock', 'venue': 'KRX', 'exchange': 'KRX'},
           'pnl_attribution_basis': 'strategy_virtual_entry_family', 'strategy_family_learning_eligible': True,
           'transaction_cost_coverage': 'complete', 'settlement_currency': 'KRW',
           'buy_transaction_cost': '0.3', 'sell_transaction_cost': '0.5',
           'net_realized_pnl': '-0.70', 'gross_realized_pnl': '0.10'}

    def by_decision(*, row=lot, quality=feedback, extra=()):
        doc = signed(weekly_order_samples=[{**ORDER, 'side': 'sell'}, {**ORDER, 'id': 'unfilled'}],
                     fills=[sell],
                     linked_broker_orders=[{**ORDER, 'side': 'sell', 'mode': 'live'}],
                     learning_evidence={'schema_version': 'weekly-learning-evidence-v1',
                                        'strategy_performance_feedback': quality},
                     strategy_closed_trades=[row, *extra])
        return execution_evidence(doc, week_start=WEEK)['by_decision']

    actual = by_decision()
    assert actual['81']['sell_fills'] == 1 and actual['81']['closed_net_outcome'] is None
    assert actual['52']['closed_net_outcome'] == 'loss' and actual['52']['buy_fills'] == 0
    assert actual['52']['source_market_date'] == '2026-12-03'
    assert actual['52']['target_market_date'] == '2026-12-04'
    kis = {**lot, 'execution_scope': {**lot['execution_scope'], 'venue': 'KIS'}}
    assert by_decision(row=kis)['52']['closed_net_outcome'] == 'loss'
    for changes in ({'transaction_cost_coverage': 'unknown'}, {'execution_scope': None},
                    {'buy_transaction_cost': '-0.3', 'net_realized_pnl': '-0.1'},
                    {'sell_transaction_cost': 'NaN'}, {'buy_transaction_cost': '-Infinity'},
                    {'execution_scope': {**kis['execution_scope'], 'exchange': 'NYSE'}},
                    {'net_realized_pnl': None}, {'net_realized_pnl': '0.10'}, {'decision_lineage_status': 'legacy_degraded'},
                    {'decision_plan_source': 'external'}, {'sell_fill_id': 'other'}, {'strategy_family_learning_eligible': False}):
        assert '52' not in by_decision(row={**lot, **changes})
    assert '52' not in by_decision(quality={**feedback, 'status': 'blocked'})
    two = dict(feedback, closed_trade_count=2)
    assert '52' not in by_decision(quality=two, extra=[lot])
    assert '52' not in by_decision(row=dict(lot, quantity=122))
    assert '52' not in by_decision(row=dict(lot, strategy_family_unmatched_quantity='1'))
    split = by_decision(row=dict(lot, quantity=100), quality=two, extra=[dict(lot, quantity=245)])
    assert split['52']['closed_net_outcome'] == 'loss'
