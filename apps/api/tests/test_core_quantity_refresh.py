import asyncio
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

import copy
from contextlib import contextmanager
from decimal import Decimal

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from app.db_models import SignalDeciderExecutionPlanItem
from app.orders import account_inquiry_service, core_quantity_refresh
from app.orders.core_quantity_refresh import CoreQuantityRefreshService
from app.orders.exec_integration import _row_has_accepted_exec_dispatch
from tests.test_trading_account_inquiry_service import FakeKISAccountClient


NOW = datetime(2026, 11, 11, 0, 0, tzinfo=timezone.utc)


def runtime_snapshot(now=NOW):
    return {'core_quantity_account': {
        'as_of': now.isoformat(), 'account_submission_uncertain': False,
        'account_local_unacknowledged_buy_notional_krw': '0',
        'portfolio_risk': {
            'schema_version': 'core_quantity_portfolio_risk_v1', 'status': 'complete',
            'as_of': now.isoformat(), 'account_reference': 'KIS:test-00',
            'positions': [], 'commitments': [],
        },
        'limits': {'max_symbol_budget_krw': '3000000', 'max_total_budget_krw': '9000000',
                   'risk_fraction': '0.015', 'max_symbol_fraction': '0.30'},
    }}


def commitment(key, state, symbol='005930', remote=None):
    remote = remote or f'remote-{key}'
    return {
        'commitment_key': f'{remote}:{key}:entry', 'execution_plan_id': remote,
        'external_plan_id': f'external-{key}', 'core_item_key': f'{key}:entry', 'symbol': symbol,
        'sizing_price': '100', 'stop_loss_price': '95', 'risk_distance': '5',
        'filled_quantity': state['filled_quantity'], 'open_quantity': state['open_quantity'],
        'unsubmitted_quantity': 0 if state.get('entry_closed') else max(0, state['target_quantity'] - state['filled_quantity'] - state['open_quantity']),
    }


class RuntimeClient:
    async def get_runtime_status(self):
        return runtime_snapshot()


def plan_row(key=1, **changes):
    return SimpleNamespace(
        id=key, account_reference='KIS:test-00', target_trade_date=date(2026, 11, 11),
        execution_window='next_open', account_label=None, allocation_budget_krw=1000,
        source_market_date=date(2026, 11, 10), decision_snapshot_id=key,
        decision_agent_name='signal-decider', symbol='005930', policy_version='test',
        planned_side='buy', broker_name='kis', estimated_reference_price=100,
        planned_order_type='market', planned_time_in_force='day', planned_quantity=None,
        estimated_notional_krw=None, client_order_id=None,
        validation_payload={}, traceability_payload={}, submission_payload={}, **changes,
    )


def snapshot(key=1):
    return SimpleNamespace(
        id=key, agent_name='signal-decider', target_price=130, stop_loss_price=95,
        confidence_score_10=10, expected_return_pct=30, traceability_payload={},
        response_payload={'trigger_price': 100, 'chase_limit_price': 100},
    )


class Accounts:
    now = NOW

    async def get_sizing_snapshot(self, *, account_reference, flat_since=None):
        return (
            await self.get_account_summary(account_reference=account_reference),
            await self.get_positions(account_reference=account_reference),
        )

    async def get_account_summary(self, *, account_reference):
        return {'account_reference': account_reference, 'as_of': self.now.isoformat(),
                'valuation': {'total_asset_value': 100000}}

    async def get_positions(self, *, account_reference):
        return {'account_reference': account_reference, 'as_of': self.now.isoformat(),
                'completeness': {'status': 'complete'}, 'items': []}

    async def get_buying_power(self, **kwargs):
        return {'account_reference': kwargs['account_reference'], 'as_of': self.now.isoformat(),
                'buying_power': {'orderable_cash': 10000}}


class Integration:
    client = RuntimeClient()

    def _row_is_dispatchable(self, row):
        return True

    def _accepted_execution_plan_id_for_rows(self, rows):
        return None


def test_sizing_reads_one_fresh_balance_for_summary_and_positions_each_run(monkeypatch):
    client = FakeKISAccountClient()
    client.balance_payload['output1'] = []
    monkeypatch.setattr(account_inquiry_service, '_utc_now', lambda: NOW)
    accounts = account_inquiry_service.TradingAccountInquiryService(client=client)
    service = CoreQuantityRefreshService(Integration(), accounts)

    def preview():
        row = plan_row()
        asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
        return row.submission_payload['core_quantity_sizing']['initial_policy']

    assert preview()['target_quantity'] > 0
    assert len(client.balance_calls) == 1
    client.balance_payload['max_pages_reached'] = True
    incomplete = preview()
    assert incomplete['target_quantity'] == 0
    assert incomplete['sizing_inputs']['account_error'] == 'quantity_positions_incomplete'
    assert len(client.balance_calls) == len(client.buying_power_calls) == 2
    assert not client.asset_summary_calls


def test_verified_non_dispatch_history_does_not_trigger_account_reads():
    row = plan_row()
    state = {'entry_filled_quantity': None, 'exit_filled_quantity': None, 'open_quantity': '0',
             'order_status_counts': {}}
    row.submission_payload = {'exec_dispatch': {'readback': {'derived_state': state}}}
    fingerprint = core_quantity_refresh._execution_event_fingerprint
    before = fingerprint([row])
    state.update(order_status_counts={'rejected': 5}, current_order_status_counts={},
                 historical_prebroker_rejection_count=5)
    assert fingerprint([row]) == before
    for change in ({'entry_filled_quantity': '1'}, {'open_quantity': '1'},
                   {'current_order_status_counts': {'submitted': 1}}, {'historical_prebroker_rejection_count': 0}):
        with patch.dict(state, change):
            assert fingerprint([row]) != before


@pytest.mark.parametrize('filled,opened,uncertain,may_reuse', [
    (0, 0, False, True), (1, 0, False, False), (0, 1, False, False), (0, 0, True, False),
])
def test_only_settled_open_session_renewal_may_reuse_flat_portfolio(
    persisted_runtime, monkeypatch, filled, opened, uncertain, may_reuse,
):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    reads = []
    read = accounts.get_sizing_snapshot

    async def tracked(**kwargs):
        reads.append(kwargs.get('flat_since'))
        return await read(**kwargs)

    monkeypatch.setattr(accounts, 'get_sizing_snapshot', tracked)
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    asyncio.run(service.prepare_initial(rows, {1: snapshot()}, now=NOW))
    accept()
    integration.client.execution.update(filled_quantity=filled, open_quantity=opened, submission_uncertain=uncertain)
    accounts.now = NOW + timedelta(hours=2)
    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))
    assert result['updated_count'] == 1
    assert reads == [None, NOW if may_reuse else None]


@pytest.mark.parametrize('changed', [False, True])
def test_cached_balance_rechecks_exec_after_buying_power_and_error_fallback_cannot_raise_target(
    persisted_runtime, monkeypatch, changed,
):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    asyncio.run(service.prepare_initial(rows, {1: snapshot()}, now=NOW))
    accept()
    integration.client.execution.update(filled_quantity=0, open_quantity=0, target_quantity=3)
    accounts.now = NOW + timedelta(minutes=6)
    read = accounts.get_sizing_snapshot
    runtime = integration.client.get_runtime_status
    checked = []

    async def cached(**kwargs):
        assert kwargs['flat_since'] == NOW
        summary, positions = await read(**kwargs)
        summary['balance_source'] = 'recent_flat_after_read_error'
        return summary, positions

    async def recheck():
        packet = await runtime()
        if checked and changed:
            packet['core_quantity_account']['portfolio_risk']['positions'] = [{'symbol': '005930', 'quantity': 1}]
        checked.append(True)
        return packet

    monkeypatch.setattr(accounts, 'get_sizing_snapshot', cached)
    monkeypatch.setattr(integration.client, 'get_runtime_status', recheck)
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    targets, _, _ = asyncio.run(service._calculate(rows, {1: snapshot()}, accounts.now))
    assert len(checked) == 2
    assert targets[0]['target_quantity'] == (0 if changed else 3)
    assert targets[0]['remaining_buy_quantity'] == targets[0]['additional_buy_quantity'] == targets[0]['target_quantity']
    if not changed:
        assert targets[0]['audit']['balance_fallback_increase_blocked'] is True


def test_initial_preview_sizes_from_real_account_inputs_without_mutating_price_contract():
    row = plan_row()
    service = CoreQuantityRefreshService(Integration(), account_service=Accounts())
    result = asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['initial_policy']
    assert result['prepared_count'] == 1
    assert policy['type'] == 'core_sized'
    assert policy['target_quantity'] == 99
    assert policy['revision'] == 1
    assert datetime.fromisoformat(policy['valid_until'].replace('Z', '+00:00')) == NOW + timedelta(hours=2)
    assert len(policy['sizing_inputs']['price_contract_digest']) == 64
    assert row.validation_payload == {}
    assert row.traceability_payload == {}


def test_independent_roles_share_one_fee_inclusive_account_downside_budget(monkeypatch):
    class CashAccount(Accounts):
        async def get_buying_power(self, **kwargs):
            payload = await super().get_buying_power(**kwargs)
            payload['buying_power']['orderable_cash'] = 100000
            return payload

    first, second = plan_row(), plan_row(2)
    second.symbol = '000660'
    second.decision_agent_name = 'short-term-decider'
    service = CoreQuantityRefreshService(Integration(), CashAccount())
    result = asyncio.run(service.prepare_initial([first, second], {1: snapshot(), 2: snapshot(2)}, now=NOW, dry_run=True))
    policies = [row.submission_payload['core_quantity_sizing']['policy'] for row in (first, second)]
    # A simultaneous stop costs at least 5 + 0.5 won per share. One account has 1,500 won of risk.
    assert result['prepared_count'] == 2
    assert all(policy['target_quantity'] > 0 for policy in policies)
    assert sum(policy['target_quantity'] * 5.5 for policy in policies) <= 1500


def test_prior_session_holdings_consume_current_mark_to_stop_risk(monkeypatch):
    class HeldAccount(Accounts):
        async def get_positions(self, **kwargs):
            payload = await super().get_positions(**kwargs)
            payload['items'] = [{'symbol': '000660', 'quantity': 20, 'last_price': 100, 'market_value': 2000}]
            return payload

    integration = Integration()

    async def runtime():
        packet = runtime_snapshot()
        packet['core_quantity_account']['portfolio_risk']['positions'] = [{
            'symbol': '000660', 'quantity': 20,
            'families': [{'entry_family_key': 'old-entry', 'held_quantity': 20, 'stop_loss_price': '90'}],
        }]
        return packet

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    row = plan_row()
    asyncio.run(CoreQuantityRefreshService(integration, HeldAccount()).prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    audit = row.submission_payload['core_quantity_sizing']['policy']['sizing_inputs']
    assert audit['portfolio_held_risk_krw'] == '210.000'
    assert audit['available_portfolio_risk_krw'] == '1290.000'


@pytest.mark.parametrize('invalid', ['missing', 'wrong_account', 'stale', 'position_mismatch'])
def test_unproven_portfolio_risk_never_becomes_zero_risk_buy_authority(monkeypatch, invalid):
    integration = Integration()

    async def runtime():
        packet = runtime_snapshot()
        evidence = packet['core_quantity_account']['portfolio_risk']
        if invalid == 'missing':
            del packet['core_quantity_account']['portfolio_risk']
        elif invalid == 'wrong_account':
            evidence['account_reference'] = 'KIS:other-00'
        elif invalid == 'stale':
            evidence['as_of'] = (NOW - timedelta(seconds=301)).isoformat()
        else:
            evidence['positions'] = [{'symbol': '000660', 'quantity': 1, 'families': []}]
        return packet

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    row = plan_row()
    asyncio.run(CoreQuantityRefreshService(integration, Accounts()).prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['policy']
    assert policy['target_quantity'] == 0
    assert policy['sizing_inputs']['account_error'].startswith('quantity_portfolio_')


def test_other_session_pending_and_conditional_buys_reserve_risk_and_cash_once(monkeypatch):
    integration = Integration()

    async def runtime():
        packet = runtime_snapshot()
        # A previous entry has already sold its lifetime fills, but retains 10 pending + 10 conditional shares.
        packet['core_quantity_account']['portfolio_risk']['commitments'] = [commitment(77, {
            'filled_quantity': 100, 'open_quantity': 10, 'target_quantity': 120,
        }, '000660')]
        return packet

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    row = plan_row()
    asyncio.run(CoreQuantityRefreshService(integration, Accounts()).prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['policy']
    audit = policy['sizing_inputs']
    assert policy['target_quantity'] == 89
    assert Decimal(audit['portfolio_held_risk_krw']) == 0
    assert Decimal(audit['portfolio_outside_commitment_risk_krw']) == 110
    assert Decimal(audit['available_portfolio_risk_krw']) == 1390
    assert Decimal(audit['outside_cohort_unsubmitted_notional_krw']) == 1000


def test_duplicate_outside_liabilities_are_rejected_instead_of_releasing_risk(monkeypatch):
    integration = Integration()

    async def runtime():
        packet = runtime_snapshot()
        entry = commitment(77, {'filled_quantity': 0, 'open_quantity': 10, 'target_quantity': 20}, '000660')
        packet['core_quantity_account']['portfolio_risk']['commitments'] = [entry, copy.deepcopy(entry)]
        return packet

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    row = plan_row()
    asyncio.run(CoreQuantityRefreshService(integration, Accounts()).prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['policy']
    assert policy['target_quantity'] == 0
    assert policy['sizing_inputs']['account_error'] == 'quantity_portfolio_commitment_unproven'


@pytest.fixture
def missing_dispatch_ack():
    old, new = plan_row(), plan_row(2)
    old.symbol = '000660'

    class CashAccount(Accounts):
        equity = 60000

        async def get_account_summary(self, **kwargs):
            packet = await super().get_account_summary(**kwargs)
            packet['valuation']['total_asset_value'] = self.equity
            return packet

        async def get_buying_power(self, **kwargs):
            packet = await super().get_buying_power(**kwargs)
            packet['buying_power']['orderable_cash'] = 100000
            return packet

    packet = runtime_snapshot()

    class Client(RuntimeClient):
        async def get_runtime_status(self):
            return packet

    integration = Integration()
    integration.client = Client()
    accounts = CashAccount()
    service = CoreQuantityRefreshService(integration, accounts)
    sources = {1: snapshot(), 2: snapshot(2)}
    asyncio.run(service.prepare_initial([old], sources, now=NOW, dry_run=True))
    assert old.submission_payload['core_quantity_sizing']['initial_policy']['target_quantity'] == 163
    old.submission_payload['exec_dispatch'] = {
        'plan_id': 'external-1', 'dispatch_status': 'accepted',
        'item_links': [{'side': 'buy', 'core_item_key': 'core-plan-1:next_open_buy'}],
        'contract_proof': {},
    }
    entry = commitment(1, {'target_quantity': 163, 'filled_quantity': 0,
                           'open_quantity': 0}, '000660', remote='replacement-1')
    entry['core_item_key'] = 'core-plan-1:next_open_buy'
    packet['core_quantity_account']['portfolio_risk']['commitments'] = [entry]
    accounts.equity = 100000
    return service, integration, old, new, sources, packet


def test_missing_dispatch_ack_counts_the_same_outside_allowance_once(missing_dispatch_ack):
    service, integration, old, new, sources, _ = missing_dispatch_ack
    original_dispatch = copy.deepcopy(old.submission_payload['exec_dispatch'])
    result = asyncio.run(service.prepare_initial([old, new], sources, now=NOW, dry_run=True))

    assert result['prepared_count'] == 1
    policy = new.submission_payload['core_quantity_sizing']['policy']
    assert policy['target_quantity'] == 109
    audit = policy['sizing_inputs']
    assert Decimal(audit['portfolio_outside_commitment_risk_krw']) == Decimal('896.5')
    assert Decimal(audit['portfolio_local_commitment_risk_krw']) == 0
    assert Decimal(audit['available_portfolio_risk_krw']) == Decimal('603.5')
    assert Decimal(audit['outside_cohort_target_notional_krw']) == 16300
    assert Decimal(audit['outside_cohort_unsubmitted_notional_krw']) == 16300
    assert integration._accepted_execution_plan_id_for_rows([old]) is None
    assert not _row_has_accepted_exec_dispatch(old)
    assert old.submission_payload['exec_dispatch'] == original_dispatch


@pytest.mark.parametrize(('remote_target', 'remote_risk', 'local_risk', 'new_target', 'outside_notional'), [
    (120, '660', '236.5', 109, 16300),
    (200, '1100', '0', 72, 20000),
])
def test_unacknowledged_overlap_preserves_the_larger_allowance(
    missing_dispatch_ack, remote_target, remote_risk, local_risk, new_target, outside_notional,
):
    service, _, old, new, sources, packet = missing_dispatch_ack
    packet['core_quantity_account']['portfolio_risk']['commitments'][0]['unsubmitted_quantity'] = remote_target
    asyncio.run(service.prepare_initial([old, new], sources, now=NOW, dry_run=True))
    policy = new.submission_payload['core_quantity_sizing']['policy']
    assert policy['target_quantity'] == new_target
    audit = policy['sizing_inputs']
    assert Decimal(audit['portfolio_outside_commitment_risk_krw']) == Decimal(remote_risk)
    assert Decimal(audit['portfolio_local_commitment_risk_krw']) == Decimal(local_risk)
    assert Decimal(audit['outside_cohort_target_notional_krw']) == outside_notional


def test_unacknowledged_overlap_does_not_charge_sold_fills_or_pending_twice(missing_dispatch_ack):
    service, _, old, new, sources, packet = missing_dispatch_ack
    entry = packet['core_quantity_account']['portfolio_risk']['commitments'][0]
    entry.update(filled_quantity=20, open_quantity=10, unsubmitted_quantity=133)
    asyncio.run(service.prepare_initial([old, new], sources, now=NOW, dry_run=True))
    policy = new.submission_payload['core_quantity_sizing']['policy']
    assert policy['target_quantity'] == 129
    audit = policy['sizing_inputs']
    assert Decimal(audit['portfolio_outside_commitment_risk_krw']) == Decimal('786.5')
    assert Decimal(audit['portfolio_local_commitment_risk_krw']) == 0
    assert Decimal(audit['outside_cohort_unsubmitted_notional_krw']) == 13300
    assert Decimal(audit['outside_cohort_pending_cost_reserve_krw']) == 5


@pytest.mark.parametrize('changed', [
    'external_plan_id', 'core_item_key', 'symbol', 'sizing_price', 'stop_loss_price',
    'risk_distance', 'source_binding', 'multiple_plans', 'spoofed_link',
])
def test_conflicting_outside_bindings_never_release_local_reserves(missing_dispatch_ack, changed):
    service, _, old, new, sources, packet = missing_dispatch_ack
    evidence = packet['core_quantity_account']['portfolio_risk']
    entry = evidence['commitments'][0]
    if changed == 'source_binding':
        old.submission_payload['core_quantity_sizing']['source_binding'] = 'different-source'
    elif changed == 'multiple_plans':
        other = {**entry, 'commitment_key': 'other:entry', 'execution_plan_id': 'other-plan', 'sizing_price': '99'}
        evidence['commitments'].append(other)
    elif changed == 'spoofed_link':
        entry['core_item_key'] = 'core-plan-77:next_open_buy'
        old.submission_payload['exec_dispatch']['item_links'][0]['core_item_key'] = entry['core_item_key']
    else:
        entry[changed] = {
            'external_plan_id': 'other-external', 'core_item_key': 'core-plan-77:next_open_buy',
            'symbol': '000270', 'sizing_price': '99', 'stop_loss_price': '94', 'risk_distance': '6',
        }[changed]
    asyncio.run(service.prepare_initial([old, new], sources, now=NOW, dry_run=True))
    policy = new.submission_payload['core_quantity_sizing']['policy']
    assert policy['target_quantity'] == 0
    assert Decimal(policy['sizing_inputs']['portfolio_local_commitment_risk_krw']) == Decimal('896.5')


@pytest.mark.parametrize('invalid', ['status', 'stale', 'future', 'account', 'schema'])
def test_overlap_cannot_replace_complete_fresh_account_evidence(missing_dispatch_ack, invalid):
    service, _, old, new, sources, packet = missing_dispatch_ack
    evidence = packet['core_quantity_account']['portfolio_risk']
    if invalid == 'status':
        evidence['status'] = 'unavailable'
    elif invalid in {'stale', 'future'}:
        evidence['as_of'] = (NOW + timedelta(seconds=-301 if invalid == 'stale' else 10)).isoformat()
    elif invalid == 'account':
        evidence['account_reference'] = 'KIS:other-00'
    else:
        evidence['schema_version'] = 'unknown'
    asyncio.run(service.prepare_initial([old, new], sources, now=NOW, dry_run=True))
    policy = new.submission_payload['core_quantity_sizing']['policy']
    assert policy['target_quantity'] == 0
    assert policy['sizing_inputs']['account_error'].startswith('quantity_portfolio_')


def test_prior_session_pending_buys_share_the_same_symbol_exposure_ceiling(monkeypatch):
    class CashAccount(Accounts):
        async def get_buying_power(self, **kwargs):
            payload = await super().get_buying_power(**kwargs)
            payload['buying_power']['orderable_cash'] = 100000
            return payload

    integration = Integration()

    async def runtime():
        packet = runtime_snapshot()
        packet['core_quantity_account']['limits']['max_symbol_fraction'] = '0.01'
        packet['core_quantity_account']['portfolio_risk']['commitments'] = [commitment(77, {
            'filled_quantity': 0, 'open_quantity': 9, 'target_quantity': 9,
        })]
        return packet

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    row = plan_row()
    asyncio.run(CoreQuantityRefreshService(integration, CashAccount()).prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    assert row.submission_payload['core_quantity_sizing']['policy']['target_quantity'] == 1


@pytest.mark.parametrize('changed', ['cancelled_pending', 'understated_virtual'])
def test_outside_snapshot_changes_cannot_reuse_its_unsubmitted_cash(changed):
    old, new = plan_row(), plan_row(2)
    old.symbol = '000660'

    class Client(RuntimeClient):
        async def get_runtime_status(self):
            packet = runtime_snapshot()
            if old.submission_payload.get('exec_dispatch'):
                packet['core_quantity_account']['portfolio_risk']['commitments'] = [
                    commitment(1, {'target_quantity': 0 if changed == 'understated_virtual' else 99,
                                   'filled_quantity': 0, 'open_quantity': 0}, '000660')
                ]
            return packet

        async def list_execution_plans(self, *, external_plan_id):
            return {'items': [{'external_plan_id': external_plan_id, 'execution_plan_id': 'remote-1',
                               'item_states': [{'core_item_key': '1:entry', 'core_quantity_state': {
                                   'target_quantity': 99, 'revision': 1, 'filled_quantity': 0,
                                   'open_quantity': 0 if changed == 'understated_virtual' else 99, 'submission_uncertain': False,
                               }}]}]}

    class ScopedIntegration(Integration):
        client = Client()

        def _accepted_execution_plan_id_for_rows(self, rows):
            return 'remote-1' if rows[0].submission_payload.get('exec_dispatch') else None

    service = CoreQuantityRefreshService(ScopedIntegration(), Accounts())
    asyncio.run(service.prepare_initial([old], {1: snapshot()}, now=NOW, dry_run=True))
    old.submission_payload['exec_dispatch'] = {
        'plan_id': 'external-1', 'dispatch_status': 'accepted',
        'item_links': [{'side': 'buy', 'core_item_key': '1:entry'}],
    }
    asyncio.run(service.prepare_initial([old, new], {1: snapshot(), 2: snapshot(2)}, now=NOW, dry_run=True))
    policy = new.submission_payload['core_quantity_sizing']['policy']
    assert policy['target_quantity'] == 0
    assert policy['sizing_inputs']['account_error'] == (
        'quantity_portfolio_virtual_commitment_changed' if changed == 'understated_virtual'
        else 'quantity_portfolio_execution_snapshot_changed'
    )


def test_stale_account_snapshot_yields_observation_policy_without_inventing_cash():
    row = plan_row()
    service = CoreQuantityRefreshService(Integration(), account_service=Accounts())
    asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW + timedelta(minutes=6), dry_run=True))
    state = row.submission_payload['core_quantity_sizing']
    assert state['initial_policy']['target_quantity'] == 0
    assert 'account_snapshot_unavailable' in state['initial_policy']['sizing_inputs']['reasons']


def test_current_preopen_quantity_remains_valid_when_the_market_opens(monkeypatch):
    accounts = Accounts()
    accounts.now = NOW - timedelta(minutes=15)
    row = plan_row()
    integration = Integration()

    async def runtime():
        return runtime_snapshot(accounts.now)

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    service = CoreQuantityRefreshService(integration, account_service=accounts)
    asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=accounts.now, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['initial_policy']
    assert policy['target_quantity'] == 99
    assert datetime.fromisoformat(policy['valid_until'].replace('Z', '+00:00')) > NOW


def test_plan_reference_change_during_collection_cannot_publish_old_quantity(persisted_runtime, monkeypatch):
    integration, accounts, _ = persisted_runtime
    original_buying_power = accounts.get_buying_power

    async def changed_buying_power(**kwargs):
        with core_quantity_refresh.session_scope() as session:
            session.get(SignalDeciderExecutionPlanItem, 1).estimated_reference_price = 101
        return await original_buying_power(**kwargs)

    monkeypatch.setattr(accounts, 'get_buying_power', changed_buying_power)
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    service = CoreQuantityRefreshService(integration, account_service=accounts)
    result = asyncio.run(service.prepare_initial(rows, {1: snapshot()}, now=NOW))
    assert result['prepared_count'] == 0
    assert result['items'][0]['reason_code'] == 'quantity_source_authority_changed'
    stored = integration._load_next_open_rows(target_trade_date=NOW.date())[0]
    assert 'core_quantity_sizing' not in (stored.submission_payload or {})


@pytest.fixture
def persisted_runtime(monkeypatch):
    engine = create_engine('sqlite://', connect_args={'check_same_thread': False}, poolclass=StaticPool)
    SignalDeciderExecutionPlanItem.__table__.create(engine)

    @contextmanager
    def local_session():
        with Session(engine, expire_on_commit=False) as session:
            yield session
            session.commit()

    monkeypatch.setattr(core_quantity_refresh, 'session_scope', local_session)
    row = SignalDeciderExecutionPlanItem(**vars(plan_row()))
    with local_session() as session:
        session.add(row)

    class Client:
        calls = []
        lose_next_ack = False
        execution = {'target_quantity': 100, 'revision': 1, 'filled_quantity': 20,
                     'open_quantity': 10, 'remaining_quantity': 70, 'submission_uncertain': False}

        async def get_runtime_status(self):
            packet = runtime_snapshot(accounts.now)
            with local_session() as session:
                if not (session.get(SignalDeciderExecutionPlanItem, 1).submission_payload or {}).get('exec_dispatch'):
                    return packet
            state = self.execution
            packet['core_quantity_account']['portfolio_risk']['commitments'] = [{
                'commitment_key': 'remote-1:1:entry', 'execution_plan_id': 'remote-1',
                'external_plan_id': 'external-1', 'core_item_key': '1:entry', 'symbol': '005930',
                'sizing_price': '100', 'stop_loss_price': '95', 'risk_distance': '5',
                'filled_quantity': state['filled_quantity'], 'open_quantity': state['open_quantity'],
                'unsubmitted_quantity': max(0, state['target_quantity'] - state['filled_quantity'] - state['open_quantity']),
            }]
            return packet

        async def list_execution_plans(self, *, external_plan_id):
            return {'items': [{'external_plan_id': external_plan_id, 'execution_plan_id': 'remote-1',
                               'local_unacknowledged_buy_notional_krw': '0',
                               'account_submission_uncertain': False,
                               'item_states': [{'core_item_key': '1:entry', 'core_quantity_state': self.execution}]}]}

        async def post_execution_plan_quantities(self, payload):
            self.calls.append(copy.deepcopy(payload))
            request = payload['items'][0]
            self.execution = {**self.execution, 'revision': request['revision'], 'target_quantity': request['target_quantity']}
            if self.lose_next_ack:
                self.lose_next_ack = False
                raise TimeoutError('simulated lost ACK after remote commit')
            return {'items': [{'core_item_key': '1:entry', 'execution_plan_id': 'remote-1',
                               'execution_item_id': 'entry-1', 'status': 'updated',
                               'revision': request['revision'], 'target_quantity': request['target_quantity']}]}

    class StoredIntegration(Integration):
        client = Client()

        def _load_next_open_rows(self, *, target_trade_date):
            with local_session() as session:
                rows = session.scalars(select(SignalDeciderExecutionPlanItem)).all()
                for row in rows:
                    session.expunge(row)
                return rows

        def _load_snapshots(self, rows):
            return {1: snapshot()}

        def _accepted_execution_plan_id_for_rows(self, rows):
            return 'remote-1' if (rows[0].submission_payload or {}).get('exec_dispatch') else None

    async def market(now):
        return SimpleNamespace(state='OPEN', is_trading_day=True, calendar_source='kis_chk_holiday',
                               calendar_source_status='ok')

    monkeypatch.setattr(core_quantity_refresh, 'async_get_market_state', market)
    integration = StoredIntegration()
    accounts = Accounts()

    def accept():
        with local_session() as session:
            current = session.get(SignalDeciderExecutionPlanItem, 1)
            current.submission_payload = {**current.submission_payload, 'exec_dispatch': {
                'plan_id': 'external-1', 'dispatch_status': 'accepted',
                'item_links': [{'side': 'buy', 'core_item_key': '1:entry'}],
            }}

    yield integration, accounts, accept
    engine.dispose()


def test_two_hour_refresh_survives_restart_and_changes_only_quantity(persisted_runtime):
    integration, accounts, accept = persisted_runtime
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    service = CoreQuantityRefreshService(integration, accounts)
    asyncio.run(service.prepare_initial(rows, {1: snapshot()}, now=NOW))
    initial = copy.deepcopy(rows[0].submission_payload['core_quantity_sizing']['initial_policy'])
    accept()
    assert asyncio.run(service.refresh_if_due(NOW.date(), now=NOW + timedelta(minutes=30)))['skipped_count'] == 1
    accounts.now = NOW + timedelta(hours=2)
    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))
    assert result['updated_count'] == 1
    request = integration.client.calls[0]['items'][0]
    assert request['target_quantity'] == 129
    assert request['expected_revision'] == 1
    assert request['revision'] == 2
    assert not {'trigger_price', 'chase_limit_price', 'target_price', 'stop_loss_price'} & request.keys()
    stored = integration._load_next_open_rows(target_trade_date=NOW.date())[0]
    assert stored.submission_payload['core_quantity_sizing']['initial_policy'] == initial
    restarted = CoreQuantityRefreshService(integration, accounts)
    assert asyncio.run(restarted.refresh_if_due(NOW.date(), now=accounts.now + timedelta(minutes=5)))['skipped_count'] == 1


def test_scheduled_refresh_counts_unacknowledged_outside_grant_once(persisted_runtime, monkeypatch):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    asyncio.run(service.prepare_initial(rows, {1: snapshot()}, now=NOW))
    accept()
    with core_quantity_refresh.session_scope() as db:
        outside = SignalDeciderExecutionPlanItem(**vars(plan_row(2)))
        outside.symbol = '000660'
        db.add(outside)
    outside = next(row for row in integration._load_next_open_rows(target_trade_date=NOW.date()) if row.id == 2)
    asyncio.run(CoreQuantityRefreshService(Integration(), Accounts()).prepare_initial([outside], {2: snapshot(2)}, now=NOW))
    with core_quantity_refresh.session_scope() as db:
        outside = db.get(SignalDeciderExecutionPlanItem, 2)
        outside.execution_status = 'revocation_manual_review'
        outside.submission_payload = {**outside.submission_payload, 'exec_dispatch': {
            'plan_id': 'external-2', 'dispatch_status': 'accepted', 'contract_proof': {},
            'item_links': [{'side': 'buy', 'core_item_key': 'core-plan-2:next_open_buy'}],
        }}
    original_runtime = integration.client.get_runtime_status

    async def runtime():
        packet = await original_runtime()
        entry = commitment(2, {'target_quantity': 99, 'filled_quantity': 0, 'open_quantity': 0}, '000660')
        entry['core_item_key'] = 'core-plan-2:next_open_buy'
        packet['core_quantity_account']['portfolio_risk']['commitments'].append(entry)
        return packet

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    monkeypatch.setattr(integration, '_load_snapshots', lambda rows: {1: snapshot(), 2: snapshot(2)})
    monkeypatch.setattr(integration, '_accepted_execution_plan_id_for_rows', lambda rows: 'remote-1' if rows[0].id == 1 else None)
    accounts.now = NOW + timedelta(minutes=6)

    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))

    assert result['updated_count'] == 1
    updated = integration._load_next_open_rows(target_trade_date=NOW.date())
    policy = next(row for row in updated if row.id == 1).submission_payload['core_quantity_sizing']['policy']
    assert Decimal(policy['sizing_inputs']['portfolio_local_commitment_risk_krw']) == 0
    assert Decimal(policy['sizing_inputs']['portfolio_outside_commitment_risk_krw']) == Decimal('544.5')
    assert Decimal(policy['sizing_inputs']['outside_cohort_target_notional_krw']) == 9900
    assert integration.client.calls[0]['items'][0]['target_quantity'] == policy['target_quantity']
    outside = next(row for row in updated if row.id == 2)
    assert outside.execution_status == 'revocation_manual_review'
    assert not _row_has_accepted_exec_dispatch(outside)


def test_stricter_score_floor_revises_accepted_allowance_once_and_preserves_fills(persisted_runtime, monkeypatch):
    integration, accounts, accept = persisted_runtime
    source = snapshot()
    source.confidence_score_10 = 7
    monkeypatch.setattr(integration, '_load_snapshots', lambda rows: {1: source})
    service = CoreQuantityRefreshService(integration, accounts)
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    asyncio.run(service.prepare_initial(rows, {1: source}, now=NOW))
    initial = copy.deepcopy(rows[0].submission_payload['core_quantity_sizing']['initial_policy'])
    accept()
    monkeypatch.setattr(core_quantity_refresh.settings, 'signal_decider_next_open_min_confidence_score_10', 8)
    accounts.now = NOW + timedelta(seconds=10)

    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))

    assert result['updated_count'] == 1
    request = integration.client.calls[0]['items'][0]
    assert request['target_quantity'] == 20
    assert request['revision'] == 2
    assert request['sizing_inputs']['reasons'] == ['observation_only_confidence']
    stored = integration._load_next_open_rows(target_trade_date=NOW.date())[0]
    assert stored.submission_payload['core_quantity_sizing']['initial_policy'] == initial
    restarted = CoreQuantityRefreshService(integration, accounts)
    assert asyncio.run(restarted.refresh_if_due(NOW.date(), now=accounts.now))['skipped_count'] == 1


def test_accounting_upgrade_refreshes_persisted_quantities_once(persisted_runtime):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    asyncio.run(service.prepare_initial(rows, {1: snapshot()}, now=NOW))
    accept()
    with core_quantity_refresh.session_scope() as db:
        row = db.get(SignalDeciderExecutionPlanItem, 1)
        submission = copy.deepcopy(row.submission_payload)
        state = submission['core_quantity_sizing']
        state['policy']['sizing_inputs'].pop('portfolio_accounting_version', None)
        initial = copy.deepcopy(state['initial_policy'])
        row.submission_payload = submission
    accounts.now = NOW + timedelta(seconds=10)

    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))

    assert result['updated_count'] == 1
    assert len(integration.client.calls) == 1
    row = integration._load_next_open_rows(target_trade_date=NOW.date())[0]
    state = row.submission_payload['core_quantity_sizing']
    assert state['policy']['sizing_inputs']['portfolio_accounting_version'] == 'core_quantity_accounting_v2'
    assert state['initial_policy'] == initial
    accounts.now = NOW + timedelta(minutes=6)
    restarted = CoreQuantityRefreshService(integration, accounts)
    assert asyncio.run(restarted.refresh_if_due(NOW.date(), now=accounts.now))['skipped_count'] == 1
    assert len(integration.client.calls) == 1


def test_failed_accounting_upgrade_waits_for_the_account_retry_interval(persisted_runtime, monkeypatch):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    asyncio.run(service.prepare_initial(rows, {1: snapshot()}, now=NOW))
    accept()
    with core_quantity_refresh.session_scope() as db:
        row = db.get(SignalDeciderExecutionPlanItem, 1)
        submission = copy.deepcopy(row.submission_payload)
        submission['core_quantity_sizing']['policy']['sizing_inputs'].pop('portfolio_accounting_version')
        row.submission_payload = submission
    original_readback = integration.client.list_execution_plans
    attempts = []
    failing = True

    async def readback(**kwargs):
        attempts.append(kwargs)
        if failing:
            raise TimeoutError('readback temporarily unavailable')
        return await original_readback(**kwargs)

    monkeypatch.setattr(integration.client, 'list_execution_plans', readback)
    accounts.now = NOW + timedelta(seconds=10)
    assert asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))['failed_count'] == 1
    accounts.now += timedelta(seconds=1)
    assert asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))['skipped_count'] == 1
    assert len(attempts) == 1
    accounts.now = NOW + timedelta(seconds=311)
    failing = False
    assert asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))['updated_count'] == 1
    assert len(attempts) == 2


def test_fill_event_refreshes_before_two_hours_and_own_ack_never_retriggers(persisted_runtime):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    asyncio.run(service.prepare_initial(integration._load_next_open_rows(target_trade_date=NOW.date()), {1: snapshot()}, now=NOW))
    accept()
    accounts.now = NOW + timedelta(minutes=5)
    with core_quantity_refresh.session_scope() as session:
        row = session.get(SignalDeciderExecutionPlanItem, 1)
        row.submission_payload = {**row.submission_payload, 'exec_dispatch': {
            **row.submission_payload['exec_dispatch'],
            'readback': {'last_synced_at': accounts.now.isoformat(), 'derived_state': {
                'entry_filled_quantity': '20', 'exit_filled_quantity': None,
                'open_quantity': '20', 'order_status_counts': {'partially_filled': 1},
            }},
        }}
    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))
    assert result['updated_count'] == 1
    assert integration.client.calls[0]['items'][0]['sizing_inputs']['refresh_reason'] == 'execution_event'
    # Restart and a newer readback timestamp alone cannot create another broker read/revision.
    with core_quantity_refresh.session_scope() as session:
        row = session.get(SignalDeciderExecutionPlanItem, 1)
        payload = copy.deepcopy(row.submission_payload)
        payload['exec_dispatch']['readback']['last_synced_at'] = (accounts.now + timedelta(minutes=6)).isoformat()
        row.submission_payload = payload
    restarted = CoreQuantityRefreshService(integration, accounts)
    result = asyncio.run(restarted.refresh_if_due(NOW.date(), now=accounts.now + timedelta(minutes=6)))
    assert result['skipped_count'] == 1
    assert len(integration.client.calls) == 1


def test_expired_allowance_renews_when_exec_omits_its_unexecutable_commitment(persisted_runtime, monkeypatch):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    asyncio.run(service.prepare_initial(integration._load_next_open_rows(target_trade_date=NOW.date()), {1: snapshot()}, now=NOW))
    accept()
    integration.client.execution.update(target_quantity=99, filled_quantity=0, open_quantity=0)
    accounts.now = NOW + timedelta(hours=2)

    async def runtime():
        return runtime_snapshot(accounts.now)

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))
    assert result['updated_count'] == 1
    assert integration.client.calls[0]['items'][0]['target_quantity'] == 99
    assert 'account_error' not in integration.client.calls[0]['items'][0]['sizing_inputs']


def test_missing_ack_timestamps_renew_directly_without_entering_the_event_probe(persisted_runtime):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    asyncio.run(service.prepare_initial(integration._load_next_open_rows(target_trade_date=NOW.date()), {1: snapshot()}, now=NOW))
    accept()
    with core_quantity_refresh.session_scope() as session:
        row = session.get(SignalDeciderExecutionPlanItem, 1)
        payload = copy.deepcopy(row.submission_payload)
        payload['core_quantity_sizing']['last_ack_at'] = None
        payload['core_quantity_sizing']['policy']['calculated_at'] = None
        row.submission_payload = payload
    accounts.now = NOW + timedelta(minutes=1)
    assert asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))['updated_count'] == 1


def test_failed_optional_account_probe_is_debounced_without_revoking_valid_allowance(persisted_runtime, monkeypatch):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    asyncio.run(service.prepare_initial(integration._load_next_open_rows(target_trade_date=NOW.date()), {1: snapshot()}, now=NOW))
    accept()
    calls = 0

    async def unavailable():
        nonlocal calls
        calls += 1
        raise TimeoutError('optional account event probe unavailable')

    monkeypatch.setattr(integration.client, 'get_runtime_status', unavailable)
    accounts.now = NOW + timedelta(minutes=5)
    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))
    assert result['skipped_count'] == 1
    assert result['event_probe_error'] == 'TimeoutError'
    assert integration.client.calls == []
    assert asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now + timedelta(seconds=1)))['skipped_count'] == 1
    assert calls == 1


@pytest.mark.parametrize('reservation', ['open', 'unsubmitted'])
@pytest.mark.parametrize(('before', 'after', 'risk_field'), [
    (1, 0, None), (0, 1, None), (1, 2, None),
    (1, 1, 'sizing_price'), (1, 1, 'stop_loss_price'), (1, 1, 'risk_distance'),
])
def test_outside_authority_changes_trigger_reallocation_without_per_tick_broker_reads(
    persisted_runtime, monkeypatch, reservation, before, after, risk_field,
):
    integration, accounts, accept = persisted_runtime
    changed = False
    reads = []
    for name in ('get_sizing_snapshot', 'get_buying_power'):
        original = getattr(accounts, name)

        async def counted(_name=name, _original=original, **kwargs):
            reads.append(_name)
            return await _original(**kwargs)

        monkeypatch.setattr(accounts, name, counted)

    async def runtime():
        packet = runtime_snapshot(accounts.now)
        quantity = after if changed else before
        if quantity:
            entry = commitment(77, {'filled_quantity': 0, 'open_quantity': quantity if reservation == 'open' else 0,
                                    'target_quantity': quantity}, '000660')
            if changed and risk_field:
                entry[risk_field] = {'sizing_price': '101', 'stop_loss_price': '94', 'risk_distance': '6'}[risk_field]
            packet['core_quantity_account']['portfolio_risk']['commitments'] = [entry]
        return packet

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    service = CoreQuantityRefreshService(integration, accounts)
    asyncio.run(service.prepare_initial(integration._load_next_open_rows(target_trade_date=NOW.date()), {1: snapshot()}, now=NOW))
    accept()
    integration.client.execution.update(target_quantity=99, filled_quantity=0, open_quantity=0)
    assert len(reads) == 2
    for seconds in (1, 2, 30, 60, 299):
        accounts.now = NOW + timedelta(seconds=seconds)
        assert asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))['skipped_count'] == 1
    assert len(reads) == 2
    changed = True
    accounts.now = NOW + timedelta(minutes=5)
    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))
    assert result['updated_count'] == 1
    assert integration.client.calls[0]['items'][0]['sizing_inputs']['refresh_reason'] == 'portfolio_execution_event'
    assert len(reads) == 4
    restarted = CoreQuantityRefreshService(integration, accounts)
    accounts.now += timedelta(minutes=5)
    assert asyncio.run(restarted.refresh_if_due(NOW.date(), now=accounts.now))['skipped_count'] == 1
    assert len(reads) == 4


def test_lost_ack_retries_identical_write_ahead_request_after_restart(persisted_runtime, monkeypatch):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    asyncio.run(service.prepare_initial(integration._load_next_open_rows(target_trade_date=NOW.date()), {1: snapshot()}, now=NOW))
    accept()
    integration.client.lose_next_ack = True
    accounts.now = NOW + timedelta(hours=2)
    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))
    assert result['failed_count'] == 1
    assert len(integration.client.calls) == 1
    changed = snapshot()
    changed.confidence_score_10 = 5
    monkeypatch.setattr(integration, '_load_snapshots', lambda rows: {1: changed})
    restarted = CoreQuantityRefreshService(integration, accounts)
    result = asyncio.run(restarted.refresh_if_due(NOW.date(), now=accounts.now + timedelta(seconds=10)))
    assert result['updated_count'] == 1
    assert integration.client.calls[1] == integration.client.calls[0]
    blocked = asyncio.run(restarted.refresh_if_due(NOW.date(), now=accounts.now + timedelta(hours=2)))
    assert blocked['items'][0]['reason_code'] == 'quantity_source_binding_changed_after_dispatch'
    assert len(integration.client.calls) == 2


def test_prepared_initial_authority_is_never_regenerated_by_later_account_reads():
    row = plan_row()
    service = CoreQuantityRefreshService(Integration(), Accounts())
    asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    initial = copy.deepcopy(row.submission_payload)
    result = asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW + timedelta(minutes=6), dry_run=True))
    assert result['prepared_count'] == 0
    assert row.submission_payload == initial


def test_first_open_refresh_rechecks_a_preopen_allocation_before_two_hours(persisted_runtime):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    accounts.now = NOW - timedelta(minutes=30)
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    asyncio.run(service.prepare_initial(rows, {1: snapshot()}, now=accounts.now))
    assert rows[0].submission_payload['core_quantity_sizing']['calculated_phase'] == 'preopen'
    accept()
    accounts.now = NOW
    result = asyncio.run(service.refresh_if_due(NOW.date(), now=NOW))
    assert result['updated_count'] == 1
    policy = integration.client.calls[0]['items'][0]
    assert datetime.fromisoformat(policy['valid_until'].replace('Z', '+00:00')) == NOW + timedelta(hours=2)


def test_uncertain_submission_freezes_increases_without_changing_the_price_contract(persisted_runtime):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    asyncio.run(service.prepare_initial(integration._load_next_open_rows(target_trade_date=NOW.date()), {1: snapshot()}, now=NOW))
    accept()
    integration.client.execution['submission_uncertain'] = True
    accounts.now = NOW + timedelta(hours=2)
    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))
    assert result['updated_count'] == 1
    request = integration.client.calls[0]['items'][0]
    assert request['target_quantity'] == 100
    assert request['sizing_inputs']['increases_frozen_submission_uncertain'] is True


def test_missing_current_account_evidence_withdraws_only_unfilled_buy_authority(persisted_runtime):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    asyncio.run(service.prepare_initial(integration._load_next_open_rows(target_trade_date=NOW.date()), {1: snapshot()}, now=NOW))
    accept()
    result = asyncio.run(service.refresh_if_due(NOW.date(), now=NOW + timedelta(hours=2)))
    assert result['updated_count'] == 1
    request = integration.client.calls[0]['items'][0]
    assert request['target_quantity'] == 20
    assert 'account_snapshot_unavailable' in request['sizing_inputs']['reasons']


def test_closed_session_and_pre_eight_preopen_do_not_read_or_update_execution_state(persisted_runtime, monkeypatch):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    asyncio.run(service.prepare_initial(integration._load_next_open_rows(target_trade_date=NOW.date()), {1: snapshot()}, now=NOW))
    accept()

    async def closed(now):
        return SimpleNamespace(state='CLOSED', is_trading_day=True, calendar_source='kis_chk_holiday',
                               calendar_source_status='ok')

    monkeypatch.setattr(core_quantity_refresh, 'async_get_market_state', closed)
    assert asyncio.run(service.refresh_if_due(NOW.date(), now=NOW + timedelta(hours=7)))['status'] == 'outside_refresh_session'

    async def preopen(now):
        return SimpleNamespace(state='PREOPEN', is_trading_day=True, calendar_source='kis_chk_holiday',
                               calendar_source_status='ok')

    monkeypatch.setattr(core_quantity_refresh, 'async_get_market_state', preopen)
    assert asyncio.run(service.refresh_if_due(NOW.date(), now=NOW - timedelta(hours=2)))['status'] == 'outside_refresh_session'
    assert integration.client.calls == []


def test_unsupported_us_symbol_does_not_receive_a_krx_quantity_policy():
    row = plan_row()
    row.symbol = 'AAPL'
    service = CoreQuantityRefreshService(Integration(), Accounts())
    result = asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    assert result['prepared_count'] == 0
    assert row.submission_payload == {}


def test_stored_server_technical_snapshot_supplies_volatility_to_quantity_sizing():
    row = plan_row()
    snap = snapshot()
    snap.request_payload = {'symbol_day_context': {'technical_snapshot': {'atr_pct_14': 20}}}
    service = CoreQuantityRefreshService(Integration(), Accounts())
    asyncio.run(service.prepare_initial([row], {1: snap}, now=NOW, dry_run=True))
    assert row.submission_payload['core_quantity_sizing']['policy']['target_quantity'] == 73


def test_account_responses_timestamped_after_async_collection_started_are_fresh():
    class DelayedAccounts(Accounts):
        now = NOW + timedelta(milliseconds=10)

        async def get_account_summary(self, **kwargs):
            await asyncio.sleep(0.02)
            return await super().get_account_summary(**kwargs)

        async def get_positions(self, **kwargs):
            await asyncio.sleep(0.02)
            return await super().get_positions(**kwargs)

        async def get_buying_power(self, **kwargs):
            await asyncio.sleep(0.02)
            return await super().get_buying_power(**kwargs)

    row = plan_row()
    service = CoreQuantityRefreshService(Integration(), DelayedAccounts())
    asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    assert row.submission_payload['core_quantity_sizing']['policy']['target_quantity'] == 99


def test_collection_elapsed_time_does_not_admit_an_unbounded_future_account_snapshot():
    accounts = Accounts()
    accounts.now = NOW + timedelta(hours=1)
    row = plan_row()
    service = CoreQuantityRefreshService(Integration(), accounts)
    asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['policy']
    assert policy['target_quantity'] == 0
    assert policy['sizing_inputs']['account_error'] == 'quantity_account_snapshot_stale_or_unbound'


@pytest.mark.parametrize('lost_reduction_ack', [False, True])
def test_one_due_lane_refreshes_the_whole_account_cohort_to_preserve_cash_allocation(persisted_runtime, monkeypatch, lost_reduction_ack):
    integration, accounts, _ = persisted_runtime
    second = plan_row(2)
    second.symbol = '000660'
    second.decision_agent_name = 'short-term-decider'
    with core_quantity_refresh.session_scope() as session:
        session.add(SignalDeciderExecutionPlanItem(**vars(second)))
    second_snapshot = snapshot(2)
    second_snapshot.agent_name = 'short-term-decider'
    snapshots = {1: snapshot(), 2: second_snapshot}
    monkeypatch.setattr(integration, '_load_snapshots', lambda rows: snapshots)
    monkeypatch.setattr(integration, '_accepted_execution_plan_id_for_rows', lambda rows: (
        f'remote-{rows[0].id}' if (rows[0].submission_payload or {}).get('exec_dispatch') else None
    ))
    cash = 10000
    original_buying_power = accounts.get_buying_power

    async def buying_power(**kwargs):
        payload = await original_buying_power(**kwargs)
        payload['buying_power']['orderable_cash'] = cash
        return payload

    monkeypatch.setattr(accounts, 'get_buying_power', buying_power)
    service = CoreQuantityRefreshService(integration, accounts)
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    assert asyncio.run(service.prepare_initial(rows, snapshots, now=NOW))['prepared_count'] == 2
    states = {key: {'target_quantity': 50, 'revision': 1, 'filled_quantity': 0,
                    'open_quantity': 0, 'remaining_quantity': 50, 'submission_uncertain': False}
              for key in (1, 2)}
    if lost_reduction_ack:
        states[1]['filled_quantity'] = 30
    with core_quantity_refresh.session_scope() as session:
        for row in session.scalars(select(SignalDeciderExecutionPlanItem)):
            state = copy.deepcopy(row.submission_payload['core_quantity_sizing'])
            if row.id == 2:
                state['policy'].update(revision=2, calculated_at=(NOW + timedelta(hours=1)).isoformat(),
                                       valid_until=(NOW + timedelta(hours=3)).isoformat())
                state['last_ack_at'] = (NOW + timedelta(hours=1)).isoformat()
                states[2]['revision'] = 2
            row.submission_payload = {**row.submission_payload, 'core_quantity_sizing': state, 'exec_dispatch': {
                'plan_id': f'external-{row.id}', 'dispatch_status': 'accepted',
                'item_links': [{'side': 'buy', 'core_item_key': f'{row.id}:entry'}],
            }}

    async def list_plans(*, external_plan_id):
        key = int(external_plan_id.rsplit('-', 1)[1])
        return {'items': [{'external_plan_id': external_plan_id, 'execution_plan_id': f'remote-{key}',
                           'local_unacknowledged_buy_notional_krw': '0', 'account_submission_uncertain': False,
                           'item_states': [{'core_item_key': f'{key}:entry', 'core_quantity_state': states[key]}]}]}

    async def runtime():
        packet = runtime_snapshot(accounts.now)
        packet['core_quantity_account']['portfolio_risk']['commitments'] = [
            commitment(key, state, '005930' if key == 1 else '000660') for key, state in states.items()
        ]
        return packet

    lose_reduction = lost_reduction_ack

    async def post_quantities(payload):
        nonlocal lose_reduction
        integration.client.calls.append(copy.deepcopy(payload))
        request = payload['items'][0]
        key = int(request['core_item_key'].split(':')[0])
        states[key].update(target_quantity=request['target_quantity'], revision=request['revision'])
        if key == 2 and lose_reduction:
            lose_reduction = False
            raise TimeoutError('lost reduction ACK')
        return {'items': [{'core_item_key': request['core_item_key'], 'execution_plan_id': f'remote-{key}',
                           'execution_item_id': f'entry-{key}', 'status': 'updated',
                           'revision': request['revision'], 'target_quantity': request['target_quantity']}]}

    monkeypatch.setattr(integration.client, 'list_execution_plans', list_plans)
    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    monkeypatch.setattr(integration.client, 'post_execution_plan_quantities', post_quantities)
    cash = 6000
    accounts.now = NOW + timedelta(hours=2)
    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))
    if lost_reduction_ack:
        assert result['updated_count'] == 0
        assert result['failed_count'] == 1
        assert result['skipped_count'] == 1
        assert [call['items'][0]['core_item_key'] for call in integration.client.calls] == ['2:entry']
        assert states[1]['target_quantity'] == 50
        retry = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now + timedelta(seconds=1)))
        assert retry['updated_count'] == 1
        assert integration.client.calls[0] == integration.client.calls[1]
        refreshed = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now + timedelta(seconds=2)))
        assert refreshed['updated_count'] == 2
        assert [states[key]['target_quantity'] for key in (1, 2)] == [60, 29]
        return
    assert result['updated_count'] == 2
    assert {request['items'][0]['core_item_key'] for request in integration.client.calls} == {'1:entry', '2:entry'}
    assert [states[key]['target_quantity'] for key in (1, 2)] == [30, 29]
    assert sum(state['target_quantity'] * 100.5 for state in states.values()) <= cash
    assert result['skipped_count'] == 0

    # A lost ACK from one cohort must settle before any newer cohort is allocated.
    accounts.now = NOW + timedelta(hours=4)
    with core_quantity_refresh.session_scope() as session:
        row = session.get(SignalDeciderExecutionPlanItem, 1)
        state = copy.deepcopy(row.submission_payload['core_quantity_sizing'])
        policy = state['policy']
        state['pending_request'] = {
            'external_plan_id': 'external-1', 'execution_plan_id': 'remote-1',
            'core_item_key': '1:entry', 'decision_snapshot_id': '1',
            'expected_revision': policy['revision'], 'revision': policy['revision'] + 1,
            'target_quantity': 30, 'calculated_at': accounts.now.isoformat(),
            'valid_until': (accounts.now + timedelta(hours=2)).isoformat(),
            'sizing_inputs': policy['sizing_inputs'],
        }
        row.submission_payload = {**row.submission_payload, 'core_quantity_sizing': state}
    retry = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))
    assert retry['updated_count'] == 1
    assert retry['skipped_count'] == 1
    assert len(integration.client.calls) == 3
    assert integration.client.calls[-1]['items'][0]['core_item_key'] == '1:entry'
    next_tick = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now + timedelta(seconds=1)))
    assert next_tick['updated_count'] == 2
    assert len(integration.client.calls) == 5


@pytest.mark.parametrize('invalid', ['missing_caps', 'negative_cap', 'unknown_uncertainty'])
def test_missing_or_invalid_exec_operational_limits_retains_observation_only(invalid, monkeypatch):
    integration = Integration()
    packet = runtime_snapshot()
    if invalid == 'missing_caps':
        del packet['core_quantity_account']['limits']
    elif invalid == 'negative_cap':
        packet['core_quantity_account']['limits']['max_symbol_budget_krw'] = '-1'
    else:
        del packet['core_quantity_account']['account_submission_uncertain']

    async def runtime():
        return packet

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    row = plan_row()
    service = CoreQuantityRefreshService(integration, Accounts())
    asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['policy']
    assert policy['target_quantity'] == 0
    assert 'account_snapshot_unavailable' in policy['sizing_inputs']['reasons']


def test_prior_session_uncertainty_blocks_initial_new_buy_without_a_current_plan(monkeypatch):
    integration = Integration()

    async def runtime():
        packet = runtime_snapshot()
        packet['core_quantity_account']['account_submission_uncertain'] = True
        return packet

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    row = plan_row()
    service = CoreQuantityRefreshService(integration, Accounts())
    asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    assert row.submission_payload['core_quantity_sizing']['policy']['target_quantity'] == 0


def test_large_account_initial_policy_obeys_active_exec_absolute_symbol_limit():
    class LargeAccount(Accounts):
        async def get_account_summary(self, **kwargs):
            payload = await super().get_account_summary(**kwargs)
            payload['valuation']['total_asset_value'] = 100000000
            return payload

        async def get_buying_power(self, **kwargs):
            payload = await super().get_buying_power(**kwargs)
            payload['buying_power']['orderable_cash'] = 100000000
            return payload

    row = plan_row()
    service = CoreQuantityRefreshService(Integration(), LargeAccount())
    asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['policy']
    assert policy['target_quantity'] == 30000
    assert policy['sizing_inputs']['operational_limits']['max_symbol_budget_krw'] == '3000000'


def test_account_local_reservation_is_subtracted_once_and_not_summed_again_from_plans(persisted_runtime, monkeypatch):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    asyncio.run(service.prepare_initial(integration._load_next_open_rows(target_trade_date=NOW.date()), {1: snapshot()}, now=NOW))
    accept()
    accounts.now = NOW + timedelta(hours=2)
    runtime_calls = 0
    original_list = integration.client.list_execution_plans
    original_runtime = integration.client.get_runtime_status

    async def runtime():
        nonlocal runtime_calls
        runtime_calls += 1
        packet = await original_runtime()
        packet['core_quantity_account']['account_local_unacknowledged_buy_notional_krw'] = '1000'
        return packet

    async def list_plans(**kwargs):
        packet = await original_list(**kwargs)
        packet['items'][0]['local_unacknowledged_buy_notional_krw'] = '5000'
        return packet

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    monkeypatch.setattr(integration.client, 'list_execution_plans', list_plans)
    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))
    assert result['updated_count'] == 1
    assert runtime_calls == 1
    assert integration.client.calls[0]['items'][0]['target_quantity'] == 119


@pytest.mark.parametrize(('limit', 'value', 'quantity'), [('risk_fraction', '0.001', 18), ('max_symbol_fraction', '0.01', 10)])
def test_active_exec_fraction_limits_can_only_tighten_core_sizing(monkeypatch, limit, value, quantity):
    integration = Integration()

    async def runtime():
        packet = runtime_snapshot()
        packet['core_quantity_account']['limits'][limit] = value
        return packet

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    row = plan_row()
    service = CoreQuantityRefreshService(integration, Accounts())
    asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    assert row.submission_payload['core_quantity_sizing']['policy']['target_quantity'] == quantity


def test_runtime_account_snapshot_must_be_fresh_even_when_broker_reads_are_current(monkeypatch):
    integration = Integration()

    async def runtime():
        return runtime_snapshot(NOW - timedelta(seconds=301))

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    row = plan_row()
    service = CoreQuantityRefreshService(integration, Accounts())
    asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['policy']
    assert policy['target_quantity'] == 0
    assert policy['sizing_inputs']['account_error'] == 'quantity_exec_account_state_stale'


def test_runtime_limits_are_loaded_once_for_two_independent_lanes_in_one_account(monkeypatch):
    integration = Integration()
    calls = 0

    async def runtime():
        nonlocal calls
        calls += 1
        return runtime_snapshot()

    monkeypatch.setattr(integration.client, 'get_runtime_status', runtime)
    first, second = plan_row(), plan_row(2)
    second.decision_agent_name = 'short-term-decider'
    second_snap = snapshot(2)
    second_snap.agent_name = 'short-term-decider'
    service = CoreQuantityRefreshService(integration, Accounts())
    result = asyncio.run(service.prepare_initial([first, second], {1: snapshot(), 2: second_snap}, now=NOW, dry_run=True))
    assert result['prepared_count'] == 2
    assert calls == 1


@pytest.mark.parametrize('constraint', ['cash', 'cash_with_pending', 'symbol', 'total'])
def test_late_admission_reserves_existing_core_targets_before_authorizing_a_new_lane(constraint):
    class Account(Accounts):
        async def get_account_summary(self, **kwargs):
            payload = await super().get_account_summary(**kwargs)
            payload['valuation']['total_asset_value'] = 100000000 if constraint == 'total' else 100000
            return payload

        async def get_buying_power(self, **kwargs):
            payload = await super().get_buying_power(**kwargs)
            payload['buying_power']['orderable_cash'] = {'cash': 10000, 'cash_with_pending': 10000, 'symbol': 100000, 'total': 100000000}[constraint]
            return payload

    class Client(RuntimeClient):
        async def get_runtime_status(self):
            packet = runtime_snapshot()
            packet['core_quantity_account']['portfolio_risk']['commitments'] = [
                commitment(row.id, {
                    'target_quantity': row.submission_payload['core_quantity_sizing']['policy']['target_quantity'],
                    'filled_quantity': 20 if constraint == 'cash_with_pending' else 0,
                    'open_quantity': 10 if constraint == 'cash_with_pending' else 0,
                }, row.symbol, remote='remote-1') for row in old if row.submission_payload.get('exec_dispatch')
            ]
            return packet

        async def list_execution_plans(self, *, external_plan_id):
            return {'items': [{'external_plan_id': external_plan_id, 'execution_plan_id': 'remote-1',
                               'item_states': [{'core_item_key': f'{row.id}:entry', 'core_quantity_state': {
                                   'target_quantity': row.submission_payload['core_quantity_sizing']['policy']['target_quantity'],
                                   'revision': 1, 'filled_quantity': 20 if constraint == 'cash_with_pending' else 0,
                                   'open_quantity': 10 if constraint == 'cash_with_pending' else 0,
                                   'submission_uncertain': False,
                               }} for row in old]}]}

    class ScopedIntegration(Integration):
        client = Client()

        def _accepted_execution_plan_id_for_rows(self, rows):
            return 'remote-1' if rows[0].submission_payload.get('exec_dispatch') else None

    integration = ScopedIntegration()
    service = CoreQuantityRefreshService(integration, Account())
    old = [plan_row(index + 1) for index in range(3 if constraint == 'total' else 1)]
    snapshots = {}
    for row, symbol in zip(old, ['005930', '000660', '035420']):
        row.symbol = symbol
        snapshots[row.id] = snapshot(row.id)
    asyncio.run(service.prepare_initial(old, snapshots, now=NOW, dry_run=True))
    original_targets = [row.submission_payload['core_quantity_sizing']['policy']['target_quantity'] for row in old]
    for row in old:
        row.submission_payload['exec_dispatch'] = {
            'plan_id': 'external-1', 'dispatch_status': 'accepted',
            'item_links': [{'side': 'buy', 'core_item_key': f'{row.id}:entry'}],
        }
    new = plan_row(len(old) + 1)
    new.symbol = '005930' if constraint == 'symbol' else '035720'
    new.decision_agent_name = 'short-term-decider'
    snapshots[new.id] = snapshot(new.id)
    snapshots[new.id].agent_name = 'short-term-decider'
    result = asyncio.run(service.prepare_initial([*old, new], snapshots, now=NOW, dry_run=True))
    assert result['prepared_count'] == 1
    assert new.submission_payload['core_quantity_sizing']['policy']['target_quantity'] == (30 if constraint == 'cash_with_pending' else 0)
    assert [row.submission_payload['core_quantity_sizing']['policy']['target_quantity'] for row in old] == original_targets


def test_unknown_legacy_quantity_reservation_does_not_authorize_a_late_core_buy():
    class Client(RuntimeClient):
        async def list_execution_plans(self, *, external_plan_id):
            return {'items': [{'external_plan_id': external_plan_id, 'execution_plan_id': 'remote-1',
                               'item_states': [{'core_item_key': '1:entry', 'status': 'accepted'}]}]}

    class ScopedIntegration(Integration):
        client = Client()

        def _accepted_execution_plan_id_for_rows(self, rows):
            return 'remote-1' if rows[0].submission_payload.get('exec_dispatch') else None

    existing, new = plan_row(), plan_row(2)
    existing.submission_payload = {'exec_dispatch': {'plan_id': 'external-1', 'dispatch_status': 'accepted',
                                                    'item_links': [{'side': 'buy', 'core_item_key': '1:entry'}]}}
    new.symbol = '000660'
    service = CoreQuantityRefreshService(ScopedIntegration(), Accounts())
    result = asyncio.run(service.prepare_initial([existing, new], {1: snapshot(), 2: snapshot(2)}, now=NOW, dry_run=True))
    assert result['prepared_count'] == 1
    policy = new.submission_payload['core_quantity_sizing']['policy']
    assert policy['target_quantity'] == 0
    assert policy['sizing_inputs']['account_error'] == 'quantity_legacy_quantity_reservations_unproven'


@pytest.mark.parametrize('changed', ['score', 'floor'])
def test_unsent_policy_rechecks_score_and_floor_without_changing_prices(monkeypatch, changed):
    service = CoreQuantityRefreshService(Integration(), Accounts())
    row, source = plan_row(), snapshot()
    source.confidence_score_10 = 7
    asyncio.run(service.prepare_initial([row], {1: source}, now=NOW, dry_run=True))
    initial = row.submission_payload['core_quantity_sizing']['initial_policy']
    assert initial['target_quantity'] > 0
    if changed == 'score':
        source.confidence_score_10 = 5
    else:
        monkeypatch.setattr(core_quantity_refresh.settings, 'signal_decider_next_open_min_confidence_score_10', 8)

    assert not service.policy_matches_source(row, source)
    result = asyncio.run(service.prepare_initial([row], {1: source}, now=NOW, dry_run=True))

    assert result['prepared_count'] == 1
    updated = row.submission_payload['core_quantity_sizing']['initial_policy']
    assert updated['revision'] == 1
    assert updated['target_quantity'] == 0
    assert updated['sizing_inputs']['price_contract_digest'] == initial['sizing_inputs']['price_contract_digest']
    assert service.policy_matches_source(row, source)


def test_unsent_source_replacement_retires_old_sizing_and_prepares_revision_one_again():
    row = plan_row()
    service = CoreQuantityRefreshService(Integration(), Accounts())
    asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    old_policy = copy.deepcopy(row.submission_payload['core_quantity_sizing']['initial_policy'])
    row.decision_snapshot_id = 2
    row.estimated_reference_price = 200
    replaced = snapshot(2)
    replaced.target_price = 260
    replaced.stop_loss_price = 190
    replaced.response_payload = {'trigger_price': 200, 'chase_limit_price': 200}
    result = asyncio.run(service.prepare_initial([row], {2: replaced}, now=NOW, dry_run=True))
    assert result['prepared_count'] == 1
    state = row.submission_payload['core_quantity_sizing']
    assert state['initial_policy']['revision'] == 1
    assert state['initial_policy']['target_quantity'] == 49
    assert state['initial_policy']['sizing_inputs']['price_contract_digest'] != old_policy['sizing_inputs']['price_contract_digest']
    assert service.policy_matches_source(row, replaced) is True
    assert len(state['retired_initial_policies']) == 1


def test_source_replacement_after_remote_acceptance_keeps_old_quantity_authority_and_reports_block(persisted_runtime):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    asyncio.run(service.prepare_initial(integration._load_next_open_rows(target_trade_date=NOW.date()), {1: snapshot()}, now=NOW))
    accept()
    with core_quantity_refresh.session_scope() as session:
        session.get(SignalDeciderExecutionPlanItem, 1).estimated_reference_price = 101
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    old_state = copy.deepcopy(rows[0].submission_payload['core_quantity_sizing'])
    result = asyncio.run(service.prepare_initial(rows, {1: snapshot()}, now=NOW))
    assert result['failed_count'] == 1
    assert result['items'][0]['reason_code'] == 'quantity_source_binding_changed_after_dispatch'
    assert rows[0].submission_payload['core_quantity_sizing'] == old_state
    assert service.policy_matches_source(rows[0], snapshot()) is False


def test_closed_entry_family_does_not_receive_a_new_buy_allowance(persisted_runtime):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    asyncio.run(service.prepare_initial(integration._load_next_open_rows(target_trade_date=NOW.date()), {1: snapshot()}, now=NOW))
    accept()
    integration.client.execution['entry_closed'] = True
    accounts.now = NOW + timedelta(hours=2)
    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))
    assert result['updated_count'] == 1
    request = integration.client.calls[0]['items'][0]
    assert request['target_quantity'] == 20
    assert 'entry_family_closed' in request['sizing_inputs']['reasons']


def test_source_replacement_cannot_discard_a_pending_remote_dispatch():
    row = plan_row()
    service = CoreQuantityRefreshService(Integration(), Accounts())
    asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    old_state = copy.deepcopy(row.submission_payload['core_quantity_sizing'])
    row.estimated_reference_price = 101
    row.submission_payload['exec_dispatch'] = {'dispatch_status': 'pending_remote_ack', 'plan_id': 'unknown-outcome'}
    result = asyncio.run(service.prepare_initial([row], {1: snapshot()}, now=NOW, dry_run=True))
    assert result['failed_count'] == 1
    assert result['items'][0]['reason_code'] == 'quantity_source_binding_changed_after_dispatch'
    assert row.submission_payload['core_quantity_sizing'] == old_state


@pytest.mark.parametrize('score,minimum,quantity', [(7, 8, 0), (5.5, 5.5, 99)])
def test_initial_sizing_uses_configured_next_open_score_floor(monkeypatch, score, minimum, quantity):
    monkeypatch.setattr(core_quantity_refresh.settings, 'signal_decider_next_open_min_confidence_score_10', minimum)
    row, source = plan_row(), snapshot()
    source.confidence_score_10 = score
    service = CoreQuantityRefreshService(Integration(), Accounts())

    asyncio.run(service.prepare_initial([row], {1: source}, now=NOW, dry_run=True))

    policy = row.submission_payload['core_quantity_sizing']['initial_policy']
    assert policy['target_quantity'] == quantity
    assert Decimal(policy['sizing_inputs']['min_entry_score_10']) == minimum


@pytest.mark.parametrize('drift', ['v1_plan', 'model_only_source', 'changed_v2_score'])
def test_stale_wait_selection_preserves_valid_peer_budget(monkeypatch, drift):
    from unittest.mock import AsyncMock
    from tests.test_entry_pattern_entry_score import current_wait, snapshot as legacy_wait

    accounts, integration = Accounts(), Integration()
    accounts.now = datetime(2026, 12, 21, tzinfo=timezone.utc)
    monkeypatch.setattr(integration.client, 'get_runtime_status', AsyncMock(return_value=runtime_snapshot(accounts.now)))
    stale, peer = plan_row(), plan_row(2)
    source = current_wait(model_score='7')
    stale.symbol = source.symbol
    stale.estimated_reference_price = 1620
    stale.source_market_date = peer.source_market_date = source.market_date
    stale.target_trade_date = peer.target_trade_date = accounts.now.date()
    planned = legacy_wait(model_score='7') if drift == 'v1_plan' else source
    stale.validation_payload = {'entry_selection': core_quantity_refresh.resolve_snapshot_entry_selection(planned)}
    if drift == 'model_only_source':
        source.next_day_open_action = 'buy'
    elif drift == 'changed_v2_score':
        source.confidence_score_10 = 8

    service = CoreQuantityRefreshService(integration, accounts)
    result = asyncio.run(service.prepare_initial(
        [stale, peer], {1: source, 2: snapshot(2)}, now=accounts.now, dry_run=True,
    ))

    assert peer.submission_payload['core_quantity_sizing']['initial_policy']['target_quantity'] == 99
    assert 'core_quantity_sizing' not in stale.submission_payload
    assert result['prepared_count'] == result['failed_count'] == 1
    assert result['items'][0]['reason_code'] == 'quantity_entry_selection_changed'


@pytest.mark.parametrize('role,source_day,model_score', [
    ('signal-decider', 4, 4.6),
    ('signal-decider', 18, 7),
    ('short-term-decider', 18, 7),
])
def test_wait_gets_funded_quantity_from_same_selection_score(monkeypatch, role, source_day, model_score):
    from unittest.mock import AsyncMock
    now = datetime(2026, 12, source_day + 3, 0, 0, tzinfo=timezone.utc)
    accounts = Accounts()
    accounts.now = now
    integration = Integration()
    monkeypatch.setattr(integration.client, 'get_runtime_status', AsyncMock(return_value=runtime_snapshot(now)))
    row = plan_row()
    row.target_trade_date = now.date()
    row.source_market_date = date(2026, 12, source_day)
    row.symbol = '016090'
    row.estimated_reference_price = 1620
    source = snapshot()
    source.symbol = '016090'
    row.decision_agent_name = source.agent_name = role
    source.market_date = row.source_market_date
    source.decision_action = source.next_day_open_action = 'wait'
    source.entry_price_basis = 'trigger_limit'
    source.confidence_score_10 = model_score
    source.expected_return_pct = None
    source.target_price = 1750
    source.stop_loss_price = 1576
    source.response_payload = {'trigger_price': 1610, 'chase_limit_price': 1620}
    source.request_payload = {'symbol_day_context': {'price_context': {
        'trade_date': source.market_date.isoformat(), 'open_price': 1576, 'close_price': 1685,
    }}}
    service = CoreQuantityRefreshService(integration, account_service=accounts)
    row.validation_payload = {'entry_selection': service._candidate(row, source)['entry_selection']}
    result = asyncio.run(service.prepare_initial([row], {1: source}, now=now, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['initial_policy']
    assert result['prepared_count'] == 1
    assert policy['target_quantity'] > 0
    assert source.confidence_score_10 == model_score
    selection = policy['sizing_inputs']['entry_selection']
    assert selection['model_confidence_score_10'] == model_score
    assert service.policy_matches_source(row, source)
    if source_day == 4:
        assert selection['entry_score_10'] == pytest.approx(7.024378913613376)
    else:
        assert selection['status'] == 'scored'
        assert selection['pattern_matched'] is (role == 'signal-decider')
        assert selection['entry_score_10'] >= 6


@pytest.mark.parametrize('ambiguous', [False, True])
def test_floor_change_after_failed_dispatch_requires_definitive_nonacceptance(monkeypatch, ambiguous):
    service = CoreQuantityRefreshService(Integration(), Accounts())
    row, source = plan_row(execution_status='submit_failed'), snapshot()
    asyncio.run(service.prepare_initial([row], {1: source}, now=NOW, dry_run=True))
    previous = copy.deepcopy(row.submission_payload['core_quantity_sizing'])
    row.submission_payload['exec_dispatch'] = {'dispatch_status': 'failed', 'plan_id': 'old-attempt'}
    if ambiguous:
        row.submission_payload['dispatch_reconciliation'] = {'status': 'manual_review_required'}
    monkeypatch.setattr(core_quantity_refresh.settings, 'signal_decider_next_open_min_confidence_score_10', 7)
    result = asyncio.run(service.prepare_initial([row], {1: source}, now=NOW, dry_run=True))
    updated = row.submission_payload['core_quantity_sizing']
    assert result['prepared_count'] == (0 if ambiguous else 1)
    if ambiguous:
        assert updated == previous
    else:
        assert service.policy_matches_source(row, source)
        assert updated['initial_policy']['target_quantity'] > 0
        assert updated['retired_initial_policies']
        assert row.submission_payload['exec_dispatch']['plan_id'] == 'old-attempt'


@pytest.mark.parametrize('change', ['none', 'raise_floor', 'raise_cost', 'disable_admission', 'score_floor'])
def test_frozen_rebound_must_match_initial_current_and_pending_quantity_evidence(persisted_runtime, monkeypatch, change):
    integration, accounts, accept = persisted_runtime
    service = CoreQuantityRefreshService(integration, accounts)
    now = accounts.now = NOW.replace(month=12, day=21)
    source = snapshot()
    source.symbol = '005930'
    source.market_date = date(2026, 12, 18)
    source.decision_action = source.next_day_open_action = 'wait'
    source.entry_price_basis = 'trigger_limit'
    source.confidence_score_10 = 4.5
    source.suggested_holding_period = '5 trading days'
    source.request_payload = {'symbol_day_context': {
        'market': 'KOSPI',
        'price_context': {'trade_date': '2026-12-18', 'open_price': 97, 'close_price': 101},
        'technical_snapshot': {'symbol': '005930', 'market_date': '2026-12-18', 'atr_14': 8},
    }}
    monkeypatch.setattr(core_quantity_refresh.settings, 'signal_rebound_enabled', True)
    monkeypatch.setattr(core_quantity_refresh.settings, 'signal_decider_exec_integration_mode', 'dispatch')
    monkeypatch.setattr(integration, '_load_snapshots', lambda rows: {1: source})
    policy = {
        'model': 'signal_rebound_v1', 'atr': '8.0', 'reason': 'positive_net',
        'edge': {
            'snapshot_id': source.id, 'score': 4.5, 'symbol': source.symbol,
            'trigger': 100, 'chase_limit': 100, 'stop': 95, 'target': 130,
            'net_pct': 0.3, 'cost_bps': 51, 'source_dates': 5, 'holding_sessions': 5,
            'source_day': '2026-12-18', 'entry_session': '2026-12-21',
        },
    }
    if change == 'score_floor':
        source.confidence_score_10 = 7
        policy = {'model': 'signal_rebound_v1', 'atr': '8.0', 'reason': 'score'}
    with core_quantity_refresh.session_scope() as db:
        row = db.get(SignalDeciderExecutionPlanItem, 1)
        row.target_trade_date = now.date()
        row.source_market_date = source.market_date
        row.validation_payload = {
            'entry_selection': core_quantity_refresh.resolve_snapshot_entry_selection(source),
            'signal_rebound': copy.deepcopy(policy),
        }
    rows = integration._load_next_open_rows(target_trade_date=now.date())
    result = asyncio.run(service.prepare_initial(rows, {1: source}, now=now))
    assert result['prepared_count'] == 1
    initial = rows[0].submission_payload['core_quantity_sizing']['initial_policy']
    assert initial['target_quantity'] > 0
    assert initial['sizing_inputs']['signal_rebound'] == policy
    accept()
    if change in {'raise_floor', 'score_floor'}:
        monkeypatch.setattr(core_quantity_refresh.settings, 'signal_decider_next_open_min_confidence_score_10', 8)
    if change == 'raise_cost':
        monkeypatch.setattr(core_quantity_refresh.settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', 60)
    if change == 'disable_admission':
        monkeypatch.setattr(core_quantity_refresh.settings, 'signal_rebound_enabled', False)
    accounts.now = now + timedelta(hours=2)
    result = asyncio.run(service.refresh_if_due(now.date(), now=accounts.now))
    assert result['updated_count'] == 1
    request = integration.client.calls[0]['items'][0]
    assert request['revision'] == 2
    assert request['sizing_inputs']['signal_rebound'] == policy
    if change in {'raise_floor', 'raise_cost', 'score_floor'}:
        # This fixture already filled 20. A revision can withdraw the remainder only.
        assert request['target_quantity'] == 20
    row = integration._load_next_open_rows(target_trade_date=now.date())[0]
    state = row.submission_payload['core_quantity_sizing']
    state['pending_request'] = copy.deepcopy(request)
    for key in ('initial_policy', 'policy', 'pending_request'):
        with patch.dict(state[key]['sizing_inputs'], signal_rebound=None):
            assert not service.policy_matches_source(row, source)
    assert service.policy_matches_source(row, source)
    source.request_payload['symbol_day_context']['technical_snapshot']['atr_14'] = 9
    assert not service.policy_matches_source(row, source)


@pytest.mark.parametrize('conflict', [None, 'missing_basis', 'conflicting_stop', 'unknown_basis'])
def test_quarantined_buy_reserves_full_mark_plus_costs(conflict):
    from app.orders.core_portfolio_risk import portfolio_risk_headroom

    evidence = runtime_snapshot()['core_quantity_account']['portfolio_risk']
    family = {'entry_family_key': 'old', 'held_quantity': 1, 'risk_basis': 'quarantined_full_mark',
              'stop_loss_price': None, 'protective_stop_price': '90'}
    if conflict == 'missing_basis':
        family.pop('risk_basis')
    elif conflict == 'conflicting_stop':
        family['stop_loss_price'] = '90'
    elif conflict == 'unknown_basis':
        family['risk_basis'] = 'ignored'
    evidence['positions'] = [{'symbol': '000660', 'quantity': 1, 'families': [family]}]
    kwargs = dict(
        account_reference=evidence['account_reference'], current_entries={}, known_entries={},
        positions=[{'symbol': '000660', 'quantity': 1, 'market_value': '100'}],
        equity=Decimal('10000'), risk_fraction=Decimal('0.015'), cost_rate=Decimal('0.005'), now=NOW,
    )
    if conflict:
        with pytest.raises(ValueError, match='inventory_unproven'):
            portfolio_risk_headroom(evidence, **kwargs)
        return
    assert portfolio_risk_headroom(evidence, **kwargs)['available_risk_krw'] == Decimal('49.50')
