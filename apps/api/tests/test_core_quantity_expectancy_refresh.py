import asyncio
import copy
from datetime import timedelta
from threading import Event

import pytest

from app.orders import core_quantity_refresh
from app.orders.core_quantity_refresh import CoreQuantityRefreshService
from app.market.session import KRX_EXCHANGE_CALENDAR
from app.db_models import SignalDeciderExecutionPlanItem
from tests.test_core_quantity_refresh import Accounts, Integration, NOW, persisted_runtime, plan_row, snapshot


def evidence(**kwargs):
    observations = []
    for offset in range(80, 30, -1):
        created = NOW - timedelta(days=offset)
        end = created + timedelta(days=7)
        observations.append({
            'decision_agent_name': 'signal-decider', 'holding_horizon_sessions': 5,
            'symbol': '005930', 'source_day': created.date().isoformat(),
            'source_snapshot_id': offset, 'source_created_at': created,
            'horizon_end_at': end, 'outcome_known_at': end,
            'trigger_price': 100, 'chase_limit_price': 100, 'target_price': 130,
            'stop_loss_price': 95, 'entry_price': 100, 'outcome': 'target_first',
        })
    return {'population_complete': True, 'observations': observations, 'audit': {'execution_model': 'test'}}


def watched_source():
    source = snapshot()
    source.suggested_holding_period = '5거래일'
    source.next_day_open_action = source.decision_action = 'wait'
    source.entry_price_basis = 'trigger_limit'
    source.market_date = plan_row().source_market_date
    source.symbol = '005930'
    source.created_at = KRX_EXCHANGE_CALENDAR.session_close(source.market_date.isoformat()).to_pydatetime() + timedelta(minutes=10)
    source.feedback_received_at = source.created_at
    source.request_payload = {'symbol_day_context': {'market': 'KOSPI', 'price_context': {
        'trade_date': source.market_date.isoformat(), 'close_price': 100,
        'captured_at': (source.created_at - timedelta(minutes=5)).isoformat(),
    }}}
    return source


def test_initial_quantity_precomputes_probability_evidence_without_rerunning_deciders(monkeypatch):
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_expectancy_enabled', True)
    row, source = plan_row(), watched_source()
    service = CoreQuantityRefreshService(Integration(), Accounts(), expectancy_loader=evidence)
    response = asyncio.run(service.prepare_initial([row], {1: source}, now=NOW, dry_run=True))
    inputs = row.submission_payload['core_quantity_sizing']['policy']['sizing_inputs']
    assert response['prepared_count'] == 1
    assert inputs['allocation_policy_version'] == 'krx_entry_expectancy_allocation_v1'
    assert inputs['entry_expectancy']['status'] == 'available'
    assert inputs['entry_expectancy']['expected_net_return_pct'] > 0
    assert 0 < inputs['entry_expectancy']['p_target_first'] < 1
    assert source.target_price == 130 and source.stop_loss_price == 95
    baseline = inputs['stock_relative_baseline']
    assert baseline['previous_market_date'] == row.source_market_date.isoformat()
    assert baseline['close'] == '100'


def test_initial_wait_uses_replay_completed_during_required_account_reads(monkeypatch):
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_expectancy_enabled', True)
    monkeypatch.setattr(core_quantity_refresh, '_EXPECTANCY_LOAD_TIMEOUT_SECONDS', 0.05)
    reading, finished = Event(), Event()
    calls = []

    def delayed(**kwargs):
        calls.append(kwargs['as_of'])
        assert reading.wait(timeout=2)
        data = evidence(**kwargs)
        data['audit']['as_of'] = kwargs['as_of'].isoformat()
        finished.set()
        return data

    class ConcurrentAccounts(Accounts):
        async def get_account_summary(self, **kwargs):
            reading.set()
            assert await asyncio.to_thread(finished.wait, 2)
            return await super().get_account_summary(**kwargs)

    row = plan_row()
    service = CoreQuantityRefreshService(Integration(), ConcurrentAccounts(), expectancy_loader=delayed)
    result = asyncio.run(service.prepare_initial([row], {1: watched_source()}, now=NOW, dry_run=True))

    assert result['prepared_count'] == 1
    forecast = row.submission_payload['core_quantity_sizing']['policy']['sizing_inputs']['entry_expectancy']
    assert forecast['status'] == 'available'
    assert len(calls) == 1
    assert forecast['evidence_cutoff'] == calls[0].isoformat()


def test_renewal_uses_replay_and_preserves_prices_when_optional_strength_fails(persisted_runtime, monkeypatch):
    integration, accounts, accept = persisted_runtime
    source = watched_source()
    monkeypatch.setattr(integration, '_load_snapshots', lambda rows: {1: source})
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_expectancy_enabled', True)
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_stock_strength_enabled', True)

    class UnavailableStrength:
        async def collect(self, *args, **kwargs):
            raise TimeoutError('optional history unavailable')

    service = CoreQuantityRefreshService(
        integration, accounts, expectancy_loader=evidence, stock_strength_evidence=UnavailableStrength(),
    )
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    result = asyncio.run(service.prepare_initial(rows, {1: source}, now=NOW))
    assert result['prepared_count'] == 1
    accept()
    accounts.now = NOW + timedelta(hours=2)
    renewed = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))

    assert renewed['updated_count'] == 1
    request = integration.client.calls[0]['items'][0]
    assert request['sizing_inputs']['entry_expectancy']['status'] == 'available'
    assert not {'trigger_price', 'chase_limit_price', 'target_price', 'stop_loss_price'} & request.keys()
    assert request['revision'] == 2


def test_completed_replay_cannot_fund_a_watch_when_account_read_fails(monkeypatch):
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_expectancy_enabled', True)

    class UnavailableAccounts(Accounts):
        async def get_buying_power(self, **kwargs):
            raise TimeoutError('unavailable')

    row = plan_row()
    service = CoreQuantityRefreshService(Integration(), UnavailableAccounts(), expectancy_loader=evidence)
    result = asyncio.run(service.prepare_initial([row], {1: watched_source()}, now=NOW, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['policy']

    assert result['prepared_count'] == 1
    assert policy['target_quantity'] == 0
    assert policy['sizing_inputs']['account_error'] == 'TimeoutError'
    assert policy['sizing_inputs']['entry_expectancy']['status'] == 'available'


def test_optional_evidence_failure_preserves_quantity_and_delivery(monkeypatch):
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_expectancy_enabled', True)

    def unavailable(**kwargs):
        raise TimeoutError('stored evidence busy')

    row, source = plan_row(), watched_source()
    service = CoreQuantityRefreshService(Integration(), Accounts(), expectancy_loader=unavailable)
    response = asyncio.run(service.prepare_initial([row], {1: source}, now=NOW, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['policy']
    assert response['prepared_count'] == 1
    assert policy['target_quantity'] == 99
    assert policy['sizing_inputs']['entry_expectancy']['status'] == 'load_error'


def test_immediate_buy_keeps_legacy_allocation_instead_of_wait_trained_probabilities(monkeypatch):
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_expectancy_enabled', True)
    row, source = plan_row(), watched_source()
    source.next_day_open_action = source.decision_action = 'buy'
    source.entry_price_basis = 'next_open'
    source.response_payload = {}
    service = CoreQuantityRefreshService(Integration(), Accounts(), expectancy_loader=evidence)
    result = asyncio.run(service.prepare_initial([row], {1: source}, now=NOW, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['policy']
    assert result['prepared_count'] == 1
    assert policy['target_quantity'] == 99
    assert policy['sizing_inputs']['entry_expectancy']['status'] == 'unsupported_contract'


def test_stale_source_close_cannot_become_current_session_relative_strength():
    row, source = plan_row(), watched_source()
    row.target_trade_date += timedelta(days=1)
    assert CoreQuantityRefreshService._candidate(row, source).get('stock_relative_baseline') is None


def test_enabling_expectancy_upgrades_accepted_quantities_once_without_replanning(persisted_runtime, monkeypatch):
    integration, accounts, accept = persisted_runtime
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_expectancy_enabled', False)
    service = CoreQuantityRefreshService(integration, accounts, expectancy_loader=evidence)
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    asyncio.run(service.prepare_initial(rows, {1: snapshot()}, now=NOW))
    accept()
    before = integration._load_next_open_rows(target_trade_date=NOW.date())[0]
    initial = copy.deepcopy(before.submission_payload['core_quantity_sizing']['initial_policy'])
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_expectancy_enabled', True)
    accounts.now = NOW + timedelta(seconds=10)

    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))

    assert result['updated_count'] == 1
    assert len(integration.client.calls) == 1
    with core_quantity_refresh.session_scope() as db:
        row = db.get(SignalDeciderExecutionPlanItem, 1)
        state = row.submission_payload['core_quantity_sizing']
        assert state['initial_policy'] == initial
        assert state['policy']['sizing_inputs']['allocation_policy_version'] == 'krx_entry_expectancy_allocation_v1'
    accounts.now += timedelta(minutes=6)
    restarted = CoreQuantityRefreshService(integration, accounts, expectancy_loader=evidence)
    assert asyncio.run(restarted.refresh_if_due(NOW.date(), now=accounts.now))['skipped_count'] == 1
    assert len(integration.client.calls) == 1


def test_slow_optional_replay_cannot_hold_handoff_or_start_duplicate_loads(monkeypatch):
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_expectancy_enabled', True)
    monkeypatch.setattr(core_quantity_refresh, '_EXPECTANCY_LOAD_TIMEOUT_SECONDS', 0.01)
    release = Event()
    calls = []

    def slow(**kwargs):
        calls.append(kwargs)
        release.wait(timeout=2)
        return evidence(**kwargs)

    async def scenario():
        service = CoreQuantityRefreshService(Integration(), Accounts(), expectancy_loader=slow)
        try:
            for _ in range(2):
                row = plan_row()
                result = await service.prepare_initial([row], {1: watched_source()}, now=NOW, dry_run=True)
                policy = row.submission_payload['core_quantity_sizing']['policy']
                assert result['prepared_count'] == 1
                assert policy['target_quantity'] == 99
                assert policy['sizing_inputs']['entry_expectancy']['status'] == 'load_error'
            assert len(calls) == 1
        finally:
            release.set()

    asyncio.run(scenario())


def test_transient_stored_replay_error_is_retried_without_caching_failure(monkeypatch):
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_expectancy_enabled', True)
    calls = []

    def recovering(**kwargs):
        calls.append(kwargs)
        if len(calls) == 1:
            return {'observations': [], 'population_complete': False,
                    'audit': {'reason': 'stored_evidence_unavailable'}}
        return evidence(**kwargs)

    async def scenario():
        accounts = Accounts()
        service = CoreQuantityRefreshService(Integration(), accounts, expectancy_loader=recovering)
        first = plan_row()
        await service.prepare_initial([first], {1: watched_source()}, now=NOW, dry_run=True)
        assert first.submission_payload['core_quantity_sizing']['policy']['sizing_inputs']['entry_expectancy']['status'] == 'load_error'
        accounts.now = NOW + timedelta(seconds=360)
        retried = plan_row()
        await service.prepare_initial([retried], {1: watched_source()}, now=accounts.now, dry_run=True)
        assert retried.submission_payload['core_quantity_sizing']['policy']['sizing_inputs']['entry_expectancy']['status'] == 'available'
        assert len(calls) == 2

    asyncio.run(scenario())


@pytest.mark.parametrize('debounce', [300, 7200])
def test_completed_slow_replay_is_used_at_first_debounced_retry(monkeypatch, debounce):
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_expectancy_enabled', True)
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_event_refresh_seconds', debounce)
    monkeypatch.setattr(core_quantity_refresh, '_EXPECTANCY_LOAD_TIMEOUT_SECONDS', 0.01)
    release, calls = Event(), []

    def slow(**kwargs):
        calls.append(kwargs)
        release.wait(timeout=2)
        data = evidence(**kwargs)
        data['audit']['as_of'] = kwargs['as_of'].isoformat()
        return data

    async def scenario():
        accounts = Accounts()
        service = CoreQuantityRefreshService(Integration(), accounts, expectancy_loader=slow)
        try:
            first = plan_row()
            await service.prepare_initial([first], {1: watched_source()}, now=NOW, dry_run=True)
            assert first.submission_payload['core_quantity_sizing']['policy']['sizing_inputs']['entry_expectancy']['status'] == 'load_error'
            release.set()
            await service._expectancy_load[1]  # Synchronize the completed loader, not a new calculation.
            accounts.now = NOW + timedelta(seconds=debounce + 60)
            retried = plan_row()
            await service.prepare_initial([retried], {1: watched_source()}, now=accounts.now, dry_run=True)
            forecast = retried.submission_payload['core_quantity_sizing']['policy']['sizing_inputs']['entry_expectancy']
            assert forecast['status'] == 'available'
            assert forecast['evidence_cutoff'] == calls[0]['as_of'].isoformat()
            assert len(calls) == 1
        finally:
            release.set()

    asyncio.run(scenario())
