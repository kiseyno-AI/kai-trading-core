import asyncio
import copy
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
from time import monotonic

import pytest

from app.db_models import SignalDeciderExecutionPlanItem
from app.orders import core_quantity_refresh
from app.orders.core_quantity_refresh import CoreQuantityRefreshService
from app.orders.stock_strength_evidence import StockStrengthEvidence
from tests.test_core_quantity_expectancy_refresh import watched_source as frozen_source
from tests.test_core_quantity_refresh import Accounts, Integration, NOW, persisted_runtime, plan_row, runtime_snapshot


PREOPEN = NOW - timedelta(minutes=15)
DATES = [
    '2026-10-13', '2026-10-14', '2026-10-15', '2026-10-16', '2026-10-19', '2026-10-20', '2026-10-21',
    '2026-10-22', '2026-10-23', '2026-10-26', '2026-10-27', '2026-10-28', '2026-10-29', '2026-10-30',
    '2026-11-02', '2026-11-03', '2026-11-04', '2026-11-05', '2026-11-06', '2026-11-09', '2026-11-10',
]


def watched_source():
    source = frozen_source()
    source.id = 1
    return source


class HistoryClient:
    def __init__(self):
        self.stock_calls, self.index_calls = [], []
        self.stock = {'rt_cd': '0', 'output2': [
            {'stck_bsop_date': day.replace('-', ''), 'stck_oprc': '101', 'stck_hgpr': '102',
             'stck_lwpr': '100', 'stck_clpr': '101', 'acml_vol': '10', 'acml_tr_pbmn': '1010'}
            for day in DATES
        ]}
        self.index = {'rt_cd': '0', 'output2': [
            {'stck_bsop_date': day.replace('-', ''), 'bstp_nmix_prpr': '2500.25'} for day in DATES
        ]}

    async def fetch_domestic_daily_chart(self, symbol, **kwargs):
        kwargs['deadline_guard']()
        self.stock_calls.append((symbol, kwargs))
        return copy.deepcopy(self.stock)

    async def fetch_market_index_daily_chart(self, **kwargs):
        kwargs['deadline_guard']()
        self.index_calls.append(kwargs)
        return copy.deepcopy(self.index)


def preopen_integration(accounts):
    integration = Integration()

    async def runtime():
        return runtime_snapshot(accounts.now)

    integration.client = type('Client', (), {'get_runtime_status': staticmethod(runtime)})()
    return integration


def test_quantity_publication_uses_original_provider_history_without_rewriting_frozen_prices(tmp_path, monkeypatch):
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_stock_strength_enabled', True, raising=False)
    row, source, broker, accounts = plan_row(), watched_source(), HistoryClient(), Accounts()
    accounts.now = PREOPEN
    original = copy.deepcopy(vars(source))
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: PREOPEN)
    service = CoreQuantityRefreshService(preopen_integration(accounts), accounts, stock_strength_evidence=evidence)

    result = asyncio.run(service.prepare_initial([row], {1: source}, now=PREOPEN, dry_run=True))

    policy = row.submission_payload['core_quantity_sizing']['policy']
    assert result['prepared_count'] == 1
    assert policy['target_quantity'] == 99
    packet = policy['sizing_inputs']['krx_stock_strength']
    assert packet['schema_version'] == 'krx_stock_strength_history_v1'
    assert packet['source'] == 'kis_original_daily_history'
    assert packet['decision_snapshot_id'] == '1'
    assert packet['decision_agent_name'] == 'signal-decider'
    assert packet['symbol'] == row.symbol
    assert packet['market'] == 'KOSPI'
    assert packet['market_date'] == '2026-11-11'
    assert packet['source_market_date'] == '2026-11-10'
    assert packet['session_open_at'] == '2026-11-11T00:00:00+00:00'
    assert packet['session_close_at'] == '2026-11-11T06:30:00+00:00'
    assert packet['source_session_close_at'] == '2026-11-10T06:30:00+00:00'
    assert packet['history']['dates'] == DATES
    assert packet['history']['stock_closes'] == ['101'] * 21
    assert packet['history']['index_closes'] == ['2500.25'] * 21
    assert packet['history_sha256'] == 'ab815cc983aa990fa9d269304df19e44a9329b3e1d85e8033a3a4c7e32ba065d'
    assert 'stock_relative_baseline' not in policy['sizing_inputs']
    assert len(broker.stock_calls) == len(broker.index_calls) == 1
    assert broker.stock_calls[0][1]['market_code'] == 'J'
    assert broker.stock_calls[0][1]['adjusted_price'] == '1'
    assert vars(source) == original


def test_ready_certificate_upgrades_accepted_policy_once_without_replanning(persisted_runtime, tmp_path, monkeypatch):
    integration, accounts, accept = persisted_runtime
    source, broker = watched_source(), HistoryClient()
    accounts.now = PREOPEN
    monkeypatch.setattr(integration, '_load_snapshots', lambda rows: {1: source})
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_stock_strength_enabled', False)
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: accounts.now)
    service = CoreQuantityRefreshService(integration, accounts, stock_strength_evidence=evidence)
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    asyncio.run(service.prepare_initial(rows, {1: source}, now=PREOPEN))
    initial = copy.deepcopy(rows[0].submission_payload['core_quantity_sizing']['initial_policy'])
    accept()
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_stock_strength_enabled', True)
    accounts.now += timedelta(seconds=360)

    result = asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))

    assert result['updated_count'] == 1
    row = integration._load_next_open_rows(target_trade_date=NOW.date())[0]
    state = row.submission_payload['core_quantity_sizing']
    packet = state['policy']['sizing_inputs']['krx_stock_strength']
    assert packet['decision_snapshot_id'] == '1'
    assert state['initial_policy'] == initial
    assert state['policy']['sizing_inputs']['price_contract_digest'] == initial['sizing_inputs']['price_contract_digest']
    assert 'stock_relative_baseline' not in state['policy']['sizing_inputs']
    accounts.now += timedelta(seconds=360)
    restarted = CoreQuantityRefreshService(integration, accounts, stock_strength_evidence=StockStrengthEvidence(
        client=broker, root=tmp_path, clock=lambda: accounts.now,
    ))
    assert asyncio.run(restarted.refresh_if_due(NOW.date(), now=accounts.now))['skipped_count'] == 1
    assert len(integration.client.calls) == len(broker.stock_calls) == len(broker.index_calls) == 1


def test_positive_cache_is_reused_for_both_roles_and_after_open_restart(tmp_path):
    first, second, third = plan_row(), plan_row(2), plan_row(3)
    second.decision_agent_name = 'short-term-decider'
    third.symbol = '000660'
    sources = {key: watched_source() for key in (1, 2, 3)}
    for row in (first, second, third):
        sources[row.id].id = row.id
        sources[row.id].agent_name = row.decision_agent_name
        sources[row.id].symbol = row.symbol
    broker = HistoryClient()
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: PREOPEN)

    async def scenario():
        packets = await evidence.collect([first, second, third], sources, as_of=PREOPEN)
        assert set(packets) == {1, 2, 3}
        assert packets[2]['decision_snapshot_id'] == '2'
        assert packets[2]['decision_agent_name'] == 'short-term-decider'
        assert packets[3]['symbol'] == '000660'
        assert len(broker.stock_calls) == 2 and len(broker.index_calls) == 1
        assert await evidence.collect([first], sources, as_of=PREOPEN) == {1: packets[1]}
        assert len(broker.stock_calls) == 2 and len(broker.index_calls) == 1
        return packets

    packets = asyncio.run(scenario())
    reopened = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: NOW + timedelta(minutes=30))
    assert asyncio.run(reopened.collect([first, second, third], sources, as_of=NOW + timedelta(minutes=30))) == packets
    assert len(broker.stock_calls) == 2 and len(broker.index_calls) == 1


def test_returned_packet_cannot_mutate_completed_cache(tmp_path):
    broker = HistoryClient()
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: PREOPEN)

    async def scenario():
        packets = await evidence.collect([plan_row()], {1: watched_source()}, as_of=PREOPEN)
        packets[1]['history']['stock_closes'][-1] = '999'
        refreshed = await evidence.collect([plan_row()], {1: watched_source()}, as_of=PREOPEN)
        assert refreshed[1]['history']['stock_closes'][-1] == '101'

    asyncio.run(scenario())


@pytest.mark.parametrize('invalid', ['missing', 'duplicate', 'future', 'nonfinite', 'negative', 'ohlc', 'split', 'split_flag'])
def test_invalid_stock_history_stays_optional_unknown(tmp_path, invalid):
    broker = HistoryClient()
    rows = broker.stock['output2']
    if invalid == 'missing':
        rows.pop()
    elif invalid == 'duplicate':
        rows.append(copy.deepcopy(rows[-1]))
    elif invalid == 'future':
        rows[-1]['stck_bsop_date'] = '20261111'
    elif invalid == 'nonfinite':
        rows[-1]['stck_clpr'] = 'NaN'
    elif invalid == 'negative':
        rows[-1]['stck_clpr'] = '-1'
    elif invalid == 'ohlc':
        rows[-1]['stck_hgpr'] = '90'
    elif invalid == 'split':
        rows[-1].update(stck_oprc='50', stck_hgpr='51', stck_lwpr='49', stck_clpr='50')
    else:
        rows[-1]['prtt_rate'] = '0.50'
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: PREOPEN)

    assert asyncio.run(evidence.collect([plan_row()], {1: watched_source()}, as_of=PREOPEN)) == {}


@pytest.mark.parametrize('invalid', ['symbol', 'role', 'snapshot', 'source', 'market', 'future_decision', 'naive_decision'])
def test_certificate_cannot_bind_to_another_frozen_decision(tmp_path, invalid):
    broker, row, source = HistoryClient(), plan_row(), watched_source()
    if invalid == 'symbol':
        source.symbol = '000660'
    elif invalid == 'role':
        source.agent_name = 'short-term-decider'
    elif invalid == 'snapshot':
        source.id = 2
    elif invalid == 'source':
        source.market_date -= timedelta(days=1)
    elif invalid == 'market':
        source.request_payload['symbol_day_context']['market'] = 'KRX'
    elif invalid == 'future_decision':
        source.created_at = PREOPEN + timedelta(minutes=1)
    else:
        source.created_at = source.created_at.replace(tzinfo=None)
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: PREOPEN)
    assert asyncio.run(evidence.collect([row], {1: source}, as_of=PREOPEN)) == {}
    assert broker.stock_calls == broker.index_calls == []


@pytest.mark.parametrize('when', [NOW, NOW + timedelta(seconds=1), PREOPEN - timedelta(days=1)])
def test_missing_history_cannot_be_collected_outside_the_preopen_window(tmp_path, when):
    broker = HistoryClient()
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: when)
    assert asyncio.run(evidence.collect([plan_row()], {1: watched_source()}, as_of=when)) == {}
    assert broker.stock_calls == broker.index_calls == []


def test_feature_off_has_zero_optional_provider_or_cache_io(tmp_path, monkeypatch):
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_stock_strength_enabled', False)
    accounts, row, broker = Accounts(), plan_row(), HistoryClient()
    accounts.now = PREOPEN
    root = tmp_path / 'must-not-be-created'
    evidence = StockStrengthEvidence(client=broker, root=root, clock=lambda: PREOPEN)
    service = CoreQuantityRefreshService(preopen_integration(accounts), accounts, stock_strength_evidence=evidence)
    assert asyncio.run(service.prepare_initial([row], {1: watched_source()}, now=PREOPEN, dry_run=True))['prepared_count'] == 1
    assert row.submission_payload['core_quantity_sizing']['policy']['target_quantity'] == 99
    assert broker.stock_calls == broker.index_calls == []
    assert not root.exists()


def test_already_admitted_source_snapshot_may_precede_its_session_close(tmp_path):
    source = watched_source()
    source.created_at -= timedelta(hours=1)
    evidence = StockStrengthEvidence(client=HistoryClient(), root=tmp_path, clock=lambda: PREOPEN)
    packet = asyncio.run(evidence.collect([plan_row()], {1: source}, as_of=PREOPEN))[1]
    assert packet['source_market_date'] == '2026-11-10'
    assert packet['collected_at'] == PREOPEN.isoformat()


def test_mismatched_provider_stock_identity_cannot_be_certified(tmp_path):
    broker = HistoryClient()
    broker.stock['output1'] = {'stck_shrn_iscd': '000660'}
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: PREOPEN)
    assert asyncio.run(evidence.collect([plan_row()], {1: watched_source()}, as_of=PREOPEN)) == {}


def test_samchully_provider_close_does_not_inherit_the_incorrect_frozen_close(tmp_path):
    row, source, broker = plan_row(), watched_source(), HistoryClient()
    row.symbol = source.symbol = '004690'
    row.source_market_date = source.market_date = date(2026, 12, 9)
    row.target_trade_date = date(2026, 12, 10)
    source.created_at = datetime(2026, 12, 9, 6, 40, tzinfo=timezone.utc)
    source.request_payload['symbol_day_context']['price_context'].update(
        trade_date='2026-12-09', close_price=161600, captured_at='2026-12-09T06:35:00+00:00',
    )
    days = [
        '20261111', '20261112', '20261113', '20261116', '20261117', '20261118', '20261119',
        '20261120', '20261123', '20261124', '20261125', '20261126', '20261127', '20261130',
        '20261201', '20261202', '20261203', '20261204', '20261207', '20261208', '20261209',
    ]
    for day, stock, index in zip(days, broker.stock['output2'], broker.index['output2']):
        stock.update(stck_bsop_date=day, stck_oprc='162100', stck_hgpr='162100', stck_lwpr='162100', stck_clpr='162100')
        index['stck_bsop_date'] = day
    now = datetime(2026, 12, 9, 23, 45, tzinfo=timezone.utc)
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: now)

    packet = asyncio.run(evidence.collect([row], {1: source}, as_of=now))[1]

    assert packet['history']['stock_closes'][-1] == '162100'
    assert source.request_payload['symbol_day_context']['price_context']['close_price'] == 161600
    assert packet['symbol'] == '004690' and packet['source_market_date'] == '2026-12-09'


@pytest.mark.parametrize('invalid', ['nonfinite', 'missing', 'duplicate', 'newer_date'])
def test_index_history_requires_the_same_finite_21_closed_sessions(tmp_path, invalid):
    broker = HistoryClient()
    rows = broker.index['output2']
    if invalid == 'nonfinite':
        rows[-1]['bstp_nmix_prpr'] = 'Infinity'
    elif invalid == 'missing':
        rows.pop(0)
    elif invalid == 'duplicate':
        rows.append(copy.deepcopy(rows[0]))
    else:
        rows.append({'stck_bsop_date': '20261111', 'bstp_nmix_prpr': '2501.25'})
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: PREOPEN)
    assert asyncio.run(evidence.collect([plan_row()], {1: watched_source()}, as_of=PREOPEN)) == {}


@pytest.mark.parametrize('invalid', ['hash', 'symbol', 'market', 'naive', 'before_close', 'at_open', 'future_capture'])
def test_corrupt_or_late_cache_never_becomes_certified_or_replaced(tmp_path, invalid):
    broker = HistoryClient()
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: PREOPEN)
    assert 1 in asyncio.run(evidence.collect([plan_row()], {1: watched_source()}, as_of=PREOPEN))
    path = tmp_path / '2026-11-10' / 'KOSPI-005930.json'
    data = json.loads(path.read_text())
    if invalid == 'hash':
        data['closes'][-1] = '200'
    else:
        if invalid == 'symbol':
            data['symbol'] = '000660'
        elif invalid == 'market':
            data['market'] = 'KOSDAQ'
        elif invalid == 'naive':
            data['collected_at'] = '2026-11-10T23:45:00'
        elif invalid == 'before_close':
            data['collected_at'] = '2026-11-10T06:29:59+00:00'
        elif invalid == 'at_open':
            data['collected_at'] = NOW.isoformat()
        else:
            data['collected_at'] = (PREOPEN + timedelta(seconds=1)).isoformat()
        original = {key: value for key, value in data.items() if key != 'series_sha256'}
        data['series_sha256'] = hashlib.sha256(json.dumps(original, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    path.write_text(json.dumps(data))
    changed = path.read_bytes()
    restarted = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: PREOPEN)
    assert asyncio.run(restarted.collect([plan_row()], {1: watched_source()}, as_of=PREOPEN)) == {}
    assert path.read_bytes() == changed
    assert len(broker.stock_calls) == len(broker.index_calls) == 1


def test_failure_retries_only_the_missing_series_after_cooldown(tmp_path):
    now = PREOPEN

    class RecoveringClient(HistoryClient):
        failures = 1

        async def fetch_domestic_daily_chart(self, symbol, **kwargs):
            payload = await super().fetch_domestic_daily_chart(symbol, **kwargs)
            if self.failures:
                self.failures -= 1
                raise TimeoutError('optional history unavailable')
            return payload

    broker = RecoveringClient()
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: now)

    async def scenario():
        nonlocal now
        assert await evidence.collect([plan_row()], {1: watched_source()}, as_of=now) == {}
        now += timedelta(seconds=299)
        assert await evidence.collect([plan_row()], {1: watched_source()}, as_of=now) == {}
        assert len(broker.stock_calls) == len(broker.index_calls) == 1
        now += timedelta(seconds=1)
        assert 1 in await evidence.collect([plan_row()], {1: watched_source()}, as_of=now)
        assert len(broker.stock_calls) == 2 and len(broker.index_calls) == 1

    asyncio.run(scenario())


def test_failure_retries_are_bounded_and_successful_stock_survives_index_failure_restart(tmp_path):
    class FailingIndex(HistoryClient):
        async def fetch_market_index_daily_chart(self, **kwargs):
            await super().fetch_market_index_daily_chart(**kwargs)
            raise TimeoutError('optional index unavailable')

    broker, now = FailingIndex(), PREOPEN - timedelta(minutes=45)
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: now)

    async def scenario():
        nonlocal now
        for _ in range(4):
            assert await evidence.collect([plan_row()], {1: watched_source()}, as_of=now) == {}
            now += timedelta(seconds=300)

    asyncio.run(scenario())

    assert len(broker.stock_calls) == 1 and len(broker.index_calls) == 3
    recovered = HistoryClient()
    restarted = StockStrengthEvidence(client=recovered, root=tmp_path, clock=lambda: PREOPEN + timedelta(seconds=600))
    assert 1 in asyncio.run(restarted.collect([plan_row()], {1: watched_source()}, as_of=PREOPEN + timedelta(seconds=600)))
    assert recovered.stock_calls == [] and len(recovered.index_calls) == 1


def test_completed_background_certificate_waits_for_the_existing_event_debounce(persisted_runtime, tmp_path, monkeypatch):
    integration, accounts, accept = persisted_runtime
    accounts.now = PREOPEN
    source = watched_source()
    monkeypatch.setattr(integration, '_load_snapshots', lambda rows: {1: source})
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_stock_strength_enabled', True)
    monkeypatch.setattr(core_quantity_refresh, 'STOCK_STRENGTH_WAIT_SECONDS', 0.01)

    async def scenario():
        release = asyncio.Event()

        class SlowStock(HistoryClient):
            async def fetch_domestic_daily_chart(self, symbol, **kwargs):
                payload = await super().fetch_domestic_daily_chart(symbol, **kwargs)
                await release.wait()
                return payload

        broker = SlowStock()
        evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: accounts.now)
        service = CoreQuantityRefreshService(integration, accounts, stock_strength_evidence=evidence)
        rows = integration._load_next_open_rows(target_trade_date=NOW.date())
        try:
            assert (await service.prepare_initial(rows, {1: source}, now=accounts.now))['prepared_count'] == 1
            initial = copy.deepcopy(rows[0].submission_payload['core_quantity_sizing']['initial_policy'])
            assert 'krx_stock_strength' not in initial['sizing_inputs']
            accept()
            release.set()
            assert 1 in await evidence.collect(rows, {1: source}, as_of=accounts.now)
            accounts.now = PREOPEN + timedelta(seconds=299)
            assert (await service.refresh_if_due(NOW.date(), now=accounts.now))['skipped_count'] == 1
            accounts.now += timedelta(seconds=1)
            assert (await service.refresh_if_due(NOW.date(), now=accounts.now))['updated_count'] == 1
            current = integration._load_next_open_rows(target_trade_date=NOW.date())[0].submission_payload['core_quantity_sizing']
            assert current['policy']['sizing_inputs']['krx_stock_strength']['decision_snapshot_id'] == '1'
            assert current['initial_policy'] == initial
            accounts.now += timedelta(seconds=300)
            assert (await service.refresh_if_due(NOW.date(), now=accounts.now))['skipped_count'] == 1
            assert len(broker.stock_calls) == len(broker.index_calls) == len(integration.client.calls) == 1
        finally:
            release.set()

    asyncio.run(scenario())


def test_response_receipt_at_open_is_not_persisted_as_preopen_evidence(tmp_path):
    now = PREOPEN

    class LateStock(HistoryClient):
        async def fetch_domestic_daily_chart(self, symbol, **kwargs):
            nonlocal now
            payload = await super().fetch_domestic_daily_chart(symbol, **kwargs)
            now = NOW
            return payload

    broker = LateStock()
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: now)
    assert asyncio.run(evidence.collect([plan_row()], {1: watched_source()}, as_of=PREOPEN)) == {}
    assert not (tmp_path / '2026-11-10' / 'KOSPI-005930.json').exists()


def test_optional_provider_failure_preserves_original_quantity_and_handoff(tmp_path, monkeypatch):
    class FailedStock(HistoryClient):
        async def fetch_domestic_daily_chart(self, symbol, **kwargs):
            raise TimeoutError('optional history unavailable')

    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_stock_strength_enabled', True)
    accounts, row = Accounts(), plan_row()
    accounts.now = PREOPEN
    evidence = StockStrengthEvidence(client=FailedStock(), root=tmp_path, clock=lambda: PREOPEN)
    service = CoreQuantityRefreshService(preopen_integration(accounts), accounts, stock_strength_evidence=evidence)
    result = asyncio.run(service.prepare_initial([row], {1: watched_source()}, now=PREOPEN, dry_run=True))
    policy = row.submission_payload['core_quantity_sizing']['policy']
    assert result['prepared_count'] == 1 and result['failed_count'] == 0
    assert policy['target_quantity'] == 99
    assert 'krx_stock_strength' not in policy['sizing_inputs']
    assert 'stock_relative_baseline' not in policy['sizing_inputs']


def test_slow_collection_has_one_wait_budget_for_the_whole_multi_account_handoff(tmp_path, monkeypatch):
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_stock_strength_enabled', True)
    monkeypatch.setattr(core_quantity_refresh, 'STOCK_STRENGTH_WAIT_SECONDS', 0.10)

    async def scenario():
        release = asyncio.Event()

        class SlowStock(HistoryClient):
            async def fetch_domestic_daily_chart(self, symbol, **kwargs):
                payload = await super().fetch_domestic_daily_chart(symbol, **kwargs)
                await release.wait()
                return payload

        first, second = plan_row(), plan_row(2)
        second.account_reference, second.symbol = 'KIS:other-00', '000660'
        sources = {1: watched_source(), 2: watched_source()}
        sources[2].id, sources[2].symbol = 2, '000660'
        accounts, broker = Accounts(), SlowStock()
        accounts.now = PREOPEN
        integration = preopen_integration(accounts)
        evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: accounts.now)
        service = CoreQuantityRefreshService(integration, accounts, stock_strength_evidence=evidence)
        started = monotonic()
        try:
            result = await service.prepare_initial([first, second], sources, now=PREOPEN, dry_run=True)
            elapsed = monotonic() - started
            assert result['prepared_count'] == 2
            assert elapsed < 0.18
            assert first.submission_payload['core_quantity_sizing']['policy']['target_quantity'] == 99
            for row in (first, second):
                assert 'krx_stock_strength' not in row.submission_payload['core_quantity_sizing']['policy']['sizing_inputs']
            release.set()
            completed = await evidence.collect([first, second], sources, as_of=PREOPEN)
            assert set(completed) == {1, 2}
            assert len(broker.stock_calls) == 2 and len(broker.index_calls) == 1
        finally:
            release.set()

    asyncio.run(scenario())


def test_background_provider_work_has_bounded_concurrency(tmp_path):
    async def scenario():
        release = asyncio.Event()
        active, peak = 0, 0

        class BusyClient(HistoryClient):
            async def fetch_domestic_daily_chart(self, symbol, **kwargs):
                nonlocal active, peak
                active += 1
                peak = max(peak, active)
                try:
                    await release.wait()
                    return await super().fetch_domestic_daily_chart(symbol, **kwargs)
                finally:
                    active -= 1

        rows = [plan_row(key) for key in range(1, 10)]
        sources = {}
        for row in rows:
            row.symbol = f'{row.id:06}'
            sources[row.id] = watched_source()
            sources[row.id].id, sources[row.id].symbol = row.id, row.symbol
        broker = BusyClient()
        evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: PREOPEN)
        try:
            assert await evidence.collect(rows, sources, as_of=PREOPEN, wait_seconds=0.02) == {}
            assert 1 <= peak <= 4
            release.set()
            assert len(await evidence.collect(rows, sources, as_of=PREOPEN)) == 9
            assert peak <= 4
            assert len(broker.stock_calls) == 9 and len(broker.index_calls) == 1
        finally:
            release.set()

    asyncio.run(scenario())


def test_pending_quantity_ack_replay_keeps_priority_over_optional_collection(persisted_runtime, tmp_path, monkeypatch):
    integration, accounts, accept = persisted_runtime
    source, broker = watched_source(), HistoryClient()
    accounts.now = PREOPEN - timedelta(hours=2)
    monkeypatch.setattr(integration, '_load_snapshots', lambda rows: {1: source})
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_stock_strength_enabled', False)
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: accounts.now)
    service = CoreQuantityRefreshService(integration, accounts, stock_strength_evidence=evidence)
    rows = integration._load_next_open_rows(target_trade_date=NOW.date())
    assert asyncio.run(service.prepare_initial(rows, {1: source}, now=accounts.now))['prepared_count'] == 1
    accept()
    accounts.now = PREOPEN
    integration.client.lose_next_ack = True
    assert asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))['failed_count'] == 1
    original_request = copy.deepcopy(integration.client.calls[-1])
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_stock_strength_enabled', True)

    assert asyncio.run(service.refresh_if_due(NOW.date(), now=accounts.now))['updated_count'] == 1
    assert integration.client.calls[-1] == original_request
    assert broker.stock_calls == broker.index_calls == []


@pytest.mark.parametrize('pending_account_first', [True, False])
def test_pending_ack_for_any_account_precedes_other_accounts_slow_optional_collection(
    persisted_runtime, tmp_path, monkeypatch, pending_account_first,
):
    integration, accounts, accept = persisted_runtime
    first_source, second_source = watched_source(), watched_source()
    second_source.id = 2
    sources = {1: first_source, 2: second_source}
    accounts.now = PREOPEN - timedelta(hours=2)
    monkeypatch.setattr(integration, '_load_snapshots', lambda rows: sources)
    monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_stock_strength_enabled', False)
    monkeypatch.setattr(core_quantity_refresh, 'STOCK_STRENGTH_WAIT_SECONDS', 0.01)

    async def scenario():
        events, release = [], asyncio.Event()

        class SlowHistory(HistoryClient):
            async def fetch_domestic_daily_chart(self, symbol, **kwargs):
                events.append('stock_collection')
                await release.wait()
                return await super().fetch_domestic_daily_chart(symbol, **kwargs)

            async def fetch_market_index_daily_chart(self, **kwargs):
                events.append('index_collection')
                await release.wait()
                return await super().fetch_market_index_daily_chart(**kwargs)

        class ObservedEvidence(StockStrengthEvidence):
            async def collect(self, *args, **kwargs):
                events.append('optional_collection')
                return await super().collect(*args, **kwargs)

        evidence = ObservedEvidence(client=SlowHistory(), root=tmp_path, clock=lambda: accounts.now)
        service = CoreQuantityRefreshService(integration, accounts, stock_strength_evidence=evidence)
        rows = integration._load_next_open_rows(target_trade_date=NOW.date())
        assert (await service.prepare_initial(rows, sources, now=accounts.now))['prepared_count'] == 1
        accept()
        accounts.now = PREOPEN
        integration.client.lose_next_ack = True
        assert (await service.refresh_if_due(NOW.date(), now=accounts.now))['failed_count'] == 1
        original_request = copy.deepcopy(integration.client.calls[-1])

        other = plan_row(2)
        other.account_reference = 'KIS:other-00'
        with core_quantity_refresh.session_scope() as db:
            db.add(SignalDeciderExecutionPlanItem(**vars(other)))
        other = next(row for row in integration._load_next_open_rows(target_trade_date=NOW.date()) if row.id == 2)
        preview = CoreQuantityRefreshService(preopen_integration(accounts), accounts)
        assert (await preview.prepare_initial([other], sources, now=accounts.now, dry_run=True))['prepared_count'] == 1
        other.submission_payload['core_quantity_sizing']['policy']['sizing_inputs']['stock_strength_evidence_version'] = 'krx_stock_strength_history_v1'
        other.submission_payload['exec_dispatch'] = {
            'plan_id': 'external-2', 'dispatch_status': 'accepted',
            'item_links': [{'side': 'buy', 'core_item_key': '2:entry'}],
        }
        with core_quantity_refresh.session_scope() as db:
            db.get(SignalDeciderExecutionPlanItem, 2).submission_payload = copy.deepcopy(other.submission_payload)
        load_rows = integration._load_next_open_rows
        if not pending_account_first:
            monkeypatch.setattr(integration, '_load_next_open_rows', lambda **kwargs: list(reversed(load_rows(**kwargs))))
        post = integration.client.post_execution_plan_quantities

        async def replay(payload):
            events.append('ack_replay')
            assert payload == original_request
            return await post(payload)

        monkeypatch.setattr(integration.client, 'post_execution_plan_quantities', replay)
        monkeypatch.setattr(core_quantity_refresh.settings, 'core_quantity_stock_strength_enabled', True)
        try:
            result = await service.refresh_if_due(NOW.date(), now=accounts.now)
            assert result['updated_count'] == 1
            assert result['failed_count'] == 0
            assert events[0] == 'ack_replay'
            assert any(event.endswith('_collection') for event in events), result
            assert integration.client.calls[-1] == original_request
            release.set()
            assert 2 in await evidence.collect([other], sources, as_of=accounts.now)
        finally:
            release.set()

    asyncio.run(scenario())


def test_calendar_certificate_preserves_real_january_delayed_open_and_strict_cutoff(tmp_path):
    row, source, broker = plan_row(), watched_source(), HistoryClient()
    row.target_trade_date = date(2026, 1, 2)
    row.source_market_date = source.market_date = date(2025, 12, 30)
    source.created_at = datetime(2025, 12, 30, 6, 40, tzinfo=timezone.utc)
    days = [
        '20251201', '20251202', '20251203', '20251204', '20251205', '20251208', '20251209',
        '20251210', '20251211', '20251212', '20251215', '20251216', '20251217', '20251218',
        '20251219', '20251222', '20251223', '20251224', '20251226', '20251229', '20251230',
    ]
    for day, stock, index in zip(days, broker.stock['output2'], broker.index['output2']):
        stock['stck_bsop_date'] = index['stck_bsop_date'] = day
    captured = datetime(2026, 1, 2, 0, 30, tzinfo=timezone.utc)  # 09:30 KST, before the actual 10:00 open.
    evidence = StockStrengthEvidence(client=broker, root=tmp_path / 'before-open', clock=lambda: captured)

    packet = asyncio.run(evidence.collect([row], {1: source}, as_of=captured))[1]

    assert packet['session_open_at'] == '2026-01-02T01:00:00+00:00'
    assert packet['session_close_at'] == '2026-01-02T06:30:00+00:00'
    assert packet['source_session_close_at'] == '2025-12-30T06:30:00+00:00'
    assert packet['collected_at'] == '2026-01-02T00:30:00+00:00'
    assert set(packet['history']) == {'dates', 'stock_closes', 'index_closes'}
    at_open = datetime(2026, 1, 2, 1, 0, tzinfo=timezone.utc)
    late_client = HistoryClient()
    late = StockStrengthEvidence(client=late_client, root=tmp_path / 'at-open', clock=lambda: at_open)
    assert asyncio.run(late.collect([row], {1: source}, as_of=at_open)) == {}
    assert late_client.stock_calls == late_client.index_calls == []


@pytest.mark.parametrize('invalid', ['malformed', 'oversized', 'hash'])
def test_invalid_immutable_cache_reads_share_the_cooldown_and_attempt_limit(tmp_path, monkeypatch, invalid):
    now, broker = PREOPEN - timedelta(minutes=45), HistoryClient()
    original = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: now)
    assert 1 in asyncio.run(original.collect([plan_row()], {1: watched_source()}, as_of=now))
    path = tmp_path / '2026-11-10' / 'KOSPI-005930.json'
    if invalid == 'malformed':
        path.write_text('{')
    elif invalid == 'oversized':
        path.write_text('x' * 65537)
    else:
        data = json.loads(path.read_text())
        data['series_sha256'] = '0' * 64
        path.write_text(json.dumps(data))
    frozen_bytes = path.read_bytes()
    reads, open_file = [], Path.open

    def observe_open(candidate, mode='r', *args, **kwargs):
        if candidate == path and mode == 'r':
            reads.append(now)
        return open_file(candidate, mode, *args, **kwargs)

    monkeypatch.setattr(Path, 'open', observe_open)
    restarted = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: now)

    async def scenario():
        nonlocal now
        for _ in range(3):
            assert await restarted.collect([plan_row()], {1: watched_source()}, as_of=now) == {}
        assert len(reads) == 1
        now += timedelta(seconds=299)
        assert await restarted.collect([plan_row()], {1: watched_source()}, as_of=now) == {}
        assert len(reads) == 1
        now += timedelta(seconds=1)
        assert await restarted.collect([plan_row()], {1: watched_source()}, as_of=now) == {}
        assert len(reads) == 2
        for _ in range(3):
            now += timedelta(seconds=300)
            assert await restarted.collect([plan_row()], {1: watched_source()}, as_of=now) == {}
        assert len(reads) == 3

    asyncio.run(scenario())
    assert path.read_bytes() == frozen_bytes
    assert len(broker.stock_calls) == len(broker.index_calls) == 1


def test_preclose_ticks_do_not_read_cache_or_spend_the_first_eligible_load(tmp_path, monkeypatch):
    now = datetime(2026, 11, 10, 5, 0, tzinfo=timezone.utc)
    source, broker = watched_source(), HistoryClient()
    source.created_at = datetime(2026, 11, 10, 4, 0, tzinfo=timezone.utc)
    reads, open_file = [], Path.open

    def observe_open(candidate, mode='r', *args, **kwargs):
        if candidate.is_relative_to(tmp_path) and mode == 'r':
            reads.append(now)
        return open_file(candidate, mode, *args, **kwargs)

    monkeypatch.setattr(Path, 'open', observe_open)
    evidence = StockStrengthEvidence(client=broker, root=tmp_path, clock=lambda: now)

    async def scenario():
        nonlocal now
        for _ in range(3):
            assert await evidence.collect([plan_row()], {1: source}, as_of=now) == {}
            now += timedelta(seconds=300)
        assert reads == []
        assert broker.stock_calls == broker.index_calls == []
        now = datetime(2026, 11, 10, 6, 31, tzinfo=timezone.utc)
        packet = (await evidence.collect([plan_row()], {1: source}, as_of=now))[1]
        assert packet['collected_at'] == '2026-11-10T06:31:00+00:00'
        assert len(broker.stock_calls) == len(broker.index_calls) == 1

    asyncio.run(scenario())
