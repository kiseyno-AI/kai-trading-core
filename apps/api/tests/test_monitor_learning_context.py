from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json

import pytest

from app.agent_context import orchestrator as orchestrator_module
from app.agent_context.orchestrator import AgentFeedbackOrchestrator
from app.agent_context.orchestrator_helpers import (
    compressed_batch_item_for_prompt,
    trim_batch_item_for_prompt,
    with_decider_advisory_planning,
)
from app.agent_context.wait_paper_ledger import WaitPaperLedger
from app.agent_context.wait_price_observations import WaitPriceObservations, WaitPriceWatch
from app.analytics import monitor_learning
from app.core.settings import settings
from app.market.clock import KST
from app.side_agents.store import SideAgentStore


WEEK = date(2026, 11, 23)
PUBLISHED = datetime(2026, 11, 28, 10, tzinfo=KST)
MARKET_DATE = date(2026, 11, 30)
CUTOFF = datetime(2026, 11, 30, 8, tzinfo=timezone.utc)
ROLES = ('signal-decider', 'short-term-decider')
POLICY = {
    'current_version': 'existing-policy',
    'thresholds': {'min_confidence_score_10': 6},
    'performance_criteria': {
        'schema_version': 'signal_decider_performance_criteria_v1',
        'artifact': {'artifact_version': 'existing-published-weekly-artifact'},
        'usage_policy': {'allow_buy_authorization': False},
    },
}


def save_report(
    tmp_path, monkeypatch, *, week_start=WEEK, published=PUBLISHED,
    exit_prices=('110', '90'),
):
    store = SideAgentStore(tmp_path / 'reviews')
    monkeypatch.setattr(settings, 'side_agents_output_dir', str(store.root))
    ledger = WaitPaperLedger(tmp_path / 'paper')
    observations = WaitPriceObservations(tmp_path / 'observations', paper_ledger=ledger)
    opened = datetime.combine(week_start, datetime.min.time(), timezone.utc)
    watches = [
        WaitPriceWatch(
            decision_snapshot_id=index + 1, decision_agent_name=role,
            symbol=symbol, source_market_date=(week_start - timedelta(days=3)).isoformat(),
            observed_at=(opened - timedelta(hours=1)).isoformat(),
            trigger_price='100', chase_limit_price='103', target_price='110',
            stop_loss_price='90', buy_direction='at_or_below', quantity='10',
            quantity_source='core_plan', round_trip_cost_bps='50',
            confidence_score_10='5.5',
        )
        for index, (role, symbol) in enumerate(zip(ROLES, ('005930', '000660')))
    ]
    observations.configure(week_start, watches, now=opened)
    for symbol, exit_price in zip(('005930', '000660'), exit_prices):
        for seconds, price in ((1, '100'), (2, exit_price)):
            instant = opened + timedelta(seconds=seconds)
            ledger.observe_trade(
                symbol, Decimal(price), price_as_of=instant, received_at=instant,
            )
    report = monitor_learning.build_weekly_report(
        week_start=week_start, now=published, observations=observations,
        ledger=ledger, store=store,
    )
    return store, report


def decider_payload(role, *, market_date=MARKET_DATE, cutoff=CUTOFF.isoformat()):
    return AgentFeedbackOrchestrator._build_signal_decider_payload(
        item={'symbol': '005930', 'market_date': market_date.isoformat()},
        market_date=market_date, request_run_id='monitor-learning-context-test',
        market_context={}, upstream_summaries={}, upstream_traceability={},
        signal_decider_policy=POLICY, agent_name=role,
        source_knowledge_cutoff_at=cutoff,
    )


def test_both_deciders_receive_only_their_stored_advisory_context_in_every_prompt(tmp_path, monkeypatch):
    store, _ = save_report(tmp_path, monkeypatch)
    original_policy = deepcopy(POLICY)
    contexts = {}
    for role in ROLES:
        payload = decider_payload(role)
        expected = monitor_learning.get_learning_context(role=role, as_of=CUTOFF, store=store)
        assert expected is not None
        assert payload['signal_decider_policy']['monitor_learning'] == expected
        assert expected['authority'] == 'advisory_only'
        assert expected['role'] == role
        assert expected['evidence']['new_cohort']['closed_net_return_pct'] == {
            'signal-decider': 9.475, 'short-term-decider': -10.475,
        }[role]
        assert next(other for other in ROLES if other != role) not in json.dumps(expected)
        assert payload['decision_support_constraints']['allow_execution_logic'] is False
        assert payload['decision_support_constraints']['allow_position_sizing'] is False
        contexts[role] = expected
        for render in (lambda item: item, trim_batch_item_for_prompt, compressed_batch_item_for_prompt):
            policy = render(payload)['signal_decider_policy']
            assert policy == {**with_decider_advisory_planning(original_policy), 'monitor_learning': expected}
    assert contexts[ROLES[0]] != contexts[ROLES[1]]
    assert POLICY == original_policy


@pytest.mark.parametrize('role', ROLES)
def test_exact_aware_source_cutoff_excludes_a_future_report(tmp_path, monkeypatch, role):
    save_report(tmp_path, monkeypatch)
    before = decider_payload(role, cutoff=(PUBLISHED - timedelta(microseconds=1)).isoformat())
    at_publication = decider_payload(role, cutoff=PUBLISHED.isoformat())
    assert before['signal_decider_policy'] == with_decider_advisory_planning(POLICY)
    assert at_publication['signal_decider_policy']['monitor_learning']['role'] == role


@pytest.mark.parametrize('cutoff', (None, 'invalid', '2026-11-30T08:00:00'))
def test_missing_or_invalid_cutoff_bounds_historical_learning_to_market_date(tmp_path, monkeypatch, cutoff):
    save_report(tmp_path, monkeypatch)
    assert decider_payload(ROLES[0], market_date=date(2026, 11, 27), cutoff=cutoff)['signal_decider_policy'] == with_decider_advisory_planning(POLICY)


def test_missing_cutoff_cannot_see_a_report_after_now_even_for_a_future_market_date(tmp_path, monkeypatch):
    save_report(tmp_path, monkeypatch)

    class EarlierDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return (PUBLISHED - timedelta(microseconds=1)).astimezone(tz or timezone.utc)

    monkeypatch.setattr(orchestrator_module, 'datetime', EarlierDatetime)
    assert decider_payload(ROLES[0], cutoff=None)['signal_decider_policy'] == with_decider_advisory_planning(POLICY)


@pytest.mark.parametrize('role', ROLES)
@pytest.mark.parametrize('failure', ('missing', 'broken_json', 'bad_hash', 'read_error'))
def test_missing_or_unreadable_learning_preserves_the_existing_policy(tmp_path, monkeypatch, role, failure):
    if failure == 'missing':
        monkeypatch.setattr(settings, 'side_agents_output_dir', str(tmp_path / 'missing'))
    else:
        store, report = save_report(tmp_path, monkeypatch)
        if failure == 'broken_json':
            store.result_path(monitor_learning.CATEGORY, WEEK.isoformat()).write_text('{', encoding='utf-8')
        elif failure == 'bad_hash':
            store.write_result(monitor_learning.CATEGORY, WEEK.isoformat(), {**report, 'content_sha256': '0' * 64})
        else:
            def unavailable(*args, **kwargs):
                raise OSError('stored report unreadable')
            monkeypatch.setattr(SideAgentStore, 'load_result', unavailable)
    assert decider_payload(role)['signal_decider_policy'] == with_decider_advisory_planning(POLICY)


@pytest.mark.parametrize('role', ROLES)
def test_expired_report_is_not_a_decider_input(tmp_path, monkeypatch, role):
    save_report(tmp_path, monkeypatch)
    policy = decider_payload(
        role, market_date=date(2026, 12, 14), cutoff='2026-12-14T08:00:00+00:00',
    )['signal_decider_policy']
    # The separately activated pattern input is neutral without source prices.
    pattern = policy.pop('entry_pattern_policy')
    assert pattern['status'] == 'unavailable'
    assert pattern['execution_authority'] is False
    assert policy == with_decider_advisory_planning(POLICY)


@pytest.mark.parametrize('role', ROLES)
def test_new_stored_evidence_changes_normal_and_durable_input_fingerprints(tmp_path, monkeypatch, role):
    store, _ = save_report(tmp_path, monkeypatch)
    market_date = date(2026, 12, 7)
    cutoff = datetime(2026, 12, 7, 8, tzinfo=timezone.utc).isoformat()
    before = decider_payload(role, market_date=market_date, cutoff=cutoff)
    _, latest = save_report(
        tmp_path / 'new-week', monkeypatch, week_start=date(2026, 11, 30),
        published=datetime(2026, 12, 5, 10, tzinfo=KST),
        exit_prices=('111', '89'),
    )
    store.write_result(monitor_learning.CATEGORY, '2026-11-30', latest)
    monkeypatch.setattr(settings, 'side_agents_output_dir', str(store.root))
    after = decider_payload(role, market_date=market_date, cutoff=cutoff)
    before_learning = before['signal_decider_policy']['monitor_learning']
    after_learning = after['signal_decider_policy']['monitor_learning']
    assert before_learning['evidence']['new_cohort'] != after_learning['evidence']['new_cohort']
    assert before_learning['content_sha256'] != after_learning['content_sha256']
    for key in ('decision_input_generation', 'durable_decision_input_generation'):
        assert before[key]['policy_context_fingerprint'] != after[key]['policy_context_fingerprint']
        assert before[key]['fingerprint'] != after[key]['fingerprint']
        assert before[key]['source_context_fingerprint'] == after[key]['source_context_fingerprint']


@pytest.mark.parametrize('role', ROLES)
@pytest.mark.parametrize('durable', (False, True))
def test_later_learning_read_failure_cannot_revoke_dispatched_evidence(tmp_path, monkeypatch, role, durable):
    save_report(tmp_path, monkeypatch)
    payload = decider_payload(role)
    service = AgentFeedbackOrchestrator()
    monkeypatch.setattr(
        orchestrator_module.agent_context_read_service, 'get_symbol_day_context',
        lambda **kwargs: {'items': [{'symbol': '005930', 'market_date': MARKET_DATE.isoformat()}]},
    )
    monkeypatch.setattr(
        orchestrator_module, '_split_requested_symbols_by_agent_feedback_eligibility_with_diagnostics',
        lambda **kwargs: (['005930'], [], {'records_by_symbol': {}}),
    )
    monkeypatch.setattr(orchestrator_module.runtime_feedback_state_store, 'get_run', lambda *args, **kwargs: None)
    monkeypatch.setattr(orchestrator_module.agent_context_reuse_service, 'build_latest_decisions', lambda **kwargs: {})
    monkeypatch.setattr(service, '_build_decider_policy_context', lambda **kwargs: with_decider_advisory_planning(POLICY))
    monkeypatch.setattr(orchestrator_module, 'UPSTREAM_SUMMARY_ROLES', ())

    def unavailable(**kwargs):
        raise OSError('stored context unavailable after dispatch')

    monkeypatch.setattr(monitor_learning, 'get_learning_context', unavailable)
    assert service._revalidate_decider_dispatch_inputs(
        market_date=MARKET_DATE, request_run_id='monitor-learning-context-test',
        source_items=[payload], source_context_scope_symbols=['005930'],
        eligibility_scope_symbols=['005930'], fs_div='CFS', disclosures_limit=5,
        revalidate_market_context=False, durable_source_generation=durable,
        source_knowledge_cutoff_at=CUTOFF.isoformat(),
    ) == {}
