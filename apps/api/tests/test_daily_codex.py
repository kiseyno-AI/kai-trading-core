import json
from contextlib import nullcontext
from datetime import UTC, date, datetime
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from app.agent_cli import runner
from app.agent_context import orchestrator as dispatch
from app.agent_context.daily_codex import DailyCodex

from tests.test_agent_context_orchestrator import (
    FakeFeedbackService,
    FakeSessionCleanupService,
    RecordingFailureService,
    RecordingRunStateService,
    RuntimeFeedbackStateStore,
    _feedback_prerequisites,
    _patch_feedback_eligibility,
)

ROLE = 'eod-summarizer'
SPEC = next(s for s in dispatch.DISPATCH_SPECS if s.role == ROLE)
DAY = date(2026, 12, 14)


def source(symbol):
    return {'symbol': symbol, 'market_date': DAY.isoformat(), 'company': {'market': 'KOSPI'},
                'request_run_id': 'run', 'dispatch_id': 'task', 'session_slot': 1}


def answer(symbol):
    return {'items': [{'symbol': symbol, 'feedback': {
        'role': ROLE, 'market_date': DAY.isoformat(), 'symbol': symbol, 'summary': '추세 유지', 'details': {},
        'confidence': 0.51, 'risk_flags': [], 'improvement_notes': [],
    }}]}


@pytest.fixture
def isolated_dispatch(monkeypatch):
    store = FakeFeedbackService()
    cleanup = FakeSessionCleanupService()
    engine = dispatch.AgentFeedbackOrchestrator()
    monkeypatch.setattr(engine, '_get_client', Mock(side_effect=AssertionError('called OpenClaw')))
    monkeypatch.setattr(dispatch.settings, 'openclaw_agent_symbol_chunk_size', 20)
    monkeypatch.setattr(dispatch, 'runtime_feedback_state_store', RuntimeFeedbackStateStore())
    monkeypatch.setattr(dispatch, 'agent_context_feedback_run_state_service', RecordingRunStateService())
    monkeypatch.setattr(dispatch, 'agent_context_feedback_service', store)
    monkeypatch.setattr(dispatch, 'agent_context_feedback_failure_service', RecordingFailureService())
    monkeypatch.setattr(dispatch, 'agent_feedback_session_cleanup_service', cleanup)
    monkeypatch.setattr(dispatch.agent_feedback_prerequisite_service, 'inspect_feedback_prerequisites',
                        lambda **kw: _feedback_prerequisites())
    monkeypatch.setattr(dispatch, 'agent_context_read_service', SimpleNamespace(
        get_symbol_day_context=lambda **kw: {'items': [source(s) for s in kw['symbols']]}))
    return engine, store, cleanup


@pytest.mark.parametrize('role', ['eod-summarizer', 'technical-summarizer', 'fundamental-summarizer'])
@pytest.mark.parametrize('fault', [None, 'wrong_date', 'timeout'])
def test_market_summary_stays_market_scoped_and_never_uses_gateway(monkeypatch, isolated_dispatch, role, fault):
    engine, store, cleanup = isolated_dispatch
    monkeypatch.setattr(dispatch.settings, 'krx_daily_codex_enabled', True)
    run = SimpleNamespace(id=12, trade_date=DAY)
    monkeypatch.setattr(dispatch, 'session_scope', lambda: nullcontext(SimpleNamespace(get=lambda *a: run)))
    payload = {'role': role, 'trade_date': DAY.isoformat(), 'market': 'KRX', 'account_id': 'excluded-secret'}
    monkeypatch.setattr(dispatch.agent_payload_builder, 'build_payloads', lambda **kw: {role: payload})
    sent = []

    def send(prompt, **options):
        sent.append(prompt)
        if fault == 'timeout':
            raise runner.AgentError('codex_timeout')
        output = answer('005930')['items'][0]['feedback']
        output.pop('symbol')
        output['role'] = role
        if fault == 'wrong_date':
            output['market_date'] = '2026-12-13'
        return output, {}

    def observed(prompt, **options):
        assert options['expected_model'] == runner.ANALYST_MODEL and not options.get('schema')
        return *send(prompt, **options), {}

    monkeypatch.setattr(runner, 'execute_observed', observed)
    monkeypatch.setattr(runner, 'execute', send if role == ROLE else Mock(side_effect=AssertionError('unverified')))
    result = engine.dispatch_for_eod_run(eod_run_id=12, roles=[role])
    assert not cleanup.targets and not cleanup.deferred_batches and not engine._get_client.called
    assert len(sent) == 1 and 'excluded-secret' not in sent[0] and DAY.isoformat() in sent[0]
    if fault:
        assert result['summary']['failed'] == 1 and not store.submitted
    else:
        assert result['summary']['completed'] == 1
        row, = store.submitted
        assert row['symbol'] == '__MARKET__' and row['feedback']['role'] == role
        assert row['summary']['request_provenance']['runtime_contract']['provider'] == 'codex_cli'
        assert 'session_key' not in row['context']


def test_direct_symbol_dispatch_uses_separate_codex_profiles_without_a_retry_parent(monkeypatch, isolated_dispatch):
    engine, store, cleanup = isolated_dispatch
    monkeypatch.setattr(dispatch.settings, 'krx_daily_codex_enabled', True)
    monkeypatch.setattr(runner, 'execute', lambda *a, **kw: (answer('005930'), {}))
    other = answer('005930')
    other['items'][0]['feedback']['role'] = 'fundamental-summarizer'
    monkeypatch.setattr(runner, 'execute_observed', lambda *a, **kw: (other, {}, {}))
    roles = [ROLE, 'fundamental-summarizer']
    with _patch_feedback_eligibility('005930'):
        result = engine.dispatch_for_symbols(market_date=DAY, symbols=['005930'], roles=roles, reuse_existing=False)
    assert result['summary']['completed'] == 2
    assert not cleanup.targets and not cleanup.deferred_batches and not engine._get_client.called
    contracts = [row['summary']['decision_provenance']['runtime_contract'] for batch in store.bulk_calls for row in batch]
    assert {item['role'] for item in contracts if item['provider'] == 'codex_cli'} == set(roles)


@pytest.mark.parametrize('role', ['technical-summarizer', 'eod-summarizer', 'fundamental-summarizer'])
def test_child_publishes_fresh_cli_results_without_gateway_or_cleanup(monkeypatch, role, isolated_dispatch):
    engine, store, cleanup = isolated_dispatch
    calls = []

    def send(prompt, **options):
        [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
        assert 'request_run_id' not in item
        assert (options.get('schema') is not None) == (role in ('technical-summarizer', ROLE))
        if role == ROLE:
            fields = options['schema']['properties']['items']['items']['properties']['feedback']['properties']
            view = fields['details']['properties']['house_view']
            assert view['properties']['data_grade']['enum'] == ['A', 'B', 'C', 'D']
            assert 'blocking_gaps' in prompt and 'relevance_note' in prompt
        assert options['effort'] == {'eod-summarizer': 'low', 'technical-summarizer': 'high',
                                     'fundamental-summarizer': 'medium'}[role]
        calls.append(item['symbol'])
        response = answer(item['symbol'])
        response['items'][0]['feedback']['role'] = role
        return response, {'input_tokens': 31, 'output_tokens': 7}

    def observed(prompt, **options):
        assert role != ROLE and options['expected_model'] == 'openai/gpt-6.3-astra'
        assert options['binary'] == dispatch.settings.krx_codex_decider_binary
        return *send(prompt, **options), {'provider': 'openai', 'model': 'gpt-6.3-astra'}

    monkeypatch.setattr(runner, 'execute_observed', observed)
    monkeypatch.setattr(runner, 'execute', send if role == ROLE else Mock(side_effect=AssertionError('unverified')))
    with _patch_feedback_eligibility('005930', '000660'):
        result = engine.dispatch_for_symbols(market_date=DAY, symbols=['005930', '000660'], roles=[role],
                                             reuse_existing=False, request_run_id='test-child',
                                             parent_run_id='test-parent', daily_codex=DailyCodex(role))
    assert result['summary']['completed'] == 2
    assert sorted(calls) == ['000660', '005930']
    assert not cleanup.targets and not cleanup.deferred_batches and not engine._get_client.called
    published = [row for batch in store.bulk_calls for row in batch]
    assert len(published) == 2
    for row in published:
        meta = row['summary']
        assert meta['model'] == ('codex-cli/default' if role == ROLE else 'openai/gpt-6.3-astra')
        assert meta['session_key'] is None
        assert meta['request_run_id'] == 'test-child' and meta['batch_symbols'] == [row['symbol']]
        assert meta['response_correlation']['attribution_status'] == 'matched'
        assert meta['raw_response']['usage']['input_tokens'] == 31
        assert meta['decision_provenance']['model_identity'] is None
        runtime = meta['decision_provenance']['runtime_contract']
        if role != ROLE:
            assert runtime['verified'] and runtime['reasoning_effort'] == (
                'high' if role == 'technical-summarizer' else 'medium')
        else:
            assert 'verified' not in runtime and 'reasoning_effort' not in runtime
        assert runtime['role'] == role and runtime['provider'] == 'codex_cli' and runtime['profile_sha256']
        assert meta['decision_provenance']['prompt_sha256'].startswith('sha256:')
        assert row['feedback']['response_contract_valid'] is True


def test_cli_rejects_cross_role_or_session_and_ambiguous_inputs(monkeypatch):
    send = Mock()
    monkeypatch.setattr(runner, 'execute', send)
    client = DailyCodex(ROLE)
    item = source('005930')
    for spec, items in [(SPEC, [item, item]), (SPEC, [dict(item, market_date='2026-12-11')]),
                        (SPEC, [dict(item, currency='USD')]), (next(s for s in dispatch.DISPATCH_SPECS if s.role != ROLE), [item])]:
        with pytest.raises(dispatch.AgentDispatchTerminalError):
            client.dispatch_batch(spec=spec, market_date=DAY, batch_items=items)
    assert not send.called


def test_throttle_stops_only_this_parent_and_bad_identity_is_never_published(monkeypatch):
    send = Mock(side_effect=[runner.AgentError('codex_rate_limited'), (answer('005930'), {})])
    monkeypatch.setattr(runner, 'execute', send)
    client = DailyCodex(ROLE)
    with pytest.raises(dispatch.AgentDispatchTerminalError, match='codex_rate_limited') as err:
        client.dispatch_batch(spec=SPEC, market_date=DAY, batch_items=[source('005930')])
    assert err.value.details['attempt_id'] and not err.value.details.get('shared_dispatch_outage')
    with pytest.raises(dispatch.AgentDispatchTerminalError, match='codex_dispatch_skipped') as stopped:
        client.dispatch_batch(spec=SPEC, market_date=DAY, batch_items=[source('000660')])
    assert 'attempt_id' not in stopped.value.details
    assert stopped.value.details['failure_kind'] == 'dispatch_skipped'
    assert stopped.value.details['stop_reason'] == 'codex_rate_limited'
    assert send.call_count == 1
    with pytest.raises(dispatch.AgentDispatchRetryableError, match='invalid_contract'):
        DailyCodex(ROLE).dispatch_batch(spec=SPEC, market_date=DAY, batch_items=[source('000660')])
    assert send.call_count == 2


def test_all_malformed_eod_answers_exhaust_one_parent_followup(monkeypatch):
    from app.agent_context import retry_service as retry
    from tests.test_feedback_retry_cycles import RecordingRunStateService, _role_state, _snapshot

    symbols = ('000050', '000660', '000100', '005930')
    service = retry.AgentFeedbackRetryService()
    send = Mock(side_effect=runner.InvalidOutput('answer_oversize'))
    monkeypatch.setattr(runner, 'execute', send)
    monkeypatch.setattr(retry, 'agent_context_feedback_run_state_service', RecordingRunStateService())
    monkeypatch.setattr(retry.agent_context_progress_service, 'get_feedback_progress', lambda **kw: {
        'request': {'expected_agents': [ROLE]}, 'summary': {'cycle_status': 'failed'},
    })
    attempts = []

    def snapshot(**kwargs):
        failed = tuple(s for s in symbols if s in attempts)
        state = _role_state(role=ROLE, symbols=symbols, failed=failed, retry_pending=symbols,
                            boundary_pending=tuple(s for s in symbols if s not in failed))
        return _snapshot(market_date=DAY.isoformat(), symbols=symbols, role_states={ROLE: state})

    def dispatch_chunk(*, daily_codex, symbols, **kwargs):
        for symbol in symbols:
            with pytest.raises(dispatch.AgentDispatchRetryableError, match='codex_invalid_output'):
                daily_codex.dispatch_batch(spec=SPEC, market_date=DAY, batch_items=[source(symbol)])
            attempts.append(symbol)
        return {'request': {'roles': [ROLE], 'symbols': symbols},
                'summary': {'status': 'failed', 'completed': 0, 'failed': len(symbols)}}

    monkeypatch.setattr(service, '_build_role_sequence_snapshot', snapshot)
    monkeypatch.setattr(retry.agent_feedback_orchestrator, 'dispatch_for_symbols', dispatch_chunk)
    monkeypatch.setattr(retry, 'load_agent_feedback_eligibility_records', lambda **kw: [
        dict(symbol=symbol, candidate_rank=i, candidate_score=100 - i, hard_blocked=False,
             cap_excluded=False, forced_inclusion_reasons=[]) for i, symbol in enumerate(symbols, 1)
    ])
    result = service._run_retry_cycles_admitted(
        config=retry.FeedbackRetryCycleConfig(
            market_date=DAY, roles=(ROLE,), symbols=symbols, role_symbol_scopes={ROLE: list(symbols)},
            daily_codex_enabled=True, max_cycles=3, outer_batch_size=2, reuse_existing=False,
        ),
        prerequisites=_feedback_prerequisites(), preloaded_eligible_symbols=symbols,
        effective_knowledge_cutoff_at=datetime(2026, 12, 14, 6, 30, tzinfo=UTC),
        knowledge_cutoff_source='market_close',
    )
    assert [cycle['mode'] for cycle in result['cycles']] == ['boundary_resume', 'retry_followup']
    assert attempts == list(symbols) * 2 and send.call_count == 2 * len(symbols)


def test_invalid_eod_answers_do_not_cancel_other_symbols_or_later_retries(monkeypatch):
    from app.agent_cli.runner import InvalidOutput

    send = Mock(side_effect=[InvalidOutput('answer_json'), InvalidOutput('answer_empty'),
                             InvalidOutput('answer_json'), (answer('005930'), {}), (answer('000050'), {})])
    monkeypatch.setattr(runner, 'execute', send)
    client = DailyCodex(ROLE)
    for symbol in ('000050', '000660', '000100'):
        with pytest.raises(dispatch.AgentDispatchRetryableError, match='codex_invalid_output') as err:
            client.dispatch_batch(spec=SPEC, market_date=DAY, batch_items=[source(symbol)])
        assert err.value.details['output_failure'] in ('answer_json', 'answer_empty')
        assert err.value.details['attempt_id'] and err.value.details['retryable']
    for symbol in ('005930', '000050'):
        reply = client.dispatch_batch(spec=SPEC, market_date=DAY, batch_items=[source(symbol)])
        assert reply['decoded'] == answer(symbol)
    assert send.call_count == 5


@pytest.mark.parametrize('reason', ['event_stream', 'answer_missing', 'answer_io'])
def test_invalid_cli_evidence_still_stops_dispatch(monkeypatch, reason):
    send = Mock(side_effect=runner.InvalidOutput(reason))
    monkeypatch.setattr(runner, 'execute', send)
    client = DailyCodex(ROLE)
    for index in range(3):
        error = dispatch.AgentDispatchRetryableError if index < 2 else dispatch.AgentDispatchTerminalError
        with pytest.raises(error, match='codex_invalid_output') as err:
            client.dispatch_batch(spec=SPEC, market_date=DAY, batch_items=[source('005930')])
        assert err.value.details['output_failure'] == reason
    with pytest.raises(dispatch.AgentDispatchTerminalError, match='codex_dispatch_skipped'):
        client.dispatch_batch(spec=SPEC, market_date=DAY, batch_items=[source('000660')])
    assert send.call_count == 3


def test_bad_responses_bound_calls_but_skipped_symbols_can_recover_in_a_new_parent(monkeypatch):
    send = Mock(side_effect=[({}, {})] * 3 + [(answer('005930'), {})])
    monkeypatch.setattr(runner, 'execute', send)
    client = DailyCodex(ROLE)
    for index, symbol in enumerate(('000050', '000660', '000100')):
        error = dispatch.AgentDispatchRetryableError if index < 2 else dispatch.AgentDispatchTerminalError
        with pytest.raises(error, match='codex_invalid_contract'):
            client.dispatch_batch(spec=SPEC, market_date=DAY, batch_items=[source(symbol)])
    with pytest.raises(dispatch.AgentDispatchTerminalError, match='codex_dispatch_skipped') as stopped:
        client.dispatch_batch(spec=SPEC, market_date=DAY, batch_items=[source('005930')])
    assert stopped.value.details['failure_kind'] == 'dispatch_skipped'
    assert 'attempt_id' not in stopped.value.details
    assert send.call_count == 3
    result = DailyCodex(ROLE).dispatch_batch(spec=SPEC, market_date=DAY, batch_items=[source('005930')])
    assert result['decoded'] == answer('005930') and send.call_count == 4


@pytest.mark.parametrize(('roles', 'parent'), [([ROLE], None), ([ROLE, 'technical-summarizer'], 'parent')])
def test_daily_cli_requires_a_matching_child(roles, parent):
    with pytest.raises(ValueError, match='matching single-role child'):
        dispatch.AgentFeedbackOrchestrator().dispatch_for_symbols(
            market_date=DAY, symbols=['005930'], roles=roles, parent_run_id=parent,
            daily_codex=DailyCodex(ROLE),
        )


@pytest.mark.parametrize('role', ['short-term-decider', 'signal-decider'])
def test_decider_proves_identity_and_profile_before_publication(monkeypatch, role):
    from app.agent_context.model_identity import (
        apply_decider_model_identity_fence,
        expected_decider_model,
    )
    from app.core.settings import Settings

    from tests.test_agent_cli_contracts import SYMBOL, example

    active = Settings(krx_daily_codex_enabled=True)
    monkeypatch.setattr('app.agent_context.daily_codex.settings', active)
    expected = expected_decider_model(role, settings_obj=active)
    assert expected == 'openai/gpt-6.3-astra'
    spec = next(s for s in dispatch.DISPATCH_SPECS if s.role == role)
    provider, model = expected.split('/')
    observed = {'provider': provider, 'model': model, 'fingerprint': {'size': 123}}
    send = Mock(return_value=(example(role), {'input_tokens': 50}, observed))
    monkeypatch.setattr(runner, 'execute_observed', send)
    client = DailyCodex(role)
    result = client.dispatch_batch(spec=spec, market_date=DAY, batch_items=[source(SYMBOL)])
    assert send.call_args.kwargs['expected_model'] == expected
    assert send.call_args.kwargs['effort'] == 'ultra'
    assert send.call_args.kwargs['timeout'] == 295
    assert result['model_identity'] == result['request_provenance']['model_identity']
    assert result['response']['model'] == expected
    runtime = result['request_provenance']['runtime_contract']
    assert runtime['provider'] == 'codex_cli' and runtime['profile_sha256'] and runtime['verified']
    assert runtime['role'] == role
    assert runtime['reasoning_effort'] == send.call_args.kwargs['effort']
    checked = apply_decider_model_identity_fence(
        role=role, normalized_feedback={'response_contract_valid': True},
        model_identity=result['model_identity'], expected_model=expected, runtime_contract=runtime,
    )
    assert checked['model_identity']['verified'] and checked['response_contract_valid']
    assert checked['model_identity']['actual_identity_source'].startswith('codex_')
    assert not checked['model_identity']['actual_observed_from_response']
    observed['model'] = 'other'
    with pytest.raises(dispatch.AgentDispatchTerminalError, match='codex_model_identity_mismatch'):
        client.dispatch_batch(spec=spec, market_date=DAY, batch_items=[source(SYMBOL)])


@pytest.mark.parametrize('role', ['short-term-decider', 'signal-decider'])
def test_codex_model_pin_preserves_explicit_per_role_override_and_legacy_default(monkeypatch, role):
    from app.agent_context.model_identity import expected_decider_model
    from app.core.settings import Settings

    key = 'OPENCLAW_' + role.upper().replace('-', '_') + '_EXPECTED_MODEL'
    monkeypatch.delenv(key, raising=False)
    assert expected_decider_model(role, settings_obj=Settings(krx_daily_codex_enabled=False)) == 'openai/gpt-6.1-sol'
    monkeypatch.setenv(key, 'openai/explicit')
    assert expected_decider_model(role, settings_obj=Settings(krx_daily_codex_enabled=True)) == 'openai/explicit'
    monkeypatch.setenv(key, '')
    assert expected_decider_model(role, settings_obj=Settings(krx_daily_codex_enabled=True)) is None


def test_codex_concurrency_override_only_applies_to_deciders(monkeypatch):
    from app.core.settings import Settings

    monkeypatch.setattr(dispatch.settings, 'krx_codex_decider_parallel_subtasks', None)
    assert DailyCodex('signal-decider').parallelism(5) == 3
    assert DailyCodex('signal-decider').parallelism(1) == 1
    monkeypatch.setattr(dispatch.settings, 'krx_codex_decider_parallel_subtasks', 2)
    assert DailyCodex('signal-decider').parallelism(1) == 2
    assert DailyCodex('short-term-decider').parallelism(1) == 2
    assert DailyCodex('technical-summarizer').parallelism(1) == 1
    for invalid in (0, 4):
        with pytest.raises(ValueError):
            Settings(krx_codex_decider_parallel_subtasks=invalid)
