from copy import deepcopy
from datetime import date, datetime, timedelta, timezone

import pytest

from app.analytics.expected_net_edge import fit_outcome_model
from app.analytics import expected_net_edge_context as context_module
from app.agent_context import orchestrator as orchestrator_module
from app.agent_context.orchestrator import AgentFeedbackOrchestrator
from app.agent_context.orchestrator_helpers import (
    compressed_batch_item_for_prompt,
    trim_batch_item_for_prompt,
    with_decider_advisory_planning,
)
from app.core.settings import settings
from app.market.session import KRX_EXCHANGE_CALENDAR
from app.analytics.expected_net_edge_context import (
    build_stored_feature_panel,
    get_expected_net_edge_context,
    load_stored_feature_row,
    publish_expected_net_edge_artifact,
)
from app.analytics.expected_net_edge_features import FEATURE_NAMES, FEATURE_VERSION
from app.side_agents.store import SideAgentStore


SOURCE_DATE = date(2026, 11, 30)
PUBLISHED = datetime(2026, 11, 28, 3, tzinfo=timezone.utc)
AS_OF = datetime(2026, 11, 30, 8, tzinfo=timezone.utc)


def model(role='signal-decider'):
    first = date(2026, 10, 1)
    rows = [
        {'symbol': f'{index % 4:06}', 'source_date': (first + timedelta(days=index)).isoformat(),
         'label_end_date': (first + timedelta(days=index + 3)).isoformat(),
         'gross_return_pct': 2.0, 'features': {name: 0.0 for name in FEATURE_NAMES}}
        for index in range(40)
    ]
    fitted = fit_outcome_model(rows, role=role, horizon=3 if role == 'signal-decider' else 1,
                               training_cutoff=date(2026, 11, 25))
    fitted['validation'] = {'status': 'supported_chronological_evidence'}
    return fitted


def payload():
    return {'symbol': '005930', 'symbol_day_context': {
        'market': 'KOSPI', 'price_context': {'trade_date': SOURCE_DATE.isoformat(), 'close_price': 10000},
    }}


def loaded_feature(**kwargs):
    return {'status': 'available', 'feature_version': FEATURE_VERSION,
            'source_date': SOURCE_DATE.isoformat(), 'features': {name: 0.0 for name in FEATURE_NAMES}}


def publish(tmp_path, role='signal-decider'):
    store = SideAgentStore(tmp_path)
    artifact = publish_expected_net_edge_artifact(
        {role: model(role)}, published_at=PUBLISHED, expires_at=PUBLISHED + timedelta(days=7), store=store,
    )
    return store, artifact


def test_missing_artifact_is_neutral_and_never_reads_market_data(tmp_path):
    def forbidden(**kwargs):
        raise AssertionError('missing model must not query prices')
    assert get_expected_net_edge_context(payload(), role='signal-decider', market_date=SOURCE_DATE,
                                         as_of=AS_OF, store=SideAgentStore(tmp_path), feature_loader=forbidden) is None
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
def test_valid_published_model_supplies_cost_aware_advice_without_orders(tmp_path, monkeypatch, role):
    monkeypatch.setattr(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', 50.0)
    store, artifact = publish(tmp_path, role)
    before = deepcopy(artifact)
    context = get_expected_net_edge_context(payload(), role=role, market_date=SOURCE_DATE,
                                            as_of=AS_OF, store=store, feature_loader=loaded_feature)
    assert context['selection'] == 'select'
    assert context['expected_net_return_pct'] == pytest.approx(1.495)
    assert context['stress_net_return_pct'] == pytest.approx(1.192)
    assert context['execution_authority'] is False
    assert context['authority'] == 'advisory_only'
    assert context['role'] == role
    assert context['artifact_sha256'] == artifact['content_sha256']
    assert context['cost_basis'] == {
        'kind': 'fixed_research_allowances',
        'base_round_trip_bps': 50.0,
        'stress_round_trip_bps': 80.0,
        'configured_non_spread_round_trip_bps': 50.0,
        'full_execution_cost_measured': False,
        'spread': 'unknown',
        'slippage': 'unknown',
    }
    assert artifact == before


@pytest.mark.parametrize('configured_cost', [75.0, 100.0, float('nan'), float('inf'), float('-inf')])
def test_unvalidated_configured_cost_is_neutral_before_any_market_read(tmp_path, monkeypatch, configured_cost):
    store, _ = publish(tmp_path)
    monkeypatch.setattr(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', configured_cost)
    calls = []
    def forbidden(**kwargs):
        calls.append(kwargs)
        raise AssertionError('a cost-scope mismatch must not query prices')
    assert get_expected_net_edge_context(payload(), role='signal-decider', market_date=SOURCE_DATE,
                                         as_of=AS_OF, store=store, feature_loader=forbidden) is None
    assert calls == []


def test_future_artifact_is_neutral_before_any_market_read(tmp_path):
    store, _ = publish(tmp_path)
    def forbidden(**kwargs):
        raise AssertionError('future model must not query prices')
    assert get_expected_net_edge_context(payload(), role='signal-decider', market_date=SOURCE_DATE,
                                         as_of=PUBLISHED - timedelta(microseconds=1), store=store, feature_loader=forbidden) is None


def decider_payload(role):
    return AgentFeedbackOrchestrator._build_signal_decider_payload(
        item={'symbol': '005930', 'market_date': SOURCE_DATE.isoformat(),
              **payload()['symbol_day_context']},
        market_date=SOURCE_DATE, request_run_id='expected-edge-context-test', market_context={},
        upstream_summaries={}, upstream_traceability={}, signal_decider_policy={}, agent_name=role,
        source_knowledge_cutoff_at=AS_OF.isoformat(),
    )


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
@pytest.mark.parametrize('render', [lambda item: item, trim_batch_item_for_prompt, compressed_batch_item_for_prompt])
def test_both_daily_decider_payloads_preserve_exact_prediction_through_prompt_transport(tmp_path, monkeypatch, role, render):
    store, _ = publish(tmp_path, role)
    monkeypatch.setattr(settings, 'side_agents_output_dir', str(store.root))
    monkeypatch.setattr(context_module, 'load_stored_feature_row', loaded_feature)

    request = decider_payload(role)

    context = request['signal_decider_policy']['expected_net_edge']
    assert context['role'] == role
    assert context['selection'] == 'select'
    assert context['execution_authority'] is False
    assert render(request)['signal_decider_policy']['expected_net_edge'] == context
    assert request['decision_support_constraints']['allow_execution_logic'] is False


@pytest.mark.parametrize('failure', ['expired', 'corrupt_hash', 'oversized', 'read_error', 'future_model', 'unsupported_market', 'unsupported_validation'])
def test_unusable_artifact_or_scope_is_neutral_before_any_market_read(tmp_path, monkeypatch, failure):
    store, artifact = publish(tmp_path)
    request = payload()
    cutoff = AS_OF
    source_date = SOURCE_DATE
    if failure == 'expired':
        cutoff = PUBLISHED + timedelta(days=8)
    elif failure == 'corrupt_hash':
        artifact['models']['signal-decider']['return_coef'][0] = 99
        store.write_result(context_module.CATEGORY, context_module.UNIT, artifact)
    elif failure == 'oversized':
        store.result_path(context_module.CATEGORY, context_module.UNIT).write_text('x' * (context_module.MAX_ARTIFACT_BYTES + 1))
    elif failure == 'read_error':
        monkeypatch.setattr(store, 'load_result', lambda *args: (_ for _ in ()).throw(OSError('unreadable')))
    elif failure == 'future_model':
        source_date = date(2026, 11, 24)
        request['symbol_day_context']['price_context']['trade_date'] = source_date.isoformat()
    elif failure == 'unsupported_market':
        request['symbol_day_context']['market'] = 'NASDAQ'
    else:
        unpublished = model()
        unpublished['validation'] = {'status': 'not_evaluated'}
        publish_expected_net_edge_artifact({'signal-decider': unpublished}, published_at=PUBLISHED,
                                           expires_at=PUBLISHED + timedelta(days=7), store=store)
    def forbidden(**kwargs):
        raise AssertionError('unusable context must not query prices')
    assert get_expected_net_edge_context(request, role='signal-decider', market_date=source_date,
                                         as_of=cutoff, store=store, feature_loader=forbidden) is None


@pytest.mark.parametrize('mutation', [
    'execution', 'role', 'horizon', 'nan', 'boolean', 'future_training', 'stale_training', 'calibration',
])
def test_publisher_rejects_unsafe_or_malformed_model_without_writing(tmp_path, mutation):
    fitted = model()
    if mutation == 'execution':
        fitted['execution_authority'] = True
    elif mutation == 'role':
        fitted['role'] = 'short-term-decider'
    elif mutation == 'horizon':
        fitted['horizon'] = 1
    elif mutation == 'nan':
        fitted['return_coef'][0] = float('nan')
    elif mutation == 'boolean':
        fitted['return_coef'][0] = True
    elif mutation == 'future_training':
        fitted['training_cutoff'] = '2026-12-01'
    elif mutation == 'stale_training':
        fitted['training_cutoff'] = '2026-09-01'
    else:
        fitted['calibration_status'] = 'unbounded unsupported metadata'
    with pytest.raises(ValueError):
        publish_expected_net_edge_artifact({'signal-decider': fitted}, published_at=PUBLISHED,
                                           expires_at=PUBLISHED + timedelta(days=7), store=SideAgentStore(tmp_path))
    assert not list(tmp_path.iterdir())


def test_publisher_bounds_the_actual_indented_store_representation(tmp_path):
    fitted = model()
    fitted['validation']['notes'] = ['x'] * 15000
    with pytest.raises(ValueError, match='bound'):
        publish_expected_net_edge_artifact({'signal-decider': fitted}, published_at=PUBLISHED,
                                           expires_at=PUBLISHED + timedelta(days=7), store=SideAgentStore(tmp_path))
    assert not list(tmp_path.iterdir())


def test_store_failure_never_changes_the_original_decider_request(tmp_path, monkeypatch):
    store, _ = publish(tmp_path)
    monkeypatch.setattr(settings, 'side_agents_output_dir', str(store.root))
    def unavailable(**kwargs):
        raise RuntimeError('optional price read unavailable')
    monkeypatch.setattr(context_module, 'load_stored_feature_row', unavailable)
    request = decider_payload('signal-decider')
    assert 'expected_net_edge' not in request['signal_decider_policy']
    assert request['decision_support_constraints']['allow_execution_logic'] is False


def test_callers_cannot_supply_an_unverified_prediction_when_the_store_is_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(settings, 'side_agents_output_dir', str(tmp_path))
    supplied = {'expected_net_edge': {'selection': 'select', 'execution_authority': True}, 'custom_policy': 'preserved'}
    request = AgentFeedbackOrchestrator._build_signal_decider_payload(
        item={'symbol': '005930', **payload()['symbol_day_context']}, market_date=SOURCE_DATE,
        request_run_id='unverified-edge-test', market_context={}, upstream_summaries={},
        upstream_traceability={}, signal_decider_policy=supplied,
        source_knowledge_cutoff_at=AS_OF.isoformat(),
    )
    assert 'expected_net_edge' not in request['signal_decider_policy']
    assert request['signal_decider_policy']['custom_policy'] == 'preserved'
    assert supplied['expected_net_edge']['execution_authority'] is True


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
def test_published_prediction_changes_normal_and_durable_input_fingerprints(tmp_path, monkeypatch, role):
    store, _ = publish(tmp_path, role)
    monkeypatch.setattr(settings, 'side_agents_output_dir', str(store.root))
    monkeypatch.setattr(context_module, 'load_stored_feature_row', loaded_feature)
    before = decider_payload(role)
    updated = model(role)
    updated['return_coef'][0] = 3.0
    publish_expected_net_edge_artifact({role: updated}, published_at=PUBLISHED,
                                       expires_at=PUBLISHED + timedelta(days=7), store=store)
    after = decider_payload(role)
    assert before['signal_decider_policy']['expected_net_edge'] != after['signal_decider_policy']['expected_net_edge']
    for key in ('decision_input_generation', 'durable_decision_input_generation'):
        assert before[key]['fingerprint'] != after[key]['fingerprint']
        assert before[key]['policy_context_fingerprint'] != after[key]['policy_context_fingerprint']
        assert before[key]['source_context_fingerprint'] == after[key]['source_context_fingerprint']


@pytest.mark.parametrize('role', ['signal-decider', 'short-term-decider'])
@pytest.mark.parametrize('durable', [False, True])
@pytest.mark.parametrize('with_prediction', [False, True])
def test_revalidation_freezes_dispatched_predictions_and_preserves_legacy_absence(
    tmp_path, monkeypatch, role, durable, with_prediction,
):
    if with_prediction:
        store, _ = publish(tmp_path, role)
    else:
        store = SideAgentStore(tmp_path)
    monkeypatch.setattr(settings, 'side_agents_output_dir', str(store.root))
    monkeypatch.setattr(context_module, 'load_stored_feature_row', loaded_feature)
    request = decider_payload(role)
    assert ('expected_net_edge' in request['signal_decider_policy']) is with_prediction
    service = AgentFeedbackOrchestrator()
    monkeypatch.setattr(
        orchestrator_module.agent_context_read_service, 'get_symbol_day_context',
        lambda **kwargs: {'items': [{'symbol': '005930', 'market_date': SOURCE_DATE.isoformat(),
                                    **payload()['symbol_day_context']}]},
    )
    monkeypatch.setattr(
        orchestrator_module, '_split_requested_symbols_by_agent_feedback_eligibility_with_diagnostics',
        lambda **kwargs: (['005930'], [], {'records_by_symbol': {}}),
    )
    monkeypatch.setattr(orchestrator_module.runtime_feedback_state_store, 'get_run', lambda *args, **kwargs: None)
    monkeypatch.setattr(orchestrator_module.agent_context_reuse_service, 'build_latest_decisions', lambda **kwargs: {})
    monkeypatch.setattr(service, '_build_decider_policy_context', lambda **kwargs: with_decider_advisory_planning({}))
    monkeypatch.setattr(orchestrator_module, 'UPSTREAM_SUMMARY_ROLES', ())
    def forbidden(*args, **kwargs):
        raise AssertionError('revalidation must not reread or infer optional context')
    monkeypatch.setattr(context_module, 'get_expected_net_edge_context', forbidden)

    assert service._revalidate_decider_dispatch_inputs(
        market_date=SOURCE_DATE, request_run_id='expected-edge-context-test', source_items=[request],
        source_context_scope_symbols=['005930'], eligibility_scope_symbols=['005930'],
        fs_div='CFS', disclosures_limit=5, revalidate_market_context=False,
        durable_source_generation=durable, source_knowledge_cutoff_at=AS_OF.isoformat(),
    ) == {}


def history(source_date=SOURCE_DATE):
    sessions = [stamp.date() for stamp in KRX_EXCHANGE_CALENDAR.sessions_in_range(
        (source_date - timedelta(days=60)).isoformat(), source_date.isoformat(),
    )][-22:]
    rows = [
        {'symbol': f'{symbol:06}', 'trade_date': day, 'open_price': 10000 + index * 100 - 20,
         'high_price': 10000 + index * 100 + 50, 'low_price': 10000 + index * 100 - 50,
         'close_price': 10000 + index * 100, 'volume': 1000000, 'source': 'pykrx'}
        for symbol in range(500) for index, day in enumerate(sessions)
    ]
    return rows, sessions


def test_market_and_stock_prefix_share_exact_sessions_without_synthetic_sources():
    rows, sessions = history()
    panel = build_stored_feature_panel(rows, source_date=SOURCE_DATE, sessions=sessions)
    assert len(panel['market_history']) == 20
    assert len(panel['stock_history']['000001']) == 21
    assert panel['market_history'][-1]['market_ret1_pct'] == pytest.approx(0.8333333333333334)
    assert panel['market_history'][-1]['market_breadth_up'] == 1
    synthetic = [{**row, 'source': 'pykrx_carry_forward_2026_07_28'} if row['symbol'] == '000001' else row for row in rows]
    with pytest.raises(ValueError, match='market'):
        build_stored_feature_panel(synthetic, source_date=SOURCE_DATE, sessions=sessions)


def test_market_row_requires_the_exact_previous_exchange_session():
    rows, sessions = history()
    missing_previous = [row for row in rows if row['trade_date'] != sessions[-2]]
    with pytest.raises(ValueError, match='market'):
        build_stored_feature_panel(missing_previous, source_date=SOURCE_DATE, sessions=sessions)


def test_market_cache_is_shared_and_retries_an_optional_failure_once_not_per_symbol(monkeypatch):
    source = date(2026, 11, 25)
    calls = []
    def unavailable(*args):
        calls.append(args)
        raise OSError('db unavailable')
    monkeypatch.setattr(context_module, '_read_stored_rows', unavailable)
    for symbol in ('000001', '000002'):
        with pytest.raises((OSError, ValueError)):
            load_stored_feature_row(symbol=symbol, market_date=source, as_of=AS_OF)
    assert len(calls) == 1


def test_market_cache_reuses_one_prefix_and_changed_payload_price_is_neutral(monkeypatch):
    rows, sessions = history()
    calls = []
    def stored(*args):
        calls.append(args)
        return rows, sessions
    monkeypatch.setattr(context_module, '_PANEL_CACHE', context_module.OrderedDict())
    monkeypatch.setattr(context_module, '_read_stored_rows', stored)
    for symbol in ('000001', '000002'):
        feature = load_stored_feature_row(symbol=symbol, market_date=SOURCE_DATE, as_of=AS_OF,
                                          expected_source_close=12100)
        assert feature['status'] == 'available'
    changed = load_stored_feature_row(symbol='000001', market_date=SOURCE_DATE, as_of=AS_OF,
                                      expected_source_close=14000)
    assert changed['status'] == 'unavailable'
    assert len(calls) == 1


def test_adapter_accepts_new_alphanumeric_krx_identity_and_excludes_nonfinal_quotes():
    rows, sessions = history()
    rows.extend({**row, 'symbol': '0123B0'} for row in list(rows) if row['symbol'] == '000001')
    panel = build_stored_feature_panel(rows, source_date=SOURCE_DATE, sessions=sessions)
    assert '0123B0' in panel['stock_history']
    nonfinal = [{**row, 'source': 'kis_quote_valuation'} if row['symbol'] == '0123B0' else row for row in rows]
    assert '0123B0' not in build_stored_feature_panel(nonfinal, source_date=SOURCE_DATE, sessions=sessions)['stock_history']
