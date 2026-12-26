import json
from contextlib import nullcontext
from datetime import date

import pytest

from app.agent_cli.contracts import build_prompt
from app.agent_context import financial_context
from app.agent_context import orchestrator as core
from app.core.settings import settings
from app.db_models import SymbolIndustryProfile as Industry
from tests import test_cash_flow_review
from tests.test_cash_flow_review import KNOWN, RECEIPT, amount
from tests.test_valuation_fx_review import factors, series

statement_db = test_cash_flow_review.db
CUTOFF = '2026-12-24T00:00:00+00:00'
DAY = date(2026, 12, 23)
SYMBOL = '005930'
ROLES = ('short-term-decider', 'signal-decider')


@pytest.mark.parametrize('role', ROLES)
@pytest.mark.parametrize('compact', [False, True])
def test_deciders_use_financial_context_only_to_test_their_own_thesis(monkeypatch, role, compact):
    monkeypatch.setattr(settings, 'openclaw_agent_max_prompt_chars', 50000 if compact else 0)
    advice = {'authority': 'advisory_only', 'cash_flow': {'conversion': 0.6}}
    policy = {'financial_context': advice, 'execution_gate': {'status': 'failed'}}
    payload = {
        'symbol': SYMBOL,
        'market_date': DAY.isoformat(),
        'role': role,
        'agent_name': role,
        'symbol_day_context': {
            'symbol': SYMBOL,
            'market_date': DAY.isoformat(),
            'market': 'KRX',
        },
        'signal_decider_policy': policy,
        'noise': 'x' * 90000 if compact else '',
    }
    prompt = build_prompt(role, DAY, SYMBOL, payload)
    header, body = prompt.split('Assigned batch payload:\n')
    assert ('JSON example:' not in header) == compact
    assert 'signal_decider_policy.financial_context' in header
    assert 'Never use it alone or in combination to set an action' in header
    assert 'Missing evidence is neutral' in header
    assert ('tactical_risks' if role == 'short-term-decider' else 'decision_risks') in header
    assert json.loads(body)[0]['signal_decider_policy'] == policy


def candidate():
    return {
        'symbol': SYMBOL,
        'market_date': DAY.isoformat(),
        'company': {
            'symbol': SYMBOL,
            'market': 'KOSPI',
            'instrument_type': 'equity',
            'is_preferred_share': False,
        },
        'price_context': {'trade_date': DAY.isoformat(), 'close_price': 71000},
        'persisted_factor_rows': factors(),
        'macro_context': {'series': series()},
        'fundamentals': {
            'latest_snapshot': {
                'filing': {
                    'rcept_no': RECEIPT,
                    'receipt_date': '2026-11-16',
                    'captured_at': KNOWN.isoformat(),
                },
                'period': {
                    'business_year': 2026,
                    'report_code': '11014',
                    'period_end_month': 9,
                },
                'statement': {
                    'fs_div': 'CFS',
                    'currency': 'KRW',
                    'source_status': '000',
                },
            }
        },
    }


@pytest.fixture
def filing(monkeypatch, statement_db):
    db = statement_db
    Industry.__table__.create(db.get_bind())
    db.add(
        Industry(
            symbol=SYMBOL,
            business_line='machinery',
            effective_from=KNOWN.date(),
            line_source='test',
            created_at=KNOWN,
            updated_at=KNOWN,
            last_verified_at=KNOWN,
        )
    )
    income = amount('IS', 'OperatingIncomeLoss', 30, 120)
    income.account_id = 'dart_OperatingIncomeLoss'
    db.add_all(
        [
            income,
            amount('CF', 'InterestPaidClassifiedAsOperatingActivities', -20),
            amount('BS', 'ShorttermBorrowings', 800),
        ]
    )
    db.flush()
    monkeypatch.setattr(financial_context, 'session_scope', lambda **kwargs: nullcontext(db))
    return candidate()


def dispatch(monkeypatch, role, item, cutoff=CUTOFF):
    service = core.AgentFeedbackOrchestrator()
    policy = {'execution_gate': {'status': 'failed'}}
    monkeypatch.setattr(service, '_build_decider_policy_context', lambda **kw: policy)
    monkeypatch.setattr(service, '_build_upstream_feedback_bundle', lambda **kw: ({}, {}, []))
    monkeypatch.setattr(core.runtime_feedback_state_store, 'get_run', lambda *a, **kw: None)
    monkeypatch.setattr(core.signal_decider_market_context_builder, 'build', lambda **kw: {})
    monkeypatch.setattr(core.timesfm_forecast_service, 'build_for_symbols', lambda **kw: {})
    monkeypatch.setattr(core.monitor_learning, 'get_learning_context', lambda **kw: None)
    [payload] = service._prepare_role_dispatch_items(
        role=role,
        market_date=DAY,
        policy_context_as_of_date=DAY,
        request_run_id='test',
        symbol_context_items=[item],
        source_context_scope_symbols=[SYMBOL],
        eligibility_scope_symbols=[SYMBOL],
        fs_div='CFS',
        disclosures_limit=10,
        source_knowledge_cutoff_at=cutoff,
        upstream_summary_run_id=None,
        reuse_decisions={},
        previous_decision_context_decisions={},
        upstream_reuse_decisions={},
        all_failures=[],
        buffer_failure=lambda *a, **kw: pytest.fail('unexpected failure'),
    )
    assert policy == {'execution_gate': {'status': 'failed'}}
    return payload


@pytest.mark.parametrize('role', ROLES)
def test_all_four_lenses_travel_together_without_changing_gates_or_levels(monkeypatch, filing, role):
    request = dispatch(monkeypatch, role, filing)
    policy = request['signal_decider_policy']
    evidence = policy['financial_context']
    assert evidence['authority'] == 'advisory_only'
    assert evidence['cash_flow']['conversion'] == 0.6
    assert evidence['financing']['interest_basis'] == 'cash_interest_paid_proxy'
    assert evidence['financing']['coverage'] == 6
    assert evidence['financing']['stressed_coverage'] == 3
    assert evidence['valuation']['basis'] == 'trailing_d0_proxy'
    assert evidence['fx']['observation_date'] == '2026-12-18'
    assert evidence['fx']['net_usd'] is None
    assert 'snapshot_id' not in json.dumps(evidence)
    rendered = build_prompt(role, DAY, SYMBOL, request).split('Assigned batch payload:\n')[1]
    assert json.loads(rendered)[0]['signal_decider_policy']['financial_context'] == evidence
    baseline = dispatch(monkeypatch, role, filing, cutoff=None)
    assert {k: v for k, v in policy.items() if k != 'financial_context'} == baseline['signal_decider_policy']
    for name in ('decision_input_generation', 'durable_decision_input_generation'):
        assert request[name]['policy_context_fingerprint'] != baseline[name]['policy_context_fingerprint']
    for key in (
        'decision_input_quality_context',
        'signal_envelopes',
        'market_regime_context',
        'symbol_day_context',
    ):
        assert request.get(key) == baseline.get(key)


@pytest.mark.parametrize('cutoff', [None, 'invalid', '2026-12-23T17:00:00', '2026-12-23T05:00:00+00:00'])
def test_no_context_without_a_valid_post_close_boundary(cutoff):
    assert (
        financial_context.build_financial_contexts(
            [candidate()],
            market_date=DAY,
            knowledge_cutoff_at=cutoff,
        )
        == {}
    )


@pytest.mark.parametrize('field,value', [('fs_div', 'OFS'), ('currency', 'USD')])
def test_mismatched_statement_does_not_suppress_independent_evidence(filing, field, value):
    filing['fundamentals']['latest_snapshot']['statement'][field] = value
    [advice] = financial_context.build_financial_contexts(
        [filing],
        market_date=DAY,
        knowledge_cutoff_at=CUTOFF,
    ).values()
    assert set(advice) == {'authority', 'schema_version', 'fx', 'valuation'}


def test_missing_or_late_data_is_neutral_and_never_crosses_symbols(monkeypatch):
    def unavailable(**kwargs):
        raise TimeoutError

    monkeypatch.setattr(financial_context, 'session_scope', unavailable)
    first, second = candidate(), candidate()
    second['symbol'] = second['company']['symbol'] = '000660'
    second['persisted_factor_rows']['beta']['captured_at'] = CUTOFF
    second['macro_context']['series'][0]['freshness']['fetched_at'] = CUTOFF
    result = financial_context.build_financial_contexts(
        [first, second], market_date=DAY, knowledge_cutoff_at=CUTOFF
    )
    assert set(result) == {SYMBOL}
    assert set(result[SYMBOL]) == {'authority', 'schema_version', 'fx', 'valuation'}


def test_optional_evidence_cannot_push_a_valid_request_over_budget(monkeypatch):
    role = 'signal-decider'
    policy = {'execution_gate': {'status': 'failed'}}
    payload = {
        'role': role,
        'symbol': SYMBOL,
        'market_date': DAY.isoformat(),
        'symbol_day_context': {
            'symbol': SYMBOL,
            'market_date': DAY.isoformat(),
            'market': 'KRX',
        },
        'signal_decider_policy': policy,
        'noise': 'x' * 90000,
    }
    monkeypatch.setattr(settings, 'openclaw_agent_max_prompt_chars', 50000)
    baseline = build_prompt(role, DAY, SYMBOL, payload)
    monkeypatch.setattr(settings, 'openclaw_agent_max_prompt_chars', len(baseline) + 250)
    extra = {
        'financial_context': {
            'authority': 'advisory_only',
            'cash_flow': {'conversion': 0.6},
        }
    }
    payload['signal_decider_policy'] = policy | extra
    prompt = build_prompt(role, DAY, SYMBOL, payload)
    assert 'financial_context' not in prompt
    assert json.loads(prompt.split('Assigned batch payload:\n')[1])[0]['signal_decider_policy'] == policy
    assert payload['signal_decider_policy'] == policy | extra


def test_compression_keeps_source_values_and_does_not_rewrite_the_policy():
    from app.agent_context.orchestrator_helpers import compressed_batch_item_for_prompt

    fields = {f'detail_{i}': i for i in range(60)}
    policy = {'financial_context': {'authority': 'advisory_only'}, 'risk': fields}
    request = {'symbol': SYMBOL, 'role': 'signal-decider', 'signal_decider_policy': policy, **fields}
    rendered = compressed_batch_item_for_prompt(request)
    summary = rendered['compressed_remaining_fields']
    assert 'keys' not in summary
    assert summary['numeric_fields']['detail_59'] == 59
    assert rendered['signal_decider_policy'] == policy
    assert (
        'keys'
        in compressed_batch_item_for_prompt({**request, 'role': 'technical-summarizer'})[
            'compressed_remaining_fields'
        ]
    )


@pytest.mark.parametrize(
    'key,value', [('symbol', '000660'), ('is_preferred_share', True), ('instrument_type', 'etf')]
)
def test_advice_requires_a_matching_ordinary_share(key, value):
    item = candidate()
    item['company'][key] = value
    assert not financial_context.build_financial_contexts([item], market_date=DAY, knowledge_cutoff_at=CUTOFF)
