"""The analyst CLI consumes stored evidence and never submits feedback."""

import json
from datetime import date

import pytest

from app.agent_cli.contracts import ROLES, build_prompt, validate_output
from app.core.settings import settings


DAY = date(2026, 12, 14)
SYMBOL = '0017J0'
TECH = 'technical-summarizer'


def context():
    return {
        'symbol': SYMBOL, 'market_date': DAY.isoformat(), 'company': {'market': 'KOSDAQ'},
        'scores': {'unified_value': {'score': None}, 'momentum': {'score': 0}},
        'decider_data_quality_context': {'blocks': {'factor_score_coverage': {'required_scores': {
            'unified_value': {'score_available': False, 'components_used': 1, 'components_possible': 3},
            'momentum': {'score_available': True, 'components_used': 2, 'components_possible': 2},
        }}}},
        'decision_input_quality_context': {'final_judgment': {'hard_blocks': ['gate']}},
    }


def test_technical_prompt_keeps_evidence_without_routing_or_replay_metadata():
    data = context()
    data.update(
        session_key='private1', dispatch_id='private2', signal_decider_trace={'trace': 'private3'},
        pre_decider_warning_resolution={'note': 'private4'},
        news=[{'account_reference': 'private5', 'KIS_APP_KEY': 'private6', 'access_token': 'private7'}],
    )
    prompt = build_prompt(TECH, DAY, SYMBOL, data)
    assert 'private' not in prompt
    assert 'Role: technical-summarizer' in prompt
    [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
    assert item['factor_availability'] == data['decider_data_quality_context']['blocks']['factor_score_coverage']['required_scores']
    assert item['scores']['unified_value']['score'] is None
    assert item['scores']['momentum']['score'] == 0
    assert item['decision_input_quality_context'] == data['decision_input_quality_context']
    assert data['session_key'] == 'private1'


def example(role):
    prompt = build_prompt(role, DAY, SYMBOL, context())
    output = json.loads(prompt.split('JSON example:\n')[1].split('\n\nMarket date:')[0])
    assert output['items'][0]['feedback']['symbol'] == SYMBOL
    assert output['items'][0]['feedback']['market_date'] == DAY.isoformat()
    return output


@pytest.mark.parametrize('role', ROLES)
def test_single_feedback_contract_matches_each_core_role(role):
    output = example(role)
    feedback = validate_output(role, DAY, SYMBOL, output)
    assert feedback['response_contract_valid'] and feedback['role'] == role
    assert (feedback['symbol'], feedback['market_date']) == (SYMBOL, DAY.isoformat())


@pytest.mark.parametrize(('role', 'sessions'), [('short-term-decider', 3), ('signal-decider', 5)])
def test_krx_wait_example_has_an_evaluable_lane_horizon(role, sessions):
    from types import SimpleNamespace

    from app.orders.entry_expectancy_observations import holding_horizon_sessions

    feedback = example(role)['items'][0]['feedback']
    snapshot = SimpleNamespace(agent_name=role, response_payload=feedback)
    assert holding_horizon_sessions(snapshot) == sessions


def test_eod_prompt_and_schema_agree_on_the_readiness_contract():
    from app.agent_cli.runner import output_schema

    role = 'eod-summarizer'
    output = example(role)
    fields = output_schema(role)['properties']['items']['items']['properties']['feedback']['properties']
    details = output['items'][0]['feedback']['details']
    view = fields['details']['properties']['house_view']
    assert set(details) == set(fields['details']['required'])
    assert set(details['house_view']) == set(view['required'])
    assert details['house_view']['data_grade'] in view['properties']['data_grade']['enum']
    for grade in view['properties']['data_grade']['enum']:
        details['house_view']['data_grade'] = grade
        assert validate_output(role, DAY, SYMBOL, output)['response_contract_valid']


def test_compressed_decider_input_preserves_full_evidence(monkeypatch):
    monkeypatch.setattr(settings, 'openclaw_agent_max_prompt_chars', 35000)
    data = context()
    data.update(
        role='signal-decider', agent_name='signal-decider',
        symbol_day_context={'symbol': SYMBOL, 'market_date': DAY.isoformat(), 'market': 'KRX'},
        forecast_evidence={'timesfm3': {'quantiles': list(range(25))}},
        noise='x' * 90000,
    )
    data['decision_input_quality_context']['final_judgment']['hard_blocks'] = [f'gate{i}' for i in range(15)]
    prompt = build_prompt('signal-decider', DAY, SYMBOL, data)
    assert len(prompt) <= 35000
    [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
    assert item['factor_availability']['unified_value']['score_available'] is False
    assert item['decision_input_quality_context'] == data['decision_input_quality_context']
    assert item['forecast_evidence'] == data['forecast_evidence']
    data['forecast_evidence']['timesfm3']['quantiles'] = list(range(20000))
    with pytest.raises(ValueError, match='Invalid or oversized KRX context'):
        build_prompt('signal-decider', DAY, SYMBOL, data)


@pytest.mark.parametrize('changes', [
    {'role': 'signal-decider'}, {'agent_name': 'eod-summarizer'},
    {'symbol': '005930'}, {'market_date': '2026-12-15'},
    {'company': {}}, {'company': {'market': 'NASDAQ'}}, {'currency': 'USD'},
    {'symbol_day_context': {'symbol': '005930'}}, {'symbol_day_context': {'market': 'NYSE'}},
])
def test_rejects_foreign_or_mismatched_evidence(changes):
    with pytest.raises(ValueError, match='Invalid or oversized KRX context'):
        build_prompt(TECH, DAY, SYMBOL, context() | changes)


@pytest.mark.parametrize('role', [TECH, 'short-term-decider'])
@pytest.mark.parametrize('block', ['price_context', 'technical_snapshot', 'signal_features', 'action_summary'])
def test_rejects_inconsistent_same_day_blocks(role, block):
    date_key = 'trade_date' if block == 'price_context' else 'market_date'
    for identity in ({date_key: '2026-12-11'}, {'symbol': '005930'}):
        evidence = {block: identity}
        if role != TECH:
            evidence = {'symbol_day_context': evidence}
        with pytest.raises(ValueError, match='Invalid or oversized KRX context'):
            build_prompt(role, DAY, SYMBOL, context() | evidence)


@pytest.mark.parametrize('mismatch', [{'symbol': '005930'}, {'market_date': '2026-12-11'}, {'role': 'eod-summarizer'}])
def test_rejects_wrong_decider_upstream_summary(mismatch):
    summary = {'role': TECH, 'symbol': SYMBOL, 'market_date': DAY.isoformat()} | mismatch
    with pytest.raises(ValueError, match='Invalid or oversized KRX context'):
        build_prompt('signal-decider', DAY, SYMBOL, context() | {'upstream_summaries': {TECH: summary}})


def test_checks_current_identity_without_rejecting_historical_or_as_of_evidence():
    price = {'trade_date': DAY.isoformat(), 'history': [{'trade_date': '2026-12-11'}]}
    tech = {'symbol': SYMBOL, 'market_date': DAY.isoformat(), 'as_of_market_date': '2026-12-11'}
    prompt = build_prompt(TECH, DAY, SYMBOL, context() | {'price_context': price, 'technical_snapshot': tech})
    [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
    assert item['price_context'] == price
    assert item['technical_snapshot'] == tech


def test_drops_provider_credentials_and_account_aliases_recursively():
    data = context() | {'news': [{'source': {
        'app_key': 'private1', 'KIS-PASSWORD': 'private2', 'broker_account_number': 'private3',
        'provider_account_id': 'private4', 'account_no': 'private5', 'exec_account_no': 'private6',
        'title': 'kept',
    }}]}
    prompt = build_prompt(TECH, DAY, SYMBOL, data)
    [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
    assert item['news'] == [{'source': {'title': 'kept'}}]


@pytest.mark.parametrize('role, symbol', [('unknown', SYMBOL), (TECH, '123'), (TECH, '0017j0'), (TECH, 'AAPL')])
def test_requires_canonical_role_and_symbol(role, symbol):
    with pytest.raises(ValueError, match='Invalid KRX task identity'):
        build_prompt(role, DAY, symbol, context() | {'symbol': symbol})


def test_rejects_partial_or_ambiguous_envelope():
    [item] = example(TECH)['items']
    for output in (
        {}, {'items': []}, {'items': [item, item]}, {'items': [item], 'batch': [item]},
        {'items': [item | {'symbol': '005930'}]}, {'items': [item | {'response': item['feedback']}]},
    ):
        with pytest.raises(ValueError, match='Invalid KRX agent output'):
            validate_output(TECH, DAY, SYMBOL, output)
    del item['feedback']['improvement_notes']
    with pytest.raises(ValueError, match='Invalid KRX agent output'):
        validate_output(TECH, DAY, SYMBOL, {'items': [item]})


@pytest.mark.parametrize('changes', [
    {'role': 'signal-decider'}, {'symbol': '005930'}, {'market_date': None},
    {'confidence': float('nan')}, {'risk_flags': {}}, {'items': []},
    {'details': {'fallback_generated_by_core': True}},
])
def test_rejects_incomplete_or_invalid_feedback(changes):
    output = example(TECH)
    output['items'][0]['feedback'].update(changes)
    with pytest.raises(ValueError, match='Invalid KRX agent output'):
        validate_output(TECH, DAY, SYMBOL, output)


@pytest.mark.parametrize('role', ['short-term-decider', 'signal-decider'])
def test_rejects_decider_with_mixed_traceability(role):
    output = example(role)
    output['items'][0]['feedback']['details']['traceability']['market_date'] = '2026-12-15'
    with pytest.raises(ValueError, match='Invalid KRX agent output'):
        validate_output(role, DAY, SYMBOL, output)


@pytest.mark.parametrize('role', ['fundamental-summarizer', 'short-term-decider', 'signal-decider'])
@pytest.mark.parametrize('compress', [False, True])
def test_financial_evidence_keeps_period_and_amounts_after_trimming(monkeypatch, role, compress):
    monkeypatch.setattr(settings, 'openclaw_agent_max_prompt_chars', 35000)
    amounts = {
        'current_amount': 0, 'prior_amount': None, 'current_cumulative_amount': -80,
        'prior_cumulative_amount': 15, 'pre_prior_amount': 17, 'currency': 'KRW',
    }
    facts = {key: dict(amounts) for key in (
        'revenue', 'operating_income', 'net_income', 'operating_cash_flow',
        'total_assets', 'total_liabilities', 'total_equity',
    )}
    snapshot = {
        'filing': {'rcept_no': '20261116001234', 'receipt_date': '2026-11-16'},
        'period': {'business_year': 2026, 'report_code': '11014', 'period_end_date': '2026-09-30'},
        'statement': {'currency': 'KRW', 'fs_div': 'CFS'},
        'highlights': facts, 'raw_rows': ['raw-private'],
    }
    row = {'fundamentals': {'latest_snapshot': snapshot}}
    data = context() | (row if role == 'fundamental-summarizer' else {'symbol_day_context': row})
    if compress:
        data['noise'] = 'x' * 90000
    prompt = build_prompt(role, DAY, SYMBOL, data)
    [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
    result = item.get('symbol_day_context', item)['fundamentals']['latest_snapshot']
    for key in ('period', 'filing', 'statement'):
        assert result[key] == snapshot[key]
    for key, values in facts.items():
        assert result['highlights'][key] == values
    assert 'raw-private' not in prompt and len(prompt) <= 35000
    assert snapshot['raw_rows'] == ['raw-private']


@pytest.mark.parametrize('role', ['fundamental-summarizer', 'short-term-decider', 'signal-decider'])
@pytest.mark.parametrize('compress', [False, True])
def test_only_verified_dart_accounts_survive_cli_redaction_and_compression(monkeypatch, role, compress):
    from app.dart.service import build_fundamental_context_from_highlights

    monkeypatch.setattr(settings, 'openclaw_agent_max_prompt_chars', 35000)
    highlights = {
        'net_income': {
            'account_id': 'ifrs-full_ProfitLoss', 'statement_type': 'CIS',
            'current_amount': 15, 'current_cumulative_amount': 35, 'currency': 'KRW',
        },
        'operating_cash_flow': {
            'account_id': 'ifrs-full_CashFlowsFromUsedInOperatingActivities',
            'statement_type': 'CF', 'current_amount': 20, 'currency': 'KRW',
        },
    }
    snapshot = {
        'period': {'report_code': '11014', 'period_type': 'q3', 'period_scope': 'year_to_date'},
        'statement': {'currency': 'KRW', 'fs_div': 'CFS', 'source_status': '000'},
        'highlights': highlights,
        'fundamental_context': build_fundamental_context_from_highlights(highlights),
    }
    row = {'fundamentals': {'latest_snapshot': snapshot}}
    data = context() | (row if role == 'fundamental-summarizer' else {'symbol_day_context': row})
    if compress:
        data['noise'] = 'x' * 90000
    prompt = build_prompt(role, DAY, SYMBOL, data)
    [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
    facts = item.get('symbol_day_context', item)['fundamentals']['latest_snapshot']['highlights']
    for key, basis in [('net_income', 'current_cumulative_amount'), ('operating_cash_flow', 'current_amount')]:
        assert facts[key]['account_id'] == highlights[key]['account_id']
        assert facts[key]['statement_type'] == highlights[key]['statement_type']
        assert facts[key]['current_value_basis'] == basis
        assert facts[key]['current_value_scope'] == 'year_to_date'
        assert 'current_value_basis' not in highlights[key]
    assert len(prompt) <= 35000
    # An inconsistent pair of cash-flow amounts cannot establish the YTD basis.
    highlights['operating_cash_flow']['current_cumulative_amount'] = 18
    snapshot['fundamental_context'] = build_fundamental_context_from_highlights(highlights)
    prompt = build_prompt(role, DAY, SYMBOL, data)
    [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
    facts = item.get('symbol_day_context', item)['fundamentals']['latest_snapshot']['highlights']
    assert 'current_value_scope' not in facts['operating_cash_flow']
    highlights['net_income']['account_id'] = 'private-identifier'
    assert 'private-identifier' not in build_prompt(role, DAY, SYMBOL, data)


def test_fundamental_prompt_distinguishes_missing_evidence_from_adverse_findings():
    role = 'fundamental-summarizer'
    message = build_prompt(role, DAY, SYMBOL, context())
    assert 'details.house_view.earnings_quality' in message
    assert 'low_earnings_quality' in message
    assert 'standalone_quarter' in message
    assert 'available_but_old' in message
    assert example(role)['items'][0]['feedback']['details']['house_view']['earnings_quality'] == 'unverified'


def test_single_quarter_is_explicit_and_an_unverified_scope_cannot_be_injected():
    from app.dart.service import build_fundamental_context_from_highlights

    income = {
        'account_id': 'ifrs-full_ProfitLoss', 'statement_type': 'IS', 'current_amount': 0,
        'currency': 'KRW', 'current_value_scope': 'year_to_date',
    }
    facts = {'net_income': income}
    snapshot = {
        'period': {'report_code': '11012', 'period_type': 'half', 'period_scope': 'year_to_date'},
        'statement': {'currency': 'KRW', 'fs_div': 'OFS', 'source_status': '000'},
        'highlights': facts,
        'fundamental_context': build_fundamental_context_from_highlights(facts),
    }

    def projected():
        data = context() | {'fundamentals': {'latest_snapshot': snapshot}}
        prompt = build_prompt('fundamental-summarizer', DAY, SYMBOL, data)
        [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
        return item['fundamentals']['latest_snapshot']['highlights']['net_income']

    assert projected()['current_value_scope'] == 'standalone_quarter'
    income['currency'] = 'USD'
    assert 'current_value_scope' not in projected()
    assert 'account_id' not in projected()


def test_financial_restore_reports_invalid_shapes_without_logging_values(caplog):
    data = context() | {'fundamentals': {'latest_snapshot': {'highlights': {
        'operating_income': {'current_amount': {'invalid': 'sensitive-value'}, 'prior_amount': 0},
    }}}}
    prompt = build_prompt('fundamental-summarizer', DAY, SYMBOL, data)
    assert 'operating_income.current_amount' in caplog.text
    assert 'sensitive-value' not in caplog.text and 'sensitive-value' not in prompt
    [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
    assert item['fundamentals']['latest_snapshot']['highlights']['operating_income'] == {'prior_amount': 0}


def test_restored_financial_evidence_cannot_exceed_the_compressed_budget(monkeypatch):
    monkeypatch.setattr(settings, 'openclaw_agent_max_prompt_chars', 35000)
    data = context() | {'noise': 'x' * 90000}
    build_prompt('fundamental-summarizer', DAY, SYMBOL, data)
    data['fundamentals'] = {'latest_snapshot': {'highlights': {
        'operating_income': {'current_amount': '1' * 35000},
    }}}
    with pytest.raises(ValueError, match='Invalid or oversized'):
        build_prompt('fundamental-summarizer', DAY, SYMBOL, data)


def test_missing_financial_amounts_stay_unavailable_and_private_keys_stay_filtered():
    data = context() | {'fundamentals': {'latest_snapshot': {'highlights': {
        'total_equity': {'current_amount': None, 'provider_account_id': 'private-secret'},
        'operating_income': {'account_id': 'private-secret'},
    }}}}
    prompt = build_prompt('fundamental-summarizer', DAY, SYMBOL, data)
    [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
    facts = item['fundamentals']['latest_snapshot']['highlights']
    assert facts['total_equity'] == {'current_amount': None}
    assert 'operating_income' not in facts and 'private-secret' not in prompt


@pytest.mark.parametrize('role', ['short-term-decider', 'signal-decider'])
@pytest.mark.parametrize('compressed', [False, True])
def test_deciders_keep_numeric_breakout_levels_from_the_assigned_snapshot(monkeypatch, role, compressed):
    monkeypatch.setattr(settings, 'openclaw_agent_max_prompt_chars', 35000)
    signal = {
        'symbol': SYMBOL, 'market_date': DAY.isoformat(),
        'range': {'prior_20d_high': 8230, 'prior_20d_low': None, 'extra': 'private1'},
        'moving_averages': {'ma_10': True, 'ma_20': 7750, 'ma_50': 7734.6, 'alignment': 'private2'},
        'price_bar_context': {'noise': 'private3'},
    }
    snapshot = {
        'symbol': SYMBOL, 'market_date': DAY.isoformat(), 'source': 'pykrx',
        'close_price': 8320, 'volume': 1000, 'trend_state': 'uptrend', 'ma_alignment': 'bullish',
        'breakout_20d': True, 'breakdown_20d': False, 'return_5d': 0, 'return_20d': -0.015,
        'volume_ratio_20d': 1.8, 'atr_14': 212, 'atr_pct_14': 2.55, 'signal_payload': signal,
    }
    data = context() | {'role': role, 'symbol_day_context': {'technical_snapshot': snapshot}}
    if compressed:
        data['noise'] = 'x' * 90000
    prompt = build_prompt(role, DAY, SYMBOL, data)
    [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
    technical = item['symbol_day_context']['technical_snapshot']
    assert technical['breakout_20d'] is True
    compressed_fields = technical.get('compressed_remaining_fields', {}).get('numeric_fields', {})
    for key in ('return_5d', 'return_20d', 'volume_ratio_20d', 'atr_14', 'atr_pct_14'):
        assert [block[key] for block in (technical, compressed_fields) if key in block] == [snapshot[key]]
    assert technical['signal_payload'] == {
        'range': {'prior_20d_high': 8230},
        'moving_averages': {'ma_20': 7750, 'ma_50': 7734.6},
    }
    assert 'private' not in prompt and len(prompt) <= 35000


@pytest.mark.parametrize('identity', [{'market_date': '2026-12-11'}, {'symbol': '005930'}])
def test_decider_rejects_levels_from_a_different_snapshot(identity):
    signal = {'symbol': SYMBOL, 'market_date': DAY.isoformat(), 'range': {'prior_20d_high': 8230}} | identity
    data = context() | {'symbol_day_context': {'technical_snapshot': {'signal_payload': signal}}}
    with pytest.raises(ValueError, match='Invalid or oversized KRX context'):
        build_prompt('short-term-decider', DAY, SYMBOL, data)


def test_decider_omits_unattributed_and_non_price_levels():
    for signal in (
        {'range': {'prior_20d_high': 8230}},
        {'symbol': SYMBOL, 'market_date': DAY.isoformat(), 'range': {'prior_20d_high': 0},
         'moving_averages': {'ma_20': -1, 'ma_50': '123'}},
    ):
        data = context() | {'symbol_day_context': {'technical_snapshot': {'signal_payload': signal}}}
        prompt = build_prompt('signal-decider', DAY, SYMBOL, data)
        [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
        assert 'signal_payload' not in item['symbol_day_context']['technical_snapshot']


def test_compressed_technical_prompt_keeps_the_inputs_used_to_confirm_a_breakout(monkeypatch):
    monkeypatch.setattr(settings, 'openclaw_agent_max_prompt_chars', 35000)
    relative = {
        'market': 'KOSDAQ', 'market_date': DAY.isoformat(), 'status': 'available',
        'relative_strength': {'return_percentile': 0.0, 'volume_percentile': None, 'return_population': 934},
        'breadth': {'up_count': 550, 'flat_count': 63, 'down_count': 321},
        'freshness_provenance': {'freshness_status': 'fresh'},
    }
    signal = {
        'symbol': SYMBOL, 'market_date': DAY.isoformat(),
        'range': {'prior_20d_high': 8230, 'prior_20d_low': None, 'breakout_20d': False},
        'moving_averages': {'ma_20': 7750, 'ma_50': 7734.6},
    }
    data = context() | {
        'noise': 'x' * 90000,
        'market_relative_context': relative | {'provider_account_id': 'private1'},
        'technical_snapshot': {'signal_payload': signal | {'price_bar_context': {'noise': 'x' * 90000}}},
    }
    prompt = build_prompt(TECH, DAY, SYMBOL, data)
    [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
    assert item['market_relative_context'] == relative
    nested = item['technical_snapshot']['signal_payload']
    assert nested['range'] == signal['range']
    assert nested['moving_averages'] == signal['moving_averages']
    assert 'private1' not in prompt and len(prompt) <= 35000


@pytest.mark.parametrize('changes', [
    {'market_relative_context': {'market_date': '2026-12-11'}},
    {'market_relative_context': {'market': 'KOSPI'}},
    {'technical_snapshot': {'signal_payload': {'symbol': '005930'}}},
    {'technical_snapshot': {'signal_payload': {'market_date': '2026-12-11'}}},
])
def test_technical_prompt_rejects_mismatched_relative_and_range_evidence(changes):
    with pytest.raises(ValueError, match='Invalid or oversized KRX context'):
        build_prompt(TECH, DAY, SYMBOL, context() | changes)


def test_missing_market_relative_record_stays_unavailable_in_the_technical_prompt():
    relative = {'status': 'unavailable', 'market_date': None, 'market': None, 'breadth': None,
                'relative_strength': None, 'missing_fields': ['breadth', 'relative_strength']}
    prompt = build_prompt(TECH, DAY, SYMBOL, context() | {'market_relative_context': relative})
    [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
    assert item['market_relative_context'] == relative


@pytest.mark.parametrize('role', ['short-term-decider', 'signal-decider'])
def test_deciders_accept_only_verified_reuse_of_unchanged_fundamentals(role):
    prior = '2026-12-11'
    name = 'fundamental-summarizer'
    summary = {'role': name, 'market_date': prior, 'symbol': SYMBOL}
    trace = {
        'agent_name': name, 'market_date': prior, 'feedback_id': 15, 'run_id': 'saved-run',
        'received_at': '2026-12-11T21:02:00+09:00', 'source': 'persisted_feedback_fingerprint_reuse',
        'reuse_reason': 'reuse_unchanged_fundamental_inputs', 'input_fingerprint': 'same',
        'stored_input_fingerprint': 'same',
    }

    def prompt(upstream=name, evidence=summary, provenance=trace):
        return build_prompt(role, DAY, SYMBOL, context() | {
            'upstream_summaries': {upstream: evidence}, 'upstream_traceability': {upstream: provenance},
        })

    assert prior in prompt()
    for patch in ({'market_date': '2026-12-10'}, {'agent_name': TECH}, {'source': 'persisted_feedback'},
                  {'reuse_reason': None}, {'input_fingerprint': 'other'}, {'feedback_id': None},
                  {'input_fingerprint': '', 'stored_input_fingerprint': ''}):
        with pytest.raises(ValueError, match='Invalid or oversized'):
            prompt(provenance=trace | patch)
    for other in (TECH, 'eod-summarizer'):
        with pytest.raises(ValueError, match='Invalid or oversized'):
            prompt(other, summary | {'role': other}, trace | {'agent_name': other})
    future = {'market_date': '2026-12-15'}
    with pytest.raises(ValueError, match='Invalid or oversized'):
        prompt(evidence=summary | future, provenance=trace | future)
    for field in ('role', 'symbol'):
        with pytest.raises(ValueError, match='Invalid or oversized'):
            prompt(evidence={k: v for k, v in summary.items() if k != field})


def test_compact_decider_preserves_small_nested_measurements_without_a_larger_summary(monkeypatch):
    monkeypatch.setattr(settings, 'openclaw_agent_max_prompt_chars', 35000)
    role = 'short-term-decider'
    small = {'trading_bars': 3, 'negative_return': -0.1, 'verified': False, 'missing': None, 'basis': 'close'}
    data = context() | {
        'role': role, 'noise': 'x' * 90000,
        'symbol_day_context': {'technical_snapshot': {'series': {'recent': {
            'sample': small, 'moves': [1, -2, 3, None, 0, 1], 'private': {'_hidden': 'private-field'}, 'long': {'excerpt': 'z' * 5000},
        }}}},
    }
    prompt = build_prompt(role, DAY, SYMBOL, data)
    [item] = json.loads(prompt.split('Assigned batch payload:\n')[1])
    recent = item['symbol_day_context']['technical_snapshot']['series']['recent']
    assert recent['sample'] == small
    assert recent['moves'] == [1, -2, 3, None, 0, 1]
    assert 'private-field' not in prompt and 'z' * 5000 not in prompt
    assert recent['long']['compression'] == 'dict_summary_v1'
