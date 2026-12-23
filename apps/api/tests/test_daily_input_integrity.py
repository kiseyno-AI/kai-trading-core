from datetime import date

from app.internal.daily_input_integrity import inspect_inputs


DAY = date(2026, 12, 14)
PRICE = dict(open_price=100, high_price=104, low_price=98, close_price=102, volume=30, turnover=3010)


def test_impossible_candles_and_displaced_close_are_distinct_from_nontrading():
    stopped = dict(open_price=0, high_price=0, low_price=0, close_price=100, volume=0, turnover=0)
    bars = {'000001': PRICE, '000002': stopped, '000003': dict(PRICE, high_price=98, low_price=102),
            '000004': dict(stopped, low_price=100, close_price=0)}
    result = inspect_inputs(DAY, bars=bars, summaries=[], decisions=[])
    assert result['findings'] == {'invalid_ohlcv': ['000003', '000004']}


def test_zero_turnover_needs_matching_unpaired_market_volume_evidence():
    rows = {
        '000001': dict(PRICE, turnover=0, unpaired_volume=30),
        '000002': dict(PRICE, turnover=0, unpaired_volume=10),
        '000003': dict(PRICE, turnover=0),
    }
    result = inspect_inputs(DAY, bars=rows, summaries=[], decisions=[])
    assert result['findings'] == {'unverified_turnover': ['000002', '000003']}


def test_turnover_range_flags_only_traded_bars_with_incompatible_cash():
    bars = {
        '000001': dict(PRICE, turnover=98 * 30),
        '000002': dict(PRICE, turnover=104 * 30),
        '000003': dict(PRICE, turnover=104 * 30 + 1),
        '000004': dict(PRICE, turnover=98 * 30 - 1),
        '000005': dict(PRICE, volume=0, turnover=0),
    }
    result = inspect_inputs(DAY, bars=bars, summaries=[], decisions=[])
    assert result['findings'] == {'turnover_outside_daily_range': ['000003', '000004']}


def frozen():
    date_text = DAY.isoformat()
    identity = dict(symbol='000001', market_date=date_text)
    signal = dict(identity, signal_count=0, feature_payload=dict(
        market_date=date_text, freshness=dict(market_date=date_text),
        row_provenance=dict(row_kind='fallback_only', direct_signal_source_count=0,
                            fallback_groups_present=['price_action']),
        fallback_features={'price_action': {'close_price': 102}}))
    context = dict(identity, price_context=dict(PRICE, trade_date=date_text),
                   technical_snapshot=dict(identity, close_price=102, volume=30),
                   signal_features=signal, action_summary=identity)
    role = 'short-term-decider'
    upstream = ('eod-summarizer', 'technical-summarizer', 'fundamental-summarizer')
    summaries = [dict(id=i, agent_name=r, run_id='summary', symbol='000001', context_payload=context)
                 for i, r in enumerate(upstream, 1)]
    score = dict(status='available', score=0, score_scale='0_to_1_percentile', as_of_market_date=date_text)
    scores = dict(quality=score, momentum=score, unified_value=dict(score, status='partial', score=None))
    required = {k: dict(status=v['status'], score_available=v['score'] is not None) for k, v in scores.items()}
    request = dict(identity, agent_name=role, symbol_day_context=context, scores=scores,
                   decider_data_quality_context={'blocks': {'factor_score_coverage': {'required_scores': required}}},
                   upstream_summaries={r: dict(identity, role=r, summary='ok', response_contract_valid=True)
                                       for r in upstream},
                   upstream_traceability={s['agent_name']: dict(agent_name=s['agent_name'], feedback_id=s['id'],
                                                               source='persisted_feedback',
                                                               market_date=date_text, run_id='summary') for s in summaries})
    response = dict(identity, agent_name=role, response_contract_valid=True)
    return dict(bars={'000001': PRICE}, summaries=summaries,
                decisions=[dict(id=15, symbol='000001', agent_name=role, request_payload=request, response_payload=response)])


def test_role_trace_and_stored_market_evidence_are_checked_without_treating_zero_as_missing():
    inputs = frozen()
    assert inspect_inputs(DAY, **inputs)['findings'] == {}
    decision = inputs['decisions'][0]
    request = decision['request_payload']
    request['upstream_traceability']['eod-summarizer']['feedback_id'] = 2
    request['scores']['quality']['score'] = 999.99
    request['decider_data_quality_context']['blocks']['factor_score_coverage']['required_scores']['unified_value']['status'] = 'available'
    request['symbol_day_context']['signal_features']['volume_power'] = 999.99
    request['symbol_day_context']['price_context']['close_price'] = 101
    decision['response_payload']['market_date'] = '2026-12-11'
    findings = inspect_inputs(DAY, **inputs)['findings']
    for code in ('summary_link', 'quality_score', 'unified_value_score', 'price_mismatch', 'signal_placeholder', 'response_contract'):
        assert 'short-term-decider/000001' in findings[code]


def test_missing_stale_or_wrong_role_cannot_substitute_for_a_frozen_snapshot():
    from app.internal.daily_input_integrity import check_scope

    identity = {'symbol': '000001', 'decision_agent_name': 'short-term-decider',
                'decision_snapshot_id': 15, 'decision_run_id': 'r'}
    proofs = {
        'agent_feedback_summaries': dict(role_symbol_scopes={'eod-summarizer': ['000001']},
                                         source_run_id='s', knowledge_cutoff_at='c'),
        'signal_decider': dict(decision_identities=[identity], source_run_id='r', source_summary_run_id='s',
                               knowledge_cutoff_at='c'),
        'next_open_execution_plan': dict(decision_partition=[identity], parent_run_id='r', parent_summary_run_id='s'),
    }
    inputs = frozen()
    inputs['decisions'][0]['decision_run_id'] = 'r'
    assert check_scope(proofs, inputs['summaries'], inputs['decisions']) == {}
    inputs['decisions'][0]['id'] = 14
    proofs['next_open_execution_plan']['parent_run_id'] = 'old'
    result = check_scope(proofs, [], inputs['decisions'])
    assert result['missing_summary'] == ['eod-summarizer/000001']
    assert result['missing_decision'] == ['short-term-decider/000001']
    assert 'proof_lineage' in result
    assert 'missing_proof' in check_scope({}, [], [])


def test_forecast_audit_distinguishes_unavailable_from_unverified_legacy_window():
    from app.internal.daily_input_integrity import forecast_issues

    row = frozen()['decisions'][0]
    evidence = dict(status='available', input_start_date='2026-01-01', input_end_date=DAY.isoformat(),
                    input_sources=['pykrx'])
    row['request_payload']['forecast_evidence'] = {'timesfm3': evidence}
    check = lambda: forecast_issues(DAY, [row], cutoff='cutoff', incident_symbols={'000001'},
                                    validate=lambda **kw: {})
    assert 'legacy_rotated_close' in check()
    evidence.update(status='unavailable', reason='invalid_close_price')
    assert 'forecast_unavailable' in check()
    assert 'legacy_rotated_close' not in check()
    evidence.update(status='available', input_sources=['pykrx_20260723_ohlc_kis_verified_v1'])
    assert check() == {}


def test_no_pipeline_record_cannot_be_reported_as_healthy(capsys):
    from app.internal.daily_input_integrity import main

    assert main(['--market-date', '2026-12-14']) == 3
    assert 'pipeline_missing' in capsys.readouterr().out


def test_verified_no_signal_and_disabled_forecast_are_not_data_loss():
    from app.agent_context.orchestrator_helpers import (
        validate_timesfm_forecast_evidence,
    )
    from app.internal.daily_input_integrity import forecast_issues

    inputs = frozen()
    request = inputs['decisions'][0]['request_payload']
    payload = request['symbol_day_context']['signal_features']['feature_payload']
    payload.update(row_provenance=dict(row_kind='no_signal', direct_signal_source_count=0),
                   sources={}, fallback_features={}, collection=dict(
                       collected_at='2026-12-14T20:00:00+09:00', source_errors={},
                       source_health={'overtime-volume': {'status': 'empty'}}))
    assert inspect_inputs(DAY, **inputs)['findings'] == {}

    def check():
        return forecast_issues(DAY, inputs['decisions'], cutoff=None, incident_symbols=set(),
                               validate=validate_timesfm_forecast_evidence)

    assert check() == {}
    request['forecast_evidence_generation'] = {'evidence_fingerprint': 'orphan'}
    assert check()['forecast_revalidation'] == ['short-term-decider/000001']


def test_one_missing_row_cannot_hide_behind_the_same_total_or_a_valid_exclusion():
    from app.internal.daily_input_integrity import publication_gaps

    def stage(*codes):
        return {'stage': {'details': {'result_summary': {'successful_stock_codes': list(codes)}}}}
    history = {'momentum_factors': stage('000001', '000002'), 'signal_features': stage('000001'),
               'quality_factors': stage('000002')}
    stored = {'bars': {'000001', '000003'}, 'technical': {'000001', '000002'}, 'signal_features': {'000003'},
              'quality': {'000002'}, 'momentum': {'000001', '000002'}}
    result = publication_gaps(history, stored)
    assert result['missing_bars'] == ['000002']
    assert result['missing_signal_features'] == ['000001']
    assert 'missing_quality' not in result


def test_unproven_empty_run_requires_investigation(monkeypatch, capsys):
    import json
    from app.internal import daily_input_integrity as module
    from app.eod import pipeline_status

    monkeypatch.setattr(module, '_pipeline', lambda day: [{'completed_at': 'done', 'status': 'completed'}])
    monkeypatch.setattr(pipeline_status, '_load_daily_pipeline_stage_history', lambda **kwargs: {})
    monkeypatch.setattr(module, '_load', lambda *args: ({}, set(), [], [], {'bars': set()}))
    assert module.main(['--market-date', DAY.isoformat()]) == 3
    assert json.loads(capsys.readouterr().out)['findings']['missing_proof'] == [
        'agent_feedback_summaries', 'signal_decider', 'next_open_execution_plan',
    ]


def test_buffered_summaries_must_match_the_persisted_role_symbol_and_run_without_an_id():
    from app.agent_context.orchestrator_helpers import build_upstream_feedback_bundle

    inputs = frozen()
    request = inputs['decisions'][0]['request_payload']
    roles = list(request['upstream_summaries'])
    buffered = {('000001', role): dict(feedback=request['upstream_summaries'][role], run_id='summary')
                for role in roles}
    _, trace, missing = build_upstream_feedback_bundle(
        symbol='000001', market_date=DAY, buffered_lookup=buffered, upstream_reuse_decisions={},
        upstream_summary_roles=roles,
    )
    assert not missing
    request['upstream_traceability'] = trace
    assert inspect_inputs(DAY, **inputs)['findings'] == {}
    for invalid in ('wrong', None, ''):
        trace['eod-summarizer']['run_id'] = invalid
        assert 'summary_link' in inspect_inputs(DAY, **inputs)['findings']
    trace['eod-summarizer']['run_id'] = 'summary'
    assert 'summary_link' in inspect_inputs(DAY, **dict(inputs, summaries=inputs['summaries'][1:]))['findings']
    trace['eod-summarizer'].update(source='persisted_feedback', run_id='summary')
    assert 'summary_link' in inspect_inputs(DAY, **inputs)['findings']


def _later_refresh():
    data = frozen()
    old = '2026-12-14T11:30:00+00:00'
    cutoff = '2026-12-14T12:00:00+00:00'
    new = '2026-12-14T19:30:00+00:00'
    data['bars']['000001'] = dict(PRICE, source='pykrx', captured_at=new,
                                 original_started_at='2026-12-14T11:29:00+00:00',
                                 original_completed_at='2026-12-14T11:45:00+00:00',
                                 refresh_started_at='2026-12-14T19:29:00+00:00',
                                 refresh_completed_at='2026-12-14T19:32:00+00:00')
    price = data['summaries'][0]['context_payload']['price_context']
    price.update(turnover=0, source='pykrx', captured_at=old)
    return data, price, cutoff


def test_only_proven_late_turnover_is_separate_from_a_price_error():
    data, price, cutoff = _later_refresh()
    result = inspect_inputs(DAY, **data, cutoff=cutoff)
    assert not result['findings']
    assert len(result['observations']['late_turnover']) == 4
    assert price['turnover'] == 0
    for field, value in (('turnover', 3000), ('high_price', 105), ('captured_at', cutoff),
                         ('source', 'kis'), ('trade_date', '2026-12-11')):
        data, price, cutoff = _later_refresh()
        price[field] = value
        assert 'price_mismatch' in inspect_inputs(DAY, **data, cutoff=cutoff)['findings']
    for field, value in (('turnover', 4500), ('refresh_started_at', None),
                         ('refresh_completed_at', cutoff), ('source', 'kis'),
                         ('original_started_at', cutoff), ('original_completed_at', None)):
        data, _, cutoff = _later_refresh()
        data['bars']['000001'][field] = value
        assert 'price_mismatch' in inspect_inputs(DAY, **data, cutoff=cutoff)['findings']
    data, _, cutoff = _later_refresh()
    data['summaries'][0]['context_payload']['technical_snapshot']['volume'] = 31
    assert 'price_mismatch' in inspect_inputs(DAY, **data, cutoff=cutoff)['findings']


def test_audit_reconstructs_only_the_original_window_and_keeps_live_validation_strict(monkeypatch):
    from app.agent_context.orchestrator_helpers import (
        validate_timesfm_forecast_evidence,
    )
    from app.forecast_context import service
    from app.internal.daily_input_integrity import forecast_issues

    data, price, cutoff = _later_refresh()
    market_date = DAY.isoformat()
    dates = service.KRX_EXCHANGE_CALENDAR.sessions_in_range('2026-10-01', market_date)[-40:]
    history = [dict(price, trade_date=d.date().isoformat(),
                    captured_at=d.date().isoformat()+'T11:30:00+00:00') for d in dates]
    saved = service._prepare_window(symbol='000001', market_date=DAY, bars=history,
                                    cutoff=service._aware_datetime(cutoff), context_length=128,
                                    min_context_length=32)
    evidence = dict(saved, status='available', symbol='000001', market_date=market_date,
                    model_id=service.MODEL_ID, model_revision=service.MODEL_REVISION,
                    package_version=service.PACKAGE_VERSION, schema_version=service.SCHEMA_VERSION,
                    knowledge_cutoff_at=cutoff)
    evidence['evidence_fingerprint'] = service._fingerprint(evidence)
    request = data['decisions'][0]['request_payload']
    request['forecast_evidence'] = {'timesfm3': evidence}
    history[-1].update(data['bars']['000001'])
    monkeypatch.setattr(service, 'load_stored_price_bars_by_symbol', lambda **kw: {'000001': history})
    monkeypatch.setattr(service, '_validate_date', lambda *a: None)
    name = 'short-term-decider/000001'

    def check():
        observations = {}
        issues = forecast_issues(DAY, data['decisions'], cutoff=cutoff, incident_symbols=set(),
                                 validate=validate_timesfm_forecast_evidence,
                                 bars=data['bars'], observations=observations)
        return issues, observations

    assert check() == ({}, {'late_forecast_bar': [name]})
    # A timestamp-only refresh can explain a close-only forecast. The unresolved
    # cash amount is independently reportable and must never become late_turnover.
    data['bars']['000001']['turnover'] = history[-1]['turnover'] = 0
    assert check() == ({}, {'late_forecast_bar': [name]})
    result = inspect_inputs(DAY, **data, cutoff=cutoff)
    assert result['findings'] == {'unverified_turnover': ['000001']}
    assert not result['observations']
    assert history[-1]['captured_at'] != price['captured_at']
    assert validate_timesfm_forecast_evidence(
        market_date=DAY, source_items=[request], knowledge_cutoff_at=cutoff,
    ) == {('short-term-decider', '000001'): 'forecast_source_unavailable'}
    history[0]['close_price'] += 1
    assert check() == ({'forecast_revalidation': [name]}, {})
    history[0]['close_price'] -= 1
    evidence['evidence_fingerprint'] = 'broken'
    assert check() == ({'forecast_revalidation': [name]}, {})


def test_failed_secondary_audit_cannot_clear_the_original_alert(monkeypatch):
    from app.internal import daily_input_integrity as audit

    def fail(*args):
        raise IndexError

    data, _, cutoff = _later_refresh()
    monkeypatch.setattr(audit, '_reproduced_forecasts', fail)
    observed = {}
    assert audit.forecast_issues(
        DAY, data['decisions'], cutoff=cutoff, incident_symbols=set(),
        validate=lambda **kw: {('short-term-decider', '000001'): 'forecast_source_unavailable'},
        bars=data['bars'], observations=observed,
    ) == {'forecast_revalidation': ['short-term-decider/000001']}
    assert not observed


def test_inconsistent_original_turnover_cannot_be_explained_by_a_later_write():
    from copy import deepcopy

    data, _, cutoff = _later_refresh()
    summary = data['summaries'][0]
    other = deepcopy(summary['context_payload'])
    summary['context_payload'] = other
    for stamp in ('2026-12-14T20:30:00+09:00', '2026-12-14T11:40:00+00:00', None, 'bad'):
        other['price_context'].update(turnover=3010, captured_at=stamp)
        result = inspect_inputs(DAY, **data, cutoff=cutoff)
        assert len(result['findings']['conflicting_price_snapshot']) == 4
        assert not result['observations']
    other['price_context'].update(turnover=0, captured_at='2026-12-14T20:30:00+09:00')
    assert not inspect_inputs(DAY, **data, cutoff=cutoff)['findings']


def test_late_recovery_requires_an_unambiguous_original_collection_and_no_other_writers():
    from app.internal.daily_input_integrity import _annotate_refreshes

    data, _, cutoff = _later_refresh()
    bar = data['bars']['000001']
    original = {'id': 1, 'source': 'pykrx', 'status': 'completed_with_errors',
                'started_at': bar['original_started_at'], 'completed_at': bar['original_completed_at'],
                'invalid': ['000001']}
    latest = {'id': 3, 'source': 'pykrx', 'status': 'completed',
              'started_at': bar['refresh_started_at'], 'completed_at': bar['refresh_completed_at'],
              'scope': ['000001']}
    for runs, repairs in (([original, latest], set()), ([original, latest], {'000001'}),
                          ([original, dict(original, id=2), latest], set()),
                          ([dict(original, invalid=[]), latest], set()),
                          ([original, dict(latest, scope=None)], set()),
                          ([original, dict(latest, id=2)], set())):
        data['bars']['000001'] = dict(PRICE, source='pykrx', eod_run_id=3, captured_at=bar['captured_at'])
        _annotate_refreshes(data['bars'], runs, repairs)
        result = inspect_inputs(DAY, **data, cutoff=cutoff)
        if runs == [original, latest] and not repairs:
            assert len(result['observations']['late_turnover']) == 4
        else:
            assert 'price_mismatch' in result['findings']
            assert not result['observations']
