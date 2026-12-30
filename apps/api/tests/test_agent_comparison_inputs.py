from datetime import UTC, date, datetime, timedelta

import pytest
from sqlalchemy import create_engine

from app.analytics.agent_comparison_inputs import load_signals
from app.db_models import SignalDeciderDecisionSnapshot as Decision

SNAPSHOTS = Decision.metadata.tables[Decision.__tablename__]
SHORT = 'short-term-decider'
SIGNAL = 'signal-decider'
SOURCE = date(2026, 12, 24)
TARGET = date(2026, 12, 28)
OPEN = datetime(2026, 12, 28, tzinfo=UTC)
PRIOR = OPEN - timedelta(hours=1)


@pytest.fixture
def conn():
    engine = create_engine('sqlite://')
    with engine.begin() as connection:
        SNAPSHOTS.create(connection)
        yield connection
    engine.dispose()


def snapshot(symbol='005930', role=SHORT, *, at=PRIOR, score=4.5, action='wait'):
    identity = {'symbol': symbol, 'market_date': str(SOURCE)}
    tech = {**identity, 'return_5d': 0, 'return_20d': 5, 'volume_ratio_20d': 1,
            'captured_at': (PRIOR - timedelta(hours=1)).isoformat()}
    summaries = {
        'eod-summarizer': {'house_view': {'data_grade': 'B'}},
        'technical-summarizer': {'house_view': {'direction': 'up', 'extension': 'mild'}},
        'fundamental-summarizer': {'house_view': {'quality_grade': 'A'}},
    }
    request = {
        **identity, 'agent_name': role, 'symbol_day_context': {'technical_snapshot': tech},
        'scores': {'quality': {'score': 0.5}},
        'upstream_summaries': {
            name: {**identity, 'role': name, 'response_contract_valid': True, 'details': details}
            for name, details in summaries.items()
        },
    }
    response = {**identity, 'agent_name': role, 'response_contract_valid': True, 'preferred_action': action}
    if role == SHORT:
        response['tactical_action'] = action
    return {
        'market_date': SOURCE, 'symbol': symbol, 'agent_name': role, 'created_at': at, 'updated_at': at,
        'feedback_received_at': at, 'decision_action': 'reject' if action == 'reject' else 'wait',
        'confidence_score_10': score, 'conviction_score_10': 8, 'thesis_summary': '',
        'supporting_evidence_payload': [], 'decision_risks_payload': [], 'invalidation_conditions_payload': [],
        'data_quality_warnings_payload': [], 'specialist_disagreement_payload': {}, 'traceability_payload': {},
        'input_feature_snapshot_payload': {}, 'response_summary_payload': {}, 'request_payload': request,
        'response_payload': response,
    }


def test_latest_eligible_snapshot_per_role_and_symbol_before_next_krx_open(conn):
    conn.execute(SNAPSHOTS.insert(), [
        snapshot(score=9, at=PRIOR - timedelta(minutes=10)), snapshot(score=6), snapshot(score=5),
        dict(snapshot(score=10), feedback_received_at=OPEN), snapshot(at=OPEN),
        snapshot(role=SIGNAL, action='reject'), snapshot('0023A0', action='avoid_chase'),
    ])
    diagnostics: dict[str, int] = {}
    rows = load_signals(conn, first=TARGET, last=TARGET, diagnostics=diagnostics)
    assert [(r.role, r.symbol, r.session, r.decision_at, r.decider) for r in rows] == [
        (SHORT, '0023A0', TARGET, PRIOR, -1), (SHORT, '005930', TARGET, PRIOR, 5),
        (SIGNAL, '005930', TARGET, PRIOR, -1),
    ]
    assert diagnostics['out_of_window'] == 2
    assert diagnostics['superseded'] == 2
    assert load_signals(conn, first=date(2026, 12, 25), last=date(2026, 12, 27)) == []


def test_numeric_percentiles_use_only_complete_inputs_within_each_role_and_session(conn):
    rows = []
    for role in (SHORT, SIGNAL):
        for symbol, r5, volume, r20, quality in [
            ('000001', 0, 0, 20, 1), ('000002', 5, 1, 5, 0.5), ('000003', 5, 2, -5, 0),
            ('000004', None, 8, 20, None), ('000005', False, 8, 20, 'NaN'),
        ]:
            row = snapshot(symbol, role)
            data = row['request_payload']
            data['symbol_day_context']['technical_snapshot'].update(
                return_5d=r5, volume_ratio_20d=volume, return_20d=r20,
            )
            data['scores']['quality']['score'] = quality
            rows.append(row)
    conn.execute(SNAPSHOTS.insert(), rows)
    diagnostics: dict[str, int] = {}
    signals = load_signals(conn, first=TARGET, last=TARGET, diagnostics=diagnostics)
    assert [r.numeric for r in signals if r.role == SHORT] == [0, 0.625, 0.875]
    assert [r.numeric for r in signals if r.role == SIGNAL] == [1, 0.5, 0]
    assert diagnostics['missing_numeric'] == 4


def test_unusable_summary_does_not_poison_other_arms_and_high_extension_is_not_upside(conn):
    good = snapshot()
    legacy = snapshot('000002', role=SIGNAL)
    partial = snapshot('000003', role=SIGNAL)
    groups = legacy['request_payload']['upstream_summaries']
    groups['eod-summarizer']['details'] = {'data_grade': 'D'}
    groups['technical-summarizer']['details']['house_view']['extension'] = 'high'
    groups['fundamental-summarizer']['market_date'] = '2026-12-23'
    groups = partial['request_payload']['upstream_summaries']
    groups['eod-summarizer']['response_contract_valid'] = False
    groups['technical-summarizer']['symbol'] = '123456'
    groups['fundamental-summarizer']['details']['house_view']['quality_grade'] = ['A']
    partial['response_payload']['response_contract_valid'] = False
    conn.execute(SNAPSHOTS.insert(), [good, legacy, partial])
    diagnostics: dict[str, int] = {}
    rows = load_signals(conn, first=TARGET, last=TARGET, diagnostics=diagnostics)
    assert [(r.eod, r.technical, r.fundamental, r.decider) for r in rows] == [
        (3, 1, 4, 4.5), (1, 0, None, 4.5), (None, None, None, None),
    ]
    assert diagnostics['missing_fundamental'] == 2
    assert diagnostics['missing_decider'] == 1


def test_late_or_mismatched_source_cannot_improve_the_newest_snapshot(conn):
    late = snapshot('000001')
    late['request_payload']['symbol_day_context']['technical_snapshot']['captured_at'] = OPEN.isoformat()
    stale = snapshot('000002')
    stale['request_payload']['symbol_day_context']['technical_snapshot']['market_date'] = '2026-12-23'
    missing = snapshot('000003')
    missing['feedback_received_at'] = None
    wrong_symbol = snapshot('000004')
    wrong_symbol['request_payload']['symbol'] = '005930'
    mismatched_response = snapshot('000005')
    mismatched_response['response_payload']['agent_name'] = SIGNAL
    conn.execute(SNAPSHOTS.insert(), [
        snapshot('000001', at=PRIOR - timedelta(minutes=10)), late, stale, missing,
        wrong_symbol, mismatched_response, dict(snapshot(), updated_at=OPEN),
    ])
    rows = load_signals(conn, first=TARGET, last=TARGET)
    assert [(r.symbol, r.numeric, r.decider) for r in rows] == [('000005', 0.5, None)]
    with pytest.raises(ValueError, match='reversed'):
        load_signals(conn, first=TARGET, last=SOURCE)


def test_buy_action_cannot_be_ranked_as_missing_data(conn):
    conn.execute(SNAPSHOTS.insert(), [
        dict(snapshot(role=SIGNAL, action='buy', score=8), decision_action='buy'),
        snapshot(role=SHORT, action='scalp_buy_candidate', score=7),
    ])
    rows = load_signals(conn, first=TARGET, last=TARGET)
    assert {row.role: row.decider for row in rows} == {SIGNAL: 8, SHORT: 7}


def test_quality_inapplicability_is_not_an_unexplained_numeric_gap(conn):
    rows = [snapshot(code, SIGNAL) for code in ('004105', '094800')]
    rows[0]['request_payload']['scores']['quality'] = {
        'status': 'not_applicable', 'reason': 'preferred_share_not_applicable',
    }
    rows[1]['request_payload']['scores']['quality'] = {
        'status': 'partial', 'score': None, 'component_statuses': {'roe': 'missing_fundamentals_snapshot'},
    }
    conn.execute(SNAPSHOTS.insert(), rows)
    diagnostics: dict[str, int] = {}
    assert load_signals(conn, first=TARGET, last=TARGET, diagnostics=diagnostics) == []
    assert diagnostics == {'quality_not_applicable': 1, 'unavailable_fundamentals': 1}
