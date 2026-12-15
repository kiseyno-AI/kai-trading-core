from datetime import date, datetime
from types import SimpleNamespace

import pytest

from app.market.clock import KST

from app.orders.entry_expectancy_observations import (
    holding_horizon_sessions, load_entry_expectancy_observations,
)


@pytest.fixture(autouse=True)
def current_generation(monkeypatch):
    monkeypatch.setattr('app.orders.entry_expectancy_observations.settings.agent_generation_start_date', date(2026, 11, 7))


def snapshot(key=1, **updates):
    return SimpleNamespace(**{
        'id': key, 'agent_name': 'short-term-decider', 'symbol': '005930',
        'market_date': date(2026, 11, 9), 'next_day_open_action': 'wait',
        'decision_action': 'wait', 'entry_price_basis': 'trigger_limit',
        'created_at': datetime(2026, 11, 9, 20, tzinfo=KST),
        'feedback_received_at': datetime(2026, 11, 9, 20, tzinfo=KST),
        'target_price': 120, 'stop_loss_price': 90,
        'suggested_holding_period': '2-3 trading days',
        'request_payload': {'symbol_day_context': {'market': 'KOSPI'}},
        'response_payload': {
            'tactical_action': 'watch_for_trigger', 'trigger_price': 100,
            'chase_limit_price': 102,
        },
        **updates,
    })


def bar(day, **updates):
    return SimpleNamespace(**{
        'symbol': '005930', 'trade_date': date(2026, 11, day),
        'open_price': 100, 'high_price': 110, 'low_price': 95, 'close_price': 105,
        'volume': 1000, 'source': 'stored_test_bar',
        'captured_at': datetime(2026, 11, day, 16, tzinfo=KST),
        **updates,
    })


def load(snapshots, bars, *, as_of=None):
    return load_entry_expectancy_observations(
        as_of=as_of or datetime(2026, 11, 13, 17, tzinfo=KST),
        loader=lambda **_: {'snapshots': snapshots, 'bars': bars},
    )


def test_holding_horizon_uses_trading_units_and_preserves_role_limits():
    signal = SimpleNamespace(
        agent_name='signal-decider',
        suggested_holding_period='5~10거래일; 기간 내 5,620원 재시험 실패 시 논거 약화',
    )
    short = SimpleNamespace(
        agent_name='short-term-decider', suggested_holding_period='2-3 trading days',
    )

    assert holding_horizon_sessions(signal) == 10
    assert holding_horizon_sessions(short) == 3
    signal.suggested_holding_period = 'target 5620, no fixed holding period'
    assert holding_horizon_sessions(signal) is None
    short.suggested_holding_period = '5 trading days'
    assert holding_horizon_sessions(short) is None


def test_candidate_and_loaded_snapshot_horizons_use_the_same_original_role_fields():
    short = snapshot(suggested_holding_period='2-3 trading days', response_payload={
        'expected_holding_period': '1 trading day',
    })
    signal = snapshot(
        agent_name='signal-decider', suggested_holding_period='5-10 trading days',
        response_payload={'suggested_holding_period': '5 trading days'},
    )

    assert holding_horizon_sessions(short) == 1
    assert holding_horizon_sessions(signal) == 5


def test_stored_original_plan_times_out_at_its_krx_horizon_with_gross_payoff():
    result = load([snapshot()], [bar(10), bar(11), bar(12, close_price=108)])

    assert result['population_complete'] is True
    assert len(result['observations']) == 1
    row = result['observations'][0]
    assert row['outcome'] == 'timeout'
    assert row['entry_price'] == 100
    assert row['timeout_return_pct'] == 8
    assert row['return_basis'] == 'gross'
    assert row['horizon_end_at'] == '2026-11-12T15:30:00+09:00'
    assert row['liquidity_verified'] is False
    assert 'ohlc' in row['execution_model']
    assert row['publication_cutoff_verified'] is True
    assert row['source_created_at'] < row['entry_session_open_at']


def test_source_day_dedup_uses_first_time_both_snapshot_and_feedback_were_known():
    delayed_snapshot = snapshot(
        1, created_at=datetime(2026, 11, 9, 21, tzinfo=KST),
        feedback_received_at=datetime(2026, 11, 9, 19, tzinfo=KST),
    )
    earlier = snapshot(2)
    future = snapshot(3, feedback_received_at=datetime(2026, 11, 14, 20, tzinfo=KST))
    result = load([delayed_snapshot, future, earlier], [bar(10), bar(11), bar(12)])

    assert [row['source_snapshot_id'] for row in result['observations']] == [2]
    assert result['audit']['exclusions']['duplicate_source_day'] == 1
    assert result['audit']['exclusions']['published_after_cutoff'] == 1


def test_non_trigger_wait_does_not_become_an_original_trigger_plan():
    result = load([snapshot(entry_price_basis='next_open')], [bar(10), bar(11), bar(12)])

    assert result['observations'] == []
    assert result['audit']['exclusions']['not_canonical_wait_contract'] == 1


def test_eligible_population_excludes_late_publication_and_keeps_unknown_paths():
    no_entry = snapshot(1, target_price=150, stop_loss_price=120, response_payload={
        'tactical_action': 'watch_for_trigger', 'trigger_price': 130, 'chase_limit_price': 132,
    })
    missing = snapshot(2, symbol='000660')
    late = snapshot(3, symbol='000270', feedback_received_at=datetime(2026, 11, 10, 9, tzinfo=KST))
    immature = snapshot(
        4, symbol='051910', market_date=date(2026, 11, 12),
        created_at=datetime(2026, 11, 12, 20, tzinfo=KST),
        feedback_received_at=datetime(2026, 11, 12, 20, tzinfo=KST),
    )
    result = load([no_entry, missing, late, immature], [
        bar(10), bar(11), bar(12), bar(10, symbol='000660'),
    ])

    rows = {row['source_snapshot_id']: row for row in result['observations']}
    assert result['population_complete'] is True
    assert len(rows) == 3
    assert rows[1]['outcome'] == 'not_entered'
    assert rows[2]['censored_reason'] == 'missing_usable_horizon_bar'
    assert 3 not in rows
    assert result['audit']['exclusions']['not_published_before_original_next_open'] == 1
    assert result['audit']['late_publication_excluded_count'] == 1
    assert rows[4]['censored_reason'] == 'immature_horizon'
    assert result['audit']['outcomes'] == {'not_entered': 1, 'censored': 2}


@pytest.mark.parametrize('hour,minute', [(9, 0), (9, 1), (16, 0)])
def test_late_original_window_is_excluded_even_when_a_later_window_would_win(hour, minute):
    late = snapshot(feedback_received_at=datetime(2026, 11, 10, hour, minute, tzinfo=KST))
    result = load([late], [bar(10), bar(11, high_price=150), bar(12, high_price=150)])

    assert result['observations'] == []
    assert result['population_complete'] is True
    assert result['audit']['late_publication_excluded_count'] == 1
    assert result['audit']['publication_policy'] == 'strictly_before_original_next_session_open'


@pytest.mark.parametrize('updates', [
    {'captured_at': datetime(2026, 11, 14, 16, tzinfo=KST)},
    {'captured_at': datetime(2026, 11, 11, 10, tzinfo=KST)},
    {'volume': 0}, {'low_price': 200},
])
def test_future_unfinalized_halted_or_invalid_bars_remain_censored(updates):
    result = load([snapshot()], [bar(10), bar(11, **updates), bar(12)])

    assert result['observations'][0]['outcome'] == 'censored'
    assert result['observations'][0]['timeout_return_pct'] is None


def test_pullback_high_before_entry_cannot_prove_target_and_ambiguous_bar_is_stop_first():
    plan = snapshot(
        agent_name='signal-decider', suggested_holding_period='1 trading day',
        response_payload={'trigger_price': 100, 'chase_limit_price': 102},
    )
    uncertain_target = load([plan], [bar(10, open_price=110, high_price=130, close_price=100)])
    ambiguous = load([plan], [bar(10, high_price=130, low_price=85)])

    assert uncertain_target['observations'][0]['outcome'] == 'timeout'
    assert uncertain_target['observations'][0]['timeout_return_pct'] == 0
    assert ambiguous['observations'][0]['outcome'] == 'stop_first'
    assert ambiguous['observations'][0]['exit_price'] == 90


def test_below_trigger_opening_below_stop_never_creates_a_target_trade():
    plan = snapshot(
        agent_name='signal-decider', suggested_holding_period='1 trading day',
        response_payload={'trigger_price': 100, 'chase_limit_price': 102},
    )
    result = load([plan], [bar(10, open_price=85, low_price=80, high_price=130, close_price=125)])

    assert result['observations'][0]['outcome'] == 'not_entered'
    assert result['observations'][0]['timeout_return_pct'] is None


def test_gap_after_entry_uses_the_worse_open_in_its_simulated_stop_exit():
    result = load([snapshot()], [
        bar(10), bar(11, open_price=80, low_price=75, high_price=100, close_price=90), bar(12),
    ])

    row = result['observations'][0]
    assert row['outcome'] == 'stop_first'
    assert row['entry_price'] == 100
    assert row['exit_price'] == 80


def test_loader_failure_returns_explicit_unavailable_without_exception_payload():
    def unavailable(**_):
        raise OSError('private connection details')

    result = load_entry_expectancy_observations(
        as_of=datetime(2026, 11, 13, 17, tzinfo=KST), loader=unavailable,
    )

    assert result['population_complete'] is False
    assert result['observations'] == []
    assert result['audit']['reason'] == 'stored_evidence_unavailable'
    assert result['audit']['error_type'] == 'OSError'
    assert 'private' not in str(result)


def test_stored_adapter_contract_feeds_the_probability_model_without_relabeling():
    from app.orders.entry_expectancy import estimate_entry_expectancy

    source_days = [9, 10, 11, 12, 13, 16, 17, 18, 19, 20]
    entry_days = [10, 11, 12, 13, 16, 17, 18, 19, 20, 23]
    plans = [snapshot(
        key, agent_name='signal-decider', market_date=date(2026, 11, day),
        created_at=datetime(2026, 11, day, 20, tzinfo=KST),
        feedback_received_at=datetime(2026, 11, day, 20, tzinfo=KST),
        suggested_holding_period='1 trading day',
        response_payload={'trigger_price': 100, 'chase_limit_price': 100},
    ) for key, day in enumerate(source_days, start=1)]
    prices = [bar(
        day, high_price=125, captured_at=datetime(2026, 11, day, 17, tzinfo=KST),
    ) for day in entry_days]
    cutoff = datetime(2026, 11, 24, 17, tzinfo=KST)
    population = load(plans, prices, as_of=cutoff)
    estimate = estimate_entry_expectancy({
        'decision_agent_name': 'signal-decider', 'holding_horizon_sessions': 1,
        'trigger_price': 100, 'chase_limit_price': 100,
        'target_price': 120, 'stop_loss_price': 90,
    }, population['observations'], as_of=cutoff, round_trip_cost_bps=100,
        population_complete=population['population_complete'])

    assert population['audit']['outcomes'] == {'target_first': 10}
    assert estimate['status'] == 'available'
    assert estimate['p_entry'] is None
    assert estimate['evidence']['source_dates'] == 10


def test_current_generation_window_excludes_older_source_personas():
    old = snapshot(1, market_date=date(2026, 11, 6))
    result = load([old], [])

    assert result['observations'] == []
    assert result['audit']['generation_start'] == '2026-11-07'
    assert result['audit']['exclusions']['outside_current_generation_window'] == 1


def test_non_session_source_date_remains_an_explicit_unknown_cohort():
    weekend = snapshot(
        market_date=date(2026, 11, 8),
        created_at=datetime(2026, 11, 8, 20, tzinfo=KST),
        feedback_received_at=datetime(2026, 11, 8, 20, tzinfo=KST),
    )
    result = load([weekend], [bar(9), bar(10), bar(11)])

    assert result['observations'][0]['outcome'] == 'censored'
    assert result['observations'][0]['censored_reason'] == 'non_session_source_day'


def test_historical_snapshot_read_streams_both_market_claims_in_one_pass(monkeypatch):
    from sqlalchemy import event
    from sqlalchemy.orm import Session

    from app import db
    from app.orders.entry_expectancy_observations import _load_inputs

    with db.isolated_engine.connect() as connection:
        table = 'signal_decider_decision_snapshots'
        connection.exec_driver_sql(f'CREATE TEMP TABLE {table} AS SELECT * FROM {table} WITH NO DATA')
        connection.exec_driver_sql(f"""
            INSERT INTO {table}
                (id, market_date, symbol, agent_name, next_day_open_action, created_at, request_payload)
            SELECT n, '2026-11-09', '005930', 'signal-decider', 'wait', '2026-11-09 19:00+09',
                   CASE WHEN n = 130 THEN NULL ELSE json_build_object('symbol_day_context', json_build_object(
                       'market', 'KOSPI', 'company', json_build_object('market', CASE WHEN n = 129
                           THEN 'KOSDAQ' ELSE 'KRX' END))) END
            FROM generate_series(1, 130) n
        """)
        connection.commit()
        calls = []

        @event.listens_for(connection, 'before_cursor_execute')
        def record(_conn, cursor, statement, _params, _context, _many):
            if table in statement:
                calls.append((bool(getattr(cursor, 'name', None)), statement.count(f'{table}.request_payload')))

        monkeypatch.setattr(db, 'IsolatedSessionLocal', lambda: Session(bind=connection))
        rows = _load_inputs(start_date=date(2026, 11, 9), end_date=date(2026, 11, 10),
                            as_of=datetime(2026, 11, 10, 8, tzinfo=KST))['snapshots']
        claims = {r.id: (r.symbol_day_market_claim, r.company_market_claim) for r in rows}
        assert len(rows) == len(claims) == 130
        assert all(claims[i] == ('KOSPI', 'KRX') for i in range(1, 129))
        assert claims[129] == ('KOSPI', 'KOSDAQ')
        assert claims[130] == (None, None)
        assert calls == [(True, 1)]
