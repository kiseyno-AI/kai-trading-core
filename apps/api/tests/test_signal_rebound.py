import json
from datetime import date, datetime
from types import SimpleNamespace

import pytest

from app.core.settings import settings
from app.market.clock import KST
from app.orders import signal_rebound

NOW = datetime(2026, 11, 30, 22, tzinfo=KST)
TRADE_DATE = date(2026, 12, 1)


def decision(day, symbol='005930', score=4.5, **updates):
    return SimpleNamespace(
        **{
            'id': day,
            'symbol': symbol,
            'market_date': date(2026, 11, day),
            'created_at': datetime(2026, 11, day, 20, tzinfo=KST),
            'feedback_received_at': None,
            'agent_name': 'signal-decider',
            'next_day_open_action': 'wait',
            'decision_action': 'wait',
            'entry_price_basis': 'trigger_limit',
            'target_price': 110,
            'stop_loss_price': 95,
            'suggested_holding_period': '3-5 trading days',
            'request_payload': {'symbol_day_context': {'market': 'KOSPI'}},
            'response_payload': {'trigger_price': 100, 'chase_limit_price': 101, 'confidence_score_10': score},
            **updates,
        }
    )


def bar(day, **updates):
    return SimpleNamespace(
        **{
            'trade_date': date(2026, 11, day),
            'captured_at': datetime(2026, 11, day, 19, tzinfo=KST),
            'open_price': 100,
            'low_price': 98,
            'high_price': 110,
            'close_price': 105,
            'symbol': '005930',
            'volume': 100,
            'source': 'test',
            **updates,
        }
    )


@pytest.fixture
def stored(monkeypatch):
    data = {'snapshots': [decision(day) for day in (9, 10, 11, 30)], 'bars': [bar(day) for day in (10, 11, 12)]}
    monkeypatch.setattr(settings, 'agent_generation_start_date', date(2026, 11, 7))
    monkeypatch.setattr(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', 50.0)
    monkeypatch.setattr(signal_rebound, '_load_inputs', lambda **_: data)
    return data


def load():
    return signal_rebound.load_signal_edges(as_of=NOW, target_trade_date=TRADE_DATE)


def test_positive_edge_uses_three_prior_dates_ten_neutral_dates_and_round_trip_cost(stored):
    edges = load()
    assert list(edges) == [30]
    assert edges[30]['source_dates'] == 3
    assert edges[30]['entry_session'] == '2026-12-01'
    assert edges[30]['score'] == 4.5
    assert edges[30]['net_pct'] == pytest.approx(1.79024495877)
    json.dumps(edges, allow_nan=False)


def test_day_one_miss_with_later_missing_bars_does_not_discard_valid_evidence(stored):
    stored['snapshots'].append(decision(12))
    stored['bars'].append(bar(13, open_price=105, low_price=101))
    assert load()[30]['source_dates'] == 3
    stored['bars'][-1].low_price = 100
    assert load() == {}


def test_mature_missing_or_retroactively_known_outcomes_cannot_be_dropped(stored):
    stored['snapshots'].append(decision(12))
    assert load() == {}
    stored['bars'].append(bar(13, captured_at=datetime(2026, 11, 30, 21, tzinfo=KST)))
    assert load() == {}


def test_evidence_from_another_band_or_horizon_does_not_complete_the_minimum(stored):
    stored['snapshots'][0] = decision(9, score=3.9)
    assert load() == {}
    stored['snapshots'][0] = decision(9, suggested_holding_period='4 trading days')
    assert load() == {}


def test_stricter_live_cost_can_remove_the_edge(stored, monkeypatch):
    monkeypatch.setattr(settings, 'signal_decider_next_open_non_spread_round_trip_cost_bps', 250)
    assert load() == {}


def test_candidate_must_be_published_and_for_the_original_entry_session(stored):
    assert signal_rebound.load_signal_edges(as_of=NOW, target_trade_date=date(2026, 12, 2)) == {}
    stored['snapshots'][-1].created_at = datetime(2026, 12, 1, 9, tzinfo=KST)
    assert load() == {}
    assert (
        signal_rebound.load_signal_edges(as_of=datetime(2026, 12, 1, 10, tzinfo=KST), target_trade_date=TRADE_DATE)
        == {}
    )


def test_sunday_publication_and_monday_refresh_share_the_exact_48_day_window(stored):
    stored['snapshots'][-1] = decision(
        24, market_date=date(2026, 12, 24), created_at=datetime(2026, 12, 27, 10, tzinfo=KST)
    )
    dates = (datetime(2026, 12, 27, 14, tzinfo=KST), datetime(2026, 12, 28, 8, tzinfo=KST))
    weekend, refresh = [
        signal_rebound.load_signal_edges(as_of=at, target_trade_date=date(2026, 12, 28)) for at in dates
    ]
    assert weekend[24]['history_start'] == '2026-11-09'
    assert weekend == refresh


def test_forecast_rejects_short_term_and_immature_or_invalid_signal_input(stored):
    for invalid in (
        decision(30, agent_name='short-term-decider'),
        decision(30, score=True),
        decision(30, score=float('inf')),
        decision(30, suggested_holding_period='6 trading days'),
        decision(30, stop_loss_price=101),
        decision(30, next_day_open_action='reject'),
        decision(30, created_at=datetime(2026, 11, 27, 20, tzinfo=KST)),
    ):
        stored['snapshots'][-1] = invalid
        assert load() == {}


def test_newer_good_outcomes_are_ignored_until_their_full_horizon_matures(stored):
    stored['snapshots'][0] = decision(27)
    stored['bars'][0] = bar(30)
    assert load() == {}


def test_same_date_siblings_share_one_vote_and_gaps_are_not_clipped_to_the_stop(stored):
    stored['snapshots'].append(decision(9, symbol='000660', id=999))
    stored['bars'].append(bar(10, symbol='000660', low_price=95))
    # Source date 9 averages +10% and −5%, followed by two +10% dates.
    edge = load()[30]
    assert edge['source_dates'] == 3
    assert edge['net_pct'] == pytest.approx(1.21624, abs=0.0001)
    stored['bars'][-1] = bar(10, symbol='000660', high_price=105)
    stored['bars'].append(bar(11, symbol='000660', low_price=50, open_price=50))
    assert load() == {}


def test_execution_coefficients_reconstruct_original_net_and_keep_timeout_gains_fixed(stored):
    # Two equal-weight siblings on each of the first two dates, one target on the third.
    stored['snapshots'].extend([decision(9, symbol='000660', id=900), decision(10, symbol='000270', id=901)])
    stored['bars'].append(bar(10, symbol='000660', low_price=95))
    stored['bars'].extend(bar(day, symbol='000270', high_price=106) for day in (11, 12, 13, 16, 17))
    edge = load()[30]
    assert edge['target_weight'] == pytest.approx(2 / 13)
    assert edge['loss_units'] == pytest.approx(0.5 / 13)
    assert edge['gain_pct'] == pytest.approx(2.5 / 13)
    gross = edge['target_weight'] * 0.10 + edge['gain_pct'] / 100 - edge['loss_units'] * 0.05
    assert 100 * ((1 + gross) * (1 - edge['cost_bps'] / 10_000) - 1) == pytest.approx(edge['net_pct'])


def test_fifth_session_exit_skips_year_end_and_uses_the_exchange_close():
    from app.orders.signal_entry_policy import signal_close_exit_at

    assert signal_close_exit_at(date(2026, 12, 28)) == '2027-01-05T15:19:00+09:00'


def test_missing_maturity_invalidates_only_the_matching_band(stored, monkeypatch):
    original = signal_rebound.load_entry_expectancy_observations

    def incomplete(**kwargs):
        data = original(**kwargs)
        data['observations'][0]['horizon_end_at'] = None
        return data

    monkeypatch.setattr(signal_rebound, 'load_entry_expectancy_observations', incomplete)
    assert load() == {}
