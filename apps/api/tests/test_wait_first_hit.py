from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from app.analytics.wait_first_hit import Example, train

NOW = datetime(2026, 12, 22, 0, tzinfo=UTC)
SHORT = ('short-term-decider', 3)
SIGNAL = ('signal-decider', 5)


def decision(**overrides):
    return {
        'decision_agent_name': SHORT[0],
        'holding_horizon_sessions': SHORT[1],
        'symbol': '005930',
        'target_price': 11000,
        'stop_loss_price': 9700,
        'score': 4,
        'trigger_price': 10000,
        'chase_limit_price': 10100,
        'buy_direction': 'at_or_above',
        'entry_session': '2026-12-22',
        'source_snapshot_id': 19,
        'entry_session_open_at': NOW.isoformat(),
        'horizon_end_at': '2026-12-24T15:30:00+09:00',
    } | overrides


def prior():
    return [
        Example(SHORT, f'2026-12-{day:02d}', NOW - timedelta(days=1), (1, 0, 0, 0), k % 3, 0.0, 0.0)
        for day in range(1, 11)
        for k in range(6)
    ]


def test_only_published_mature_prior_same_lane_can_influence_the_forecast():
    rows = prior()
    out = train(rows, SHORT, NOW)
    assert out is not None
    noise = [
        replace(rows[0], lane=SIGNAL),
        replace(rows[0], lane=(SHORT[0], 2)),
        replace(rows[0], available_at=NOW + timedelta(seconds=1)),
        replace(rows[0], day='2026-12-22'),
    ]
    expected = out.predict(decision(), 10000, 1000)
    assert train(rows + noise, SHORT, NOW).predict(decision(), 10000, 1000) == expected
    assert sum(expected.probabilities) == pytest.approx(1)
    assert expected.probabilities == pytest.approx([1 / 3] * 3)
    assert train(rows[:6], SHORT, NOW) is None
    with pytest.raises(ValueError):
        out.predict(decision(holding_horizon_sessions=5), 10000, 1000)


def test_a_label_requires_complete_time_even_when_an_early_target_was_seen():
    from app.analytics.wait_first_hit import label
    from app.analytics.wait_payoff_replay import QuoteEntry

    row = decision()
    days = ['2026-12-22', '2026-12-23', '2026-12-24']
    bars = {(row['symbol'], d): (10000, 10500, 9500, 10000) for d in days}
    captures = {k: datetime.fromisoformat(k[1] + 'T21:00:00+09:00') for k in bars}
    quote = QuoteEntry(10000, 20, exit_bids=((1, 11000, 'target_first'),))
    assert label(row, days[:-1], bars, captures, quote, 500) is None
    hit = label(row, days, bars, captures, quote, 500)
    assert hit.outcome == 0
    assert hit.available_at >= datetime.fromisoformat(row['horizon_end_at'])
    # No timed bid. Day-one low may precede entry. A later downside gap counts in full.
    bars[row['symbol'], days[1]] = (9400, 11200, 9300, 10500)
    late = NOW + timedelta(days=6)
    captures[row['symbol'], days[1]] = late
    stopped = label(row, days, bars, captures, QuoteEntry(10000, 10), 500)
    assert stopped.outcome == 1 and stopped.available_at == late
    assert stopped.gap_loss == pytest.approx(0.03)
    del captures[row['symbol'], days[1]]
    assert label(row, days, bars, captures, QuoteEntry(10000, 10), 500) is None


def test_known_loss_and_timeout_are_costed_once_and_only_entry_data_is_used():
    from app.analytics.numeric_costs import PaperCosts

    model = train(prior(), SHORT, NOW)
    model = replace(model, gap_loss=0.01, timeout_move=-0.02)
    pred = model.predict(decision(), 10000, 1000)
    assert pred.net_pct == pytest.approx(100 * (PaperCosts().multiplier() * (1 + (0.10 - 0.04 - 0.02) / 3) - 1))
    assert model.predict(decision(entry_price=1, exit_price=1, outcome='timeout'), 10000, 1000) == pred


def test_paired_book_retests_forecast_after_first_ask_does_not_pay():
    from app.analytics.wait_pricing_replay import paired_entries
    from app.analytics.wait_quote_tape import Book

    sig = decision(decision_agent_name=SIGNAL[0], buy_direction='at_or_below', holding_horizon_sessions=5)
    path = [
        Book(sig['symbol'], NOW, NOW, 9990, 10000, 100, 20),
        Book(sig['symbol'], NOW + timedelta(seconds=2), NOW + timedelta(seconds=2), 9890, 9900, 100, 15),
    ]
    assert paired_entries([sig], None, path)[19].price == 10000
    assert paired_entries([sig], None, path, allow_entry=lambda r, price: price < 10000)[19].price == 9900


def test_insufficient_data_is_not_a_favorable_prediction_or_an_exit():
    from app.analytics.wait_first_hit_replay import comparison

    days = ['2026-12-22', '2026-12-23', '2026-12-24']
    row = decision()
    bars = {(row['symbol'], d): (10000, 10600, 9850, 10300) for d in days}
    from app.analytics.wait_payoff_replay import QuoteEntry

    orig = {19: QuoteEntry(10000, 100)}
    runs = comparison([row], days, bars, {19: 500}, orig, {19: None}, {}, None)
    assert runs['one_tick']['baseline']['entries'] == 1
    assert runs['one_tick']['fallback']['entries'] == 1
    assert runs['one_tick']['supported']['entries'] == runs['one_tick']['positive']['entries'] == 0
    model = train(prior(), SHORT, NOW)
    loss = replace(model, gap_loss=0.12)
    tested = comparison([row], days, bars, {19: 500}, orig, {19: loss}, {}, None)
    assert tested['one_tick']['supported']['entries'] == 1
    assert tested['one_tick']['fallback']['entries'] == tested['one_tick']['positive']['entries'] == 0


def test_rolling_evaluation_reports_conditional_rates_not_a_default_when_no_sample():
    from app.analytics.wait_first_hit_replay import calibration, rolling_models
    from app.analytics.wait_payoff_replay import QuoteEntry

    row = decision()
    model = rolling_models([row], prior(), NOW)
    tested = {19: replace(prior()[0], day=row['entry_session'], outcome=0)}
    observed = calibration([row], tested, {19: QuoteEntry(10000, 2)}, {19: 500}, model)
    assert observed['observed']['target_first'] == 1
    assert observed['brier'] == pytest.approx(2 / 3)
    assert observed['base_brier'] == pytest.approx(observed['brier'])
    assert calibration([row], tested, {}, {}, {19: None})['tested'] == 0
    assert rolling_models([row], prior(), NOW - timedelta(days=2))[19] is None


def test_overnight_opening_above_target_precedes_intraday_stop_but_no_price_improvement():
    from app.analytics.wait_payoff_replay import exit_price

    day = '2026-12-23'
    assert exit_price(decision(), (11200, 11400, 9500, 10100), 10000, day) == (11000, 'target_first')
    assert exit_price(decision(), (10500, 11400, 9500, 10100), 10000, day) == (9700, 'stop_first')


def test_unseen_future_bar_cannot_turn_a_partial_window_into_a_known_result():
    from app.analytics.wait_first_hit import label
    from app.analytics.wait_payoff_replay import QuoteEntry

    dates = ['2026-12-22', '2026-12-23', '2026-12-24']
    bars = {('005930', d): (10000, 11000, 9800, 11000) for d in dates}
    captures = {k: NOW for k in bars}
    bad = decision(horizon_end_at='2026-12-28T15:30:00+09:00')
    assert label(bad, dates, bars, captures, QuoteEntry(10000, 10), 500) is None


def test_higher_target_distance_and_tighter_stop_can_lower_probability_despite_higher_payoff():
    data = prior()
    sample = []
    for i, item in enumerate(data):
        sign = 1 if i % 2 else -1
        sample.append(replace(item, x=(1, sign, -sign, 0), outcome=int(sign > 0)))
    model = train(sample, SHORT, NOW)
    near = model.predict(decision(target_price=10300, stop_loss_price=9000), 10000, 500)
    far = model.predict(decision(), 10000, 500)
    assert near.probabilities[0] > far.probabilities[0]
    assert near.probabilities[1] < far.probabilities[1]
    assert 0 < far.probabilities[2] < 1
