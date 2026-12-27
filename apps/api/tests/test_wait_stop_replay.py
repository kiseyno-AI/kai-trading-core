from datetime import UTC, datetime, timedelta

import pytest

from app.analytics.wait_payoff_replay import QuoteEntry, portfolio
from app.analytics.wait_quote_tape import Book

NOW = datetime(2026, 12, 22, 0, tzinfo=UTC)
DAYS = ['2026-12-22', '2026-12-23', '2026-12-24']
ROW = {
    'source_snapshot_id': 1,
    'symbol': '005930',
    'decision_agent_name': 'short-term-decider',
    'holding_horizon_sessions': 3,
    'entry_session': DAYS[0],
    'entry_session_open_at': NOW.isoformat(),
    'trigger_price': 10000,
    'stop_loss_price': 9700,
    'target_price': 11000,
    'chase_limit_price': 10100,
    'buy_direction': 'at_or_above',
    'horizon_end_at': '2026-12-24T15:30:00+09:00',
    'score': 4,
}
BARS = {(ROW['symbol'], d): (10000, 10500, 9900, 10400) for d in DAYS}


@pytest.mark.parametrize('stress', [False, True])
def test_wider_stop_limits_money_at_risk_after_depth_and_rounds_down(stress):
    def run(stop, depth, **kwargs):
        return portfolio(
            [ROW | {'stop_loss_price': stop}],
            DAYS,
            BARS,
            stress=stress,
            asks={1: QuoteEntry(10000, depth)},
            **kwargs,
        )

    wider = run(9400, 2, reference_stops={1: 9700})
    assert wider['return_pct'] == pytest.approx(run(9700, 1)['return_pct'])
    assert wider['risk']['max_fraction'] <= 1
    assert wider['risk']['downsized'] == 1
    assert run(9400, 1, reference_stops={1: 9700})['entries'] == 0
    assert run(9700, 2, reference_stops={1: 9700})['return_pct'] == run(9700, 2)['return_pct']
    with pytest.raises(ValueError):
        run(9400, 2, reference_stops={1: 10000})


def test_recovery_groups_do_not_count_a_stop_day_high_or_last_day_as_continued_decline():
    from app.analytics.wait_stop_replay import classify

    quote = QuoteEntry(10000, 2)
    bars = BARS | {('005930', DAYS[1]): (10000, 11100, 9600, 9800)}
    assert classify(ROW, DAYS, bars, quote) == 'other'
    bars['005930', DAYS[2]] = (9800, 10000, 9300, 9500)
    assert classify(ROW, DAYS, bars, quote) == 'below'
    bars['005930', DAYS[2]] = (9800, 11000, 9300, 9500)
    assert classify(ROW, DAYS, bars, quote) == 'reached'
    del bars['005930', DAYS[1]]
    assert classify(ROW, DAYS, bars, quote) is None
    assert classify(ROW, DAYS, BARS | {('005930', DAYS[2]): (9800, 10000, 9300, 9500)}, quote) == 'last'


def book(seconds, ask, bid=None):
    t = NOW + timedelta(seconds=seconds)
    return Book(ROW['symbol'], t, t, ask - 10 if bid is None else bid, ask, 50, 50)


def test_stop_selection_never_weakens_the_pre_entry_invalidation_or_budget_hurdle():
    from app.analytics.wait_stop_replay import choose_stop, replay_books

    assert choose_stop(ROW, 9990, 10000, 600, 'same') == 9700
    assert choose_stop(ROW, 9990, 10000, 600, 'wide') == 9400
    assert choose_stop(ROW, 9990, 10000, 600, 'strict') is None
    assert choose_stop(ROW, 9990, 10000, 600, 'bounded') == 9540
    assert replay_books([ROW], [book(0, 9710), book(10, 10000)], {1: 600}, 'wide', 'now')[0] == {}
    entries, stops = replay_books([ROW], [book(0, 10000), book(10, 9710), book(20, 11010)], {1: 600}, 'wide', 'now')
    assert stops[1] == 9400 and entries[1].exit_for(1) == (11000, 'target_first')


def test_retry_needs_a_later_valid_book_and_does_not_chase():
    from app.analytics.wait_stop_replay import replay_books

    def fills(row, path):
        return replay_books([row], path, {1: 500}, 'same', 'confirm')[0]

    assert not fills(ROW, [book(0, 10000), book(1, 10000), book(4, 10010)])
    assert fills(ROW, [book(0, 10000), book(3, 10000)])[1].price == 10000
    signal = ROW | {'decision_agent_name': 'signal-decider', 'buy_direction': 'at_or_below'}
    path = [book(0, 10000), book(2, 9930), book(2, 9940)]
    assert not fills(signal, path)
    assert fills(signal, path + [book(4, 9940)])[1].price == 9940


def test_same_book_size_control_isolates_exit_impact_and_records_funded_ids():
    filled: set[int] = set()
    bars = BARS | {('005930', DAYS[1]): (10000, 10200, 9550, 9600), ('005930', DAYS[2]): (10000, 11100, 9900, 10800)}
    args = {'asks': {1: QuoteEntry(10000, 2)}, 'reference_stops': {1: 9700}}
    plan = ROW | {'stop_loss_price': 9400}
    wide = portfolio([plan], DAYS, bars, **args)
    control = portfolio([plan], DAYS, bars, **args, original_exits=True, funded_ids=filled)
    assert filled == {1} and control['stop_first'] == 1 and wide['target_first'] == 1
    assert control['return_pct'] == pytest.approx(
        portfolio([ROW], DAYS, bars, asks={1: QuoteEntry(10000, 1)})['return_pct']
    )
    assert control['risk'] == wide['risk']


def test_same_packet_trough_cannot_confirm_a_new_pullback_and_late_receipt_does_not_pass_the_time_gate():
    from app.analytics.wait_stop_replay import opening_age, replay_books

    signal = ROW | {'decision_agent_name': 'signal-decider', 'buy_direction': 'at_or_below'}
    path = [book(0, 10000), book(0, 9900), book(3, 9950)]
    assert replay_books([signal], path, {1: 500}, 'same', 'confirm')[0] == {}
    record = {
        'entry': {
            'price_as_of': (NOW + timedelta(seconds=299)).isoformat(),
            'price_received_at': (NOW + timedelta(seconds=301)).isoformat(),
        }
    }
    assert opening_age(ROW, {1: record}) == 299


def test_latency_requires_a_subsequent_book_within_the_limit_and_expiry():
    from app.analytics.wait_stop_replay import replay_books

    def enter(path):
        return replay_books([ROW], path, {1: 500}, 'same', 'now', delayed=True)[0]

    assert not enter([book(0, 10000), book(0, 10000), book(1, 10010), book(6, 10000)])
    assert not enter([book(0, 10000), book(1, 9700), book(2, 10000)])
    assert enter([book(0, 10000), book(1, 10000)])[1].price == 10000


def test_persistent_declines_must_stay_below_stop_on_later_closes_and_never_trade_back_to_entry():
    from app.analytics.wait_stop_replay import cohorts

    bars = BARS | {('005930', DAYS[1]): (10000, 10500, 9550, 9600), ('005930', DAYS[2]): (9600, 9950, 9300, 9500)}

    def counts():
        return cohorts(
            [ROW], DAYS, bars, {1: QuoteEntry(10000, 10)}, {1: 500}, {1: {'entry': {'price_as_of': NOW.isoformat()}}}
        )

    assert counts()['persistent_subset']['count'] == counts()['below']['count'] == 1
    bars['005930', DAYS[2]] = (9600, 10000, 9300, 9500)
    assert 'persistent_subset' not in counts()
