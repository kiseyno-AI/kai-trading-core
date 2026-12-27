from datetime import UTC, datetime, timedelta

from app.analytics.wait_payoff_replay import QuoteEntry
from app.analytics.wait_quote_tape import Book
from app.analytics.wait_recovery_volatility import recovery_rates

DAYS = ['2026-12-21', '2026-12-22', '2026-12-23', '2026-12-24', '2026-12-28']
OPEN = datetime(2026, 12, 21, 0, tzinfo=UTC)


def signal(k):
    return {
        'decision_agent_name': 'signal-decider',
        'source_snapshot_id': k,
        'symbol': f'{k:06d}',
        'trigger_price': 10000,
        'stop_loss_price': 9800,
        'target_price': 11000,
        'chase_limit_price': 10000,
        'buy_direction': 'at_or_below',
        'entry_session': DAYS[0],
        'entry_session_open_at': OPEN.isoformat(),
        'holding_horizon_sessions': 5,
        'horizon_end_at': DAYS[-1] + 'T15:30:00+09:00',
        'source_created_at': (OPEN - timedelta(hours=1)).isoformat(),
    }


def test_matched_rates_keep_partial_rebounds_and_exclude_last_day_and_same_day_high():
    rows = [signal(k) for k in range(1, 5)]
    bars = {(r['symbol'], d): (9600, 9700, 9500, 9550) for r in rows for d in DAYS}
    for r in rows:
        bars[r['symbol'], DAYS[0]] = (9800, 11200, 9600, 9750)
    bars['000001', DAYS[1]] = (9750, 11100, 9700, 10900)
    bars['000003', DAYS[2]] = (9750, 10000, 9700, 9900)
    for d in DAYS[:-1]:
        bars['000004', d] = (10000, 10100, 9900, 10000)
    q = {k: QuoteEntry(10000, 10) for k in range(1, 5)}
    result = recovery_rates(rows, DAYS, bars, {1: 500, 2: 550, 3: 600, 4: 700}, q)
    assert result['lower']['eligible'] == 2
    assert result['lower']['reached'] == result['lower']['persistent'] == 1
    assert result['upper']['eligible'] == 1
    assert result['upper']['persistent'] == result['upper']['reached'] == 0
    assert result['upper']['last'] == 1
    assert result['matched']['mean_difference_pp'] == 50
    assert result['matched']['days'] == 1


def test_filter_uses_unquoted_peers_and_does_not_depend_on_later_receipts():
    from app.analytics.wait_recovery_volatility import analyze

    rows = [signal(i) for i in range(1, 4)]
    bars = {(r['symbol'], d): (10000, 10500, 9850, 10250) for r in rows for d in DAYS}
    path = []
    for sym in ('000001', '000003'):
        for offset, ask in enumerate((10000, 9950, 9960)):
            t = OPEN + timedelta(seconds=offset)
            path.append(Book(sym, t, t, ask - 10, ask, 50, 50))
    atr = {1: 500, 2: 600, 3: 700}
    # The only shortlisted signal is high-volatility among all timely decisions.
    results = analyze(rows, [rows[2]], DAYS, bars, atr, {}, {}, {DAYS[0]: sorted(path, key=lambda b: b.received)})
    band = results['band']['bounded_confirm']['paired']
    assert band['lower']['entries'] == 0
    assert band['upper']['entries'] == band['all']['entries'] == 1
    all_wait = results['all_wait']['bounded_confirm']['paired']
    assert all_wait['lower']['entries'] == all_wait['upper']['entries'] == 1
    assert all_wait['all']['risk']['max_fraction'] <= 1
    assert results['all_wait']['same_now']['paired']['all']['entries'] == 2
    assert results['all_wait']['bounded_confirm']['delayed']['all']['entries'] == 0
    assert 'one_tick' not in results['band']['bounded_confirm']
    assert band['all']['without_one_symbol_pct'] == [0, 0]
    assert band['lower']['without_one_symbol_pct'] is None
    assert 'without_one_symbol_pct' not in results['band']['same_now']['one_tick']['all']


def test_different_stop_days_or_distances_are_not_comparable():
    rows = [signal(k) for k in range(1, 4)]
    bars = {(r['symbol'], d): (9600, 9700, 9500, 9550) for r in rows for d in DAYS}
    bars['000001', DAYS[0]] = (10000, 10300, 9850, 10100)
    q = {k: QuoteEntry(10000, 10) for k in range(1, 4)}
    result = recovery_rates(rows, DAYS, bars, {1: 250, 2: 300, 3: 500}, q)
    assert result['matched']['days'] == 0
    assert result['matched']['mean_difference_pp'] is None
    result = recovery_rates(rows, DAYS, bars, {1: 250, 2: 450, 3: 500}, q)
    assert result['matched']['days'] == 1
    assert result['matched']['mean_difference_pp'] == 0
