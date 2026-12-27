import pytest

from app.analytics.wait_payoff_replay import QuoteEntry
from app.analytics.wait_price_paths import bridge


def plan(**changes):
    return {
        'source_snapshot_id': 1,
        'symbol': '005930',
        'decision_agent_name': 'short-term-decider',
        'source_day': '2026-12-24',
        'entry_session': '2026-12-28',
        'horizon_end_at': '2026-12-30T15:30:00+09:00',
        'holding_horizon_sessions': 3,
        'buy_direction': 'at_or_above',
        'trigger_price': 10000,
        'chase_limit_price': 10100,
        'target_price': 11000,
        'stop_loss_price': 9700,
    } | changes


def test_bridge_preserves_reservations_and_separates_coverage_from_execution():
    rows = [plan(source_snapshot_id=i, symbol=str(i)) for i in range(4)]
    session = '2026-12-28'
    bars = {(str(i), session): (10000, 11200, 9900, 10500) for i in range(4)}
    quotes = {3: QuoteEntry(10050, 1)}
    stages = bridge(rows, [session], bars, quotes, {2, 3})
    assert [s['entries'] for s in stages.values()] == [4, 2, 1, 1, 1, 1, 1, 1]
    assert stages['registered']['return_pct'] == pytest.approx(stages['daily']['return_pct'] / 2)
    assert stages['price']['return_pct'] < stages['common']['return_pct']
    assert stages['quantity']['return_pct'] < stages['price']['return_pct']
    assert stages['observed']['open'] == 1


def test_only_equivalent_revisions_available_before_the_same_open_can_supply_quotes():
    from app.analytics.wait_price_paths import equivalent

    row = plan()
    original = {
        'feedback': 25,
        'sc': 4.3,
        'h': 3,
        'pub': '2026-12-24T20:00:00+09:00',
        'levels': [10000, 10100, 11000, 9700],
        'symbol': '005930',
        'role': row['decision_agent_name'],
        'day': row['source_day'],
        'tact': 'wait',
        'basis': 'trigger_limit',
        'policy': 'a',
    }
    other = original | {'pub': '2026-12-25T02:00:00+09:00'}
    cutoff = '2026-12-28T09:00:00+09:00'
    assert equivalent(original, other, cutoff)
    for changes in (
        {'pub': cutoff},
        {'sc': 4.2},
        {'feedback': 26},
        {'h': 2},
        {'levels': [10000, 10100, 11050, 9700]},
        {'symbol': '000660'},
        {'role': 'signal-decider'},
        {'tact': 'avoid_chase'},
    ):
        assert not equivalent(original, other | changes, cutoff)


def test_an_extra_tick_can_erase_a_small_margin_above_exec_floor():
    from app.analytics.wait_price_paths import net_ratio, tick

    r = plan(trigger_price=26300, chase_limit_price=26300, stop_loss_price=24250, target_price=30500)
    assert tick(20000 - 1) == 10 and tick(20000) == 50
    assert net_ratio(r, 26300, 0) > 1.8
    assert net_ratio(r, 26300, 1) == pytest.approx(1.800747)
    assert net_ratio(r, 26300, 2) < 1.8
    with pytest.raises(ValueError):
        net_ratio(r, 26300, -1)


def test_level_adjustments_only_admit_original_asks_and_use_frozen_atr():
    from app.analytics.wait_price_paths import in_band, revised

    original = plan()
    tactical = revised(original, 705, 'combined')
    assert tactical['stop_loss_price'] == 9640 and tactical['target_price'] == 10700
    assert not in_band(tactical, 10010)
    assert in_band(tactical, 10000)
    swing = plan(buy_direction='at_or_below', decision_agent_name='signal-decider')
    assert revised(swing, 700, 'stop')['stop_loss_price'] == 9300
    adjusted = revised(swing, 700, 'entry')
    assert in_band(adjusted, 9850) and not in_band(adjusted, 9840)
    assert original['stop_loss_price'] == 9700
    with pytest.raises(ValueError):
        revised(swing, 0, 'stop')


def test_changed_stop_must_not_reuse_the_original_stop_exit():
    from app.analytics.wait_price_paths import recheck_exit

    entry = QuoteEntry(10000, 5, (9690, 'stop_first'), 10, 8)
    sell = {
        'price_as_of': '2026-12-28T09:30:00+09:00',
        'price_received_at': '2026-12-28T09:30:01+09:00',
        'size': 7,
        'price': '9690',
        'kind': 'bid',
    }
    record = {'entry': {'price_received_at': '2026-12-28T09:15:00+09:00'}, 'events': [sell]}
    bar = (10000, 11000, 9500, 9700)
    changed = plan(stop_loss_price=9500)
    assert recheck_exit(changed, entry, record, bar).exit_for(5) is None
    record['events'] = [
        sell
        | {
            'price': '10500',
            'price_as_of': '2026-12-28T09:14:59+09:00',
            'price_received_at': '2026-12-28T09:15:01+09:00',
        },
        sell | {'price': '10500', 'size': 1},
        sell,
    ]
    assert recheck_exit(plan(target_price=10500), entry, record, bar).exit_for(5) == (9690, 'stop_first')
    record['events'] = [sell | {'price': '10510'}, sell]
    assert recheck_exit(plan(target_price=10500), entry, record, bar).exit_for(5) == (10510, 'target_first')


def test_one_tick_comparison_isolates_the_exec_gate_from_the_price_change():
    from app.analytics.wait_price_paths import evaluate

    session = '2026-12-28'
    rows = [plan(source_snapshot_id=1), plan(symbol='004100', source_snapshot_id=2)]
    bars = {(r['symbol'], session): (10000, 10500, 9900, 10300) for r in rows}
    asks = {1: QuoteEntry(10000, 10), 2: QuoteEntry(10050, 10)}
    history = {k: {'entry': {'price_received_at': '2026-12-28T09:10:00+09:00'}, 'events': []} for k in asks}
    result = evaluate(rows, [session], bars, asks, {1: 1000, 2: 1000}, history, '2026-12-28')
    assert result['original']['one_tick']['entries'] == 2
    assert result['entry']['one_tick']['entries'] == 1
    assert result['stop']['one_tick']['entries'] == 0
    assert result['entry']['recent']['entries'] == 1
    assert result['stop']['original_exits']['entries'] == 0


def test_an_aligned_quote_preserves_the_original_key_and_rejects_ambiguous_revisions(tmp_path):
    import json

    from app.analytics.wait_price_paths import align

    day = '2026-12-28'
    source = plan(source_created_at='2026-12-24T20:00:00+09:00', entry_session_open_at='2026-12-28T09:00:00+09:00')
    first = {
        'feedback': 25,
        'sc': 4.3,
        'h': 3,
        'pub': source['source_created_at'],
        'levels': [10000, 10100, 11000, 9700],
        'symbol': source['symbol'],
        'role': source['decision_agent_name'],
        'day': source['source_day'],
        'tact': 'wait',
        'basis': 'trigger_limit',
        'policy': 'a',
    }
    other = first | {'pub': '2026-12-25T02:00:00+09:00'}
    bars = {(source['symbol'], day): (10000, 10500, 9800, 10100)}
    entry = {
        'kind': 'ask',
        'size': 8,
        'quantity': '5',
        'requested_quantity': '5',
        'price': '10000',
        'price_as_of': '2026-12-28T09:03:00+09:00',
        'price_received_at': '2026-12-28T09:03:01+09:00',
        'liquidity_verified': True,
        'execution_model': 'top_ask_simulation',
    }
    data = source | {
        'source_market_date': source['source_day'],
        'market_date': day,
        'decision_snapshot_id': 2,
        'tracking_started_at': '2026-12-28T09:01:00+09:00',
        'entry': entry,
        'quantity': '5',
        'filled_quantity': '5',
    }
    (tmp_path / day).mkdir()
    (tmp_path / day / '2.json').write_text(json.dumps(data))
    registered, linked, quotes = align([source], {1: first, 2: other}, tmp_path, bars, {})
    assert not registered and linked == {1: 2}
    assert set(quotes) == {1} and quotes[1].price == 10000
    (tmp_path / day / '3.json').write_text(json.dumps(data | {'decision_snapshot_id': 3}))
    assert not align([source], {1: first, 2: other, 3: other}, tmp_path, bars, {})[2]


def test_price_attribution_does_not_change_the_assumed_order_of_day_one_extremes():
    session = '2026-12-28'
    row = plan()
    bars = {(row['symbol'], session): (10050, 11200, 9900, 10300)}
    stages = bridge([row], [session], bars, {1: QuoteEntry(10000, 100)}, {1})
    for stage in ('common', 'price', 'quantity'):
        assert stages[stage]['target_first'] == 1
    assert stages['price']['return_pct'] > stages['common']['return_pct']
    assert stages['observed']['open'] == 1


def test_stop_can_fill_the_resized_holding_before_a_larger_target_bid():
    from app.analytics.wait_payoff_replay import portfolio
    from app.analytics.wait_price_paths import recheck_exit

    day = '2026-12-28'
    row = plan()
    bar = (10000, 11000, 9650, 10300)
    bid = {
        'price_as_of': day + 'T09:30:00+09:00',
        'price_received_at': day + 'T09:30:01+09:00',
        'kind': 'bid',
        'size': 99,
        'price': '9690',
    }
    target = bid | {
        'price_as_of': day + 'T09:31:00+09:00',
        'price_received_at': day + 'T09:31:01+09:00',
        'size': 100,
        'price': '11000',
    }
    record = {'entry': {'price_received_at': day + 'T09:15:00+09:00'}, 'events': [bid, target]}
    quote = recheck_exit(row, QuoteEntry(10000, 100), record, bar)
    result = portfolio([row], [day], {(row['symbol'], day): bar}, asks={1: quote})
    assert result['stop_first'] == 1
    assert quote.exit_for(100) == (11000, 'target_first')
    record['events'] = [bid, {'kind': 'path_gap'}, target]
    assert recheck_exit(row, quote, record, bar).exit_for(100) is None


def test_signal_can_earn_an_eligible_ratio_only_after_a_pullback():
    from app.analytics.wait_price_paths import evaluate

    day = '2026-12-28'
    row = plan(
        decision_agent_name='signal-decider',
        buy_direction='at_or_below',
        trigger_price=6210,
        chase_limit_price=6300,
        stop_loss_price=5740,
        target_price=6880,
    )
    bars = {(row['symbol'], day): (5810, 7550, 5560, 7550)}
    records = {1: {'entry': {'price_received_at': day + 'T09:03:00+09:00'}, 'events': []}}
    out = evaluate([row], [day], bars, {1: QuoteEntry(5770, 10)}, {1: 690}, records, day)['stop']
    assert out['one_tick']['entries'] == 1
    assert out['also_passes_at_trigger']['entries'] == 0
