from datetime import date

from app.orders.exec_integration import SignalDeciderExecIntegrationService as Service


def test_passive_stream_sample_is_stable_per_day_without_displacing_priority_watches():
    passive = {f'{i:06d}': [{'passive_wait_observation': True}] for i in range(1, 101)}
    groups = {
        **passive,
        '999999': [{'held_position': True}, {'passive_wait_observation': True}],
        '999998': [{'monitoring_state': 'reconciling'}],
        '999997': [{'broker_order_id': 'test'}],
        '999996': [{'intent': 'intraday_watch_buy', 'status': 'planned', 'trigger_price': 11000},
                   {'passive_wait_observation': True}],
        '999995': [{'monitoring_state': 'watching_target_stop', 'open_quantity': 2, 'target_price': 20000}],
        '000000': [],
    }

    def rank(day, data=groups):
        return Service._prioritized_runtime_symbols_for_realtime(data, market_date=date(2026, 12, day))

    order = rank(21)
    assert order[:5] == ['999999', '999995', '999998', '999996', '999997']
    assert order[-1] == '000000'
    assert set(order[5:-1]) == passive.keys()
    assert order == rank(21, dict(reversed(list(groups.items()))))
    assert set(order[5:39]) != set(sorted(passive)[:34])
    assert set(order[5:39]) != set(rank(22)[5:39])
    assert sorted(passive, key=lambda s: Service._passive_wait_key(date(2026, 12, 21), s)) == order[5:-1]
