import json

import pytest

from app.analytics.wait_supplemental_asks import supplemental_asks


def sample():
    day = '2026-12-08'
    start = day + 'T09:00:04+09:00'
    observed = day + 'T08:30:00+09:00'
    terms = {
        'symbol': '005930',
        'decision_agent_name': 'signal-decider',
        'buy_direction': 'at_or_below',
        'trigger_price': 5600,
        'chase_limit_price': 5700,
        'target_price': 6100,
        'stop_loss_price': 5400,
    }
    row = dict(terms, source_snapshot_id=1, entry_session=day, source_day='2026-12-07', source_created_at=observed)
    watch = dict(
        terms,
        decision_snapshot_id=2,
        market_date=day,
        source_market_date=row['source_day'],
        tracking_started_at=start,
        observed_at=observed,
        quantity='7',
    )
    trade = {
        'kind': 'trade',
        'price': '5600',
        'source': 'kis_trade',
        'price_as_of': day + 'T09:01:00+09:00',
        'price_received_at': day + 'T09:01:01+09:00',
        'size': None,
        'quantity': '7',
        'requested_quantity': '7',
        'liquidity_verified': False,
        'execution_model': 'trade_touch_simulation',
    }
    record = dict(watch, entry=trade, events=[], exit=None, filled_quantity='7')
    ask = {
        'ask_price': '5550',
        'ask_size': 3,
        'source': 'kis_trade_packet_ask',
        'direction': 'at_or_below',
        'within_chase_limit': True,
        'trigger_price': '5600',
        'chase_limit_price': '5700',
        'price_as_of': trade['price_as_of'],
        'price_received_at': trade['price_received_at'],
    }
    return row, watch, record, ask


def run(tmp_path, row, watch, record, ask, aligned=None):
    folder = tmp_path / 'price-observations' / row['entry_session']
    folder.mkdir(parents=True, exist_ok=True)
    (folder / '2.ask-entry.json').write_text(json.dumps(ask))
    (folder / '2.watch.json').write_text(json.dumps(watch))
    bars = {('005930', row['entry_session']): (5650, 5800, 5490, 5520)}
    return supplemental_asks([row], bars, tmp_path / 'paper-ledger', {1: 2}, aligned or {}, {1: record})


def test_same_packet_ask_limits_frozen_trade_quantity_without_changing_the_ledger(tmp_path):
    row, watch, record, ask = sample()
    quotes, updated = run(tmp_path, row, watch, record, ask)
    assert quotes[1].price == 5550 and quotes[1].quantity == 3
    assert updated[1]['entry']['kind'] == 'ask'
    assert updated[1]['entry']['price_received_at'] == ask['price_received_at']
    assert record['entry']['kind'] == 'trade' and record['filled_quantity'] == '7'


@pytest.mark.parametrize('source', ['kis_orderbook_websocket', 'kis_orderbook_rest_confirmed'])
def test_later_orderbook_ask_cannot_exceed_frozen_quantity_or_replace_an_existing_ask(tmp_path, source):
    row, watch, record, ask = sample()
    ask.update(
        source=source,
        ask_size=12,
        price_as_of='2026-12-08T09:04:53+09:00',
        price_received_at='2026-12-08T09:04:54+09:00',
    )
    quotes, updated = run(tmp_path, row, watch, record, ask)
    assert quotes[1].quantity == 7 and quotes[1].ask_size == 12
    assert updated[1]['entry']['price_as_of'] == ask['price_as_of']
    ask['ask_price'] = '5510'
    preserved, _ = run(tmp_path, row, watch, record, ask, quotes)
    assert preserved == quotes


@pytest.mark.parametrize(
    'part,changes',
    [
        ('watch', {'symbol': '000660'}),
        ('watch', {'target_price': '6101'}),
        ('watch', {'quantity': '6'}),
        ('watch', {'tracking_started_at': '2026-12-08T09:04:00+09:00'}),
        ('ledger', {'decision_snapshot_id': 1}),
        ('ledger', {'stop_loss_price': '5420'}),
        ('ledger', {'events': [{'kind': 'path_gap', 'price_received_at': '2026-12-08T09:01:00+09:00'}]}),
        ('ledger', {'exit': {'price_as_of': '2026-12-08T09:01:01+09:00'}}),
        ('trade', {'kind': 'ask'}),
        ('trade', {'price_as_of': '2026-12-08T09:01:01+09:00'}),
        ('trade', {'source': 'unknown'}),
        ('trade', {'price': '0'}),
        ('ask', {'direction': 'at_or_above'}),
        ('ask', {'ask_size': True}),
        ('ask', {'ask_size': 0}),
        ('ask', {'ask_price': '5601'}),
        ('ask', {'trigger_price': '5601'}),
        ('ask', {'source': 'kis_orderbook_rest'}),
        ('ask', {'price_as_of': None}),
        ('ask', {'price_received_at': '2026-12-08T09:02:01+09:00'}),
    ],
)
def test_unverified_sidecar_leaves_trade_unmodified(tmp_path, part, changes):
    row, watch, record, ask = sample()
    {'watch': watch, 'ledger': record, 'trade': record['entry'], 'ask': ask}[part].update(changes)
    assert run(tmp_path, row, watch, record, ask) == ({}, {1: record})
