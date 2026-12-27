"""Read-only sensitivity for WAIT entries where a trade preceded the first verified ask."""

import json
from datetime import datetime
from pathlib import Path

from app.analytics.wait_payoff_replay import _shares, quoted_entry
from app.analytics.weekly_portfolio_replay import _quote
from app.market.clock import KST

_SOURCES = {'kis_trade_packet_ask', 'kis_orderbook_websocket', 'kis_orderbook_rest_confirmed'}
_LEVELS = ('trigger_price', 'chase_limit_price', 'target_price', 'stop_loss_price')


def _replacement(row, record, watch, ask, bar):
    trade = record['entry']
    frozen = _shares(record['quantity'])
    price = float(trade['price'])
    if row['buy_direction'] == 'at_or_above':
        eligible = row['trigger_price'] <= price <= row['chase_limit_price']
    elif row['buy_direction'] == 'at_or_below':
        eligible = price <= row['trigger_price']
    else:
        return None
    if (
        not eligible
        or not row['stop_loss_price'] < price < row['target_price']
        or not bar[2] <= price <= bar[1]
        or trade['source'] != 'kis_trade'
        or trade['execution_model'] != 'trade_touch_simulation'
        or trade['liquidity_verified'] is not False
        or ask['source'] not in _SOURCES
        or ask['within_chase_limit'] is not True
        or ask['direction'] != row['buy_direction']
        or type(ask['ask_size']) is not int
        or ask['ask_size'] <= 0
        or any(
            _shares(q) != frozen
            for q in (watch['quantity'], record['filled_quantity'], trade['quantity'], trade['requested_quantity'])
        )
        or any(
            watch[k] != record[k]
            for k in (
                'decision_snapshot_id',
                'market_date',
                'source_market_date',
                'symbol',
                'decision_agent_name',
                'buy_direction',
            )
        )
        or any(float(watch[k]) != row[k] for k in _LEVELS)
        or any(float(ask[k]) != row[k] for k in _LEVELS[:2])
    ):
        return None
    first = _quote(trade)
    entry = {
        'kind': 'ask',
        'price': ask['ask_price'],
        'size': ask['ask_size'],
        'source': ask['source'],
        'price_as_of': ask['price_as_of'],
        'price_received_at': ask['price_received_at'],
        'requested_quantity': str(frozen),
        'quantity': str(min(frozen, ask['ask_size'])),
        'execution_model': 'top_ask_simulation',
        'liquidity_verified': True,
    }
    later = _quote(entry)
    if (
        first.as_of.astimezone(KST).date().isoformat() != row['entry_session']
        or first.as_of > later.as_of
        or first.received > later.received
        or any(
            not datetime.fromisoformat(row['source_created_at'])
            <= datetime.fromisoformat(e['observed_at'])
            <= datetime.fromisoformat(e['tracking_started_at'])
            <= first.as_of
            for e in (watch, record)
        )
    ):
        return None
    for event in record['events']:
        if event['kind'] == 'path_gap' and datetime.fromisoformat(event['price_received_at']) <= later.received:
            return None
    if record.get('exit') and datetime.fromisoformat(record['exit']['price_as_of']) <= later.received:
        return None
    updated = record | {
        'entry': entry,
        'filled_quantity': entry['quantity'],
        'unfilled_quantity': str(frozen - int(entry['quantity'])),
    }
    quote = quoted_entry(row, updated, bar)
    return (quote, updated) if quote else None


def supplemental_asks(rows, bars, ledger: Path, linked, aligned, records):
    """Add only dated first asks linked to the same pre-existing trade watch. Leave inputs intact."""
    quotes, updated = dict(aligned), dict(records)
    for row in rows:
        uid, day = row['source_snapshot_id'], row['entry_session']
        record = records.get(uid)
        if uid in aligned or uid not in linked or not record or (record.get('entry') or {}).get('kind') != 'trade':
            continue
        key = linked[uid]
        folder = ledger.parent / 'price-observations' / day
        try:
            watch = json.loads((folder / f'{key}.watch.json').read_bytes())
            ask = json.loads((folder / f'{key}.ask-entry.json').read_bytes())
            result = _replacement(row | {'source_snapshot_id': key}, record, watch, ask, bars[row['symbol'], day])
        except (OSError, KeyError, ValueError, OverflowError, TypeError):
            continue
        if result:
            quotes[uid], updated[uid] = result
    return quotes, updated
