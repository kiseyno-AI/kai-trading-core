"""Offline sensitivity of fixed WAIT candidates to quote coverage and price levels."""

import argparse
import json
from bisect import bisect_right
from collections import defaultdict
from dataclasses import replace
from datetime import date, datetime
from math import isfinite
from pathlib import Path

from sqlalchemy import select, text

from app.analytics.wait_payoff_replay import (
    entry_price,
    forecast,
    load_panel,
    portfolio,
    quoted_entry,
)
from app.analytics.weekly_portfolio_replay import _quote
from app.market.clock import KST
from app.orders.entry_expectancy_observations import holding_horizon_sessions


def bridge(rows, sessions, bars, asks, registered):
    """Sequential attribution. Counterfactual prices and sizes do not establish real fills."""
    common = {
        r['source_snapshot_id']
        for r in rows
        if r['source_snapshot_id'] in asks
        and r['entry_session'] in sessions
        and entry_price(r, bars[r['symbol'], r['entry_session']]) is not None
    }
    args = rows, sessions, bars
    return {
        'daily': portfolio(*args),
        'registered': portfolio(*args, fill_ids=registered),
        'common': portfolio(*args, fill_ids=common),
        'price': portfolio(*args, fill_ids=common, asks=asks, quote_stage='price'),
        'ask_entries': portfolio(*args, asks=asks, quote_stage='price'),
        'depth': portfolio(*args, asks=asks, quote_stage='quantity', displayed=True),
        'quantity': portfolio(*args, asks=asks, quote_stage='quantity'),
        'observed': portfolio(*args, asks=asks),
    }


def equivalent(first, later, cutoff):
    """Only a unique pre-open republication of the same feedback can supply a missing ask."""
    return bool(
        first.get('feedback')
        and first.get('h')
        and datetime.fromisoformat(first['pub'])
        <= datetime.fromisoformat(later['pub'])
        < datetime.fromisoformat(cutoff)
        and all(
            first[k] == later[k]
            for k in ('feedback', 'day', 'symbol', 'role', 'sc', 'h', 'tact', 'basis', 'policy', 'levels')
        )
    )


def _inputs(snapshots):
    from app.db import IsolatedSessionLocal
    from app.db_models import SignalDeciderDecisionSnapshot as Snapshot

    with IsolatedSessionLocal() as db:
        db.execute(text('SET TRANSACTION READ ONLY'))
        db.execute(text("SET LOCAL statement_timeout = '60s'"))
        tech = Snapshot.request_payload['symbol_day_context']['technical_snapshot']
        fields = {
            uid: (feedback, snapshot or {})
            for uid, feedback, snapshot in db.execute(
                select(Snapshot.id, Snapshot.feedback_id, tech).where(Snapshot.id.in_([s.id for s in snapshots]))
            )
        }
    meta, atr = {}, {}
    for s in snapshots:
        feedback, values = fields[s.id]
        payload = s.response_payload
        if values.get('symbol') == s.symbol and values.get('market_date') == s.market_date.isoformat():
            value = float(values.get('atr_14') or 0)
            if isfinite(value) and value > 0:
                atr[s.id] = value
        meta[s.id] = {
            'feedback': feedback,
            'day': s.market_date.isoformat(),
            'role': s.agent_name,
            'symbol': s.symbol,
            'sc': float(payload['confidence_score_10']),
            'h': holding_horizon_sessions(s),
            'pub': max(s.created_at, s.feedback_received_at or s.created_at).isoformat(),
            'tact': payload.get('tactical_action') or 'wait',
            'basis': s.entry_price_basis,
            'policy': s.policy_version,
            'levels': [
                float(v or 0)
                for v in (
                    payload.get('trigger_price'),
                    payload.get('chase_limit_price'),
                    s.target_price,
                    s.stop_loss_price,
                )
            ],
        }
    return meta, atr


def align(rows, meta, ledger, bars, asks):
    """Retain the original decision. Join independently recorded price observations in memory only."""
    versions = defaultdict(list)
    for uid, info in meta.items():
        versions[info['feedback']].append(uid)
    linked, registered = {}, set()
    prices = dict(asks)
    for r in rows:
        day, uid = r['entry_session'], r['source_snapshot_id']
        original = meta[uid]
        if (ledger / day / f'{uid}.json').is_file():
            registered.add(uid)
            linked[uid] = uid
            continue
        possible = [
            k
            for k in versions[original['feedback']]
            if k != uid
            and equivalent(original, meta[k], r['entry_session_open_at'])
            and (ledger / day / f'{k}.json').is_file()
        ]
        if len(possible) != 1 or (r['symbol'], day) not in bars:
            continue
        alt = possible[0]
        record = json.loads((ledger / day / f'{alt}.json').read_bytes())
        if (
            record.get('decision_snapshot_id') != alt
            or record.get('market_date') != day
            or record.get('symbol') != r['symbol']
            or record.get('decision_agent_name') != r['decision_agent_name']
            or record.get('buy_direction') != r['buy_direction']
            or record.get('source_market_date') != r['source_day']
            or any(
                float(record[k] or 0) != r[k]
                for k in ('trigger_price', 'chase_limit_price', 'target_price', 'stop_loss_price')
            )
        ):
            continue
        linked[uid] = alt
        quote = quoted_entry(
            r | {'source_snapshot_id': alt, 'source_created_at': meta[alt]['pub']}, record, bars[r['symbol'], day]
        )
        if quote:
            prices[uid] = quote
    return registered, linked, prices


def tick(price):
    """KRX ordinary shares, KRW. Do not apply this schedule to ETF prices."""
    return (1, 5, 10, 50, 100, 500, 1000)[bisect_right((2000, 5000, 20000, 50000, 200000, 500000), price)]


def net_ratio(row, price, ticks):
    """Exec's 50 bp non-spread budget plus a spread sensitivity for missing synchronous bids."""
    if type(ticks) is not int or ticks not in (0, 1, 2) or not 0 < row['stop_loss_price'] < price:
        raise ValueError('unsupported price or spread')
    bid = price
    for _ in range(ticks):
        bid -= tick(bid - 1)
    if bid <= 0:
        raise ValueError('invalid synthetic bid')
    cost = price * (0.005 + 2 * (price - bid) / (price + bid))
    return (row['target_price'] - price - cost) / (price - row['stop_loss_price'] + cost)


def revised(row, atr, variant):
    """Apply fixed, rounded distance tests to the original anchor without improving an absent fill."""
    if variant not in {'original', 'entry', 'stop', 'target', 'combined'} or not isfinite(atr) or atr <= 0:
        raise ValueError('invalid level test')
    out = row.copy()
    short = row['decision_agent_name'] == 'short-term-decider'
    anchor = row['trigger_price']
    if variant in ('entry', 'combined'):
        if short:
            out['chase_limit_price'] = anchor
        else:
            out['entry_floor'] = (anchor + row['stop_loss_price']) / 2
    if variant in ('stop', 'combined'):
        stop = anchor - (0.5 if short else 1.0) * atr
        out['stop_loss_price'] = min(row['stop_loss_price'], stop - stop % tick(stop))
    if variant in ('target', 'combined'):
        target = anchor + (1.0 if short else 1.5) * atr
        out['target_price'] = min(row['target_price'], target - target % tick(target))
        out['chase_limit_price'] = min(out['chase_limit_price'], out['target_price'] - tick(out['target_price'] - 1))
    return out


def in_band(row, price):
    trigger = row['trigger_price']
    if not row['stop_loss_price'] < price <= row['chase_limit_price']:
        return False
    if row['buy_direction'] == 'at_or_above':
        return trigger <= price
    return row.get('entry_floor', 0) <= price <= trigger


def recheck_exit(row, quote, record, bar):
    """Re-evaluate stored bids only after this specific ask. Stop using the path at a recording gap."""
    start = datetime.fromisoformat(record['entry']['price_received_at'])
    bids = []
    for event in record['events']:
        if event['kind'] == 'path_gap':
            break
        if event['kind'] != 'bid':
            continue
        try:
            price = float(event['price'])
            if row['stop_loss_price'] < price < row['target_price']:
                continue
            bid = _quote(event)
        except (ValueError, TypeError, KeyError, OverflowError):
            continue
        if (
            not start < bid.as_of
            or bid.as_of.astimezone(KST).date().isoformat() != row['entry_session']
            or type(bid.size) is not int
            or bid.size <= 0
            or not bar[2] <= price <= bar[1]
        ):
            continue
        reason = 'stop_first' if price <= row['stop_loss_price'] else 'target_first'
        bids.append((bid.size, price, reason))
        if bid.size >= quote.quantity:
            break
    return replace(quote, same_day_exit=None, bid_size=None, exit_bids=tuple(bids))


def _execution(rows, bars, asks, atr, records, variant):
    """Freeze the shortlist, size before the session and test the first recorded eligible ask only."""
    plans, quotes = [], {}
    for original in rows:
        uid = original['source_snapshot_id']
        row = revised(original, atr[uid], variant)
        if not 0 < row['stop_loss_price'] < row['trigger_price'] <= row['chase_limit_price'] < row['target_price']:
            raise ValueError('infeasible revised plan')
        plans.append(row)
        quote = asks.get(uid)
        if not quote or not in_band(row, quote.price):
            continue
        quotes[uid] = recheck_exit(row, quote, records[uid], bars[row['symbol'], row['entry_session']])
    return plans, quotes


def evaluate(rows, sessions, bars, asks, atr, records, recent):
    """Replay independent price changes with identical ex-ante candidates and capital."""
    results = {}
    recent_sessions = [d for d in sessions if d >= recent]
    if not recent_sessions:
        raise ValueError('recent window cannot be empty')
    baseline = {}
    for variant in ('original', 'entry', 'stop', 'target', 'combined'):
        plans, eligible = _execution(rows, bars, asks, atr, records, variant)
        if variant == 'original':
            baseline = eligible
        by_id = {p['source_snapshot_id']: p for p in plans}

        screened = {
            ticks: {uid: q for uid, q in eligible.items() if net_ratio(by_id[uid], q.price, ticks) >= 1.8}
            for ticks in (0, 1, 2)
        }
        quotes = screened[1]
        same_filter = {uid: baseline[uid] for uid in quotes}
        at_trigger = {uid for uid in quotes if net_ratio(by_id[uid], by_id[uid]['trigger_price'], 1) >= 1.8}
        mature = [p for p in plans if p['horizon_end_at'][:10] <= sessions[-1]]
        out = {
            'one_tick': portfolio(plans, sessions, bars, asks=quotes),
            'also_passes_at_trigger': portfolio(plans, sessions, bars, asks=quotes, fill_ids=at_trigger),
            'original_exits': portfolio(rows, sessions, bars, asks=same_filter),
            'adverse': portfolio(plans, sessions, bars, asks=quotes, adverse=True),
            'stress': portfolio(plans, sessions, bars, asks=quotes, stress=True),
            'mature': portfolio(mature, sessions, bars, asks=quotes),
            'recent': portfolio(plans, recent_sessions, bars, asks=quotes),
            'no_ratio_screen': portfolio(plans, sessions, bars, asks=eligible),
            'zero_spread': portfolio(plans, sessions, bars, asks=screened[0]),
            'two_ticks': portfolio(plans, sessions, bars, asks=screened[2]),
        }
        for run in out.values():
            run['without_qualifying_ask'] = run.pop('without_ask')
        results[variant] = out
    return results


def study(as_of: datetime, ledger: Path, lookback_days: int, recent: str):
    """Compare fixed shortlists without regenerating agents, plans or ledger evidence."""
    groups, sessions, bars, strict, _, snapshots = load_panel(as_of, ledger, lookback_days)
    meta, atr = _inputs(snapshots)
    results = {}
    for role, group in groups.items():
        historical = [r for r in group if r['entry_session'] <= sessions[-1]]
        shortlist = [r for r in historical if (forecast(r, group)['band_net_pct'] or 0) > 0]
        registered, linked, aligned = align(historical, meta, ledger, bars, strict)
        records = {}
        for row in historical:
            uid = row['source_snapshot_id']
            if uid in aligned:
                records[uid] = json.loads((ledger / row['entry_session'] / f'{linked[uid]}.json').read_bytes())
        daily = {r['source_snapshot_id']: entry_price(r, bars[r['symbol'], r['entry_session']]) for r in shortlist}
        common = [uid for uid, price in daily.items() if price and uid in aligned]
        additional = {uid for uid in records if uid not in strict}
        future = [r for r in group if r['entry_session'] > sessions[-1]]
        verified = bridge(shortlist, sessions, bars, aligned, set(linked))
        variants = evaluate(shortlist, sessions, bars, aligned, atr, records, recent)
        # Separate archived exits from replaying the bid path at the simulated size.
        verified['resized_bids'] = variants['original']['no_ratio_screen']
        results[role] = {
            'candidates': len(shortlist),
            'bar_entries': sum(v is not None for v in daily.values()),
            'common': len(common),
            'extra_ask_records': len(additional),
            'extra_on_shortlist': len(additional.intersection(daily)),
            'mean_price_delta_bps': sum((aligned[uid].price / daily[uid] - 1) * 10000 for uid in common)
            / len(common)
            if common
            else None,
            'next_session': {
                'plans': len(future),
                'trigger_ratio_pass': [
                    sum(net_ratio(r, r['trigger_price'], n) >= 1.8 for r in future) for n in (0, 1, 2)
                ],
            },
            'strict_ids': bridge(shortlist, sessions, bars, strict, registered),
            'verified_revisions': verified,
            'variants': variants,
            'all_wait_control': evaluate(historical, sessions, bars, aligned, atr, records, recent),
        }
    return {'start': sessions[0], 'through': sessions[-1], 'recent_from': recent, 'roles': results}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--as-of', type=datetime.fromisoformat, required=True)
    parser.add_argument('--ledger', type=Path, required=True)
    parser.add_argument('--lookback-days', type=int, default=180)
    parser.add_argument('--recent-from', type=date.fromisoformat, required=True)
    opt = parser.parse_args()
    print(json.dumps(study(opt.as_of, opt.ledger, opt.lookback_days, opt.recent_from.isoformat()), allow_nan=False))
