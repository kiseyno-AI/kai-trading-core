"""Offline evidence for KRX full fills, using only closed local snapshots."""

from __future__ import annotations

import argparse
from bisect import bisect_left
from collections import Counter, defaultdict
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
import json
from operator import attrgetter
from pathlib import Path
import re
from statistics import mean

from app.market.symbol_codes import is_canonical_krx_short_code

from .history import dump_rows, read_archive
from .sessions import xkrx
from .times import source_time


MAX_BOOK_AGE = timedelta(seconds=3)
_ACK = {'submit_acknowledged', 'submit_acknowledged_degraded'}


@dataclass(frozen=True)
class _Order:
    key: str
    symbol: str
    submit: datetime
    broker: datetime
    known: datetime
    buy: bool
    quantity: int
    limit: int | None
    amount: int
    evidence: dict


def _integer(raw, *, minimum=1):
    n = Decimal(str(raw))
    if not n.is_finite() or not minimum <= n < 10**20 or n != n.to_integral_value():
        raise ValueError('invalid amount')
    return int(n)


def _verify_terminal(row, status, quantity, amount):
    # Explicit cancellation, rejection, and outstanding quantity take priority
    # over any local description of a zero fill. Require a closed remainder.
    if any(_integer(row.get(k, 0), minimum=0) for k in ('rjct_qty', 'rmn_qty', 'ord_uncc_qty', 'nccs_qty')):
        raise ValueError('rejected or outstanding quantity')
    flag = str(row.get('cncl_yn') or '').strip()
    canceled = _integer(row.get('cnc_cfrm_qty', 0), minimum=0)
    if status == 'canceled':
        if flag != 'Y' or canceled != quantity or row.get('rmn_qty') is None:
            raise ValueError('unconfirmed cancellation')
    elif canceled or flag not in ('', 'N'):
        raise ValueError('inconsistent cancellation')
    labels = {'filled': ('filled', '체결', '체결완료'), 'canceled': ('canceled', '취소'), 'expired': ('expired', '만료')}
    statuses = [str(row[k]).strip().lower() for k in ('ord_ccld_status_name', 'ord_st_dvsn_cd_name', 'ord_sts_name')
                if row.get(k)]
    if (any(value not in labels[status] for value in statuses)
            or (status == 'expired' and (not statuses or row.get('rmn_qty') is None))):
        raise ValueError('unsupported terminal status')
    kind = ' '.join(str(row.get(k, '')) for k in ('sll_buy_dvsn_cd_name', 'sll_buy_dvsn_name', 'ord_dvsn_name'))
    if re.search('거부|실패|reject|fail', kind, re.I) or (status != 'canceled' and re.search('취소|cancel', kind, re.I)):
        raise ValueError('contradictory order kind')
    # KIS can round average fill prices to whole KRW.
    fields = ['average_fill_price', 'avg_prvs', 'avg_upr', 'avg_pric']
    if quantity == 1:
        fields.append('trd_prc')
    for field in fields:
        if row.get(field) in (None, ''):
            continue
        avg = Decimal(str(row[field]))
        if (not avg.is_finite() or (not amount and avg != 0)
                or (amount and (not 1 <= avg < 10**14 or abs(avg - Decimal(amount) / quantity) >= 1))):
            raise ValueError('inconsistent broker average')


def _verified_amount(order, row, fills, quantity, limit):
    # A cancelled/expired order needs explicit broker zeros, never just absent fills.
    complete = order['status'] == 'filled'
    amount = _integer(row['tot_ccld_amt'], minimum=0)
    _verify_terminal(row, order['status'], quantity, amount)
    expected = quantity if complete else 0
    fill_ids = [f['broker_fill_id'] for f in fills if f.get('broker_fill_id')]
    if (len(set(fill_ids)) != len(fill_ids)
            or _integer(row['tot_ccld_qty'], minimum=0) != expected or bool(amount) != complete
            or sum(_integer(f['quantity']) for f in fills) != expected
            or any(f['symbol'] != order['symbol'] or f['side'] != order['side']
                   or f.get('settlement_currency') != 'KRW' or not f['idempotency_key'] for f in fills)
            or len({f['idempotency_key'] for f in fills}) != len(fills)):
        raise ValueError('unsupported fill')
    total = Decimal(0)
    for fill in fills:
        price = Decimal(fill['price'])
        if (not price.is_finite() or not 1 <= price < 10**14
                or (limit and (price > limit if order['side'] == 'buy' else price < limit))):
            raise ValueError('invalid fill price')
        # Raw Exec fills inherit mode/broker via their order FK. Enriched
        # exports and payload fields must agree whenever they supply either.
        payload = json.loads(fill['payload']) if fill.get('payload') else {}
        shares = _integer(fill['quantity'])
        for facts in (fill, payload):
            if (facts.get('mode', 'live') != 'live' or facts.get('broker_name', 'kis') != 'kis'
                    or facts.get('provider', 'kis') != 'kis' or facts.get('simulated')
                    or facts.get('settlement_currency_conflict') or facts.get('base_quantity') is not None
                    or (facts.get('quote_notional') is not None
                        and abs(_integer(facts['quote_notional']) - price * shares) > shares * Decimal('0.00005'))):
                raise ValueError('inconsistent fill scope or notional')
        total += price * shares
    if abs(total - amount) > expected * Decimal('0.00005'):
        raise ValueError('unverified total')
    return amount


def _order(order, event, fills):
    """Validate identity and terminal evidence without assuming a rejected order was unfilled."""
    evidence = json.loads(event['payload'])['execution_quote_evidence']
    row = {k.lower(): v for k, v in json.loads(order['raw_broker_payload'])['order'].items()}
    buy = order['side'] == 'buy'
    kind = {'00': 'limit', '11': 'limit', '01': 'market'}[row['ord_dvsn_cd']]
    quantity = _integer(order['quantity'])
    limit = _integer(order['limit_price']) if kind == 'limit' else None
    if (order['side'] not in ('buy', 'sell') or not order['broker_order_id'].strip()
            or not is_canonical_krx_short_code(order['symbol']) or order.get('asset_class') != 'stock'
            or row['odno'] != order['broker_order_id'] or row['pdno'] != order['symbol']
            or row['excg_id_dvsn_cd'] != 'KRX' or row['sll_buy_dvsn_cd'] != ('02' if buy else '01')
            or _integer(row['ord_qty']) != quantity or (limit and _integer(row['ord_unpr']) != limit)
            or str(row.get('orgn_odno') or '').strip('0 ') or row.get('rvse_cncl_dvsn_cd') == '01'
            or evidence['exchange'] != 'KRX' or evidence['session'] != 'krx_regular'
            or evidence['side'] != order['side'] or evidence['symbol'] != order['symbol']
            or evidence['order_type'] != kind or type(evidence['version']) is not int or evidence['version'] != 1
            or order['venue'].lower() not in ('kis', 'krx') or evidence['venue'].lower() != order['venue'].lower()):
        raise ValueError('inconsistent identity')

    if not re.fullmatch('[0-9]{8}', row['ord_dt']) or not re.fullmatch('[0-9]{6}', row['ord_tmd']):
        raise ValueError('incomplete broker clock')
    submit = source_time(evidence['submit_at'])
    broker = datetime.strptime(row['ord_dt'] + row['ord_tmd'], '%Y%m%d%H%M%S').replace(tzinfo=submit.tzinfo)
    day = submit.date().isoformat()
    if not (xkrx().is_session(day) and xkrx().session_open(day) <= submit.replace(microsecond=0)
            <= broker < xkrx().session_close(day) - timedelta(minutes=10) and broker <= submit + MAX_BOOK_AGE):
        raise ValueError('unsupported session or clock')

    amount = _verified_amount(order, row, fills, quantity, limit)
    sync = source_time(order['last_broker_sync_at'])
    observed = source_time(event['observed_at'])
    # PostgreSQL now() is the transaction start. A fresh insert may have
    # created_at == updated_at before the actual observation in that transaction.
    event_update = source_time(event['updated_at'])
    order_update = source_time(order['updated_at'])
    if (not max(submit, broker) <= observed <= sync or order_update < submit
            or (event_update < submit and (event_update.date() != submit.date()
                                          or source_time(event['created_at']) != event_update))):
        raise ValueError('invalid acknowledgement or sync clock')
    known = max(order_update, event_update, sync, observed)
    for fill in fills:
        filled = source_time(fill['filled_at'])
        updated = source_time(fill['updated_at'])
        if not (max(submit, broker) <= filled <= sync and submit <= updated):
            raise ValueError('invalid fill clock')
        known = max(known, updated, filled)
    return _Order(order['broker_order_id'], order['symbol'], submit, broker, known, buy, quantity,
                  limit, amount, evidence)


def _sealed_stat(path: Path):
    for suffix in ('-wal', '-shm', '-journal'):
        sidecar = path.with_name(path.name + suffix)
        if sidecar.is_symlink() or sidecar.exists():
            raise ValueError('expected a closed tape')
    if not path.exists():
        return None
    stat = path.lstat()
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns


@contextmanager
def read_closed_tape(path: Path):
    """Read schema v1 without writing sidecars. A missing day allows Exec-only matching."""
    before = _sealed_stat(path)
    if before is None:
        yield None
        return
    with read_archive(path) as db:
        if db.execute('PRAGMA user_version').fetchone() != (1,):
            raise ValueError('unsupported tape version')
        yield db
    if _sealed_stat(path) != before:
        raise ValueError('tape changed during analysis')


def _tape_books(path, orders):
    """One scan per date. Keep only the latest observable book per submission."""
    with read_closed_tape(path) as db:
        if db is None:
            return {}
        targets = defaultdict(list)
        submit_time = attrgetter('submit')
        for order in sorted(orders, key=submit_time):
            targets[order.symbol].append(order)
        opened = xkrx().session_open(orders[0].submit.date().isoformat())
        latest = {}
        for symbol, quoted, received, *book in db.execute("""
                SELECT symbol, observed_at, received_at, bid, ask, bid_size, ask_size
                FROM observations WHERE source='H0STASP0'"""):
            if symbol not in targets:
                continue
            seen, at = source_time(received), source_time(quoted)
            if not at <= seen <= at + MAX_BOOK_AGE:
                continue
            group = targets[symbol]
            for i in range(bisect_left(group, seen, key=submit_time), len(group)):
                order = group[i]
                if order.submit > at + MAX_BOOK_AGE:
                    break
                if not opened <= at <= order.broker <= at + MAX_BOOK_AGE:
                    continue
                previous = latest.get(order.key)
                if not previous or previous[0] < (at, seen):
                    latest[order.key] = (at, seen), book
                elif previous[0] == (at, seen) and previous[1] != book:
                    latest[order.key] = (at, seen), None
    return {key: values for key, (_, values) in latest.items()}


def _book(order, books):
    if order.key in books:
        return 'core_tape', books[order.key]
    evidence = order.evidence
    if evidence.get('source') == 'kis_exchange_orderbook_time':
        at = source_time(evidence['orderbook_at'])
        seen = source_time(evidence['received_at'])
        opened = xkrx().session_open(order.submit.date().isoformat())
        if (opened <= at <= seen <= order.submit <= at + MAX_BOOK_AGE
                and at <= order.broker <= at + MAX_BOOK_AGE):
            return 'exec_ack', [evidence[k] for k in ('bid', 'ask', 'bid_size', 'ask_size')]
    raise ValueError('no fresh pre-submit book')


def _model(samples):
    """Fit a smoothed conditional full-fill frequency with a frozen chronological holdout."""
    days = sorted({s[0] for s in samples})
    result = dict(status='insufficient_evidence', orders=len(samples), full_fills=sum(s[3] for s in samples),
                  days=len(days))
    if len(days) < 13:
        return result
    split = max(10, 3 * len(days) // 4)
    train = [(key, label) for day, known, key, label in samples if day < days[split] and known < days[split]]
    test = [(key, label) for day, _, key, label in samples if day >= days[split]]
    train_days = len({day for day, known, _, _ in samples if day < days[split] and known < days[split]})
    result.update(train_orders=len(train), train_days=train_days, test_orders=len(test), test_days=len(days) - split,
                  test_from=days[split].isoformat(), late_labels=len(samples) - len(train) - len(test))
    positive = sum(label for _, label in train)
    if train_days < 10 or len(train) < 30 or len(test) < 10 or min(positive, len(train) - positive) < 5:
        return result
    prior = positive / len(train)
    counts = Counter(key for key, _ in train)
    successes = Counter(key for key, label in train if label)
    # Four observations at the pooled train rate shrink sparse cells towards the baseline.
    rates = {k: (successes[k] + 4 * prior) / (n + 4) for k, n in counts.items()}
    result.update(status='evaluated', baseline_brier=mean((prior - label)**2 for _, label in test),
                  brier=mean((rates.get(key, prior) - label)**2 for key, label in test),
                  unseen_test_orders=sum(k not in rates for k, _ in test),
                  train_full_fill_rate=prior, test_full_fill_rate=mean(y for _, y in test))
    return result


def evaluate(rows, tape: Path) -> dict:
    """Produce aggregates only. Never export order identifiers or account information."""
    events, fills = defaultdict(list), defaultdict(list)
    for event in rows('broker_order_events'):
        if event['event_type'] in _ACK:
            events[event['broker_order_pk']].append(event)
    for fill in rows('execution_fills'):
        fills[fill['broker_order_pk']].append(fill)
    days = defaultdict(list)
    excluded: Counter[str] = Counter()
    matched: Counter[str] = Counter()
    count = 0
    for record in rows('broker_orders'):
        count += 1
        if record['broker_name'] != 'kis' or record['mode'] != 'live':
            excluded['outside_scope'] += 1
        elif record['status'] not in ('filled', 'canceled', 'expired'):
            excluded['unsupported_status'] += 1
        elif len(events[record['id']]) != 1:
            excluded['missing_or_ambiguous_ack'] += 1
        else:
            try:
                order = _order(record, events[record['id']][0], fills[record['id']])
            except (ValueError, KeyError, TypeError, AttributeError, InvalidOperation, OverflowError):
                excluded['unverified_order'] += 1
                continue
            days[order.submit.date()].append(order)
    samples = []
    spent = difference = 0
    for day, orders in sorted(days.items()):
        # Match Exec's (broker day, order number) identity. Numbers may recur on another day.
        keys = Counter(o.key for o in orders)
        books = _tape_books(tape / f'krx-{day}.sqlite3', orders)
        for order in orders:
            if keys[order.key] != 1:
                excluded['duplicate_order'] += 1
                continue
            try:
                source, book = _book(order, books)
                bid, ask, bid_size, ask_size = map(_integer, book or [])
                if bid >= ask:
                    raise ValueError('crossed book')
            except (ValueError, KeyError, TypeError, InvalidOperation, OverflowError):
                excluded['missing_or_invalid_book'] += 1
                continue
            matched[source] += 1
            price, depth = (ask, ask_size) if order.buy else (bid, bid_size)
            crosses = order.limit is None or (order.limit >= price if order.buy else order.limit <= price)
            key = (order.buy, order.limit is None, crosses, order.quantity <= depth)
            samples.append((day, order.known.date(), key, bool(order.amount)))
            if order.amount:
                touch = price * order.quantity
                spent += touch
                difference += (1 if order.buy else -1) * (order.amount - touch)
    return dict(advisory_only=True, orders=count, excluded=dict(excluded), matched=dict(matched),
                execution_bps_vs_touch=10_000 * difference / spent if spent else None,
                model=_model(samples))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--dump', type=Path, required=True)
    parser.add_argument('--tape', type=Path, required=True)
    parser.add_argument('--weekly', type=Path)
    args = parser.parse_args(argv)
    if (not args.dump.is_file() or args.dump.is_symlink()
            or not args.tape.is_dir() or args.tape.is_symlink()):
        parser.error('expected a private Exec backup and a closed tape directory')
    before = args.dump.stat()
    with args.dump.open('rb') as stream:
        if stream.read(5) != b'PGDMP':
            parser.error('expected a PostgreSQL custom-format backup')
    report = evaluate(lambda table: dump_rows(args.dump, table), args.tape)
    after = args.dump.stat()
    if (before.st_ino, before.st_mtime_ns, before.st_size) != (after.st_ino, after.st_mtime_ns, after.st_size):
        raise ValueError('backup changed during analysis')
    if args.weekly:
        from app.analytics.numeric_costs import forecast_costs

        week = json.loads(args.weekly.read_text(encoding='utf-8'))
        forecast_costs(date.fromisoformat(week['week_start']), week)
        weekly = {key: week['coverage'][key] for key in ('orders', 'filled', 'matched')}
        if not 0 <= weekly['matched'] <= weekly['filled'] <= weekly['orders']:
            raise ValueError('invalid weekly coverage')
        report['weekly'] = dict(weekly, window_start=week['window_start'], through=week['through'])
    print(json.dumps(report, sort_keys=True, allow_nan=False))


if __name__ == '__main__':
    try:
        main()
    except Exception as exc:
        raise SystemExit(f'Unable to validate offline evidence ({type(exc).__name__})') from None
