from datetime import datetime, timedelta
import json

import pytest

from app.krx_archive.execution_evidence import evaluate
from app.quotes.research_tape import ResearchTape


def evidence(day='2026-12-18', ref='first', filled=True):
    key = day + ref
    submit = day + 'T10:00:02.700+09:00'
    broker = dict(odno=ref, pdno='005930', excg_id_dvsn_cd='KRX', ord_dt=day.replace('-', ''),
                  ord_tmd='100003', sll_buy_dvsn_cd='02', ord_dvsn_cd='00', ord_qty='2', ord_unpr='105',
                  rjct_qty='0', rmn_qty='0', cncl_yn='N' if filled else 'Y', cnc_cfrm_qty='0' if filled else '2',
                  avg_prvs='101' if filled else '0', tot_ccld_qty='2' if filled else '0', tot_ccld_amt='202' if filled else '0')
    order = dict(id=key, broker_order_id=ref, symbol='005930', broker_name='kis', venue='krx',
                 mode='live', side='buy', status='filled' if filled else 'canceled', limit_price='105.0000',
                 last_broker_sync_at=day+'T10:04:00+09:00', asset_class='stock',
                 quantity='2', raw_broker_payload=json.dumps({'order': broker}), updated_at=day+'T10:05:00+09:00')
    evidence = dict(version=1, session='krx_regular', venue='krx', symbol='005930', exchange='KRX',
                    order_type='limit', side='buy', submit_at=submit)
    event = dict(event_type='submit_acknowledged', broker_order_pk=key, observed_at=day+'T10:00:04+09:00',
                 updated_at=day+'T10:00:04+09:00', payload=json.dumps({'execution_quote_evidence': evidence}))
    fill = dict(idempotency_key='unique', quantity='2', price='101', side='buy', settlement_currency='KRW',
                filled_at=day+'T10:02:00+09:00', broker_order_pk=key, symbol='005930', updated_at=order['updated_at'])
    return {'broker_orders': [order], 'broker_order_events': [event], 'execution_fills': [fill] if filled else []}


def test_latest_book_receivable_by_submit_beats_future_trade_and_rest(tmp_path):
    at = datetime.fromisoformat('2026-12-18T10:00:01+09:00')
    tape = ResearchTape(str(tmp_path))
    tape.start()
    for source, delay, price in [('H0STASP0', 0, 99), ('H0STASP0', .2, 101),
                                 ('H0STCNT0', .5, 103), ('rest', 1, 104), ('rest_book', 1.5, 104),
                                 ('H0STASP0', 2, 105)]:
        tape.offer(dict(source=source, symbol='005930', observed_at=at, received_at=at+timedelta(seconds=delay),
                        ask=price, bid=price-1, bid_size=5, ask_size=10, price=price))
    # Both timestamps precede submission, but receipt predates the exchange clock.
    tape.offer(dict(source='H0STASP0', symbol='005930', observed_at=at+timedelta(seconds=1),
                    received_at=at+timedelta(seconds=.5), bid=102, ask=103, bid_size=5, ask_size=10))
    tape.stop()
    report = evaluate(evidence().__getitem__, tmp_path)
    assert report['matched'] == {'core_tape': 1}
    assert report['execution_bps_vs_touch'] == 0
    assert report['model']['status'] == 'insufficient_evidence'
    assert '005930' not in json.dumps(report)


def native(day='2026-12-18', ref='first', filled=True, **overrides):
    rows = evidence(day, ref, filled)
    ack = rows['broker_order_events'][0]
    book = json.loads(ack['payload'])['execution_quote_evidence']
    book.update(orderbook_at=day+'T10:00:01+09:00', received_at=day+'T10:00:02+09:00',
                source='kis_exchange_orderbook_time', bid='99', ask='100', bid_size='5', ask_size='5')
    book.update(overrides)
    ack['payload'] = json.dumps({'execution_quote_evidence': book})
    return rows


def combine(*snapshots):
    return {k: [row for rows in snapshots for row in rows[k]] for k in snapshots[0]}


def test_native_submission_and_zero_labels_require_verified_clocks_and_totals(tmp_path):
    partial = native(ref='partial')
    partial['execution_fills'][0]['quantity'] = '1'
    unknown = native(ref='unknown', filled=False)
    unknown['broker_orders'][0]['status'] = 'rejected'
    invalid = native(ref='invalid', filled=False)
    invalid['broker_orders'][0]['raw_broker_payload'] = '{}'
    rows = combine(
        native(), native(ref='second', filled=False), partial, unknown, invalid,
        native(ref='late', received_at='2026-12-18T10:00:02.800+09:00'),
        native(ref='old', orderbook_at='2026-12-18T09:59:59+09:00'),
        native(ref='other', symbol='000660'), native(ref='crossed', ask='98'),
        native(ref='clock', submit_at='2026-12-18T10:00:04+09:00'),
        native(ref='duplicate'), native(ref='duplicate'), native(day='2026-12-19'))
    report = evaluate(rows.__getitem__, tmp_path)
    assert report['matched'] == {'exec_ack': 2}
    assert report['model']['orders'] == 2 and report['model']['full_fills'] == 1
    assert report['execution_bps_vs_touch'] == 100
    assert sum(report['excluded'].values()) + 2 == report['orders'] == 13


def test_training_holds_out_whole_days_and_requires_mature_two_class_outcomes(tmp_path):
    from app.krx_archive.sessions import xkrx

    dates = xkrx().sessions_in_range('2026-11-23', '2026-12-18').date
    samples = [native(str(day), ref=str(i), filled=i < 2, ask_size='10' if i < 2 else '1')
               for day in dates for i in range(4)]
    rows = combine(*samples)
    model = evaluate(rows.__getitem__, tmp_path)['model']
    assert model['status'] == 'evaluated' and model['test_orders'] >= 10
    assert model['train_days'] + model['test_days'] == len(dates)
    assert model['brier'] < model['baseline_brier']
    for row in rows['broker_orders']:
        if row['status'] == 'canceled':
            row['updated_at'] = '2026-12-19T10:00:00+09:00'
    result = evaluate(rows.__getitem__, tmp_path)['model']
    assert result['status'] == 'insufficient_evidence' and 'brier' not in result


def test_weekly_totals_are_separate_and_cannot_fill_training_gaps(tmp_path, monkeypatch, capsys):
    from hashlib import sha256


    from app.krx_archive import execution_evidence

    dump = tmp_path / 'exec.dump'
    dump.write_bytes(b'PGDMP')
    snapshot = evidence()
    monkeypatch.setattr(execution_evidence, 'dump_rows', lambda _, table: iter(snapshot[table]))
    week = tmp_path / 'closed.json'
    body = dict(week_start='2026-12-14', window_start='2026-09-28', through='2026-12-18',
                advisory_only=True, schema_version='weekly-slippage-v1', coverage=dict(orders=90, filled=50, matched=20),
                estimates=[dict(side=s, order_type=k, session='regular', orders=20, filled=10, matched=4,
                                days=2, usable=False) for s in ('buy', 'sell') for k in ('limit', 'market')])
    digest = sha256(json.dumps(body, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    body['integrity'] = dict(algorithm='sha256', payload_sha256=digest,
                             canonicalization='json-sort-keys-compact-utf8-v1')
    week.write_text(json.dumps(body))
    args = ['--dump', str(dump), '--tape', str(tmp_path), '--weekly', str(week)]
    execution_evidence.main(args)
    report = json.loads(capsys.readouterr().out)
    assert report['weekly']['matched'] == 20
    assert report['matched'] == {} and report['model']['orders'] == 0
    body['coverage']['matched'] += 1
    week.write_text(json.dumps(body))
    with pytest.raises(ValueError):
        execution_evidence.main(args)


def test_ambiguous_records_and_invalid_order_clocks_cannot_become_labels(tmp_path):
    malformed = native(ref='malformed')
    order = malformed['broker_orders'][0]
    broker = json.loads(order['raw_broker_payload'])
    broker['order']['ord_tmd'] = '10003'
    order['raw_broker_payload'] = json.dumps(broker)
    duplicate = native(ref='duplicate')
    fill = duplicate['execution_fills'][0]
    fill.update(quantity='1', broker_fill_id='same')
    duplicate['execution_fills'].append(dict(fill, idempotency_key='second'))
    rows = combine(malformed, duplicate)
    assert evaluate(rows.__getitem__, tmp_path)['excluded'] == {'unverified_order': 2}


def test_sells_compare_with_bid_and_reverse_cost_sign(tmp_path):
    rows = native(bid='100', ask='103', side='sell')
    order = rows['broker_orders'][0]
    broker = json.loads(order['raw_broker_payload'])
    broker['order'].update(sll_buy_dvsn_cd='01', ord_dvsn_cd='01')
    order.update(side='sell', limit_price=None, raw_broker_payload=json.dumps(broker))
    rows['execution_fills'][0]['side'] = 'sell'
    event = rows['broker_order_events'][0]
    payload = json.loads(event['payload'])
    payload['execution_quote_evidence']['order_type'] = 'market'
    event['payload'] = json.dumps(payload)
    assert evaluate(rows.__getitem__, tmp_path)['execution_bps_vs_touch'] == -100


@pytest.mark.parametrize('table,changes', [
    ('execution_fills', dict(mode='paper')), ('execution_fills', dict(broker_name='other')),
    ('execution_fills', dict(payload='{"mode":"mock","simulated":true}')),
    ('execution_fills', dict(filled_at='2026-12-18T09:59:59+09:00')),
    ('execution_fills', dict(filled_at='2026-12-18T10:02:00')),
    ('execution_fills', dict(updated_at='2026-12-18T09:59:59+09:00')),
    ('execution_fills', dict(quote_notional='200')),
    ('broker_orders', dict(last_broker_sync_at='2026-12-18T09:59:59+09:00')),
    ('broker_orders', dict(last_broker_sync_at='2026-12-18T10:01:01+09:00')),
    ('broker_orders', dict(updated_at='2026-12-18T09:59:59+09:00')),
    ('broker_order_events', dict(updated_at='2026-12-18T09:59:59+09:00')),
])
def test_inconsistent_fill_scope_time_or_amount_cannot_train(tmp_path, table, changes):
    rows = native()
    rows[table][0].update(changes)
    assert evaluate(rows.__getitem__, tmp_path)['model']['orders'] == 0


@pytest.mark.parametrize('filled,changes', [
    (True, dict(avg_prvs='88888')), (True, dict(cncl_yn='Y')), (True, dict(rmn_qty='2')),
    (True, dict(rjct_qty='2')), (True, dict(avg_upr='102')), (True, dict(cnc_cfrm_qty='1')),
    (False, dict(cncl_yn='N', rmn_qty='0', rjct_qty='2', cnc_cfrm_qty='0')),
    (False, dict(cncl_yn='N', rmn_qty='2', cnc_cfrm_qty='0')),
    (False, dict(ord_ccld_status_name='미체결')), (False, dict(ord_st_dvsn_cd_name='거부')),
])
def test_broker_rejection_open_or_contradictory_fill_cannot_train(tmp_path, filled, changes):
    rows = native(filled=filled)
    order = rows['broker_orders'][0]
    broker = json.loads(order['raw_broker_payload'])
    broker['order'].update(changes)
    order['raw_broker_payload'] = json.dumps(broker)
    assert evaluate(rows.__getitem__, tmp_path)['model']['orders'] == 0


@pytest.mark.parametrize('symbol,expected', [('ABCDEF', 0), ('0001A0', 1)])
def test_canonical_krx_only(tmp_path, symbol, expected):
    rows = native(symbol=symbol)
    order = rows['broker_orders'][0]
    order.update(symbol=symbol, raw_broker_payload=order['raw_broker_payload'].replace('005930', symbol))
    rows['execution_fills'][0].update(symbol=symbol, mode='live', broker_name='kis', quote_notional='202.00')
    assert evaluate(rows.__getitem__, tmp_path)['model']['orders'] == expected


def test_transaction_start_metadata_does_not_replace_exchange_or_observation_clocks(tmp_path):
    rows = native()
    ack_tx = '2026-12-18T10:00:01+09:00'
    sync_tx = '2026-12-18T10:03:59+09:00'
    rows['broker_order_events'][0].update(created_at=ack_tx, updated_at=ack_tx)
    rows['broker_orders'][0].update(created_at=ack_tx, updated_at=sync_tx)
    rows['execution_fills'][0].update(
        created_at=sync_tx, updated_at=sync_tx, filled_at='2026-12-18T10:04:00+09:00',
        quote_notional='202.00000000', payload='{"fill_time_precision":"observed_upper_bound"}')
    assert evaluate(rows.__getitem__, tmp_path)['model']['full_fills'] == 1
    rows['execution_fills'][0]['filled_at'] = ack_tx
    assert evaluate(rows.__getitem__, tmp_path)['model']['orders'] == 0


@pytest.mark.parametrize('suffix', ['-wal', '-shm', '-journal'])
def test_unsealed_tape_never_supplies_observations(tmp_path, suffix):
    import sqlite3
    path = tmp_path / 'krx-2026-12-18.sqlite3'
    with sqlite3.connect(path) as db:
        db.execute('PRAGMA user_version = 1')
    db.close()
    path.with_name(path.name + suffix).touch()
    with pytest.raises(ValueError, match='closed tape'):
        evaluate(native().__getitem__, tmp_path)


def test_same_broker_number_on_distinct_verified_order_dates_is_not_a_replay(tmp_path):
    rows = combine(native(day='2026-12-17'), native(day='2026-12-18'))
    assert evaluate(rows.__getitem__, tmp_path)['matched'] == {'exec_ack': 2}
