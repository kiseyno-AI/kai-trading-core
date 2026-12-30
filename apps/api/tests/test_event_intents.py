from datetime import datetime, timedelta

import pytest

from app.agent_cli.shadow import digest
from app.analytics.event_intents import build_stock_intent
from app.krx_archive.access import KST
from app.krx_archive.sessions import xkrx


def stock_case(strategy):
    """Synthetic, post-opening observation for the two prospective lanes."""
    session = '2027-01-04'
    symbol = '005930'
    opening = datetime(2027, 1, 4, 10, tzinfo=KST)
    now = opening + timedelta(minutes=8)
    horizon = 3 if strategy == 'short' else 20
    identity = {'symbol': symbol, 'session': session, 'cutoff': (opening - timedelta(minutes=12)).isoformat()}
    levels = ({'invalidate_at_bps': 102.0408} if strategy == 'short'
              else {'benchmark': '069500', 'invalidation': 'material_amendment_or_withdrawal'})
    result = {
        **identity, **levels, 'advisory_only': True, 'horizon_sessions': horizon,
        'status': 'hypothesis', 'evidence_quality': 'observed',
    }
    if strategy == 'short':
        result.update(direction='higher', decision={'view': 'continuation', 'invalidation': 'half_move_retraced'})
    else:
        result.update(relative_direction='outperform', decision={'view': 'outperform'})
    review = {
        **identity, 'result': result, 'strategy': strategy, 'with_news': False,
        'started_at': (opening + timedelta(minutes=6)).isoformat(),
        'completed_at': (opening + timedelta(minutes=6, seconds=30)).isoformat(),
        'frozen_digest': digest(identity),
        'reaction': {
            'status': 'observed', 'first_price': 9800, 'last_price': 10000, 'return_bps': 204.0816,
            'spread_bps': 10.005, 'print_count': 100, 'observed_volume': 3000,
            'first_at': (opening + timedelta(seconds=5)).isoformat(),
            'last_at': (opening + timedelta(seconds=299)).isoformat(),
            'book_at': (opening + timedelta(seconds=298)).isoformat(),
        },
    }
    watch = {
        'session': session, 'advisory_only': True, 'panel_digest': review['frozen_digest'],
        'completed_at': (opening + timedelta(minutes=7)).isoformat(), 'short': [], 'signal': [],
    }
    watch[strategy].append({
        **levels, 'symbol': symbol, 'status': 'up_watch' if strategy == 'short' else 'relative_watch',
        'direction': 'higher' if strategy == 'short' else 'outperform', 'with_news': False,
        'evidence_quality': 'observed', 'horizon_sessions': horizon,
        'last_session': str(xkrx().session_offset(session, horizon - 1).date()),
        'available_at': review['completed_at'], 'review_digest': digest(review),
    })
    watch['digest'] = digest(watch)
    book = {'symbol': symbol, 'bid': 9990, 'ask': 10000, 'bid_size': 300, 'ask_size': 100,
            'observed_at': now.isoformat(), 'halted': False}
    limits = {'lane_cash_krw': 2000000, 'account_equity_krw': 4000000, 'risk_left_krw': 50000,
              'symbol_room_krw': 1500000}
    sessions = xkrx().sessions_in_range(xkrx().session_offset(session, -480), xkrx().previous_session(session))
    bars = [
        {'symbol': symbol, 'trade_date': str(day.date()), 'open_price': 10000,
         'high_price': 10900 if i < 240 else 11000, 'low_price': 9700 if i < 240 else 9950,
         'close_price': 10000, 'volume': 50000, 'captured_at': xkrx().session_close(day).isoformat()}
        for i, day in enumerate(sessions)
    ]
    return {'watch': watch, 'review': review, 'strategy': strategy, 'symbol': symbol,
            'now': now, 'book': book, 'limits': limits, 'bars': bars, 'amended': False}


@pytest.mark.parametrize(('strategy', 'stop', 'samples'), [('short', 9900, 80), ('signal', 9700, 12)])
def test_distinct_observed_views_use_bounded_non_executable_levels(strategy, stop, samples):
    args = stock_case(strategy)
    intent = build_stock_intent(**args)
    assert intent['status'] == 'candidate', intent
    assert intent['executable'] is False
    assert intent['symbol'] == args['symbol']
    assert intent['strategy'] == strategy
    assert intent['limit_price'] == 10000
    assert intent['stop_price'] == stop
    assert intent['target_price'] == 10900
    assert intent['quantity'] == 100
    assert intent['validation_windows'] == samples
    assert intent['expected_net_bps'] > 0
    assert intent['last_session'] == args['watch'][strategy][0]['last_session']
    assert intent['expires_at'] == (args['now'] + timedelta(seconds=3)).isoformat()


def reseal(case):
    watch = case['watch']
    watch[case['strategy']][0]['review_digest'] = digest(case['review'])
    watch['digest'] = digest({k: v for k, v in watch.items() if k != 'digest'})


@pytest.mark.parametrize('bad', ['digest', 'receipt', 'direction', 'horizon', 'stale', 'symbol', 'duplicate',
                                  'amended', 'unknown', 'clock', 'late_open', 'end', 'invalidation', 'post_open'])
def test_rejects_unverified_ambiguous_or_expired_observations(bad):
    case = stock_case('short')
    row = case['watch']['short'][0]
    review = case['review']
    if bad == 'digest':
        row['available_at'] += '0'
    elif bad == 'receipt':
        review['reaction']['status'] = 'receipt_only'
    elif bad == 'direction':
        review['result']['decision']['view'] = 'fade'
    elif bad == 'horizon':
        row['horizon_sessions'] = review['result']['horizon_sessions'] = 5
    elif bad == 'stale':
        review['session'] = '2026-12-30'
    elif bad == 'symbol':
        review['symbol'] = '000660'
    elif bad == 'duplicate':
        case['watch']['short'].append(row)
    elif bad == 'amended':
        case['amended'] = True
    elif bad == 'unknown':
        case['amended'] = None
    elif bad == 'clock':
        case['now'] = case['now'].replace(tzinfo=None)
    elif bad == 'late_open':
        review['reaction']['first_at'] = '2027-01-04T09:00:05+09:00'
    elif bad == 'end':
        case['now'] = case['now'].replace(minute=15)
        case['book']['observed_at'] = case['now'].isoformat()
    elif bad == 'invalidation':
        row['invalidate_at_bps'] = review['result']['invalidate_at_bps'] = 0
    else:
        review['cutoff'] = review['result']['cutoff'] = '2027-01-04T10:00:00+09:00'
    if bad != 'digest':
        reseal(case)
    intent = build_stock_intent(**case)
    assert intent['reason'] == 'unverified_observation'
    assert intent['quantity'] == 0 and not intent['executable']


@pytest.mark.parametrize('book', [
    {'bid': 10000}, {'ask': 10010}, {'bid': 9995}, {'bid': 9900}, {'ask_size': 0}, {'bid_size': None},
    {'ask_size': True}, {'symbol': '000660'}, {'halted': True}, {'halted': None},
    {'observed_at': '2027-01-04T10:07:57+09:00'}, {'observed_at': '2027-01-04T10:08:01+09:00'},
])
def test_requires_current_two_sided_book_no_chase_and_intact_short_stop(book):
    case = stock_case('short')
    case['book'].update(book)
    assert build_stock_intent(**case)['status'] == 'blocked'


@pytest.mark.parametrize('bad', ['short', 'duplicate', 'late', 'prior', 'unpaired', 'zero', 'invalid', 'split'])
def test_requires_contiguous_frozen_history(bad):
    case = stock_case('signal')
    bars = case['bars']
    if bad == 'short':
        bars.pop(0)
    elif bad == 'duplicate':
        bars[200] = bars[201]
    elif bad == 'late':
        bars[0]['captured_at'] = '2027-01-04T09:49:00+09:00'
    elif bad == 'prior':
        bars[1]['captured_at'] = bars[0]['captured_at']
    elif bad == 'unpaired':
        bars[0]['symbol'] = '000660'
    elif bad == 'zero':
        bars[0]['volume'] = 0
    elif bad == 'invalid':
        bars[0]['low_price'] = None
    else:
        bars[240]['high_price'] = 15000
    assert build_stock_intent(**case)['reason'] == 'invalid_history'


def test_absolute_net_gate_counts_stop_first_and_ignores_entry_day_target():
    case = stock_case('signal')
    for bar in case['bars'][240:]:
        bar['low_price'] = 9600
    assert build_stock_intent(**case)['reason'] == 'nonpositive_absolute_expectancy'
    for i, bar in enumerate(case['bars'][240:]):
        bar.update(low_price=9800, high_price=10100 if i % 20 else 11000, close_price=10050)
    assert build_stock_intent(**case)['reason'] == 'nonpositive_absolute_expectancy'
    for bar in case['bars'][:240]:
        bar['high_price'] = 10600
    assert build_stock_intent(**case)['reason'] == 'invalidated_or_insufficient_reward'


@pytest.mark.parametrize(('limits', 'qty'), [
    ({'lane_cash_krw': 20131}, 1), ({'symbol_room_krw': 30200}, 3), ({'risk_left_krw': 732}, 2),
    ({'account_equity_krw': 100000}, 2), ({'risk_left_krw': 365}, 0),
    ({'lane_cash_krw': 0}, 0), ({'symbol_room_krw': None}, 0),
])
def test_budget_caps_include_round_trip_cost_and_full_spread(limits, qty):
    case = stock_case('signal')
    case['limits'].update(limits)
    result = build_stock_intent(**case)
    assert result['quantity'] == qty
    if qty:
        assert result['risk_per_share_krw'] == 366
        assert result['cost_per_share_krw'] == 66


def test_replay_sealed_observation_and_reject_tampered_review(tmp_path, monkeypatch):
    from app.analytics import event_monitor, short_events
    from app.analytics.event_intents import load_stock_evidence
    from tests.test_short_thesis import EVENT, responses

    tmp_path.chmod(0o700)
    case = stock_case('short')
    code = case['symbol']
    now = case['now'] - timedelta(minutes=20)
    monkeypatch.setattr(short_events.access, 'now', lambda: now)
    monkeypatch.setattr(short_events, 'read_disclosures', lambda archive, day, at: {
        'session': str(day), 'source_day': '2026-12-30', 'cutoff': at.isoformat(),
        'status': 'available', 'skipped': {}, 'symbols': {code: [EVENT]},
    })
    monkeypatch.setattr(short_events, '_stored_news', lambda *a: {})
    monkeypatch.setattr(short_events, 'read_fundamentals', lambda *a: {})
    monkeypatch.setattr(short_events, '_reactions', lambda *a: {code: case['review']['reaction']})
    assert event_monitor.run(tmp_path)['status'] == 'frozen'
    now = case['now']

    def stub(prompt, *, schema, expected_model, **kw):
        role = 'event-summarizer' if 'quote' in schema['properties'] else 'short-event-decider'
        return responses([])(role, prompt, schema), {}, {
            'provider': 'openai', 'model': expected_model.split('/')[1],
            'fingerprint': {'rollout_size': 4000, 'rollout_mtime_ns': 12345},
        }

    monkeypatch.setattr(short_events, 'execute_observed', stub)
    assert event_monitor.run(tmp_path)['status'] == 'observed'
    monkeypatch.setattr(short_events, 'execute_observed', lambda *a, **kw: pytest.fail('model replay'))
    root = tmp_path / 'event-monitor'
    case['watch'], case['review'] = load_stock_evidence(root, strategy='short', symbol=code, now=now)
    assert build_stock_intent(**case)['status'] == 'candidate'
    path = root / f'2027-01-04-{code}-review.json'
    path.write_bytes(path.read_bytes().replace(b'continuation', b'fade'))
    with pytest.raises(ValueError):
        load_stock_evidence(root, strategy='short', symbol=code, now=now)


def test_store_reads_only_prior_equity_bars_in_isolated_read_only_transaction(monkeypatch):
    from datetime import date
    from unittest.mock import MagicMock

    from app import db
    from app.analytics.event_intents import load_stock_bars

    case = stock_case('signal')
    cutoff = datetime.fromisoformat(case['review']['cutoff'])
    session = MagicMock()
    monkeypatch.setattr(db, 'IsolatedSessionLocal', lambda: session)
    reader = session.__enter__.return_value
    reader.scalar.return_value = 'on'
    rows = [{**bar, 'trade_date': date.fromisoformat(bar['trade_date']),
             'captured_at': datetime.fromisoformat(bar['captured_at'])} for bar in case['bars']]
    rows[0]['captured_at'] = cutoff - timedelta(seconds=1)  # late correction visible by the cutoff
    reader.execute.return_value.mappings.return_value.all.return_value = rows
    case['bars'] = load_stock_bars(symbol=case['symbol'], cutoff=cutoff)
    assert build_stock_intent(**case)['status'] == 'candidate'
    assert str(reader.execute.call_args_list[0].args[0]) == 'SET TRANSACTION READ ONLY'
    query = reader.execute.call_args.args[0].compile()
    assert cutoff in query.params.values() and case['symbol'] in query.params.values()
    assert 'equity' in query.params.values() and cutoff.date() in query.params.values()
    reader.scalar.return_value = 'off'
    with pytest.raises(ValueError):
        load_stock_bars(symbol=case['symbol'], cutoff=cutoff)


def test_opening_discontinuity_cannot_inherit_levels_from_a_different_price_basis():
    case = stock_case('signal')
    for bar in case['bars']:
        for column in ('open_price', 'high_price', 'low_price', 'close_price'):
            bar[column] *= 2
    assert build_stock_intent(**case)['reason'] == 'invalid_history'


def test_negative_move_fade_has_price_invalidation_and_bounded_expiry():
    case = stock_case('short')
    review = case['review']
    review['reaction'].update(first_price=10200, return_bps=-196.0784)
    review['result']['decision'].update(view='fade', invalidation='half_move_extended')
    case['watch']['short'][0]['invalidate_at_bps'] = review['result']['invalidate_at_bps'] = -294.1176
    case['now'] = case['now'].replace(minute=14, second=59)
    case['book']['observed_at'] = case['now'].isoformat()
    reseal(case)
    result = build_stock_intent(**case)
    assert result['stop_price'] == 9900
    assert result['expires_at'] == '2027-01-04T10:15:00+09:00'
    assert result['close_exit_at'] == '2027-01-06T15:19:00+09:00'


def test_visible_ask_depth_caps_quantity_below_remaining_budget():
    case = stock_case('short')
    case['book']['ask_size'] = 4
    assert build_stock_intent(**case)['quantity'] == 4


def test_ambiguous_later_session_and_down_gap_do_not_receive_target_credit():
    case = stock_case('signal')
    for i in range(240, 480, 20):
        case['bars'][i + 1].update(low_price=9300, open_price=9400)
    assert build_stock_intent(**case)['reason'] == 'nonpositive_absolute_expectancy'
