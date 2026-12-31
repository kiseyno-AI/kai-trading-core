"""Bounded, advisory stock candidates. No plan, budget reservation or order writes."""

from datetime import datetime, timedelta
from fractions import Fraction
from math import ceil, floor, isfinite
from pathlib import Path
from re import fullmatch
from statistics import median

from app.agent_cli.shadow import digest
from app.analytics.numeric_costs import PaperCosts
from app.analytics.short_reaction import _stock_price
from app.krx_archive.access import KST
from app.krx_archive.execution_evidence import MAX_BOOK_AGE
from app.krx_archive.sessions import xkrx
from app.krx_archive.times import source_time
from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN

HISTORY_SESSIONS = 480
_HALF = HISTORY_SESSIONS // 2
_COST_BPS = max(50, ceil((1 - PaperCosts().multiplier()) * 10000))
_HORIZONS = {'short': 3, 'signal': 20}


def _positive(*values):
    return all(type(n) is int and n > 0 for n in values)


def _observation(watch, review, strategy, symbol, now):
    session = now.astimezone(KST).date().isoformat()
    horizon = _HORIZONS[strategy]
    opening = xkrx().session_open(session).to_pydatetime()
    last = str(xkrx().session_offset(session, horizon - 1).date())
    result = review['result']
    row, = [r for r in watch[strategy] if r['symbol'] == symbol]
    if (
        not KRX_SHORT_CODE_PATTERN.fullmatch(symbol)
        or watch['session'] != session or watch['advisory_only'] is not True
        or watch['digest'] != digest({k: v for k, v in watch.items() if k != 'digest'})
        or review['strategy'] != strategy or row['review_digest'] != digest(review)
        or watch['panel_digest'] != review['frozen_digest'] or not fullmatch('[0-9a-f]{64}', review['frozen_digest'])
        or type(review['with_news']) is not bool or row['with_news'] is not review['with_news']
        or row['last_session'] != last or row['available_at'] != review['completed_at']
        or result['status'] != 'hypothesis' or result['advisory_only'] is not True
        or any(r['evidence_quality'] != 'observed' or r['horizon_sessions'] != horizon for r in (row, result))
        or any(r['symbol'] != symbol or r['session'] != session for r in (review, result))
        or result['cutoff'] != review['cutoff']
        or not opening - timedelta(minutes=30) <= source_time(review['cutoff']) < opening
        or not opening + timedelta(minutes=6) <= source_time(review['started_at'])
        <= source_time(review['completed_at']) <= source_time(watch['completed_at']) <= now
        or not now < opening + timedelta(minutes=15)
    ):
        raise ValueError('unverified observation')
    reaction = review['reaction']
    first, anchor = reaction['first_price'], reaction['last_price']
    end = opening + timedelta(minutes=5)
    spread = reaction['spread_bps']
    if (
        reaction['status'] != 'observed' or not _stock_price(first) or not _stock_price(anchor)
        or not _positive(reaction['print_count'], reaction['observed_volume'])
        or not 2 <= reaction['print_count'] <= reaction['observed_volume']
        or not opening <= source_time(reaction['first_at']) < opening + timedelta(minutes=1)
        or not end - timedelta(minutes=1) <= source_time(reaction['last_at']) < end
        or not end - MAX_BOOK_AGE <= source_time(reaction['book_at']) < end
        or type(spread) not in (float, int) or not isfinite(spread) or spread <= 0
        or reaction['return_bps'] != round((anchor - first) * 10000 / first, 4)
    ):
        raise ValueError('inconsistent opening reaction')
    decision = result['decision']
    if strategy == 'short':
        move = reaction['return_bps']
        follows = move > 0
        if (
            row['status'] != 'up_watch' or row['direction'] != 'higher' or result['direction'] != 'higher'
            or abs(move) <= spread or decision['view'] != ('continuation' if follows else 'fade')
            or decision['invalidation'] != ('half_move_retraced' if follows else 'half_move_extended')
            or row['invalidate_at_bps'] != result['invalidate_at_bps']
            or result['invalidate_at_bps'] != round(move * (0.5 if follows else 1.5), 4)
        ):
            raise ValueError('invalid short view')
    elif (
        row['status'] != 'relative_watch' or row['direction'] != 'outperform'
        or result['relative_direction'] != 'outperform' or decision['view'] != 'outperform'
        or any(r['benchmark'] != '069500' or r['invalidation'] != 'material_amendment_or_withdrawal'
               for r in (row, result))
    ):
        raise ValueError('invalid signal view')
    return row


def _same_scale(previous, low, high):
    # Exclude large discontinuities (e.g. unpaired split adjustment), never rescale the bars.
    return 695 * previous <= low * 1000 <= high * 1000 <= 1305 * previous


def _history(bars, symbol, cutoff, first, anchor, bid, ask):
    day = cutoff.date().isoformat()
    cal = xkrx()
    dates = cal.sessions_in_range(cal.session_offset(day, -HISTORY_SESSIONS), cal.previous_session(day))
    previous = None
    for bar, expected in zip(bars, dates, strict=True):
        start, high, low, close = (bar[k + '_price'] for k in ('open', 'high', 'low', 'close'))
        if (
            bar['symbol'] != symbol or bar['trade_date'] != str(expected.date())
            or not cal.session_close(expected).to_pydatetime() <= source_time(bar['captured_at']) <= cutoff
            or not _positive(start, high, low, close, bar['volume'])
            or not low <= min(start, close) <= max(start, close) <= high
            or (previous and not _same_scale(previous, low, high))
        ):
            raise ValueError('inconsistent history')
        previous = close
    if not _same_scale(previous, min(first, anchor, bid), max(first, anchor, ask)):
        raise ValueError('inconsistent price basis')


def _tick(price, *, up):
    rounded = ceil(price) if up else floor(price)
    if rounded <= 0:
        raise ValueError('invalid level')
    while not _stock_price(rounded):
        rounded += 1 if up else -1
    return rounded


def _levels(bars, horizon, anchor, reaction):
    lows, highs = [], []
    for i in range(0, _HALF, horizon):
        window = bars[i:i + horizon]
        entry = window[0]['open_price']
        lows.append(Fraction(min(b['low_price'] for b in window), entry))
        # No credit for a target reached before an observed intraday entry.
        highs.append(Fraction(max(b['high_price'] for b in window[1:]), entry))
    stop = anchor * median(lows)
    if horizon == _HORIZONS['short']:
        # Both continuation and fade invalidate half a move below a long anchor.
        stop = max(stop, Fraction(2 * anchor - abs(anchor - reaction['first_price']), 2))
    target = anchor * sorted(highs)[3 * len(highs) // 4 - 1]
    return _tick(stop, up=True), _tick(target, up=False)


def _net_bps(window, stop, target, ask, cost):
    """Replay fixed proportional barriers. Count the first day's downside only."""
    entry = window[0]['open_price']
    proceeds = Fraction(window[-1]['close_price'], entry)
    for index, bar in enumerate(window):
        if bar['low_price'] * ask <= entry * stop:
            proceeds = min(Fraction(stop, ask), Fraction(bar['open_price'], entry))
            break
        if index and bar['high_price'] * ask >= entry * target:
            proceeds = Fraction(target, ask)
            break
    return floor((proceeds - 1 - Fraction(cost, ask)) * 10000)


def build_stock_intent(*, watch: dict, review: dict, strategy: str, symbol: str, now: datetime,
                       book: dict, limits: dict, bars: list[dict], amended: bool) -> dict:
    """Use a verified review and unreserved remaining budgets. Never authorize an order."""
    blocked = {'status': 'blocked', 'strategy': strategy, 'symbol': symbol, 'quantity': 0, 'executable': False}
    reason = 'unverified_observation'
    try:
        if now.utcoffset() is None or amended is not False:
            return {**blocked, 'reason': reason}
        row = _observation(watch, review, strategy, symbol, now)
        reaction = review['reaction']
        anchor = reaction['last_price']
        reason = 'invalid_book'
        bid, ask = book['bid'], book['ask']
        observed = source_time(book['observed_at'])
        deadline = xkrx().session_open(review['session']).to_pydatetime() + timedelta(minutes=15)
        if (
            book['symbol'] != symbol or book['halted'] is not False
            or not _stock_price(bid) or not _stock_price(ask) or not bid < ask <= anchor
            or not _positive(book['bid_size'], book['ask_size'])
            or not source_time(watch['completed_at']) <= observed <= now < observed + MAX_BOOK_AGE
        ):
            return {**blocked, 'reason': reason}
        reason = 'invalid_history'
        _history(bars, symbol, source_time(review['cutoff']), reaction['first_price'], anchor, bid, ask)
        horizon = _HORIZONS[strategy]
        stop, target = _levels(bars, horizon, anchor, reaction)
        # Charge both legs at the larger target value, plus a full current spread.
        cost = (target * _COST_BPS + 9999) // 10000 + ask - bid
        risk, reward = ask - stop + cost, target - ask - cost
        if not stop < bid < ask < target or 5 * reward < 9 * risk:
            return {**blocked, 'reason': 'invalidated_or_insufficient_reward'}
        samples = [_net_bps(bars[i:i + horizon], stop, target, ask, cost)
                   for i in range(_HALF, HISTORY_SESSIONS, horizon)]
        expected = sum(samples) // len(samples)
        if expected <= 0:
            return {**blocked, 'reason': 'nonpositive_absolute_expectancy'}
        reason = 'insufficient_budget'
        lane, equity, remaining, room = (limits[k] for k in (
            'lane_cash_krw', 'account_equity_krw', 'risk_left_krw', 'symbol_room_krw'))
        if not _positive(lane, equity, remaining, room):
            return {**blocked, 'reason': reason}
        quantity = min(
            min(lane, room, equity * 30 // 100) // (ask + cost),
            min(remaining, equity * 15 // 1000) // risk,
            book['ask_size'],
        )
        if quantity < 1:
            return {**blocked, 'reason': reason}
    except (ValueError, TypeError, KeyError, IndexError, ArithmeticError, AttributeError):
        return {**blocked, 'reason': reason}
    close = xkrx().session_close(row['last_session']).to_pydatetime()
    return {
        **blocked, 'status': 'candidate', 'reason': 'positive_absolute_expectancy',
        'session': review['session'], 'horizon_sessions': horizon, 'last_session': row['last_session'],
        'review_digest': row['review_digest'], 'watch_digest': watch['digest'],
        'expires_at': min(observed + MAX_BOOK_AGE, deadline).astimezone(KST).isoformat(),
        'close_exit_at': (close - timedelta(minutes=11)).astimezone(KST).isoformat(),
        'quantity': quantity, 'limit_price': ask, 'stop_price': stop, 'target_price': target,
        'cost_per_share_krw': cost, 'risk_per_share_krw': risk, 'net_reward_risk': round(reward / risk, 4),
        'validation_windows': len(samples), 'expected_net_bps': expected,
        **{k: row[k] for k in ('benchmark', 'invalidation', 'invalidate_at_bps') if k in row},
    }


def load_stock_evidence(root: Path, *, strategy: str, symbol: str, now: datetime) -> tuple[dict, dict]:
    """Replay sealed files in the private event-monitor directory. Never start an agent."""
    from app.agent_cli.runner import strict_json
    from app.analytics import short_events
    from app.analytics.preopen_news import originals
    from app.krx_archive.preopen_auction import _private
    from app.krx_archive.text_documents import _read

    if now.utcoffset() is None or strategy not in _HORIZONS or not KRX_SHORT_CODE_PATTERN.fullmatch(symbol):
        raise ValueError('invalid review identity')
    _private(root)
    session = now.astimezone(KST).date()
    opening = xkrx().session_open(str(session)).to_pydatetime()
    panel = short_events._frozen(root / f'{session}-panel.json', session, opening)
    if not panel.get('coverage') or symbol not in originals(panel):
        raise ValueError('missing original document')
    watch = strict_json(_read(root / f'{session}-watch.json', 256 << 10))
    review = short_events.verified_review(root, panel, symbol, strategy, now, with_news=bool(panel['news'].get(symbol)))
    _observation(watch, review, strategy, symbol, now)
    return watch, review


def load_stock_bars(*, symbol: str, cutoff: datetime, root: Path | None = None) -> list[dict]:
    """Read a single equity as of the pre-open cutoff. A superseded row may leave a gap."""
    from sqlalchemy import select, text

    from app.analytics.event_history import confirmed_bars
    from app.db import IsolatedSessionLocal
    from app.db_models import DailyPriceBar as Bar
    from app.db_models import Symbol

    if not KRX_SHORT_CODE_PATTERN.fullmatch(symbol) or cutoff.utcoffset() is None:
        raise ValueError('invalid stock history request')
    day = cutoff.astimezone(KST).date()
    opening = xkrx().session_open(str(day)).to_pydatetime()
    if not opening - timedelta(minutes=30) <= cutoff < opening:
        raise ValueError('expected frozen pre-open cutoff')
    start = xkrx().session_offset(str(day), -HISTORY_SESSIONS).date()
    query = (
        select(Symbol.symbol, Symbol.market, Symbol.standard_code, Bar.source, Bar.trade_date, Bar.captured_at, Bar.open_price, Bar.high_price,
               Bar.low_price, Bar.close_price, Bar.volume)
        .join(Bar, Bar.symbol_id == Symbol.id)
        .where(Symbol.symbol == symbol, Symbol.instrument_type == 'equity', Symbol.market.in_(('KOSPI', 'KOSDAQ')),
               Bar.trade_date >= start, Bar.trade_date < day, Bar.captured_at <= cutoff)
        .order_by(Bar.trade_date)
    )
    with IsolatedSessionLocal() as db:
        db.execute(text('SET TRANSACTION READ ONLY'))
        db.execute(text("SET LOCAL statement_timeout='4s'"))
        db.execute(text("SET LOCAL lock_timeout='300ms'"))
        if db.scalar(text('SHOW transaction_read_only')) != 'on':
            raise ValueError('read-only access required')
        rows = db.execute(query).mappings().all()
    return confirmed_bars(rows, symbol, cutoff, root, start=start)
