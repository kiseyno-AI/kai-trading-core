"""Ex ante price range diagnostics for WAIT, independent of broker and agent state."""

import itertools
from bisect import bisect_right
from datetime import date, datetime, timedelta
from statistics import mean

import numpy as np
from sqlalchemy import text

from app.analytics.wait_payoff_replay import observed_exit
from app.market.session import KRX_EXCHANGE_CALENDAR
from app.orders.wait_pricing import tick


def prior_moves(row, atr, days, daily):
    """Nonoverlapping open-to-high excursions in comparable prior volatility, in ATR units."""
    cutoff = datetime.fromisoformat(row['source_created_at'])
    h = row['holding_horizon_sessions']
    last = bisect_right(days, row['source_day'])
    moves = []
    # Most recent 252 trading days. Never stitch across a missing bar or a price-basis jump.
    for end in range(last, max(15 + h, last - 252 + h) - 1, -h):
        span = [daily.get(d) for d in days[end - h - 15 : end]]
        if len(span) != h + 15 or any(not b or b[4] > cutoff for b in span):
            continue
        if any(max(abs(b[j] / a[3] - 1) for j in range(4)) > 0.305 for a, b in itertools.pairwise(span)):
            continue
        past = span[:15]
        scale = mean(max(b[1], a[3]) - min(b[2], a[3]) for a, b in itertools.pairwise(past))
        ratio = (scale / past[-1][3]) / (atr / row['trigger_price'])
        if not 2 / 3 <= ratio <= 1.5:
            continue
        path = span[15:]
        moves.append((max(b[1] for b in path) - path[0][0]) / scale)
    return moves


def capped(row, atr, moves, quantile):
    if len(moves) < 12:
        return row
    raw = row['trigger_price'] + float(np.quantile(moves, quantile)) * atr
    candidate = int(raw // tick(raw)) * tick(raw)
    if row['chase_limit_price'] < candidate < row['target_price']:
        return row | {'target_price': candidate}
    return row


def resolved(row, sessions, bars, quote):
    """Count subsequent highs only on days strictly after a known stop. Never credit them as profits."""
    end = row['horizon_end_at'][:10]
    days = [d for d in sessions if row['entry_session'] <= d <= end]
    symbol = row['symbol']
    if (
        not quote
        or not days
        or days[0] != row['entry_session']
        or days[-1] != end
        or len(days) != row['holding_horizon_sessions']
    ):
        return None
    if any((symbol, d) not in bars for d in days):
        return None
    for i, d in enumerate(days):
        result, _ = observed_exit(row, bars[symbol, d], quote.price, d, quote, 1)
        if result:
            stop = result[1] == 'stop_first'
            return (
                result[1],
                stop and any(bars[symbol, later][1] >= row['target_price'] for later in days[i + 1 :]),
                i + 1,
            )
    return None


def load_moves(rows, atr):
    """A single bounded read per symbol batch. Later corrections are unavailable to earlier decisions."""
    from app.db import IsolatedSessionLocal

    source_dates = [date.fromisoformat(r['source_day']) for r in rows]
    end = max(source_dates)
    start = min(source_dates) - timedelta(days=420)
    days = [str(d.date()) for d in KRX_EXCHANGE_CALENDAR.sessions_in_range(start.isoformat(), end.isoformat())]
    closes = {d: KRX_EXCHANGE_CALENDAR.session_close(d).to_pydatetime() for d in days}
    names = sorted({r['symbol'] for r in rows})
    history: dict[str, dict] = {name: {} for name in names}
    query = text("""
        SELECT s.symbol, b.* FROM symbols s CROSS JOIN LATERAL (
            SELECT trade_date,open_price,high_price,low_price,close_price,volume,captured_at
            FROM daily_price_bars WHERE symbol_id=s.id AND trade_date BETWEEN :start AND :end
            AND source IN ('kis','pykrx','kis_final_bar_repair')
            AND volume>0 AND low_price>0 AND low_price<=least(open_price,close_price)
            AND high_price>=greatest(open_price,close_price) AND captured_at<=:cut
            ORDER BY trade_date OFFSET 0
        ) b WHERE s.symbol=ANY(:names)
    """)
    cut = max(datetime.fromisoformat(r['source_created_at']) for r in rows)
    with IsolatedSessionLocal() as db:
        db.execute(text('SET TRANSACTION READ ONLY'))
        db.execute(text("SET LOCAL statement_timeout = '30s'"))
        for pos in range(0, len(names), 64):
            args = {'start': start, 'end': end, 'cut': cut, 'names': names[pos : pos + 64]}
            for sym, d, o, h, l, c, _, at in db.execute(query, args):
                day = d.isoformat()
                if day in closes and at >= closes[day] and o and c:
                    history[sym][day] = (float(o), float(h), float(l), float(c), at)
    return {
        r['source_snapshot_id']: prior_moves(r, atr[r['source_snapshot_id']], days, history[r['symbol']])
        for r in rows
    }


def far(row, price, atr, moves):
    if len(moves) < 12:
        return None
    distance = (row['target_price'] - price) / atr
    return sum(x >= distance for x in moves) * 4 < len(moves)
