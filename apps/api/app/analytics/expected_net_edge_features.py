"""One point-in-time OHLCV feature definition for training and inference.

Callers admit source provenance and the exchange calendar before this pure
calculation. Turnover is uniformly a close-times-volume proxy, never proof of
the raw trading value required by execution gates.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date
from math import isfinite, log1p, prod
from statistics import fmean, pstdev
from typing import Any


FEATURE_VERSION = 'ohlcv16_v1'
FEATURE_NAMES = (
    'ret1_pct', 'ret5_pct', 'ret20_pct', 'intraday_pct', 'gap_pct',
    'vol20_pct', 'atr14_pct', 'volume_ratio20', 'close_location',
    'ma5_distance_pct', 'ma20_distance_pct', 'market_ret1_pct',
    'market_ret5_pct', 'market_breadth_up', 'market_vol20_pct', 'log_turnover20',
)


class _Unavailable(ValueError):
    pass


def _day(value: Any, reason: str) -> date:
    if type(value) is date:
        return value
    if isinstance(value, str):
        try:
            parsed = date.fromisoformat(value)
            if parsed.isoformat() == value:
                return parsed
        except ValueError:
            pass
    raise _Unavailable(reason)


def _number(value: Any, reason: str) -> float:
    if isinstance(value, bool):
        raise _Unavailable(reason)
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        raise _Unavailable(reason) from None
    if not isfinite(number):
        raise _Unavailable(reason)
    return number


def _prefix(rows: Sequence[Mapping], cutoff: date, count: int, kind: str) -> list[tuple[date, Mapping]]:
    selected = {}
    for row in rows:
        if not isinstance(row, Mapping):
            raise _Unavailable(f'invalid_{kind}_row')
        day = _day(row.get('trade_date'), f'invalid_{kind}_date')
        if day > cutoff:
            continue
        if day in selected:
            raise _Unavailable(f'duplicate_{kind}_date')
        selected[day] = row
    if cutoff not in selected:
        raise _Unavailable(f'missing_{kind}_source_date')
    if len(selected) < count:
        raise _Unavailable(f'insufficient_{kind}_history')
    return sorted(selected.items())[-count:]


def build_feature_row(
    *,
    symbol: str,
    bars: Sequence[Mapping[str, Any]],
    market_history: Sequence[Mapping[str, Any]],
    source_date: date | str,
    expected_source_close: Any = None,
) -> dict[str, Any]:
    """Return all sixteen finite features or a controlled unavailable reason.

    Stock bars use trade_date/open_price/high_price/low_price/close_price/volume.
    Market rows use trade_date/market_ret1_pct/market_breadth_up; the return is
    the admitted full-market cross-sectional median, with breadth in [0, 1].
    Future rows never contribute. Both windows must end on the requested date
    and share their last twenty sessions. Input objects are never mutated.
    """
    result = {
        'schema_version': 'expected_net_edge_features_v1',
        'feature_version': FEATURE_VERSION,
        'symbol': symbol,
        'source_date': None,
        'turnover_basis': 'close_times_volume_proxy',
    }
    try:
        cutoff = _day(source_date, 'invalid_source_date')
        result['source_date'] = cutoff.isoformat()
        if not isinstance(symbol, str) or not symbol or symbol != symbol.strip():
            raise _Unavailable('invalid_symbol')
        stock = _prefix(bars, cutoff, 21, 'stock')
        market = _prefix(market_history, cutoff, 20, 'market')
        if [day for day, _ in stock[-20:]] != [day for day, _ in market]:
            raise _Unavailable('misaligned_market_history')

        prices = []
        for _, row in stock:
            values = tuple(_number(row.get(key), 'invalid_stock_ohlcv') for key in (
                'open_price', 'high_price', 'low_price', 'close_price', 'volume',
            ))
            opening, high, low, close, volume = values
            if min(values[:4]) <= 0 or volume < 0 or high < max(opening, close) or low > min(opening, close):
                raise _Unavailable('invalid_stock_ohlcv')
            prices.append(values)
        opening, high, low, close, volume = prices[-1]
        if volume <= 0:
            raise _Unavailable('source_volume_unavailable')
        if expected_source_close is not None:
            expected = _number(expected_source_close, 'invalid_expected_source_close')
            if expected <= 0:
                raise _Unavailable('invalid_expected_source_close')
            if abs(close - expected) / expected > 0.01:
                raise _Unavailable('source_close_mismatch')

        market_returns = []
        breadth = None
        for _, row in market:
            change = _number(row.get('market_ret1_pct'), 'invalid_market_return')
            breadth = _number(row.get('market_breadth_up'), 'invalid_market_breadth')
            if change <= -100 or not 0 <= breadth <= 1:
                raise _Unavailable('invalid_market_values')
            market_returns.append(change)
        closes = [row[3] for row in prices]
        returns = [(current / previous - 1) * 100 for previous, current in zip(closes, closes[1:])]
        if not all(isfinite(value) for value in returns):
            raise _Unavailable('feature_calculation_invalid')
        ranges = [max(current[1] - current[2], abs(current[1] - previous[3]), abs(current[2] - previous[3]))
                  for previous, current in zip(prices, prices[1:])]
        features = dict(zip(FEATURE_NAMES, (
            returns[-1], (close / closes[-6] - 1) * 100, (close / closes[-21] - 1) * 100,
            (close / opening - 1) * 100, (opening / closes[-2] - 1) * 100,
            pstdev(returns), fmean(ranges[-14:]) / close * 100,
            volume / fmean(row[4] for row in prices[-20:]),
            (close - low) / (high - low) if high > low else 0.5,
            (close / fmean(closes[-5:]) - 1) * 100, (close / fmean(closes[-20:]) - 1) * 100,
            market_returns[-1], (prod(1 + value / 100 for value in market_returns[-5:]) - 1) * 100,
            breadth, pstdev(market_returns), log1p(fmean(row[3] * row[4] for row in prices[-20:])),
        )))
        if not all(isfinite(value) for value in features.values()):
            raise _Unavailable('feature_calculation_invalid')
        return {
            **result, 'status': 'available', 'source_close': close,
            'price_window_start': stock[0][0].isoformat(),
            'market_window_start': market[0][0].isoformat(), 'features': features,
        }
    except _Unavailable as exc:
        return {**result, 'status': 'unavailable', 'reason': str(exc), 'features': {}}
    except (ArithmeticError, TypeError):
        return {**result, 'status': 'unavailable', 'reason': 'feature_calculation_invalid', 'features': {}}
