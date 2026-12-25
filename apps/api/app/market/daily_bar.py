"""Integer KRX daily bars at ingestion and publication boundaries."""

from collections.abc import Mapping
from datetime import date
from typing import Any

from app.core.numbers import finite_float

# KRX introduced the 16:00–20:00 session for listed equities on this date.
KRX_AFTER_MARKET_START = date(2026, 9, 14)


def daily_bar_integer(value: Any) -> int:
    """Reject missing and fractional provider values before an int cast can hide them."""
    if hasattr(value, 'item'):
        value = value.item()
    if isinstance(value, bool):
        raise ValueError('Boolean OHLCV field')
    try:
        result = int(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError('Invalid OHLCV field') from exc
    if result < 0 or (not isinstance(value, str) and result != value):
        raise ValueError('Negative or fractional OHLCV field')
    return result


def verified_cap_close(close: Any, shares: Any, cap: Any) -> int | None:
    """A current quote can move after the close used for capitalization."""
    try:
        price, count, total = map(daily_bar_integer, (close, shares, cap))
    except ValueError:
        return None
    return price if price and count and price * count == total else None


def verified_daily_turnover(
    *, low: Any, high: Any, volume: Any, source_volume: Any, amount: Any,
) -> int | None:
    """A cash total must describe the same traded quantity within the daily range."""
    try:
        low, high, volume, source_volume, amount = map(
            daily_bar_integer, (low, high, volume, source_volume, amount),
        )
    except ValueError:
        return None
    if not low or not volume or source_volume != volume:
        return None
    return amount if low * volume <= amount <= high * volume else None


def unpaired_market_volume(bar: Mapping[str, Any], market_cap: Any, change_pct: Any) -> int | None:
    """Recognize all-trades cash outside regular OHLC on ordinary KRX sessions only."""
    amount, volume, close = bar['turnover'], bar['volume'], bar['close_price']
    if not volume or not close or not amount or amount < volume:
        return None
    if bar['low_price'] * volume <= amount <= bar['high_price'] * volume:
        return None
    try:
        cap = daily_bar_integer(market_cap)
    except ValueError:
        return None
    # New listings, price resets and malformed values stay unverified. The
    # rounded change bounds plausible total cash, never a replacement price.
    pct = finite_float(change_pct)
    if pct is None or abs(pct) > 30 or not cap or cap % close:
        return None
    value = close * volume
    return volume if 70 * value <= amount * (100 + pct) <= 130 * value else None


def repair_turnover_fields(day: date, bar: Any, source: str) -> dict[str, int | None]:
    """Insert-only repairs have no run. Keep the original unpaired quantity on the row."""
    amount, proof = bar.turnover, None
    if day >= KRX_AFTER_MARKET_START and bar.market in ('KOSPI', 'KOSDAQ'):
        amount = verified_daily_turnover(
            low=bar.low_price, high=bar.high_price, volume=bar.volume,
            source_volume=bar.volume, amount=bar.turnover,
        ) or 0
        if not amount and bar.volume and source == 'pykrx' and bar.unpaired_volume == bar.volume:
            proof = bar.volume
    return {'turnover': amount, 'repair_unpaired_volume': proof}


def valid_daily_ohlcv(row: Mapping[str, Any]) -> bool:
    try:
        opening, high, low, close, volume, turnover = (
            daily_bar_integer(row.get(field))
            for field in ('open_price', 'high_price', 'low_price', 'close_price', 'volume', 'turnover')
        )
    except ValueError:
        return False
    if close <= 0 or (volume == 0 and turnover != 0):
        return False
    # KRX may carry a reference close on a suspended day. A traded bar
    # can still be awaiting separate turnover enrichment or repair.
    if volume == opening == high == low == 0:
        return True
    return 0 < low <= min(opening, close) <= max(opening, close) <= high
