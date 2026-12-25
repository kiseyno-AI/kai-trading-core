"""Integer KRX daily bars at ingestion and publication boundaries."""

from collections.abc import Mapping
from datetime import date
from typing import Any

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


def repair_turnover(day: date, bar: Any) -> int:
    """Keep both insert-only repairs on the collector's missing-cash convention."""
    if day < KRX_AFTER_MARKET_START or bar.market not in ('KOSPI', 'KOSDAQ'):
        return bar.turnover
    return verified_daily_turnover(
        low=bar.low_price, high=bar.high_price, volume=bar.volume,
        source_volume=bar.volume, amount=bar.turnover,
    ) or 0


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
