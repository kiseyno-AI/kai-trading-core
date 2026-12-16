"""Integer KRX daily bars at ingestion and publication boundaries."""

from collections.abc import Mapping
from typing import Any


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
