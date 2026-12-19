"""Offline XKRX schedule. No broker imports or calendar network fallback."""
from datetime import date
from functools import lru_cache

from exchange_calendars.exchange_calendar_xkrx import XKRXExchangeCalendar
import pandas as pd

FIRST_DAY = date(2010, 1, 4)


class _ArchiveXKRX(XKRXExchangeCalendar):
    @property
    def adhoc_holidays(self):
        # Mirror the two confirmed closures in market/session.py without loading its KIS client.
        return pd.DatetimeIndex(super().adhoc_holidays).union(
            pd.DatetimeIndex(['2026-06-03', '2026-07-17'])
        ).tolist()


@lru_cache(maxsize=1)
def xkrx():
    return _ArchiveXKRX(start='2009-12-01', end=f'{date.today().year + 1}-12-31')


def trading_days(start: date, end: date) -> list[date]:
    if not FIRST_DAY <= start <= end:
        raise ValueError('invalid archive range')
    return list(xkrx().sessions_in_range(start.isoformat(), end.isoformat()).date)
