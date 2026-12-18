from datetime import date

import pytest

from app.krx_archive.sessions import trading_days, xkrx
from app.market.session import KRX_EXCHANGE_CALENDAR


def test_archive_mirrors_core_adhoc_holidays():
    assert set(xkrx().adhoc_holidays) == set(KRX_EXCHANGE_CALENDAR.adhoc_holidays)


def test_exchange_calendar_never_spends_calls_on_closed_days():
    assert trading_days(date(2010, 1, 4), date(2010, 1, 5)) == [date(2010, 1, 4), date(2010, 1, 5)]
    assert trading_days(date(2026, 6, 3), date(2026, 6, 3)) == []
    assert trading_days(date(2026, 7, 17), date(2026, 7, 19)) == []
    assert trading_days(date(2024, 12, 31), date(2025, 1, 2)) == [date(2025, 1, 2)]
    with pytest.raises(ValueError):
        trading_days(date(2009, 12, 31), date(2010, 1, 4))
