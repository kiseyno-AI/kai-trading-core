"""Confirmed KIS calendar evidence only. Never infer closures from missing bars."""
from datetime import date, datetime, timedelta

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from app.db import session_scope
from app.db_models import KrxCalendarDayRecord as Day


def load_days(value: date) -> list[tuple[date, bool, datetime]]:
    # A previous/next session scan reuses the same bounded read, including holidays.
    span = timedelta(days=31)
    with session_scope(statement_timeout_ms=400, lock_timeout_ms=100) as session:
        rows = session.execute(
            select(Day.calendar_date, Day.is_open, Day.fetched_at).where(
                Day.calendar_date.between(value - span, value + span),
                Day.source == 'kis_chk_holiday',
            )
        )
        return [(day, is_open, fetched_at) for day, is_open, fetched_at in rows]


def store_days(days: dict[date, bool], fetched_at: datetime) -> None:
    if not days:
        return
    statement = insert(Day).values([
        dict(calendar_date=day, is_open=days[day], source='kis_chk_holiday', fetched_at=fetched_at)
        for day in sorted(days)
    ])
    # Overlapping provider pages can arrive out of order across processes.
    with session_scope(statement_timeout_ms=400, lock_timeout_ms=100) as session:
        session.execute(statement.on_conflict_do_update(
            index_elements=[Day.calendar_date],
            set_={'is_open': statement.excluded.is_open, 'fetched_at': statement.excluded.fetched_at},
            where=Day.fetched_at < statement.excluded.fetched_at,
        ))


def has_confirmed_reference_bar(day: date, symbol: str, *, observed_since: datetime, now: datetime) -> bool:
    """A calendar day alone cannot prove that the provider published the bar."""
    from app.db_models import DailyPriceBar, Symbol

    with session_scope(statement_timeout_ms=400, lock_timeout_ms=100) as session:
        return session.scalar(
            select(Day.calendar_date)
            .join(DailyPriceBar, DailyPriceBar.trade_date == Day.calendar_date)
            .join(Symbol, Symbol.id == DailyPriceBar.symbol_id)
            .where(
                Day.calendar_date == day, Day.is_open.is_(True), Day.source == 'kis_chk_holiday',
                Day.fetched_at.between(observed_since, now),
                Symbol.symbol == symbol, DailyPriceBar.source == 'pykrx',
                DailyPriceBar.close_price > 0,
            )
        ) is not None
