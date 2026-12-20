"""Source timestamps shared by offline market projections."""
from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache

_KST = timezone(timedelta(hours=9))


@lru_cache(maxsize=8192)
def source_time(value: str) -> datetime:
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError('missing time zone')
    return stamp.astimezone(_KST)


def final_flow_available(stamp: str, session: date, entry: date, *, shorts: bool = False) -> bool:
    """Require the scheduled full-day release and an observation before entry midnight."""
    try:
        captured = source_time(stamp)
    except (TypeError, ValueError, OverflowError):
        return False
    floor = datetime.combine(session, time(20, 10) if shorts else time(20), tzinfo=_KST)
    return floor <= captured and captured.date() < entry
