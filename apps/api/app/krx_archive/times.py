"""Source timestamps shared by offline market projections."""
from datetime import datetime, timedelta, timezone
from functools import lru_cache

_KST = timezone(timedelta(hours=9))


@lru_cache(maxsize=8192)
def source_time(value: str) -> datetime:
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError('missing time zone')
    return stamp.astimezone(_KST)
