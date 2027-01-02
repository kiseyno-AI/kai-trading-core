"""Shared KIS top-of-book observations for the isolated ETF paper comparison."""

import asyncio
import re
from datetime import datetime, timedelta

from . import daily_broker
from .access import now
from .dual_targets import _SYMBOLS
from .preopen_auction import _nonnegative


def _read(payload, symbol, received, start, end):
    book, quote = payload["output1"], payload["output2"]
    identity = {
        "stck_shrn_iscd": symbol,
        "fid_cond_mrkt_div_code": "J",
        "bsop_date": received.strftime("%Y%m%d"),
        "stck_bsop_date": received.strftime("%Y%m%d"),
    }
    if (
        payload["rt_cd"] != "0"
        or not isinstance(book, dict)
        or not isinstance(quote, dict)
        or not any("stck_shrn_iscd" in part for part in (book, quote))
        or any(part[k] != v for part in (book, quote) for k, v in identity.items() if k in part)
    ):
        return {"error": "malformed"}
    for part in (book, quote):
        if (
            part.get("new_mkop_cls_code", "20") != "20"
            or part.get("antc_mkop_cls_code") == "311"
            or part.get("vi_cls_code", "N") not in ("N", "00", "0")
            or part.get("temp_stop_yn", "N") != "N"
            or part.get("trht_yn", "N") != "N"
        ):
            return {"error": "suspended"}
    hour = book["aspr_acpt_hour"]
    if not re.fullmatch("[0-9]{6}", hour):
        return {"error": "malformed"}
    observed = received.replace(hour=int(hour[:2]), minute=int(hour[2:4]), second=int(hour[4:]), microsecond=0)
    if not start <= observed <= received < end or received - observed >= timedelta(seconds=5):
        return {"error": "stale"}
    bid, ask = _nonnegative(book["bidp1"]), _nonnegative(book["askp1"])
    if not 0 < bid < ask or any(price >= 2000 and price % 5 for price in (bid, ask)):
        return {"error": "malformed"}
    return {
        "bid": bid,
        "ask": ask,
        "bid_size": _nonnegative(book["bidp_rsqn1"]),
        "ask_size": _nonnegative(book["askp_rsqn1"]),
        "observed": observed.isoformat(),
        "received": received.isoformat(),
    }


async def sample(start: datetime, end: datetime) -> dict:
    """Read once per symbol. Window bounds are supplied by the forward scheduler."""
    from app.brokers.kis.client import KISClient
    from app.core.settings import settings

    stamp = now()
    if start.utcoffset() is None or end.utcoffset() is None or not start <= stamp < end:
        return {symbol: {"error": "outside_window"} for symbol in _SYMBOLS}
    client = KISClient()
    if (
        client.use_mock
        or client.base_url != daily_broker._HOST
        or not settings.kis_app_key
        or not settings.kis_app_secret
    ):
        return {symbol: {"error": "unconfigured"} for symbol in _SYMBOLS}

    deadline = asyncio.get_running_loop().time() + min(3.5, (end - stamp).total_seconds())

    def guard():
        if not start <= now() < end or (now() - stamp).total_seconds() >= 3.5:
            raise TimeoutError

    async def read(index, symbol):
        try:
            async with asyncio.timeout_at(deadline):
                await asyncio.sleep(index * 0.2)
                if not start <= now() < end:
                    return {"error": "outside_window"}
                params = {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": symbol}
                # Reuse the archive's rate-limited GET. No token issuance or
                # invalidation, account endpoint, or trading transport.
                payload, _ = await asyncio.to_thread(
                    daily_broker._get, "inquire-asking-price-exp-ccn", params, guard, before_send=guard
                )
        except TimeoutError:
            return {"error": "timeout"}
        except Exception:  # noqa: BLE001 - isolate provider faults and never store secrets
            return {"error": "unavailable"}
        try:
            return _read(payload, symbol, now(), start, end)
        except (KeyError, TypeError, ValueError):
            return {"error": "malformed"}

    rows = await asyncio.gather(*(read(i, symbol) for i, symbol in enumerate(_SYMBOLS)))
    return dict(zip(_SYMBOLS, rows, strict=True))
