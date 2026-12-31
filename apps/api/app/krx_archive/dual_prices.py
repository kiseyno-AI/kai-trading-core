"""Read-only ETF and flow observations for the independent dual paper accounts."""

import hashlib
import json
from collections.abc import Callable
from datetime import date, datetime, time
from pathlib import Path

import httpx
from sqlalchemy import select

from . import forward_prices, guard_features
from .access import KST, now
from .daily_fsc import OPERATIONS, validate_and_enrich_etf
from .sessions import xkrx

FUTURES_URL = "https://raw.githubusercontent.com/Jaey27/kr-flow-dashboard/main/data/flows.json"
_FUND_ISIN = "KR7122630007"


def archived_fund(directory: Path, day: date, as_of: datetime) -> tuple[float, float] | None:
    archive = forward_prices.archived_etfs(directory, day)
    if archive is None:
        return None
    receipt, rows = archive
    session = xkrx().next_session(day.isoformat()).date()
    observed = datetime.fromisoformat(receipt["observed_at"])
    if (
        receipt["operation"] != OPERATIONS["etf"] or receipt["session"] != session.isoformat()
        or not datetime.combine(session, time.min, KST) <= observed <= as_of
        or not isinstance(rows, list) or not rows or type(receipt["rows"]) is not int or receipt["rows"] != len(rows)
    ):
        raise ValueError("invalid ETF archive receipt")
    matches = [r for r in rows if r["srtnCd"] == "122630" or r["isinCd"] == _FUND_ISIN]
    if not matches:
        return None
    row = forward_prices._one(matches)
    if (
        row["basDt"] != day.strftime("%Y%m%d") or row["isinCd"] != _FUND_ISIN
        or not validate_and_enrich_etf(row)
    ):
        raise ValueError("invalid archived leverage ETF quote")
    return float(row["mkp"]), float(row["clpr"])


def read_fund(day: date) -> tuple[float, float]:
    with httpx.Client(timeout=8, trust_env=False, follow_redirects=False) as client:
        try:
            return forward_prices._public_quote(day, forward_prices._fund(client, "122630"))[:2]
        except (KeyError, TypeError, OverflowError, RecursionError) as exc:
            raise ValueError("invalid leverage ETF quote") from exc


def _spot(day: date) -> int:
    from app.db_models import DailyPykrxEnrichmentRow as Flow

    rows = guard_features._read_only(
        select(Flow).where(
            Flow.market_date == day, Flow.market == "KOSPI", Flow.scope_key == "KOSPI",
            Flow.scope_type == "market", Flow.category == "investor_flow_market", Flow.source == "pykrx",
        )
    )
    if len(rows) != 1:
        raise ValueError("missing or ambiguous KOSPI market flow")
    row = rows[0][0]
    payload = row.payload
    if (
        payload["market"] != "KOSPI"
        or payload["window_start_date"] != day.isoformat()
        or payload["window_end_date"] != day.isoformat()
        or not datetime.combine(day, time(20), KST) <= row.captured_at <= now()
        or not isinstance(payload["investor_groups"], list)
    ):
        raise ValueError("invalid KOSPI market flow session")
    # The historical series combines the KRX 9000 and 9001 groups.
    result = 0
    for name in ("외국인", "기타외국인"):
        group = forward_prices._one([g for g in payload["investor_groups"] if g["investor_type"] == name])
        buy, sell, net = (group[k] for k in ("buy_value", "sell_value", "net_value"))
        if (
            not all(type(n) is int and abs(n) < 2**63 for n in (buy, sell, net))
            or min(buy, sell) < 0 or buy - sell != net
        ):
            raise ValueError("inconsistent KOSPI investor amounts")
        result += net
    return result


def read_futures_archive() -> bytes:
    body = bytearray()
    with httpx.Client(timeout=8, trust_env=False, follow_redirects=False) as client:
        with client.stream("GET", FUTURES_URL) as response:
            response.raise_for_status()
            for chunk in response.iter_bytes():
                if len(body) + len(chunk) > 6_000_000:
                    raise ValueError("oversize futures archive")
                body.extend(chunk)
    return bytes(body)


def _futures(day: date, body: bytes) -> tuple[int, str, str]:
    feed = json.loads(body)
    dates, values = feed["dates"], feed["series"]["fut_foreign"]
    asof = feed["asof"]["futures"]
    stamp = datetime.fromisoformat(asof["fetched_at"])
    latest = date.fromisoformat(asof["date"])
    key = day.isoformat()
    if (
        not isinstance(dates, list) or not isinstance(values, list)
        or len(dates) != len(values) or dates.count(key) != 1 or latest.isoformat() not in dates
        or type(feed["futures_mismatch_days"]) is not int or feed["futures_mismatch_days"] != 0
        or not isinstance(asof["prov"], list) or key in asof["prov"]
        or any(date.fromisoformat(d).isoformat() != d for d in asof["prov"])
        or stamp.utcoffset() is None or not day <= latest <= stamp.astimezone(KST).date()
        or not datetime.combine(day, time(18, 30), KST) <= stamp <= now()
    ):
        raise ValueError("unconfirmed KOSPI 200 futures session")
    contracts = values[dates.index(key)]
    if type(contracts) not in (int, float) or not abs(contracts) < 2**63 or int(contracts) != contracts:
        raise ValueError("invalid KOSPI 200 futures contracts")
    return int(contracts), stamp.isoformat(), hashlib.sha256(body).hexdigest()


def read_flows(
    day: date, closes: dict[str, int], *, archive: Callable[[], bytes] = read_futures_archive,
) -> dict:
    """Reject missing data; zero is valid only when the source reported zero."""
    try:
        spot = _spot(day)
        turnover = guard_features.session_timing(day, closes, include_turnover=True)["turnover"]
        if not turnover:
            raise ValueError("insufficient KOSPI common share turnover coverage")
        contracts, fetched, digest = _futures(day, archive())
    except (KeyError, TypeError, OverflowError, RecursionError) as exc:
        raise ValueError("malformed flow observation") from exc
    return {
        "date": day.isoformat(), "foreign_spot": spot, "foreign_futures": contracts,
        "turnover": turnover, "source_fetched_at": fetched, "futures_sha256": digest,
    }
