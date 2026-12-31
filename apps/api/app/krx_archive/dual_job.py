"""Independent simulated ETF allocation. Never reads an account or sends an order."""

import argparse
import hashlib
import json
import os
from datetime import date, datetime, time
from functools import cache
from pathlib import Path

import httpx
import numpy as np
from sqlalchemy.exc import SQLAlchemyError

from app.internal.exact_repair_manifest import checkpoint_file_lock, write_checkpoint

from .access import KST, now
from .dual_account import accounts, plan, settle, validate
from .dual_signal import MIN_FLOW_SESSIONS, signal
from .forward_job import _next, _reserve
from .guard_account import LOTS
from .guard_signal import signal as baseline
from .openapi import idle_snapshot
from .sessions import xkrx


def _seed(root, digest):
    raw = (root / "seed.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("wrong paper seed")
    return json.loads(raw)


def _initial(seed, digest):
    return dict(
        version=1, seed=digest, last=seed["day"], accounts=accounts(), records=[], pending=None,
        state=seed["prior"], flows=seed["flows"], fund=seed["fund"],
    )


def _opening(key):
    return datetime.combine(_next(key), time(8), KST)


def _marks(root, path, book, row, archive):
    from .dual_prices import archived_fund, read_fund

    day = row["date"]
    session = date.fromisoformat(day)
    try:
        prices = archived_fund(archive, session, now())
    except (OSError, LookupError, ValueError, TypeError, OverflowError, RecursionError):
        return "waiting_fsc_price"
    source = "fsc"
    if prices is None:
        if not _reserve(root / "price-attempts.json", now()):
            return "price_backoff"
        source = "naver"
        try:
            prices = read_fund(session)
        except (ValueError, httpx.HTTPError):
            return "waiting_price"
    op, close = prices
    pending = book["pending"]
    if pending and (
        pending["day"] != day or pending["signal_day"] != book["last"]
        or datetime.fromisoformat(pending["captured"]) >= _opening(book["last"])
    ):
        raise ValueError("wrong paper session")
    opens = [row["stock_open"], op, row["bond_open"]]
    closes = [row["stock_close"], close, row["bond_close"]]
    marks = settle(book["accounts"], pending["orders"] if pending else None, opens, closes)
    book["records"].append({
        "day": day, "pending": pending, "marks": marks, "opens": opens, "closes": closes, "fund_source": source,
    })
    if not pending:
        # Never carry a pre-gap bullish latch across a missed session.
        book["state"].update(latch=False, blocked=True)
    repairs = book.pop("flow_repairs", [])
    if repairs:
        # Release the historical observations only after the frozen session settles.
        book["flows"] = sorted(book["flows"] + repairs, key=lambda f: f["date"])[-83:]
    book.update(last=day, pending=None, fund=[op, close])
    write_checkpoint(path, book)
    return None


def _prior_gap(book, source):
    present = {row["date"] for row in book["flows"] + book.get("flow_repairs", [])}
    days = xkrx().sessions_in_range(book["flows"][0]["date"], book["last"])
    window = min(len(days), len(source["stocks"]))
    for offset in range(-2, -window - 1, -1):
        session = days[offset].date()
        if session.isoformat() not in present:
            return offset, session
    return None


def _needs_flow(book, source):
    if book["flows"][-1]["date"] < book["last"]:
        return True
    gap = _prior_gap(book, source)
    return gap is not None and gap[0] >= -MIN_FLOW_SESSIONS


def _refresh(root, path, book, source, cutoff, live):
    stamp = now()
    # The final source often posts just after 07:00. Preserve the morning
    # request budget and prioritize the latest session over a missing prior row.
    offset = -1
    session = date.fromisoformat(book["last"])
    morning = stamp.date() == cutoff.date() and stamp.hour == 7
    if stamp.hour == 2 or (morning and book["flows"][-1]["date"] == book["last"]):
        gap = _prior_gap(book, source)
        if gap is None:
            return
        offset, session = gap
    elif (stamp.hour < 22 and not morning) or book["flows"][-1]["date"] >= book["last"]:
        return
    requests = [(offset, session)]
    if offset == -1:
        gap = _prior_gap(book, source)
        if gap and gap[0] >= -MIN_FLOW_SESSIONS:
            requests.append(gap)
    if idle_snapshot(live) is None:
        return "core_busy"
    if not _reserve(root / "flow-attempts.json", stamp):
        return "backoff"
    _capture(path, book, source, requests)


def _capture(path, book, source, requests):
    from .dual_prices import read_flows, read_futures_archive

    # Both sessions can be verified from the same response. Never cache across retries.
    archive = cache(read_futures_archive)
    rows = []
    for offset, session in requests:
        try:
            row = read_flows(session, source["stocks"][offset], archive=archive)
        except (ValueError, SQLAlchemyError, httpx.HTTPError):
            break
        if row.get("date") != session.isoformat():
            if not rows:
                raise ValueError("wrong flow day")
            break
        rows.append(row)
    if not rows:
        return
    if book.get("pending"):
        # The morning preview verifies the entire sequence used to freeze this signal.
        book.setdefault("flow_repairs", []).extend(rows)
    else:
        book["flows"] = sorted(book["flows"] + rows, key=lambda f: f["date"])[-83:]
    write_checkpoint(path, book)


def _prepare(root, path, book, source, market, seed, live):
    key = book["last"]
    cutoff = _opening(key)
    incoming = source.get("pending")
    if not incoming or incoming["signal_day"] != key or incoming["day"] != cutoff.date().isoformat():
        return "waiting_guard"
    observed = datetime.fromisoformat(incoming["captured"])
    if not datetime.combine(date.fromisoformat(key), time(19), KST) <= observed <= now():
        return "waiting_guard"
    if observed >= cutoff:
        return "expired"
    history = market["history"] + source["observations"]
    if history[-1]["date"] != key or "closes" in history[-1]:
        return "waiting_observations"
    # The market feed is refreshed before freezing. A missed cutoff never becomes a retroactive fill.
    if _needs_flow(book, source) and now() < cutoff.replace(hour=7, minute=45):
        result = _refresh(root, path, book, source, cutoff, live)
        if result == "core_busy":
            return result
        # A slightly early retry may still be inside the provider backoff.
        final_read = cutoff.replace(hour=7, minute=45 if result == "backoff" else 30)
        if _needs_flow(book, source) and now() < final_read:
            return "waiting_flow"
    fit = {name: np.asarray(val, dtype=float) for name, val in seed["fit"].items() if name != "last_train_day"}
    decision = signal(history, baseline(history, market["models"]), fit, book["state"], book["flows"])
    slot = len(book["records"]) % LOTS
    prices = [history[-1]["stock_close"], book["fund"][1], history[-1]["bond_close"]]
    orders = plan(book["accounts"], slot, prices, decision)
    captured = now()
    if captured >= cutoff:
        return "expired"
    book["pending"] = dict(
        day=cutoff.date().isoformat(), signal_day=key, slot=slot, captured=captured.isoformat(),
        decision=decision, orders=orders, prices=prices,
        flow=book["flows"][-1] if book["flows"][-1]["date"] == key else None,
    )
    book["state"] = decision["state"]
    write_checkpoint(path, book)
    return "planned_without_flow" if decision["reason"] == "flow_unavailable" else "planned"


def run(root: Path, upstream: Path, live: Path, seed_sha: str) -> str:
    if root.resolve() == upstream.resolve():
        raise ValueError("separate paper directories required")
    seed = _seed(root, seed_sha)
    market = _seed(upstream, seed["guard_sha"])
    path = root / "ledger.json"
    with checkpoint_file_lock(path) as acquired:
        if not acquired:
            return "busy"
        book = json.loads(path.read_bytes()) if path.exists() else _initial(seed, seed_sha)
        source = json.loads((upstream / "ledger.json").read_bytes())
        validate(book["accounts"])
        if (
            book["version"] != 1 or book["seed"] != seed_sha or source["version"] != 2
            or source["seed"] != seed["guard_sha"] or source["last"] < book["last"]
            or book["accounts"]["plain"]["start"] != 5_000_000
        ):
            raise ValueError("incompatible paper ledger")
        if book["last"] == source["last"] and book["pending"]:
            stamp = now()
            if stamp >= datetime.combine(_next(book["last"]), time(19), KST):
                return "waiting_upstream"
            if stamp.hour == 2:
                _refresh(root, path, book, source, _opening(book["last"]), live)
            return "current"
        if book["last"] < source["last"]:
            key = _next(book["last"]).isoformat()
            if now() < datetime.combine(date.fromisoformat(key), time(19), KST):
                return "not_closed"
            if idle_snapshot(live) is None:
                return "core_busy"
            rows = [x for x in source["observations"] if x["date"] == key]
            if len(rows) != 1:
                return "ambiguous_observations" if rows else "waiting_observations"
            status = _marks(root, path, book, rows[0], upstream.parent / "daily")
            if status or book["last"] < source["last"]:
                return status or "marked"
        if now() >= _opening(book["last"]):
            return "expired"
        return _prepare(root, path, book, source, market, seed, live)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("root", "upstream", "live"):
        parser.add_argument("--" + arg, type=Path, required=True)
    parser.add_argument("--seed-sha", required=True)
    args = parser.parse_args()
    os.umask(0o077)
    if 8 <= now().hour < 22 or not (args.root / "seed.json").is_file():
        return
    if args.root.resolve() == args.upstream.resolve():
        raise SystemExit("separate paper directories required")
    status = args.root / "status.json"
    try:
        result = run(**vars(args))
    except Exception as exc:  # noqa: BLE001 - keep payloads and credentials out of logs
        write_checkpoint(status, {"at": now().isoformat(), "result": "error:" + type(exc).__name__})
        raise SystemExit("dual paper failed: " + type(exc).__name__) from None
    if result != "busy":
        write_checkpoint(status, {"at": now().isoformat(), "result": result})
    print(result)


if __name__ == "__main__":
    main()
