"""Post-close research only. Read upstream observations, never submit an order."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from datetime import date, datetime, time
from pathlib import Path

import httpx
from sqlalchemy.exc import SQLAlchemyError

from app.internal.exact_repair_manifest import checkpoint_file_lock, write_checkpoint

from .access import KST, now
from .forward_job import _next, _reserve
from .forward_prices import _fund, _one, _public_quote, _quote
from .guard_account import LOTS, accounts, plan, settle
from .guard_features import common_closes, features, session_timing
from .guard_signal import signal
from .openapi import idle_snapshot
from .sessions import xkrx


def _bond(root, archive, day):
    folder = archive / _next(day.isoformat()).isoformat() / "fsc-etf"
    receipt = folder / "receipt.json"
    if receipt.is_file():
        if json.loads(receipt.read_bytes())["source_day"] != day.isoformat():
            raise ValueError("wrong bond archive session")
        rows = json.loads((folder / "rows.json").read_bytes())
        matches = [r for r in rows if r["srtnCd"] == "114260"]
        if matches:
            row = _one(matches)
            if row["basDt"] != day.strftime("%Y%m%d"):
                raise ValueError("wrong bond date")
            return _quote(row[k] for k in ("mkp", "hipr", "lopr", "clpr", "vs", "trqu"))[:2]
    if not _reserve(root / "attempts.json", now()):
        return None
    with httpx.Client(timeout=8, trust_env=False, follow_redirects=False) as client:
        return _public_quote(day, _fund(client, "114260"))[:2]


def _initial(seed, digest, *, observations_only=False):
    history = seed["history"]
    # Prove the seed is usable, without fabricating a launch-day plan or prior NAV.
    signal(history, seed["models"])
    return {
        "version": 2,
        "seed": digest,
        "last": history[-1]["date"],
        "stocks": seed["stocks"],
        "accounts": {} if observations_only else accounts(),
        "pending": None,
        "observations": [],
        "records": [],
    }


def _add_asymmetric(book):
    # A frozen two-account order must settle with exactly those two accounts.
    if book["version"] == 1 and book["pending"] is None:
        book["accounts"]["asymmetric"] = accounts()["asymmetric"]
        book["version"] = 2
        return True
    return False


def _market(book, source, day, seed):
    key = day.isoformat()
    row = _one([r for r in source["records"] if r["day"] == key])
    dates = xkrx().sessions_in_range(key, source["last"])
    i = -len(dates)
    if (
        row["signal_day"] != book["last"]
        or len(source["index"]) != 200
        or len(source["stocks"]) != 60
        or i < -60
        or len(book["stocks"]) != 60
    ):
        raise ValueError("incompatible observation window")
    prior = (book["observations"] or seed["history"])[-1]
    if source["index"][i - 1] != prior["ic"] or prior["date"] != book["last"]:
        raise ValueError("previous session mismatch")
    current = common_closes(source["stocks"][i])
    return {
        "date": key,
        "stock_open": row["open"],
        "stock_close": row["close"],
        "ic": source["index"][i],
        "closes": current,
    }


def _mark(book, row):
    key = row["date"]
    previous = book["pending"]
    records = book["records"]
    if previous or records:
        slot = len(records) % LOTS
        if previous and (
            previous["day"] != key
            or previous["slot"] != slot
            or previous["signal_day"] != book["last"]
            or datetime.fromisoformat(previous["captured"]) >= datetime.combine(_next(book["last"]), time(8), KST)
        ):
            raise ValueError("stale or late plan")
        marks = settle(
            book["accounts"],
            slot,
            previous["orders"] if previous else None,
            (row["stock_open"], row["bond_open"]),
            (row["stock_close"], row["bond_close"]),
        )
        records.append({"day": key, "plan": previous, "skipped": not previous, "accounts": marks})
    book["observations"].append(row)
    book["last"], book["pending"] = key, None
    if records:
        return "marked" if previous else "marked_without_trade"
    return "warmup"


def _prepare(book, seed, source, path):
    for row in book["observations"]:
        if "closes" not in row:
            continue
        key = row["date"]
        ranking = xkrx().session_offset(key, -20).date().isoformat()
        window = book["stocks"] + [row["closes"]]
        try:
            data = features(date.fromisoformat(key), window, rank_caps=seed["caps"].get(ranking))
        except SQLAlchemyError:
            return "waiting_database_" + key
        except ValueError:
            return "waiting_features_" + key
        if data["oc_adv"] is None and now() < datetime.combine(_next(key), time(8), KST):
            return "waiting_turnover_" + key
        row.update(data)
        del row["closes"]
        book["stocks"] = window[1:]
        write_checkpoint(path, book)
    key = book["last"]
    upcoming = _next(key)
    cutoff = datetime.combine(upcoming, time(8), KST)
    if key != source["last"] or not source["timely"] or now() >= cutoff:
        return "warmup"
    # A prior day can expire without turnover. Its closes are still in the
    # rolling window. Repair only the inputs needed for the next unfrozen plan.
    recent = book["observations"][-5:]
    for index, row in enumerate(recent, start=-len(recent)):
        if row["oc_adv"] is not None:
            continue
        day = row["date"]
        if "universe_count" not in row or day != xkrx().session_offset(key, index + 1).date().isoformat():
            return "waiting_timing_window_" + day
        try:
            timing = session_timing(date.fromisoformat(day), book["stocks"][index])
        except SQLAlchemyError:
            return "waiting_database_" + day
        except ValueError:
            return "waiting_features_" + day
        # top2_weight is the ratio of two integer sums, stored without rounding.
        if timing["oc_adv"] is None or any(timing[field] != row[field] for field in ("universe_count", "top2_weight")):
            return "waiting_timing_window_" + day
        for field in ("oc_count", "oc_adv", "oc_up_value", "oc_clv"):
            row[field] = timing[field]
    row = book["observations"][-1]
    decision = signal(seed["history"] + book["observations"], seed["models"])
    slot = len(book["records"]) % LOTS
    orders = plan(book["accounts"], slot, (row["stock_close"], row["bond_close"]), decision)
    stamp = now()
    if stamp >= cutoff:
        return "warmup"
    book["pending"] = {
        "day": upcoming.isoformat(),
        "signal_day": key,
        "slot": slot,
        "captured": stamp.isoformat(),
        "decision": decision,
        "orders": orders,
    }
    # Commit repaired timing inputs atomically with the pending plan.
    write_checkpoint(path, book)
    return "planned"


def run(root: Path, live: Path, upstream: Path, seed_sha: str, *, observations_only=False) -> str:
    if root.resolve() == upstream.resolve():
        raise ValueError("separate research directories required")
    raw = (root / "seed.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != seed_sha:
        raise ValueError("changed guard seed")
    seed = json.loads(raw)
    path = root / "ledger.json"
    with checkpoint_file_lock(path) as acquired:
        if not acquired:
            return "busy"
        if not path.exists():
            write_checkpoint(path, _initial(seed, seed_sha, observations_only=observations_only))
        book = json.loads(path.read_bytes())
        source = json.loads((upstream / "ledger.json").read_bytes())
        expected = {"baseline", "guarded"} if book["version"] == 1 else set(accounts())
        if (
            book["version"] not in (1, 2)
            or (observations_only and book["version"] != 2)
            or set(book["accounts"]) != (set() if observations_only else expected)
            or (book["pending"] is not None and book["pending"]["orders"].keys() != book["accounts"].keys())
            or book["seed"] != seed_sha
            or source["version"] != 1
            or source["seed"] != seed["source_seed"]
            or source["last"] < book["last"]
            or source["next"] != _next(source["last"]).isoformat()
        ):
            raise ValueError("incompatible ledger")
        if _add_asymmetric(book):
            write_checkpoint(path, book)
        day = _next(book["last"])
        stamp = now()
        due = day < stamp.date() or (day == stamp.date() and stamp.hour >= 19)
        retry = (
            bool(book["observations"])
            and not book["pending"]
            and ("closes" in book["observations"][-1] or stamp < datetime.combine(day, time(8), KST))
        )
        if not retry and (not due or source["last"] == book["last"]):
            return "current" if not due else "waiting_upstream"
        if idle_snapshot(live) is None:
            return "core_busy"
        marked = None
        if due and source["last"] > book["last"]:
            row = _market(book, source, day, seed)
            bond = _bond(root, upstream.parent / "daily", day)
            if bond is None:
                return "backoff"
            row["bond_open"], row["bond_close"] = bond
            marked = _mark(book, row)
            _add_asymmetric(book)
            # Commit the mark before trying to build another signal. A late
            # fundamental input cannot undo an already frozen decision.
            write_checkpoint(path, book)
        result = _prepare(book, seed, source, path)
        if result.startswith("waiting_"):
            return result
        return marked if marked and marked.startswith("marked") else result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("root", "upstream", "live"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--seed-sha", required=True)
    parser.add_argument("--observations-only", action="store_true", help="No legacy paper accounts")
    args = parser.parse_args()
    os.umask(0o077)
    hour = now().hour
    if not (2 <= hour < 7 or hour >= 22):
        return
    if args.root.resolve() == args.upstream.resolve() or not (args.root / "seed.json").is_file():
        raise SystemExit("invalid monthly guard directory")
    status = args.root / "status.json"
    try:
        result = run(**vars(args))
    except Exception as exc:  # noqa: BLE001 - sanitize every CLI failure before logging
        # Neither credentials nor response bodies belong in the journal.
        write_checkpoint(status, {"at": now().isoformat(), "result": "error:" + type(exc).__name__})
        raise SystemExit("monthly guard failed: " + type(exc).__name__) from None
    if result != "busy":
        write_checkpoint(status, {"at": now().isoformat(), "result": result})
    print(now().isoformat(), result)


if __name__ == "__main__":
    main()
