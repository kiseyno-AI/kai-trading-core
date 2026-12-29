"""Verify a frozen ETF signal and illustrate the first lot of two empty budgets."""

import argparse
import hashlib
import json
from datetime import date, datetime, time
from pathlib import Path

from .access import KST, now
from .dual_account import accounts, plan
from .dual_signal import signal
from .guard_account import LOTS
from .guard_signal import signal as baseline
from .sessions import xkrx

_SYMBOLS = ("069500", "122630", "114260")


def _read(path, digest=None):
    def unique(entries):
        obj = dict(entries)
        if len(obj) != len(entries):
            raise ValueError("ambiguous ledger field")
        return obj

    data = path.read_bytes()
    if digest is not None and hashlib.sha256(data).hexdigest() != digest:
        raise ValueError("wrong seed")
    return json.loads(data, object_pairs_hook=unique)


def _canonical(data):
    # Python equality alone treats a stored boolean and an integer as identical.
    return json.dumps(data, sort_keys=True, allow_nan=False)


def _prior(seed, records, last):
    expected = xkrx().sessions_in_range(seed["day"], last).strftime("%Y-%m-%d").tolist()
    if [seed["day"], *(r["day"] for r in records)] != expected:
        raise ValueError("noncontiguous paper records")
    state = seed["prior"]
    for i, record in enumerate(records):
        if record["pending"] is None:
            state = dict(state, latch=False, blocked=True)
        else:
            previous = record["pending"]
            captured = datetime.fromisoformat(previous.get("captured", ""))
            if (
                previous["signal_day"] != expected[i]
                or previous["day"] != record["day"]
                or type(previous["slot"]) is not int
                or previous["slot"] != i % LOTS
                or captured.utcoffset() is None
                or not datetime.combine(date.fromisoformat(expected[i]), time(19), KST) <= captured
                < datetime.combine(date.fromisoformat(record["day"]), time(8), KST)
            ):
                raise ValueError("unmatched prior signal")
            state = previous["decision"]["state"]
    return state


def _verified(seed, market, book, source, stamp):
    pending, guard = book["pending"], source["pending"]
    last = book["last"]
    session = xkrx().next_session(last).date()
    if (
        not pending
        or not guard
        or any(p["day"] != session.isoformat() or p["signal_day"] != last for p in (pending, guard))
    ):
        raise ValueError("no matched next-session signal")
    observed = datetime.fromisoformat(guard["captured"])
    captured = datetime.fromisoformat(pending["captured"])
    if (
        observed.utcoffset() is None
        or captured.utcoffset() is None
        or not datetime.combine(date.fromisoformat(last), time(19), KST) <= observed <= captured <= stamp
        or captured >= datetime.combine(session, time(8), KST)
        or stamp.date() > session
    ):
        raise ValueError("stale or mistimed signal")

    history = market["history"] + source["observations"]
    row = history[-1]
    records = book["records"]
    prices = [row["stock_close"], book["fund"][1], row["bond_close"]]
    if (
        row["date"] != last
        or "closes" in row
        or source["last"] != last
        or type(pending["slot"]) is not int
        or pending["slot"] != len(records) % LOTS
        or pending["prices"] != prices
        or (records and records[-1]["closes"] != prices)
        or (not records and book["fund"] != seed["fund"])
    ):
        raise ValueError("unmatched close or slot")
    flows = book["flows"]
    if not flows or flows[-1]["date"] > last or pending["flow"] != (flows[-1] if flows[-1]["date"] == last else None):
        raise ValueError("unmatched flow evidence")
    # Only the launch-day flow can be attested directly by the pinned seed.
    if not pending["flow"]:
        if captured < datetime.combine(session, time(7, 30), KST):
            raise ValueError("premature flow fallback")
    elif not records:
        if pending["flow"] != seed["flows"][-1]:
            raise ValueError("changed seed flow")
    else:
        if not pending["flow"].get("source_fetched_at"):
            raise ValueError("missing flow timestamp")
        fetched = datetime.fromisoformat(pending["flow"]["source_fetched_at"])
        if (
            fetched.utcoffset() is None
            or not datetime.combine(date.fromisoformat(last), time(18, 30), KST) <= fetched <= captured
        ):
            raise ValueError("wrong flow timestamp")
    base = baseline(history, market["models"])
    decision = signal(history, base, seed["fit"], _prior(seed, records, last), flows)
    if _canonical([base, decision, decision["state"]]) != _canonical(
        [guard["decision"], pending["decision"], book["state"]]
    ):
        raise ValueError("recorded allocation cannot be reproduced")
    return decision, prices


def preview(root: Path, upstream: Path, seed_sha: str) -> dict:
    """Validate the source signal, ignoring paper inventory and orders entirely."""
    if not seed_sha or root.resolve() == upstream.resolve():
        raise ValueError("separate ledgers and pinned seed required")
    seed = _read(root / "seed.json", seed_sha)
    if not seed["guard_sha"]:
        raise ValueError("missing observation seed")
    market = _read(upstream / "seed.json", seed["guard_sha"])
    book = _read(root / "ledger.json")
    source = _read(upstream / "ledger.json")
    if (
        book["version"] != 1
        or source["version"] != 2
        or book["seed"] != seed_sha
        or source["seed"] != seed["guard_sha"]
    ):
        raise ValueError("incompatible paper ledgers")
    stamp = now()
    decision, prices = _verified(seed, market, book, source, stamp)
    day = book["pending"]["day"]
    windows = {"open": xkrx().session_open(day), "close": xkrx().session_close(day)}
    elapsed = [name for name, at in windows.items() if stamp >= at]
    fresh = accounts(10_000_000)
    models = {}
    for name, orders in plan(fresh, 0, prices, decision).items():
        (target,) = orders
        shares = dict(zip(_SYMBOLS, target["shares"], strict=True))
        models[name] = {
            "initial_krw": int(fresh[name]["start"]),
            "first_lot_krw": int(fresh[name]["lots"][0][0]),
            "window": target["when"],
            "elapsed": target["when"] in elapsed,
            "target_shares": shares,
            "indicative_delta": shares.copy(),
        }
    warnings = [
        "funding_unverified",
        "leverage_eligibility_unverified",
        "no_account_reconciliation",
    ]
    if elapsed:
        warnings.append("no_catch_up")
    if decision["reason"]:
        warnings.append(decision["reason"])
    return {
        "executable": False,
        "basis": "fresh_funding_only",
        "session": day,
        "signal_day": book["last"],
        "signal": decision,
        "captured": book["pending"]["captured"],
        "checked_at": stamp.isoformat(),
        "elapsed_windows": elapsed,
        "reference_closes_krw": dict(zip(_SYMBOLS, prices, strict=True)),
        "models": models,
        "warnings": warnings,
    }


def capture(root: Path, upstream: Path, seed_sha: str, destination: Path) -> str:
    """Keep the first reproducible pre-open observation separately from both portfolios."""
    from .openapi import _publish
    from .preopen_auction import _private

    stamp = now()
    day = stamp.date().isoformat()
    if not xkrx().is_session(day) or stamp.hour < 8 or stamp >= xkrx().session_open(day):
        return "outside_slot"
    _private(destination)
    if destination.resolve() != destination or destination in (root.resolve(), upstream.resolve()):
        raise ValueError("separate private target directory required")
    path = destination / f"{day}.json"
    result = preview(root, upstream, seed_sha)
    if result["session"] != day or not stamp <= now() < xkrx().session_open(day):
        raise ValueError("wrong observation session")
    try:
        _publish(path, json.dumps(result, allow_nan=False).encode())
    except FileExistsError:
        _private(path, directory=False)
        if path.stat().st_size > 65536:
            raise ValueError("unexpected target size")
        saved = _read(path)
        if not isinstance(saved, dict) or not isinstance(saved.get("checked_at"), str):
            raise TypeError("invalid target capture")
        checked = datetime.fromisoformat(saved["checked_at"])
        if (not stamp.replace(hour=8, minute=0, second=0, microsecond=0) <= checked <= now()
                or checked >= xkrx().session_open(day)
                or _canonical(saved) != _canonical(dict(result, checked_at=saved["checked_at"]))):
            raise ValueError("prior capture cannot be verified")
        return "already_saved"
    return "saved"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path)
    parser.add_argument("--upstream", required=True, type=Path)
    parser.add_argument("--seed-sha", required=True)
    parser.add_argument("--destination", type=Path, help="Capture one pre-open observation in a private directory")
    args = parser.parse_args(argv)
    try:
        if args.destination is not None:
            print(capture(**vars(args)))
            return
        result = preview(args.root, args.upstream, args.seed_sha)
        payload = json.dumps(result, allow_nan=False)
    except (
        OSError,
        ValueError,
        TypeError,
        LookupError,
        AttributeError,
        ArithmeticError,
        RecursionError,
    ) as exc:
        raise SystemExit("ETF preview unavailable (" + type(exc).__name__ + ")") from None
    print(payload)


if __name__ == "__main__":
    main()
