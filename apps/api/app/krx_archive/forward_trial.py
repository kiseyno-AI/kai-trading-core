"""Isolated two-by-two ETF experiment. Reads frozen evidence and public quotes only."""

import argparse
import asyncio
import logging
import os
from datetime import datetime, time, timedelta
from pathlib import Path

from dotenv import dotenv_values

from app.internal.exact_repair_manifest import checkpoint_file_lock, write_checkpoint

from . import dual_account, dual_targets, forward_book, forward_policy
from .access import KST, now
from .forward_fills import SYMBOLS, match, required_samples
from .preopen_auction import _private
from .sessions import xkrx

_ARMS = {"base": (False, False), "wait": (True, False), "one": (False, True), "both": (True, True)}


def initial(sha):
    return {
        "version": 1,
        "seed": sha,
        "executable": False,
        "history": [],
        "current": None,
        "arms": {name: {"book": dual_account.accounts(), "pending": {}} for name in _ARMS},
    }


def _windows(day):
    opening = xkrx().session_open(day).astimezone(KST).to_pydatetime()
    closing = xkrx().session_close(day).astimezone(KST).to_pydatetime()
    # Never treat indicative closing-auction quotes as executable.
    return {"open": opening, "close": closing - timedelta(minutes=11)}


def freeze(state, preview, closes):
    day = preview["session"]
    last = xkrx().previous_session(day).date()
    stamp = now()
    if (
        state["current"]
        or preview["signal_day"] != last.isoformat()
        or not datetime.combine(last, time(19), KST)
        <= datetime.fromisoformat(preview["captured"])
        <= datetime.fromisoformat(preview["checked_at"])
        <= stamp
        < _windows(day)["open"]
    ):
        raise ValueError("outside the freeze window")
    signal = preview["signal"].copy()
    if signal["leveraged_fraction"]:
        if signal["leveraged_fraction"] != dual_account.LEVERAGED_FRACTION or signal["guard"]:
            raise ValueError("inconsistent leverage decision")
        signal["leveraged_fraction"] = 0.5
    history = state["history"]
    if history and history[-1]["session"] != last.isoformat():
        raise ValueError("missing intervening marks")
    prices = [preview["reference_closes_krw"][s] for s in SYMBOLS]
    slot = len(history) % dual_account.guard.LOTS
    current = {
        "session": day,
        "signal_day": preview["signal_day"],
        "signal": signal,
        "slot": slot,
        "prices": prices,
        "closes_ic": closes,
        "captured": preview["captured"],
        "frozen": stamp.isoformat(),
        "windows": {},
        "orders": {},
        "audit": {},
    }
    for key, (wait, one) in _ARMS.items():
        arm = state["arms"][key]
        targets, arm["pending"], audit = forward_policy.plan(
            arm["book"], slot, prices, signal, closes, arm["pending"], wait=wait, one=one
        )
        current["orders"][key] = targets
        current["audit"][key] = audit
    state["current"] = current


def _prepare(state, root, upstream):
    preview = dual_targets.preview(root, upstream, state["seed"])
    guard_sha = dual_targets._read(root / "seed.json", state["seed"])["guard_sha"]
    history = (
        dual_targets._read(upstream / "seed.json", guard_sha)["history"]
        + dual_targets._read(upstream / "ledger.json")["observations"]
    )[-11:]
    expected = xkrx().sessions_window(preview["signal_day"], -11).strftime("%Y-%m-%d").tolist()
    if [r["date"] for r in history] != expected:
        raise ValueError("weakness evidence unavailable")
    freeze(state, preview, [r["ic"] for r in history])


def _active(current, window):
    return any(
        order["when"] == window
        for orders in current["orders"].values()
        for model in orders.values()
        for order in model
    )


async def observe(state, path):
    current = state["current"]
    for name, start in _windows(current["session"]).items():
        windows = current["windows"]
        if name in windows:
            if windows[name]["status"] == "sampling":
                windows[name]["status"] = "interrupted"
                write_checkpoint(path, state)
            continue
        needed = required_samples(state["arms"], current["orders"], name)
        if not _active(current, name):
            windows[name] = {"status": "idle"}
        elif now() < start:
            continue
        elif now() >= start + timedelta(seconds=25):
            windows[name] = {"status": "missed"}
        else:
            # Persist the reservation before any query. A crash cannot grant
            # another try at a better price or leave a partially applied fill.
            event = windows[name] = {"status": "sampling", "tape": [], "results": {}}
            write_checkpoint(path, state)
            end = start + timedelta(minutes=1)
            for index in range(5):
                if index not in needed:
                    event["tape"].append({s: {"error": "unused"} for s in SYMBOLS})
                    continue
                if index != min(needed):
                    await asyncio.sleep(4)
                event["tape"].append(await forward_book.sample(start, end))
                write_checkpoint(path, state)
            for key, arm in state["arms"].items():
                event["results"][key] = match(arm["book"], current["orders"][key], name, event["tape"])
            missing = any(result["missing"] for result in event["results"].values())
            event["status"] = "unobserved" if missing else "complete"
        write_checkpoint(path, state)


def mark(state, records):
    """Price returns only. Missing windows invalidate evidence, never create OHLC fills."""
    for row in records:
        history = state["history"]
        current = state["current"]
        if current:
            expected = current["session"]
        elif history:
            expected = xkrx().next_session(history[-1]["session"]).date().isoformat()
        else:
            break
        day = row["day"]
        if day < expected:
            continue
        if day != expected or now() < xkrx().session_close(day):
            raise ValueError("invalid mark sequence")
        if not current:
            current = {"session": day, "windows": {}, "reason": "no_frozen_plan"}
            for arm in state["arms"].values():
                arm["pending"] = {}
        current["complete"] = all(
            current["windows"].get(w, {}).get("status") in ("idle", "complete") for w in ("open", "close")
        )
        current["cumulative_complete"] = current["complete"] and (
            not history or history[-1]["cumulative_complete"]
        )
        current["closes"] = row["closes"]
        current["marks"] = {
            key: dual_account.settle(arm["book"], None, row["closes"], row["closes"])
            for key, arm in state["arms"].items()
        }
        for window in current["windows"].values():
            for key, result in window.get("results", {}).items():
                for leg in result["legs"]:
                    current["marks"][key][leg["model"]]["cost"] += leg["fee"]
                current["marks"][key]["combined"]["cost"] += result["fees"]
        history.append(current)
        state["current"] = None


def run(source, dest, sha):
    root, upstream = source / "dual-etf", source / "dual-observations"
    _private(dest)
    if dest.resolve() != dest or any(dest.is_relative_to(p.resolve()) for p in (root, upstream)):
        raise ValueError("separate directory required")
    path = dest / "trial.json"
    if path.is_symlink():
        raise ValueError("invalid output path")
    with checkpoint_file_lock(path) as acquired:
        if not acquired:
            return "busy"
        state = dual_targets._read(path) if path.exists() else initial(sha)
        if state["version"] != 1 or state["seed"] != sha or state["executable"] is not False:
            raise ValueError("incompatible trial")
        if state["current"]:
            asyncio.run(observe(state, path))
            if now() < xkrx().session_close(state["current"]["session"]):
                return "frozen"
        data = dual_targets._read(root / "ledger.json")
        if data["seed"] != sha:
            raise ValueError("changed source")
        mark(state, data["records"])
        write_checkpoint(path, state)
        if state["current"]:
            return "awaiting_marks"
        if not data["pending"]:
            return "awaiting_signal"
        if now() >= _windows(data["pending"]["day"])["open"]:
            return "expired"
        _prepare(state, root, upstream)
        write_checkpoint(path, state)
        return "prepared"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--dest", type=Path, required=True)
    parser.add_argument("--seed-sha", required=True)
    parser.add_argument("--credentials", type=Path, required=True)
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    os.umask(0o077)
    _private(args.credentials, directory=False)
    allowed = {
        "KIS_APP_KEY",
        "KIS_APP_SECRET",
        "KIS_USE_MOCK",
        "KIS_BASE_URL",
        "KIS_TOKEN_CACHE_DIRECTORY",
        "KIS_MIN_REQUEST_INTERVAL_SECONDS",
        "KIS_SHARED_REST_REAL_INTERVAL_SECONDS",
    }
    os.environ.update(
        {k: v for k, v in dotenv_values(args.credentials, interpolate=False).items() if k in allowed and v}
    )
    os.environ.update(UPSTREAM_HTTP_LOGGING_ENABLED="false", API_REQUEST_LOGGING_ENABLED="false")
    print(now().isoformat(), run(args.source, args.dest, args.seed_sha))


if __name__ == "__main__":
    main()
