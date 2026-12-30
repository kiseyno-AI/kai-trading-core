"""Offline, owner-local ETF calculations. Emit private JSON to stdout only."""

import argparse
import hashlib
import json
import os
import stat
from datetime import timedelta
from pathlib import Path

from . import dual_rebalance, dual_targets
from .access import now

_LIMIT = 65_536


def _directory(path):
    if (
        not path.is_absolute() or path.resolve() != path or not path.is_dir()
        or path.stat().st_uid != os.getuid() or path.stat().st_mode & 0o077
    ):
        raise ValueError("expected private directory")


def _unique(pairs):
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError("duplicate field")
    return data


def _load(path):
    _directory(path.parent)
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ValueError("expected private file")
        raw = stream.read(_LIMIT + 1)
    if len(raw) > _LIMIT:
        raise ValueError("input too large")
    data = json.loads(raw, object_pairs_hook=_unique)
    if not isinstance(data, dict) or not data:
        raise ValueError("expected object")
    dual_targets._canonical(data)  # Reject NaN and infinity even in unused fields.
    return data, hashlib.sha256(raw).hexdigest()


def _inventory(path):
    data, digest = _load(path)
    stamp = now()
    observed = dual_rebalance._local(data["as_of"])
    if (
        set(data) != {"session", "first_session", "as_of", "inventory"}
        or data["session"] != stamp.date().isoformat()
        or not timedelta() <= stamp - observed <= timedelta(seconds=5)
    ):
        raise ValueError("stale inventory")
    return data, digest, stamp


def _freeze(args, saved, capture_sha):
    for folder in (args.root, args.upstream):
        _directory(folder)
        for name in ("seed.json", "ledger.json"):
            path = folder / name
            if (
                path.is_symlink() or not path.is_file()
                or path.stat().st_uid != os.getuid() or path.stat().st_mode & 0o077
            ):
                raise ValueError("expected private observation")
    checked = dual_rebalance._local(saved["checked_at"])
    if checked.hour < 8 or os.path.lexists(args.frozen):
        raise ValueError("missing capture or existing plan")
    _directory(args.frozen.parent)
    if any(args.frozen.is_relative_to(folder) for folder in (args.root, args.upstream, args.targets)):
        raise ValueError("separate plan directory required")
    current = dual_targets.preview(args.root, args.upstream, args.seed_sha)
    current["checked_at"] = saved["checked_at"]
    if dual_targets._canonical(current) != dual_targets._canonical(saved):
        raise ValueError("changed capture")
    ledger, digest, stamp = _inventory(args.inventory)
    frozen = dual_rebalance.freeze_half(
        saved, ledger["inventory"], first_session=ledger["first_session"], now=stamp,
    )
    if os.path.lexists(args.frozen) or now() >= dual_rebalance._bounds(saved["session"])[0]:
        raise ValueError("late or duplicate plan")
    return {**frozen, "capture_sha256": capture_sha, "inventory_sha256": digest, "frozen_at": stamp.isoformat()}


def _deltas(args, saved, capture_sha):
    frozen, digest = _load(args.frozen)
    if digest != args.frozen_sha or frozen["capture_sha256"] != capture_sha:
        raise ValueError("changed plan or capture")
    day = saved["session"]
    opening, _ = dual_rebalance._bounds(day)
    checked = dual_rebalance._local(saved["checked_at"])
    frozen_at = dual_rebalance._local(frozen["frozen_at"])
    quotes, _ = _load(args.quotes)
    ledger, inventory_sha, stamp = _inventory(args.inventory)
    if (
        frozen["session"] != day or day != ledger["session"]
        or ledger["first_session"] != frozen["first_session"]
        or frozen["signal_day"] != saved["signal_day"]
        or checked.date() != stamp.date() or checked.hour < 8
        or not checked <= frozen_at < opening <= stamp
        or dual_rebalance._local(ledger["as_of"]) < opening
    ):
        raise ValueError("wrong allocation session")
    rows = dual_rebalance.deltas_half(
        frozen, ledger["inventory"], window=args.window, quotes=quotes, now=stamp,
    )
    return {
        "session": day, "window": args.window, "executable": False, "orders": rows,
        "frozen_sha256": digest, "inventory_sha256": inventory_sha, "checked_at": stamp.isoformat(),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True, dest="action")
    freeze = commands.add_parser("freeze")
    deltas = commands.add_parser("deltas")
    for sub in (freeze, deltas):
        for name in ("targets", "inventory", "frozen"):
            sub.add_argument("--" + name, required=True, type=Path)
    freeze.add_argument("--root", required=True, type=Path)
    freeze.add_argument("--upstream", required=True, type=Path)
    freeze.add_argument("--seed-sha", required=True)
    deltas.add_argument("--frozen-sha", required=True)
    deltas.add_argument("--window", choices=("open", "close"), required=True)
    deltas.add_argument("--quotes", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        day = now().date().isoformat()
        capture, capture_sha = _load(args.targets / f"{day}.json")
        if capture.get("session") != day or capture.get("executable") is not False:
            raise ValueError("wrong observation")
        action = _freeze if args.action == "freeze" else _deltas
        result = action(args, capture, capture_sha)
        output = json.dumps(result, allow_nan=False)
    except (OSError, ValueError, TypeError, LookupError, AttributeError, ArithmeticError, RecursionError) as exc:
        raise SystemExit("ETF handoff unavailable (" + type(exc).__name__ + ")") from None
    print(output)


if __name__ == "__main__":
    main()
