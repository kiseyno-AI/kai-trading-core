"""Offline three-session short WAIT expectancy and executable breakout replay."""

import argparse
import json
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from math import isfinite
from pathlib import Path
from statistics import mean

from app.analytics.numeric_costs import PaperCosts
from app.analytics.wait_payoff_replay import (
    _worst_entry,
    forecast,
    load_panel,
    portfolio,
)
from app.analytics.wait_price_paths import _inputs
from app.analytics.wait_pricing_replay import (
    _current,
    in_band,
    paired_entries,
)
from app.analytics.wait_quote_tape import Book, books
from app.krx_archive.execution_evidence import MAX_BOOK_AGE
from app.orders.wait_pricing import tick


def _short(row):
    return (
        row["decision_agent_name"] == "short-term-decider"
        and row["holding_horizon_sessions"] == 3
        and row["buy_direction"] == "at_or_above"
    )


def _shape(row, atr):
    # Use only the original planned worst price. Bin target and invalidation separately.
    price = _worst_entry(row)
    return (
        row["target_price"] - price >= atr,
        price - row["stop_loss_price"] >= atr / 2,
    )


def estimate(row, history, atr):
    """Use mature three-session breakout plans available before publication, grouped by ATR geometry."""
    empty = {"net_pct": None, "days": 0, "entered": 0}
    cutoff = datetime.fromisoformat(row["source_created_at"])
    scale = atr.get(row["source_snapshot_id"])
    if (
        not _short(row)
        or not row.get("publication_cutoff_verified")
        or cutoff >= datetime.fromisoformat(row["entry_session_open_at"])
        or not scale
        or not isfinite(scale)
        or scale <= 0
    ):
        return empty
    shape = _shape(row, scale)
    price = _worst_entry(row)
    upside = row["target_price"] - price
    downside = price - row["stop_loss_price"]
    daily = defaultdict(list)
    unavailable = set()
    for old in history:
        if (
            not _short(old)
            or old["source_day"] >= row["source_day"]
            or datetime.fromisoformat(old["horizon_end_at"]) > cutoff
        ):
            continue
        old_scale = atr.get(old["source_snapshot_id"])
        known = old.get("outcome_known_at")
        if (
            not old_scale
            or not isfinite(old_scale)
            or old_scale <= 0
            or not old.get("publication_cutoff_verified")
            or datetime.fromisoformat(old["source_created_at"]) >= cutoff
            or not known
            or datetime.fromisoformat(known) > cutoff
            or old["outcome"] == "censored"
        ):
            # A partially settled session can be skewed towards fast winners or losers.
            unavailable.add(old["entry_session"])
            continue
        if _shape(old, old_scale) != shape or old["outcome"] == "not_entered":
            continue
        # Do not extrapolate a small historical win to a more ambitious target.
        # Include the whole new stop distance plus any historical opening shortfall.
        if old["outcome"] == "stop_first":
            gap = max(0, old["stop_loss_price"] - old["exit_price"])
            move = -downside - scale * gap / old_scale
        elif old["outcome"] in ("target_first", "timeout"):
            move = scale * (old["exit_price"] - old["entry_price"]) / old_scale
        else:
            raise ValueError("unrecognized short outcome")
        daily[old["entry_session"]].append(max(-1, min(move, upside) / price))
    for day in unavailable:
        daily.pop(day, None)
    n = len(daily)
    # Equal weight across sessions and ten zero-gross prior sessions. Costs still apply.
    gross = sum(mean(moves) for moves in daily.values()) / (n + 10)
    return {
        "net_pct": 100 * ((1 + gross) * PaperCosts().multiplier() - 1)
        if n >= 5
        else None,
        "days": n,
        "entered": sum(map(len, daily.values())),
    }


def replay(rows, path, *, confirmations):
    """One additional quote confirms a breakout, a second simulates an execution delay."""
    if confirmations not in (0, 1, 2) or not all(_short(r) for r in rows):
        raise ValueError("expected short breakouts and zero to two confirmations")
    by_symbol = {r["symbol"]: r for r in rows}
    previous: dict[str, Book] = {}
    steps: Counter[str] = Counter()
    latest: dict[str, datetime] = {}

    def stream():
        for b in path:
            symbol = b.symbol
            r = by_symbol.get(symbol)
            if not r:
                continue
            if (
                b.as_of < latest.get(symbol, b.as_of)
                or not timedelta(0) <= b.received - b.as_of <= MAX_BOOK_AGE
                or not 0 < b.bid < b.ask
                or min(b.bid_size, b.ask_size) <= 0
                or b.bid % tick(b.bid)
                or b.ask % tick(b.ask)
            ):
                previous.pop(symbol, None)
                continue
            latest[symbol] = b.as_of
            if b.interrupted:
                previous.pop(symbol, None)
            # See every valid quote, including a lost level or a jump above the cap.
            if (
                not in_band(r, b.ask)
                or not _current(r, b.bid, b.ask)
                or (confirmations and b.bid < r["trigger_price"] - tick(b.bid))
            ):
                previous.pop(symbol, None)
                steps[symbol] = 0
            elif confirmations:
                prior = previous.get(symbol)
                if (
                    prior is None
                    or b.received - prior.received > timedelta(seconds=5)
                    or b.as_of - prior.as_of > timedelta(seconds=5)
                    or b.ask > prior.ask
                ):
                    steps[symbol] = 0
                    previous[symbol] = b
                elif (
                    b.as_of > prior.received
                    and b.received - prior.received >= timedelta(seconds=1)
                ):
                    steps[symbol] += 1
                    previous[symbol] = b
            # paired_entries consumes this quote and checks its steps before advancing.
            yield b

    return paired_entries(
        rows, None, stream(), allow_book=lambda r, b: steps[b.symbol] >= confirmations
    )


def compare(rows, sessions, bars, atr, paths):
    """Reference strategies share a cash account specification and the same eligible book path."""
    if not sessions or not paths:
        raise ValueError("no closed sessions or tape dates")
    short = [r for r in rows if _short(r)]
    # Missing tape days must not suppress a stop or a third-session close on an existing holding.
    marks = [d for d in sessions if d >= min(paths)]
    candidates = [r for r in short if r["entry_session"] in paths]
    estimates = {r["source_snapshot_id"]: estimate(r, short, atr) for r in short}
    selected = [
        r for r in short if (estimates[r["source_snapshot_id"]]["net_pct"] or 0) > 0
    ]
    outputs = {}
    for label, cohort in (
        ("score_six", [r for r in candidates if r["score"] >= 6]),
        ("all", candidates),
        (
            "score_band_ev",
            [r for r in candidates if (forecast(r, short)["band_net_pct"] or 0) > 0],
        ),
        ("three_day_ev", [r for r in selected if r["entry_session"] in paths]),
    ):
        outputs[label] = {"plans": len(cohort)}
        for count, method in enumerate(("immediate", "confirmed", "delayed")):
            entries = {}
            for day, path in paths.items():
                group = [r for r in cohort if r["entry_session"] == day]
                if group:
                    entries.update(replay(group, path, confirmations=count))
            result = portfolio(cohort, marks, bars, asks=entries)
            result["adverse_pct"] = portfolio(
                cohort, marks, bars, asks=entries, adverse=True
            )["return_pct"]
            fixed = (
                result
                if cohort is candidates
                else portfolio(candidates, marks, bars, asks=entries)
            )
            result["fixed_reservation_pct"] = fixed["return_pct"]
            result["fixed_reservation_mdd_pct"] = fixed["max_drawdown_pct"]
            outputs[label][method] = result
    return {
        "plans": len(candidates),
        "estimable": sum(
            estimates[r["source_snapshot_id"]]["net_pct"] is not None
            for r in candidates
        ),
        "next_session_count": sum(r["entry_session"] > sessions[-1] for r in short),
        "next_session_positive": sum(
            r["entry_session"] > sessions[-1] for r in selected
        ),
        "costs": PaperCosts().describe(),
        "policies": outputs,
    }


def close_audit(row, meta, bars):
    """Report later source revisions separately. They were unavailable when selecting trades."""
    close = meta[row["source_snapshot_id"]]["close"]
    bar = bars.get((row["symbol"], row["source_day"]))
    if not bar or type(close) not in (int, float) or not isfinite(close) or close <= 0:
        return "missing"
    return "aligned" if bar[3] == close else "mismatch"


def study(as_of, ledger, tape, lookback_days):
    groups, sessions, bars, _, _, snapshots = load_panel(as_of, ledger, lookback_days)
    meta, atr = _inputs(snapshots)
    rows = [r for r in groups.get("short-term-decider", []) if _short(r)]
    if not rows:
        raise ValueError("no three-session breakout plans")
    paths = {}
    ledger_only = {}
    coverage = {}
    for day in sessions:
        names = {r["symbol"] for r in rows if r["entry_session"] == day}
        if not names:
            continue
        has_tape = (tape / f"krx-{day}.sqlite3").is_file()
        path = list(books(tape, day, names, as_of=as_of, ledger=ledger))
        if not has_tape and not path:
            continue
        ws = {b.symbol for b in path if b.source.startswith("H0")}
        all_names = {b.symbol for b in path}
        coverage[day] = {
            "plans": len(names),
            "source_closes": Counter(
                close_audit(r, meta, bars) for r in rows if r["entry_session"] == day
            ),
            "ws": len(ws),
            "additional": len(all_names - ws),
        }
        if has_tape:
            paths[day] = path
        else:
            ledger_only[day] = path
    if not paths and not ledger_only:
        raise ValueError("no quote dates")
    return {
        "coverage": coverage,
        "next_source_closes": Counter(
            close_audit(r, meta, bars)
            for r in rows
            if r["entry_session"] > sessions[-1]
        ),
        "ledger_only": compare(rows, sessions, bars, atr, ledger_only)
        if ledger_only
        else None,
        **(compare(rows, sessions, bars, atr, paths) if paths else {}),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--as-of", type=datetime.fromisoformat, required=True)
    parser.add_argument("--ledger", type=Path, required=True)
    parser.add_argument("--tape", type=Path, required=True)
    parser.add_argument("--lookback-days", type=int, default=180)
    print(json.dumps(study(**vars(parser.parse_args())), indent=2, allow_nan=False))
