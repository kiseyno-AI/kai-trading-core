"""Retrospective, cost-inclusive comparison of the three frozen guard strategies."""

import argparse
import json
from hashlib import sha256
from pathlib import Path

import pandas as pd

from app.analytics.signal_evaluation import paired_net_summary
from app.krx_archive.guard_account import LOTS, START, accounts, plan, settle
from app.krx_archive.guard_signal import signal
from app.krx_archive.sessions import xkrx

BETA_WINDOW = 60


def compare(spread: pd.Series, market: pd.Series) -> dict:
    """Paired daily returns in bp. Estimate exposure strictly before each test return."""
    if not spread.index.equals(market.index) or spread.isna().any() or market.isna().any():
        raise ValueError("Unpaired guard sessions")
    variance = market.rolling(BETA_WINDOW).var()
    beta = (spread.rolling(BETA_WINDOW).cov(market) / variance.where(variance > 0)).shift(1)
    eligible = spread.iloc[BETA_WINDOW:]
    adjusted = eligible - (beta * market).iloc[BETA_WINDOW:]
    return {
        "raw": paired_net_summary(spread, lag=LOTS - 1),
        "same_window_raw": paired_net_summary(eligible, lag=LOTS - 1),
        "beta_adjusted": paired_net_summary(adjusted, lag=LOTS - 1),
        "beta_adjusted_lag60": paired_net_summary(adjusted, lag=BETA_WINDOW),
        "annual_mean_bps": spread.groupby(spread.index.str[:4]).mean().to_dict(),
    }


def review(history: list[dict], models: dict, *, start: str) -> dict:
    dates = [row["date"] for row in history]
    if not dates or start < "2023-01-01" or start not in dates[1:]:
        raise ValueError("Expected a post-fit start session with preceding history")
    if dates != xkrx().sessions_in_range(dates[0], dates[-1]).strftime("%Y-%m-%d").tolist():
        raise ValueError("Noncontiguous guard history")

    book = accounts()
    nav = dict.fromkeys(book, START)
    costs = dict.fromkeys(book, 0.0)
    daily = {}
    first = dates.index(start)
    for i in range(first, len(history)):
        previous, row = history[i - 1], history[i]
        slot = (i - first) % LOTS
        orders = plan(book, slot, (previous["stock_close"], previous["bond_close"]), signal(history[:i], models))
        marks = settle(
            book, slot, orders, (row["stock_open"], row["bond_open"]), (row["stock_close"], row["bond_close"])
        )
        daily[dates[i]] = {"market": (row["stock_close"] / previous["stock_close"] - 1) * 10_000}
        for name, mark in marks.items():
            daily[dates[i]][name] = (mark["nav"] / nav[name] - 1) * 10_000
            nav[name] = mark["nav"]
            costs[name] += mark["cost"]

    returns = pd.DataFrame.from_dict(daily, orient="index")
    pairs = [("guarded", "baseline"), ("asymmetric", "guarded"), ("asymmetric", "baseline")]
    return {
        "promotion_allowed": False,
        "first": start,
        "last": dates[-1],
        "initial_krw": START,
        "beta_window": BETA_WINDOW,
        "benchmark": "069500",
        "accounts": {
            name: {"net_pct": (nav[name] / START - 1) * 100, "cost_krw": costs[name], "mdd_pct": book[name]["mdd_pct"]}
            for name in book
        },
        "pairs": {f"{a}-{b}": compare(returns[a] - returns[b], returns.market) for a, b in pairs},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=Path, required=True)
    parser.add_argument("--seed-sha", required=True)
    parser.add_argument("--start", default="2023-01-02")
    args = parser.parse_args()
    raw = args.seed.read_bytes()
    if sha256(raw).hexdigest() != args.seed_sha:
        raise ValueError("Changed guard seed")
    seed = json.loads(raw)
    report = review(seed["history"], seed["models"], start=args.start)
    print(json.dumps(dict(report, seed_sha256=args.seed_sha), allow_nan=False, indent=2))


if __name__ == "__main__":
    main()
