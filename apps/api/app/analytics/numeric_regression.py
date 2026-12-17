"""Exhaustive, deterministic KRX subset fits. There is no execution adapter."""

from dataclasses import dataclass
from datetime import date, timedelta
from itertools import combinations
from math import ceil, comb

import numpy as np
import pandas as pd

from app.analytics.numeric_costs import MIN_PREDICTED_GROSS_PCT, PaperCosts
from app.analytics.numeric_outcomes import FEATURES, HORIZONS

SUBSETS = tuple(keys for size in (1, 2, 3) for keys in combinations(FEATURES, size))
FAMILY_SIZE = 2 * len(HORIZONS) * len(SUBSETS)
WINDOWS = ((5, 0.20), (20, 0.30), (60, 0.50))
MIN_NAMES = 20
COST_PCT = 0.51
STRESS_PCT = 1.51


@dataclass(frozen=True)
class Fit:
    intercept: float
    coefficients: dict[str, float]
    train_r2: float
    partial_r2_drop: dict[str, float]


def fit_subsets(frame: pd.DataFrame, horizon: int, entry: date) -> dict[tuple, Fit]:
    """Fit once per market and cut. Use only labels known by the forecast opening."""
    y, known, end = (f'{field}_{horizon}' for field in ('y', 'known', 'exit'))
    train = frame.loc[
        (frame[end] < entry)
        & frame[known].notna()
        & (frame[known] <= entry)
        & frame[y].notna()
        & (frame[end] >= entry - timedelta(weeks=12))
    ]
    counts = train.groupby('day').size()
    days = counts[counts >= MIN_NAMES].index
    if len(days) < 10:
        return {}
    train = train[train.day.isin(days)]
    # Equal mass per session within each window. A short history shortens
    # the longer windows, never extending the cutoff or filling missing values.
    mass = np.zeros(len(days))
    for length, weight in WINDOWS:
        mass[-length:] += weight / min(length, len(days))
    w = train.day.map(mass / counts.loc[days]).to_numpy()
    x = train[list(FEATURES)].to_numpy(float)
    target = train[y].to_numpy(float)
    x_mean, y_mean = w @ x, w @ target
    x, target = x - x_mean, target - y_mean
    variance = (target * w) @ target
    if variance < 1e-12:
        return {}
    gram, cross = (x.T * w) @ x, x.T @ (w * target)
    results = {}
    for keys in SUBSETS:
        indices = [FEATURES.index(key) for key in keys]
        matrix = gram[np.ix_(indices, indices)]
        # Drop constant, duplicate and numerically unidentified specifications.
        if np.linalg.eigvalsh(matrix)[0] <= 1e-8:
            continue
        inv = np.linalg.inv(matrix)
        beta = inv @ cross[indices]
        # Difference from re-fitting each nested model, in R² units.
        drops = (beta**2) / np.diag(inv) / variance
        results[keys] = Fit(
            float(y_mean - x_mean[indices] @ beta),
            dict(zip(keys, map(float, beta))),
            float(beta @ cross[indices] / variance),
            dict(zip(keys, map(float, drops))),
        )
    return results


def predict(rows: pd.DataFrame, fit: Fit) -> np.ndarray:
    return fit.intercept + rows[list(fit.coefficients)].to_numpy(float) @ list(fit.coefficients.values())


def baskets(
    rows: pd.DataFrame, scores: np.ndarray, *, costs: PaperCosts | None = None
) -> tuple[np.ndarray, np.ndarray]:
    """Allocate equal slots to the top quintile. Unfilled model slots stay cash."""
    slots = ceil(len(rows) / 5)
    baseline = np.argsort(-rows.composite.to_numpy(float), kind='stable')[:slots]
    ordered = np.argsort(-scores, kind='stable')[:slots]
    threshold = COST_PCT if costs is None else max(MIN_PREDICTED_GROSS_PCT, 100 * (1 / costs.multiplier() - 1))
    return ordered[scores[ordered] > threshold], baseline


def performance(buys: np.ndarray, baseline: np.ndarray, *, costs: PaperCosts | None = None) -> dict | None:
    if not len(baseline) or not np.isfinite(buys).all() or not np.isfinite(baseline).all():
        return None
    if costs is not None:
        return costs.performance(buys, baseline)
    net = (buys - COST_PCT).sum() / len(baseline)
    return {
        'net_pct': float(net),
        'excess_pp': float(net - (baseline.mean() - COST_PCT)),
        'stress_pct': float((buys - STRESS_PCT).sum() / len(baseline)),
        'positions': len(buys),
    }


def evaluate(rows: pd.DataFrame, fits: dict, horizon: int, cutoff: date, *, costs: PaperCosts | None = None) -> dict:
    """Choose from the entire eligible universe before checking outcome availability."""
    if len(rows) < MIN_NAMES or not fits:
        return {}
    outcomes = rows[f'y_{horizon}'].where(rows[f'known_{horizon}'] <= cutoff).to_numpy(float)
    valid = np.isfinite(outcomes)
    if valid.sum() < MIN_NAMES or np.var(outcomes[valid]) < 1e-12:
        return {}
    matrix = np.array([[fit.coefficients.get(k, 0.0) for k in FEATURES] for fit in fits.values()])
    scores = rows[list(FEATURES)].to_numpy(float) @ matrix.T + [f.intercept for f in fits.values()]
    # Target is cross-sectional relative performance. Subtract the session
    # mean for evaluation only, never for forming or sizing the basket.
    y = outcomes[valid]
    centered = y - y.mean()
    predicted = scores[valid]
    residual = centered[:, None] - (predicted - predicted.mean(axis=0))
    errors = np.square(residual).sum(axis=0)
    null_error = float(centered @ centered)
    ranks = pd.DataFrame(predicted).rank().to_numpy()
    real = pd.Series(y).rank().to_numpy()
    ranks = ranks - ranks.mean(axis=0)
    real = real - real.mean()
    norms = np.linalg.norm(real) * np.linalg.norm(ranks, axis=0)
    if costs:
        names = rows.symbol.to_numpy()
        mse = np.square(y[:, None] - predicted).mean(axis=0)
    result = {}
    for j, keys in enumerate(fits):
        buys, baseline = baskets(rows, scores[:, j], costs=costs)
        pnl = performance(outcomes[buys], outcomes[baseline], costs=costs)
        if pnl is not None and norms[j] > 0:
            result[keys] = dict(
                **pnl, error=float(errors[j]), null_error=null_error, rank_ic=float(real @ ranks[:, j] / norms[j])
            )
            if costs:
                # Replacing a selected name with the matched benchmark
                # return removes its edge while keeping exposure fixed.
                edges = (outcomes[buys] - outcomes[baseline].mean()) * costs.multiplier() / len(baseline)
                result[keys].update(raw_mse=float(mse[j]), contributions=dict(zip(names[buys], edges)))
    return result


def _economic_checks(row: dict, history: list[dict]) -> bool:
    # Descriptive two-SE haircut over non-overlapping weeks. The separate
    # sign test accounts for the declared number of fitted hypotheses.
    def lower(field: str) -> float | None:
        if len(history) < 2:
            return None
        values = [h[field] for h in history]
        return float(np.mean(values) - 2 * np.std(values, ddof=1) / np.sqrt(len(values)))

    totals: dict[str, float] = {}
    for week in history:
        for symbol, edge in week['contributions'].items():
            totals[symbol] = totals.get(symbol, 0.0) + float(edge)
    best = max(0.0, max(totals.values(), default=0.0))
    positive = sum(value for value in totals.values() if value > 0)
    row.update(
        benchmark_pct=float(np.mean([w['benchmark_pct'] for w in history])),
        uncertainty_pct=float(np.sqrt(np.mean([w['raw_mse'] for w in history]))),
        net_lower_bound_pct=lower('net_pct'),
        excess_lower_bound_pp=lower('excess_pp'),
        mean_ex_best_symbol_pp=row['excess_pp'] - best / len(history),
        largest_gain_share_pct=100 * best / positive if positive else None,
    )
    return (
        len(history) >= 2
        and row['net_lower_bound_pct'] > 0
        and row['excess_lower_bound_pp'] > 0
        and row['mean_ex_best_symbol_pp'] > 0.05
        and positive > 0
        and row['largest_gain_share_pct'] <= 50
    )


def economic_rank(row: dict) -> tuple:
    """Prefer a stable economic floor before predictive fit. Never reward missing weeks."""
    floors = [
        row[key]
        for key in (
            'net_lower_bound_pct',
            'excess_lower_bound_pp',
            'stress_pct',
            'mean_ex_best_pp',
            'mean_ex_best_symbol_pp',
        )
    ]
    floor = min(floors) if None not in floors else -float('inf')
    return (
        row['status'] == 'candidate',
        row['weeks'],
        round(floor, 10),
        -round(row['max_drawdown_pct'], 10),
        -round(row['largest_gain_share_pct'] or 100, 10),
        round(row['rank_ic'], 10),
        round(row['oos_r2'], 10),
        -len(row['features']),
    )


def diagnostics(keys: tuple, history: list[dict], attempts: int) -> dict:
    """One non-overlapping basket per week. Penalize the whole declared search."""
    row: dict = {'features': list(keys), 'weeks': len(history), 'unavailable_weeks': attempts - len(history)}
    if not history:
        return dict(**row, status='insufficient')
    edges = [h['excess_pp'] for h in history]
    changed = [v for v in edges if abs(v) > 1e-9]
    n, wins = len(changed), sum(v > 0 for v in changed)
    p = sum(comb(n, i) for i in range(wins, n + 1)) / (2**n)
    row.update({k: float(np.mean([h[k] for h in history])) for k in ('net_pct', 'stress_pct', 'excess_pp', 'rank_ic')})
    wealth = np.cumprod([1.0, *(1 + h['net_pct'] / 100 for h in history)])
    drawdown = 100 * (1 - wealth / np.maximum.accumulate(wealth))
    row.update(
        max_drawdown_pct=float(drawdown.max()),
        oos_r2=1 - sum(h['error'] for h in history) / sum(h['null_error'] for h in history),
        changed_weeks=n,
        wins=wins,
        adjusted_p=min(1.0, p * FAMILY_SIZE),
        mean_ex_best_pp=(sum(edges) - max(edges)) / (len(edges) - 1) if len(edges) > 1 else None,
    )
    passes = (
        n >= 8
        and row['unavailable_weeks'] == 0
        and row['adjusted_p'] <= 0.05
        and row['max_drawdown_pct'] < 3
        and row['oos_r2'] > 0
        and row['rank_ic'] > 0
        and row['stress_pct'] > 0
        and row['mean_ex_best_pp'] > 0.05
        and all(h['positions'] > 0 for h in history)
    )
    if 'contributions' in history[0]:
        passes = _economic_checks(row, history) and passes
    return dict(**row, status='candidate' if passes else 'hold')
