"""Conditional competing exits for paper WAIT decisions, one role and horizon at a time."""

from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from math import isfinite, log

import numpy as np

from app.analytics.numeric_costs import PaperCosts
from app.analytics.wait_payoff_replay import observed_exit
from app.market.clock import KST

OUTCOMES = ('target_first', 'stop_first', 'timeout')
COSTS = PaperCosts()
Lane = tuple[str, int]


def lane(row) -> Lane:
    return row['decision_agent_name'], row['holding_horizon_sessions']


def features(row, price, atr):
    """Only the frozen decision and an explicit candidate ask are visible."""
    up, down = row['target_price'] - price, price - row['stop_loss_price']
    score = row['score']
    if not (0 <= score <= 10 and all(isfinite(x) and x > 0 for x in (up, down, atr, price))):
        raise ValueError('invalid WAIT features')
    return (1.0, max(-3, min(3, log(up / atr))), max(-3, min(3, log(down / atr))), (score - 5) / 2)


@dataclass(frozen=True)
class Example:
    lane: Lane
    day: str
    available_at: datetime
    x: tuple[float, ...]
    outcome: int
    gap_loss: float
    timeout_move: float


def label(row, sessions, bars, captures, quote, atr, *, adverse=False) -> Example | None:
    """A first sellable share after the ask. Require the entire window, even after early exits."""
    start = row['entry_session']
    horizon = datetime.fromisoformat(row['horizon_end_at'])
    stop = row['stop_loss_price']
    end = horizon.astimezone(KST).date().isoformat()
    days = [d for d in sessions if start <= d <= end]
    if not quote or not days or len(days) != row['holding_horizon_sessions'] or days[0] != start or days[-1] != end:
        return None
    keys = [(row['symbol'], d) for d in days]
    if any(k not in bars or k not in captures for k in keys):
        return None
    available = max(horizon, *(captures[k] for k in keys))
    for k in keys:
        exit_event, _ = observed_exit(row, bars[k], quote.price, k[1], quote, 1, adverse=adverse)
        if exit_event is None:
            continue
        price, outcome = exit_event
        return Example(
            lane(row),
            start,
            available,
            features(row, quote.price, atr),
            OUTCOMES.index(outcome),
            max(0, stop - price) / quote.price if outcome == 'stop_first' else 0,
            price / quote.price - 1 if outcome == 'timeout' else 0,
        )
    return None


@dataclass(frozen=True)
class Prediction:
    probabilities: tuple[float, ...]
    net_pct: float


def _softmax(z):
    weights = np.exp(z - z.max(axis=-1, keepdims=True))
    return weights / weights.sum(axis=-1, keepdims=True)


@dataclass(frozen=True)
class Model:
    lane: Lane
    dates: int
    count: int
    base: tuple[float, ...]
    coefficients: np.ndarray
    gap_loss: float
    timeout_move: float

    def predict(self, row, price, atr) -> Prediction:
        if lane(row) != self.lane:
            raise ValueError('role or holding period changed')
        x = features(row, price, atr)
        probs = tuple(map(float, _softmax(x @ self.coefficients)))
        upside = row['target_price'] / price - 1
        loss = 1 - row['stop_loss_price'] / price
        expiry = min(upside, max(-loss, self.timeout_move))
        gross = probs[0] * upside - probs[1] * (loss + self.gap_loss) + probs[2] * expiry
        return Prediction(probs, 100 * ((1 + gross) * COSTS.multiplier() - 1))


def train(history, group: Lane, cutoff: datetime) -> Model | None:
    """Fit date-balanced ridge multinomial logits. The cutoff precedes the tested session."""
    if cutoff.utcoffset() is None:
        raise ValueError('aware cutoff required')
    day = cutoff.astimezone(KST).date().isoformat()
    rows = [r for r in history if r.lane == group and r.day < day and r.available_at <= cutoff]
    counts = Counter(r.day for r in rows)
    if len(rows) < 30 or len(counts) < 8:
        return None
    # Each entry date gets unit mass. A half example per exit guards against absent classes.
    w = np.array([1 / counts[r.day] for r in rows] + [0.5] * 3)
    y = np.eye(3)[[r.outcome for r in rows] + [0, 1, 2]]
    x = np.array([r.x for r in rows] + [(1, 0, 0, 0)] * 3)
    base = (w @ y) / w.sum()
    coef = np.zeros((4, 3))
    coef[0] = np.log(base)
    # Fixed unit L2 penalty except intercept, step bounded by the softmax Hessian.
    step = 1 / (1 + 0.5 * np.linalg.eigvalsh((x.T * w) @ x)[-1])
    for _ in range(200):
        grad = (x.T * w) @ (_softmax(x @ coef) - y)
        grad[1:] += coef[1:]
        coef -= step * grad
        if np.max(np.abs(grad)) < 1e-8:
            break

    def conditional(field, event):
        weights = w[:-3] * y[:-3, event]
        return float((weights @ [getattr(r, field) for r in rows]) / (weights.sum() + 0.5))

    return Model(
        group,
        len(counts),
        len(rows),
        tuple(map(float, base)),
        coef,
        conditional('gap_loss', 1),
        conditional('timeout_move', 2),
    )
