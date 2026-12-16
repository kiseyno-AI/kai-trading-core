"""Weekly KRX feature discovery and forward paper baskets. No decision inputs or live authority."""

from dataclasses import asdict
from datetime import date, timedelta
from hashlib import sha256

import pandas as pd

from app.analytics.numeric_outcomes import (
    FEATURES,
    HORIZONS,
    numeric_outcomes,
    realized_returns,
)
from app.analytics.numeric_regression import (
    COST_PCT,
    FAMILY_SIZE,
    MIN_NAMES,
    STRESS_PCT,
    SUBSETS,
    WINDOWS,
    baskets,
    diagnostics,
    evaluate,
    fit_subsets,
    performance,
    predict,
)
from app.analytics.weekly_forward_trial import session_dates

SCHEMA = 'krx_numeric_review_v1'
VALIDATION_WEEKS = 26
METRICS = (
    'features',
    'weeks',
    'coefficients',
    'partial_r2_drop',
    'max_drawdown_pct',
    'changed_weeks',
    'wins',
    'rank_ic',
    'train_r2',
    'oos_r2',
    'adjusted_p',
    'net_pct',
    'stress_pct',
    'excess_pp',
    'holdout_net_pct',
    'holdout_excess_pp',
    'holdout_stress_pct',
)


def _fold(frame, horizon, sessions):
    if len(sessions) < horizon:
        return {}
    rows = frame[frame.entry_day == sessions[0]]
    if len(rows) < MIN_NAMES:
        return {}
    return fit_subsets(frame, horizon, sessions[0])


def _screen(frame, horizon, weeks, current):
    # The latest week never participates in subset selection. Each prior
    # weekly forecast only sees labels available at that week's first open.
    samples = []
    for days, next_days in zip(weeks, [*weeks[1:], current]):
        if not next_days or len(days) < horizon:
            continue
        fits = _fold(frame, horizon, days)
        if fits:
            rows = frame[frame.entry_day == days[0]]
            samples.append(evaluate(rows, fits, horizon, next_days[0]))
        elif samples:
            samples.append({})
    trials = [diagnostics(keys, [s[keys] for s in samples if keys in s], len(samples)) for keys in SUBSETS]
    ranked = [t for t in trials if t['weeks']]
    # Prefer evidence quality before accuracy. Resolve a numerical tie by
    # choosing the simplest subset, then original deterministic feature order.
    best = max(
        ranked,
        key=lambda t: (t['status'] == 'candidate', t['weeks'], round(t['oos_r2'], 10), -len(t['features'])),
        default=None,
    )
    return trials, best


def _shadow(frame, horizon, sessions, keys):
    fits = _fold(frame, horizon, sessions)
    if keys not in fits:
        return None
    rows = frame[frame.entry_day == sessions[0]]
    fit = fits[keys]
    scores = predict(rows, fit)
    buy, baseline = baskets(rows, scores)
    return dict(
        **asdict(fit),
        entry_day=sessions[0].isoformat(),
        exit_day=sessions[horizon - 1].isoformat(),
        buy_at='next_open',
        sell_at='scheduled_close',
        buy=rows.iloc[buy].symbol.tolist(),
        expected_gross_pct=scores[buy].tolist(),
        baseline=rows.iloc[baseline].symbol.tolist(),
        slots=len(baseline),
        advisory_only=True,
    )


def _group(frame, market, horizon, weeks, current, following):
    trials, best = _screen(frame, horizon, weeks, current)
    group = {
        'market': market,
        'horizon': horizon,
        'trials': trials,
        'status': 'insufficient',
        'leader': None,
        'shadow': None,
    }
    if not best:
        return group
    keys = tuple(best['features'])
    leader = dict(best)
    group.update(leader=leader, status='hold')
    fits = _fold(frame, horizon, current)
    for trial in trials:
        key = tuple(trial['features'])
        if key in fits:
            trial.update(asdict(fits[key]))
    if keys in fits:
        leader.update(asdict(fits[keys]))
        rows = frame[frame.entry_day == current[0]]
        holdout = evaluate(rows, {keys: fits[keys]}, horizon, following[0]).get(keys) if following else None
        if holdout:
            leader.update(
                holdout_net_pct=holdout['net_pct'],
                holdout_excess_pp=holdout['excess_pp'],
                holdout_stress_pct=holdout['stress_pct'],
            )
            if (
                leader['status'] == 'candidate'
                and holdout['positions']
                and holdout['stress_pct'] > 0
                and holdout['excess_pp'] > 0
                and holdout['rank_ic'] > 0
            ):
                group['status'] = 'review'
    # Refit the already-selected specification after measuring the holdout.
    # These are shadow observations even when the evidence gate fails.
    group['shadow'] = _shadow(frame, horizon, following, keys)
    if group['shadow'] is None:
        group['status'] = 'hold'
    return group


def _forward(previous, panel, week, current):
    """Replay exactly the locked membership, never regenerate it from today's scores."""
    if previous is None:
        return []
    if (
        previous['week_start'] != str(week - timedelta(weeks=1))
        or previous['schema_version'] != SCHEMA
        or previous['advisory_only'] is not True
    ):
        raise ValueError('Invalid prior weekly research')
    realized = []
    for group in previous['groups']:
        shadow = group['shadow']
        if shadow is None:
            continue
        market, horizon = group['market'], group['horizon']
        buy, base = shadow['buy'], shadow['baseline']
        if (
            horizon not in HORIZONS
            or horizon > len(current)
            or shadow['entry_day'] != str(current[0])
            or shadow['exit_day'] != str(current[horizon - 1])
            or shadow['advisory_only'] is not True
            or not base
            or len(buy) > len(base)
            or shadow['slots'] != len(base)
            or len(set(buy)) != len(buy)
            or len(set(base)) != len(base)
        ):
            raise ValueError('Inconsistent forward basket')
        returns = realized_returns(panel, market=market, sessions=current[:horizon], through=current[-1])
        result = performance(returns.reindex(buy).to_numpy(float), returns.reindex(base).to_numpy(float))
        summary = {'market': market, 'horizon': horizon, 'status': 'unresolved'}
        if result is not None:
            summary.update(status='measured', **{k: result[k] for k in ('net_pct', 'stress_pct', 'excess_pp')})
        realized.append(summary)
    return realized


def build_numeric_review(panel: pd.DataFrame, *, week_start: date, previous_review: dict | None = None) -> dict:
    """Run a closed-week screen against the same stored composite-score benchmark."""
    current = session_dates(week_start)
    if week_start.weekday() or not current:
        raise ValueError('Expected a KRX trading week starting Monday')
    through = current[-1]
    following = session_dates(week_start + timedelta(weeks=1))
    weeks = [session_dates(week_start - timedelta(weeks=i)) for i in range(VALIDATION_WEEKS, 0, -1)]
    frame = numeric_outcomes(panel, through=through)
    # The digest binds the actual feature ranks, labels, and their knowledge dates.
    source = sha256(frame.to_csv(index=False, lineterminator='\n').encode()).hexdigest()
    groups, results = [], []
    for market in ('KOSPI', 'KOSDAQ'):
        board = frame[frame.market == market]
        if board.groupby("day").size().reindex(current, fill_value=0).min() < MIN_NAMES:
            continue
        for horizon in HORIZONS:
            group = _group(board, market, horizon, weeks, current, following)
            groups.append(group)
            leader = group['leader'] or {}
            results.append(
                dict(
                    market=market,
                    horizon=horizon,
                    status=group['status'],
                    **{k: leader[k] for k in METRICS if k in leader},
                )
            )
    reviewable = sum(g['status'] == 'review' for g in groups)
    status = 'review' if reviewable else 'hold'
    if not any(g['leader'] for g in groups):
        status = 'insufficient'
    summary = {
        'status': status,
        'tested': sum(len(g['trials']) for g in groups),
        'reviewable': reviewable,
        'results': results,
        'forward': _forward(previous_review, panel, week_start, current),
    }
    return {
        'schema_version': SCHEMA,
        'week_start': week_start.isoformat(),
        'advisory_only': True,
        'source_sha256': source,
        'summary': summary,
        'groups': groups,
        'protocol': {
            'features': list(FEATURES),
            'family_size': FAMILY_SIZE,
            'windows': [list(w) for w in WINDOWS],
            'round_trip_pct': COST_PCT,
            'stressed_round_trip_pct': STRESS_PCT,
            'benchmark': 'stored_composite_top_quintile',
            'live_promotion': False,
        },
        'coverage': {
            'eligible_rows': len(frame),
            'sessions': frame.day.nunique(),
            'symbols': frame.symbol.nunique(),
            'through': str(through),
        },
    }
