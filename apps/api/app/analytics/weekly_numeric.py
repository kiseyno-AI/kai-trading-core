"""Weekly KRX feature discovery and forward paper baskets. No decision inputs or live authority."""

from dataclasses import asdict
from datetime import date, timedelta
from hashlib import sha256

import numpy as np
import pandas as pd

from app.analytics.numeric_costs import (
    MIN_PREDICTED_GROSS_PCT,
    REFERENCE,
    PaperCosts,
    forecast_costs,
)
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
    Fit,
    baskets,
    diagnostics,
    economic_rank,
    evaluate,
    fit_subsets,
    performance,
    predict,
)
from app.analytics.weekly_forward_trial import session_dates
from app.market.session import KRX_EXCHANGE_CALENDAR

SCHEMA = 'krx_numeric_review_v1'
SCHEMA_V2 = 'krx_numeric_review_v2'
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


V2_METRICS = METRICS + (
    'positions',
    'holdout_positions',
    'mean_ex_best_pp',
    'largest_gain_share_pct',
    'mean_ex_best_symbol_pp',
    'uncertainty_pct',
    'net_lower_bound_pct',
    'excess_lower_bound_pp',
    'benchmark_pct',
    'holdout_rank_ic',
)


def _fold(frame, horizon, sessions):
    if len(sessions) < horizon:
        return {}
    rows = frame[frame.entry_day == sessions[0]]
    if len(rows) < MIN_NAMES:
        return {}
    return fit_subsets(frame, horizon, sessions[0])


def _screen(frame, horizon, weeks, current, costs):
    # The latest week never participates in subset selection. Each prior
    # weekly forecast only sees labels available at that week's first open.
    samples = []
    for days, next_days in zip(weeks, [*weeks[1:], current]):
        if not next_days or len(days) < horizon:
            continue
        fits = _fold(frame, horizon, days)
        if fits:
            rows = frame[frame.entry_day == days[0]]
            samples.append(evaluate(rows, fits, horizon, next_days[0], costs=costs))
        elif samples:
            samples.append({})
    trials = [diagnostics(keys, [s[keys] for s in samples if keys in s], len(samples)) for keys in SUBSETS]
    ranked = [t for t in trials if t['weeks']]
    if costs:
        return trials, max(ranked, key=economic_rank, default=None)
    # Prefer evidence quality before accuracy. Resolve a numerical tie by
    # choosing the simplest subset, then original deterministic feature order.
    best = max(
        ranked,
        key=lambda t: (t['status'] == 'candidate', t['weeks'], round(t['oos_r2'], 10), -len(t['features'])),
        default=None,
    )
    return trials, best


def _shadow(frame, horizon, sessions, keys, costs):
    fits = _fold(frame, horizon, sessions)
    if keys not in fits:
        return None
    rows = frame[frame.entry_day == sessions[0]]
    return _forecast(rows, fits[keys], sessions[0], sessions[horizon - 1], costs)


def _forecast(rows, fit, entry, exit_day, costs):
    scores = predict(rows, fit)
    buy, baseline = baskets(rows, scores, costs=costs)
    return dict(
        **asdict(fit),
        **(costs.describe() if costs else {}),
        entry_day=entry.isoformat(),
        exit_day=exit_day.isoformat(),
        buy_at='next_open',
        sell_at='scheduled_close',
        buy=rows.iloc[buy].symbol.tolist(),
        expected_gross_pct=scores[buy].tolist(),
        baseline=rows.iloc[baseline].symbol.tolist(),
        slots=len(baseline),
        advisory_only=True,
    )


def _paper_evidence(group, rows, fit):
    leader, shadow = group['leader'], group['shadow']
    scores = predict(rows, fit)
    ranks = pd.Series(scores).rank(pct=True) * 100
    selected = set(shadow['buy'])
    reasons = []
    if leader['status'] != 'candidate':
        reasons.append('validation_gate_failed')
    if group['status'] != 'review':
        reasons.append('holdout_or_validation_unconfirmed')
    evidence = {}
    as_of = rows.day.iloc[0].isoformat()
    for symbol, gross, rank in zip(rows.symbol, scores, ranks):
        flags = reasons.copy()
        if symbol not in selected:
            flags.append('outside_paper_basket')
        evidence[symbol] = {
            'as_of': as_of,
            'horizon_days': group['horizon'],
            'features': leader['features'],
            'predicted_gross_pct': float(gross),
            'predicted_net_pct': float((100 + gross) * shadow['gross_to_net_multiplier'] - 100),
            'uncertainty_pct': leader['uncertainty_pct'],
            'market_rank_pct': rank,
            'status': 'hold' if flags else 'paper_candidate',
            'reasons': flags or ['validation_and_holdout_passed'],
            'oos_ic': leader['rank_ic'],
            'oos_r2': leader['oos_r2'],
        }
    return evidence


def _group(frame, market, horizon, weeks, current, following, forward_costs):
    reference = REFERENCE if forward_costs else None
    trials, best = _screen(frame, horizon, weeks, current, reference)
    group = {
        'market': market,
        'horizon': horizon,
        'trials': trials,
        'status': 'insufficient',
        'leader': None,
        'shadow': None,
    }
    if reference:
        group['evidence'] = {}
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
        holdout = (
            evaluate(rows, {keys: fits[keys]}, horizon, following[0], costs=reference).get(keys) if following else None
        )
        if holdout:
            if reference:
                leader['holdout_rank_ic'] = holdout['rank_ic']
                leader['holdout_positions'] = holdout['positions']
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
    group['shadow'] = _shadow(frame, horizon, following, keys, forward_costs)
    if group['shadow'] is None:
        group['status'] = 'hold'
    elif reference:
        rows = frame[frame.entry_day == following[0]]
        group['evidence'] = _paper_evidence(group, rows, _frozen_fit(group))
    return group


def _frozen_fit(group):
    shadow = group['shadow']
    return Fit(shadow['intercept'], shadow['coefficients'], shadow['train_r2'], shadow['partial_r2_drop'])


def refresh_paper_group(group: dict, rows: pd.DataFrame) -> dict:
    """Reprice a validated frozen weekly fit from a single new pre-open cross section."""
    shadow = group['shadow']
    horizon = group['horizon']
    if (
        not shadow
        or shadow['advisory_only'] is not True
        or group['status'] not in ('review', 'hold')
        or horizon not in HORIZONS
        or len(rows) < MIN_NAMES
        or not rows.market.eq(group['market']).all()
        or rows.symbol.duplicated().any()
        or rows.day.nunique(dropna=False) != 1
        or not np.isfinite(rows[['composite', *FEATURES]].to_numpy(float)).all()
    ):
        raise ValueError('Expected one complete KRX paper cross section')
    fit = _frozen_fit(group)
    if (
        set(fit.coefficients) != set(group['leader']['features'])
        or not np.isfinite([fit.intercept, *fit.coefficients.values()]).all()
    ):
        raise ValueError('Invalid frozen KRX paper fit')
    first = date.fromisoformat(shadow['entry_day'])
    entry = KRX_EXCHANGE_CALENDAR.next_session(str(rows.day.iloc[0])).date()
    if not rows.entry_day.eq(entry).all() or entry < first or entry.isocalendar()[:2] != first.isocalendar()[:2]:
        raise ValueError('Forecast outside the locked KRX week')
    exit_day = KRX_EXCHANGE_CALENDAR.session_offset(str(entry), horizon - 1).date()
    costs = PaperCosts.restore(shadow)
    refreshed = dict(group, shadow=_forecast(rows, fit, entry, exit_day, costs))
    refreshed['evidence'] = _paper_evidence(refreshed, rows, fit)
    return refreshed


def _forward(previous, panel, week, current, schema):
    """Replay exactly the locked membership, never regenerate it from today's scores."""
    if previous is None:
        return []
    if (
        previous['week_start'] != str(week - timedelta(weeks=1))
        or previous['schema_version'] != schema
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
        costs = None
        if schema == SCHEMA_V2:
            frozen = previous['protocol']['forward_costs']
            costs = PaperCosts.restore(frozen)
            if costs.describe() != frozen or any(shadow.get(k) != v for k, v in frozen.items()):
                raise ValueError('Inconsistent forward costs')
        result = performance(returns.reindex(buy).to_numpy(float), returns.reindex(base).to_numpy(float), costs=costs)
        summary = {'market': market, 'horizon': horizon, 'status': 'unresolved'}
        if result is not None:
            summary.update(status='measured', **{k: result[k] for k in ('net_pct', 'stress_pct', 'excess_pp')})
        if schema == SCHEMA_V2:
            summary['positions'] = len(buy)
        realized.append(summary)
    return realized


def build_numeric_review(panel: pd.DataFrame, *, week_start: date, previous_review: dict | None = None) -> dict:
    """Run a closed-week screen against the same stored composite-score benchmark."""
    return _build_review(panel, week_start, previous_review, None)


def build_numeric_review_v2(
    panel: pd.DataFrame, *, week_start: date, previous_review: dict | None = None, slippage: dict | None = None
) -> dict:
    """Compare paper performance with fixed historical and prospectively frozen cost assumptions."""
    costs = forecast_costs(week_start, slippage)
    body = _build_review(panel, week_start, previous_review, costs)
    body['protocol']['slippage_sha256'] = slippage['integrity']['payload_sha256'] if slippage else None
    return body


def _build_review(panel, week_start, previous_review, forward_costs):
    schema = SCHEMA_V2 if forward_costs else SCHEMA
    metrics = V2_METRICS if forward_costs else METRICS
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
    undercovered = {}
    for market in ('KOSPI', 'KOSDAQ'):
        board = frame[frame.market == market]
        counts = board.groupby('day').size().reindex(current, fill_value=0)
        short = counts[counts < MIN_NAMES]
        if not short.empty:
            undercovered[market] = {day.isoformat(): int(count) for day, count in short.items()}
            continue
        for horizon in HORIZONS:
            group = _group(board, market, horizon, weeks, current, following, forward_costs)
            groups.append(group)
            leader = group['leader'] or {}
            results.append(
                dict(
                    market=market,
                    horizon=horizon,
                    status=group['status'],
                    **{k: leader[k] for k in metrics if k in leader},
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
        'forward': _forward(previous_review, panel, week_start, current, schema),
    }
    return {
        'schema_version': schema,
        'week_start': week_start.isoformat(),
        'advisory_only': True,
        'source_sha256': source,
        'summary': summary,
        'groups': groups,
        'protocol': {
            'features': list(FEATURES),
            'family_size': FAMILY_SIZE,
            'windows': [list(w) for w in WINDOWS],
            **(
                {
                    'min_predicted_gross_pct': MIN_PREDICTED_GROSS_PCT,
                    'benchmark': 'equal_exposure_stored_composite_top_quintile',
                    'reference_costs': REFERENCE.describe(),
                    'forward_costs': forward_costs.describe(),
                }
                if forward_costs
                else {
                    'round_trip_pct': COST_PCT,
                    'stressed_round_trip_pct': STRESS_PCT,
                    'benchmark': 'stored_composite_top_quintile',
                }
            ),
            'live_promotion': False,
        },
        'coverage': {
            'eligible_rows': len(frame),
            'undercovered_sessions': undercovered,
            'sessions': frame.day.nunique(),
            'symbols': frame.symbol.nunique(),
            'through': str(through),
        },
    }
