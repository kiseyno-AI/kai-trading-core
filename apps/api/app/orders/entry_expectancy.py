"""Stored-evidence entry expectancy, conditional on entry; never order authority."""

from collections import Counter
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from math import fsum, isfinite, sqrt
from typing import Any

from app.core.numbers import finite_float
from app.market.symbol_codes import is_canonical_krx_short_code


_PRIOR_EFFECTIVE_DATES = 10.0
_MAX_SOURCE_AGE_DAYS = 365
ENTRY_EXPECTANCY_VERSION = 'krx_entry_expectancy_20261209_v1'


def _time(value: Any) -> datetime | None:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace('Z', '+00:00'))
        except ValueError:
            return None
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        return None
    return value.astimezone(timezone.utc)


def _day(value: Any) -> date | None:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value
    try:
        return date.fromisoformat(value) if isinstance(value, str) else None
    except ValueError:
        return None


def _whole(value: Any) -> int | None:
    number = finite_float(value)
    return int(number) if number is not None and number > 0 and number.is_integer() else None


def _geometry(row: Mapping[str, Any]) -> tuple[float, float] | None:
    trigger, chase, target, stop = (finite_float(row.get(key)) for key in (
        'trigger_price', 'chase_limit_price', 'target_price', 'stop_loss_price',
    ))
    entry = finite_float(chase if row.get('entry_price') is None else row['entry_price'])
    if (
        any(value is None or value <= 0 for value in (trigger, chase, target, stop, entry))
        or not stop < trigger <= chase < target or not stop < entry <= chase
    ):
        return None
    reward, risk = (target - entry) / entry * 100, (entry - stop) / entry * 100
    return (reward, risk) if all(
        isfinite(value) and value > 0 for value in (reward, risk, reward / risk)
    ) else None


def _cell(reward: float, risk: float) -> tuple[bool, bool]:
    return reward / risk >= 2, risk >= 5


def _timeout_payoff(row: Mapping[str, Any], reward: float, risk: float) -> float | None:
    if 'timeout_gross_return_pct' in row:
        gross = finite_float(row['timeout_gross_return_pct'])
    else:
        gross = finite_float(row.get('timeout_return_pct'))
        basis = row.get('return_basis')
        if gross is None or basis not in {'gross', 'net'}:
            return None
        if basis == 'net':
            historical_cost = finite_float(row.get('realized_cost_bps'))
            if historical_cost is None or historical_cost < 0:
                return None
            gross += historical_cost / 100
    historical = _geometry(row)
    if gross is None or historical is None or not -historical[1] < gross < historical[0]:
        return None
    # Transfer the observed timeout in stop-risk units inside matched geometry.
    return min(reward, max(-risk, gross / historical[1] * risk))


def estimate_entry_expectancy(
    candidate: Mapping[str, Any],
    observations: Sequence[Mapping[str, Any]],
    *,
    as_of: datetime,
    round_trip_cost_bps: Any = 50,
    population_complete: bool = False,
    min_effective_dates: float = 3,
    min_source_dates: int = 10,
) -> dict[str, Any]:
    """Estimate conditional-on-entry T/S/timeout probabilities and net payoff.

    The adapter must attest the complete original source-plan population,
    including non-entries and censored paths, and provide exchange-calendar
    ``horizon_end_at`` timestamps. Horizons are KRX sessions, never calendar days.
    Every source window must mature before any of its outcomes can train this
    estimator. A missing mature outcome makes its matching cohort unavailable;
    there is no implicit independent-censoring assumption or closed-only fit.

    Four frozen cells (RR <2/>=2, stop distance <5/>=5 percent) and a factor-two
    geometry guard condition each role/horizon's evidence without outcome-driven
    bucket selection. One total weight per entered source day, divided by the
    horizon, conservatively discounts same-day and overlapping-window evidence.
    This effective-date heuristic is not a claim of independent observations.

    A ten-effective-date Dirichlet prior has zero gross edge: half its mass is
    split between target and stop in inverse-payoff proportions; half is a zero
    timeout payoff. Observed timeout returns are transferred in stop-risk units
    and bounded by current geometry. Net labels are grossed up with their own
    costs before applying the current configured round-trip cost exactly once.
    Two posterior standard deviations move estimated edge toward zero before
    its risk-scaled multiplier is capped to [0.5, 1.5]. This is posterior model
    uncertainty, not an out-of-sample calibration guarantee or Kelly sizing.

    Observation keys: decision_agent_name, holding_horizon_sessions, symbol,
    source_day, source_snapshot_id, source_created_at, horizon_end_at,
    outcome_known_at, outcome, and the candidate's trigger/chase/target/stop
    prices. Optional entry_price defaults to chase. Outcomes are target_first,
    stop_first, timeout, not_entered, or censored. A timeout needs either explicit
    timeout_gross_return_pct, or timeout_return_pct + return_basis (gross/net);
    net additionally needs realized_cost_bps. All receipt times must be aware.
    """
    result: dict[str, Any] = {
        'schema_version': 'entry_expectancy_v1', 'model_version': ENTRY_EXPECTANCY_VERSION,
        'status': 'unavailable', 'available': False,
        'allocation_multiplier': 1.0, 'p_target_first': None,
        'p_stop_first': None, 'p_timeout': None, 'p_entry': None,
        'expected_net_return_pct': None,
        'reasons': [],
        'evidence': {
            'received_observations': len(observations), 'population_complete': population_complete is True,
            'prior_effective_dates': _PRIOR_EFFECTIVE_DATES,
            'max_source_age_calendar_days': _MAX_SOURCE_AGE_DAYS,
        },
    }
    if population_complete is not True:
        result['reasons'] = ['source_population_incomplete']
        return result
    cutoff = _time(as_of)
    geometry = _geometry(candidate)
    horizon = _whole(candidate.get('holding_horizon_sessions'))
    role = candidate.get('decision_agent_name')
    cost = finite_float(round_trip_cost_bps)
    min_effective = finite_float(min_effective_dates)
    min_dates = _whole(min_source_dates)
    if (
        cutoff is None or geometry is None or horizon is None
        or role not in {'signal-decider', 'short-term-decider'}
        or role == 'short-term-decider' and horizon > 3
        or cost is None or cost < 0
        or min_effective is None or min_effective <= 0 or min_dates is None
    ):
        result['reasons'] = ['invalid_candidate_or_policy']
        return result
    reward, risk = geometry
    result.update({
        'as_of': cutoff.isoformat(), 'decision_agent_name': role,
        'holding_horizon_sessions': horizon, 'round_trip_cost_bps': cost,
        'reward_pct': reward, 'loss_pct': risk,
        'geometry_cell': {'reward_risk_at_least_2': reward / risk >= 2, 'stop_pct_at_least_5': risk >= 5},
        'probability_basis': 'conditional_on_entry_complete_fixed_horizon',
        'payoff_basis': 'current_target_stop_geometry_and_timeout_stop_risk_units',
        'stop_gap_loss_modeled': False,
        'uncertainty_method': 'two_posterior_standard_deviations_not_out_of_sample_calibration',
        'censoring_policy': 'unavailable_if_any_matching_mature_source_is_censored',
    })
    excluded: Counter[str] = Counter()
    mature = []
    resolved = []
    censored = 0
    sources = []
    for row in observations:
        if row.get('decision_agent_name') != role:
            excluded['role_mismatch'] += 1
            continue
        source_day = _day(row.get('source_day'))
        created = _time(row.get('source_created_at'))
        identity = row.get('source_snapshot_id')
        if (
            source_day is None or created is None or isinstance(identity, bool)
            or not isinstance(identity, (str, int)) or not str(identity).strip()
            or not is_canonical_krx_short_code(row.get('symbol'))
        ):
            excluded['invalid_source_provenance'] += 1
            censored += 1
            continue
        if created > cutoff:
            excluded['source_after_cutoff'] += 1
            continue
        age = (cutoff.astimezone(timezone(timedelta(hours=9))).date() - source_day).days
        if age > _MAX_SOURCE_AGE_DAYS:
            excluded['stale_source'] += 1
            continue
        if age < 0:
            excluded['invalid_source_provenance'] += 1
            censored += 1
            continue
        sources.append((created, str(identity), source_day, row))
    seen = set()
    seen_snapshots = set()
    for created, identity, source_day, row in sorted(sources, key=lambda item: item[:2]):
        source_key = role, row['symbol'], source_day
        if identity in seen_snapshots:
            excluded['duplicate_source_snapshot'] += 1
            continue
        seen_snapshots.add(identity)
        if source_key in seen:
            excluded['duplicate_source_day'] += 1
            continue
        seen.add(source_key)
        if _whole(row.get('holding_horizon_sessions')) != horizon:
            excluded['horizon_mismatch'] += 1
            continue
        historical = _geometry(row)
        if historical is None:
            excluded['invalid_source_geometry'] += 1
            censored += 1
            continue
        old_reward, old_risk = historical
        if _cell(*historical) != _cell(reward, risk):
            excluded['geometry_cell_mismatch'] += 1
            continue
        if not all(0.5 <= ratio <= 2 for ratio in (
            old_risk / risk, (old_reward / old_risk) / (reward / risk),
        )):
            excluded['economic_geometry_mismatch'] += 1
            continue
        horizon_end = _time(row.get('horizon_end_at'))
        if horizon_end is None:
            excluded['invalid_source_provenance'] += 1
            censored += 1
            continue
        if horizon_end <= created:
            excluded['invalid_source_provenance'] += 1
            censored += 1
            continue
        if horizon_end > cutoff:
            excluded['immature_horizon'] += 1
            continue
        mature.append(row)
        known = _time(row.get('outcome_known_at'))
        known_floor = horizon_end if row.get('outcome') in {'timeout', 'not_entered'} else created
        if known is None or known < known_floor:
            excluded['outcome_not_fixed_horizon'] += 1
            censored += 1
        elif known > cutoff:
            excluded['outcome_after_cutoff'] += 1
            censored += 1
        elif row.get('outcome') not in {'target_first', 'stop_first', 'timeout', 'not_entered'}:
            censored += 1
        elif row['outcome'] == 'timeout' and _timeout_payoff(row, reward, risk) is None:
            excluded['invalid_timeout_payoff'] += 1
            censored += 1
        else:
            resolved.append(row)
    outcome_counts = Counter(row['outcome'] for row in resolved)
    if censored:
        outcome_counts['censored'] = censored
    result['evidence'].update({
        'mature_observations': len(mature), 'censored_observations': censored,
        'excluded': dict(excluded),
        'outcome_counts': dict(outcome_counts),
        'source_snapshot_ids': [str(row['source_snapshot_id']) for row in mature],
        'execution_models': dict(Counter(str(row.get('execution_model') or 'unspecified') for row in mature)),
    })
    observations = [row for row in resolved if row['outcome'] != 'not_entered']
    dates = Counter(_day(row['source_day']) for row in observations)
    effective_dates = len(dates) / horizon
    result['evidence'].update({
        'not_entered_observations': len(resolved) - len(observations),
        'entered_observations': len(observations), 'source_dates': len(dates),
        'effective_dates': effective_dates,
        'min_source_dates': min_dates, 'min_effective_dates': min_effective,
    })
    if censored:
        result['reasons'] = ['mature_cohort_censored']
        return result
    if len(dates) < min_dates:
        result['reasons'].append('insufficient_source_dates')
    if effective_dates < min_effective:
        result['reasons'].append('insufficient_effective_dates')
    if result['reasons']:
        return result
    weighted = [(row, 1 / dates[_day(row['source_day'])] / horizon) for row in observations]
    counts = {label: fsum(weight for row, weight in weighted if row['outcome'] == label)
              for label in ('target_first', 'stop_first', 'timeout')}
    timeouts = []
    for row, weight in weighted:
        if row['outcome'] == 'timeout':
            payoff = _timeout_payoff(row, reward, risk)
            if payoff is None:
                result['reasons'] = ['invalid_timeout_payoff']
                return result
            timeouts.append((weight, payoff))
    prior_target = _PRIOR_EFFECTIVE_DATES / 2 * (risk / (reward + risk))
    prior_stop = _PRIOR_EFFECTIVE_DATES / 2 * (reward / (reward + risk))
    alpha = effective_dates + _PRIOR_EFFECTIVE_DATES
    p_target = (counts['target_first'] + prior_target) / alpha
    p_stop = (counts['stop_first'] + prior_stop) / alpha
    timeout_alpha = counts['timeout'] + _PRIOR_EFFECTIVE_DATES / 2
    p_timeout = timeout_alpha / alpha
    timeout_sum = fsum(weight * payoff for weight, payoff in timeouts)
    timeout_mean = timeout_sum / timeout_alpha
    gross = p_target * reward - p_stop * risk + p_timeout * timeout_mean
    second_moment = (
        p_target * reward * reward + p_stop * risk * risk
        + fsum(weight * payoff * payoff for weight, payoff in timeouts) / alpha
    )
    if not isfinite(second_moment):
        result['reasons'] = ['nonfinite_estimate']
        return result
    standard_error = sqrt(max(0, second_moment - gross * gross) / (alpha + 1))
    net = gross - cost / 100
    low, high = net - 2 * standard_error, net + 2 * standard_error
    adjusted = max(0, low) if net >= 0 else min(0, high)
    result.update({
        'status': 'available', 'available': True, 'reasons': [], 'p_target_first': p_target,
        'p_stop_first': p_stop, 'p_timeout': p_timeout,
        'timeout_gross_return_pct': timeout_mean, 'expected_net_return_pct': net,
        'conservative_net_return_pct': adjusted,
        'net_return_lower_pct': low, 'net_return_upper_pct': high,
        'posterior_standard_error_pct': standard_error,
        'allocation_multiplier': 1 + min(0.5, max(-0.5, adjusted / risk)),
        'evidence': {**result['evidence'],
            'entered_observations': len(observations),
            'source_dates': len(dates), 'effective_dates': effective_dates,
            'prior_effective_dates': _PRIOR_EFFECTIVE_DATES,
            'timeout_observations': len(timeouts),
            'effective_outcome_counts': counts,
        },
    })
    return result
