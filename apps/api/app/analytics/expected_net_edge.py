"""Small chronological outcome models; predictions never authorize orders."""

from __future__ import annotations

from collections import Counter
from datetime import date
import hashlib
import json
import math
from typing import Any

import numpy as np

from app.analytics.expected_net_edge_features import FEATURE_NAMES, FEATURE_VERSION

SCHEMA_VERSION = 'expected_net_edge_v1'
ROLES = frozenset({'signal-decider', 'short-term-decider'})
FAMILIES = frozenset({'ridge', 'logistic', 'state'})


def _number(value: Any) -> float:
    if isinstance(value, bool):
        raise ValueError('booleans are not outcome-model numbers')
    result = float(value)
    if not math.isfinite(result):
        raise ValueError('outcome-model numbers must be finite')
    return result


def _date(value: Any) -> date:
    if type(value) is date:
        return value
    if not isinstance(value, str):
        raise ValueError('source and outcome dates must be ISO dates')
    return date.fromisoformat(value)


def net_return_pct(gross_return_pct: float, round_trip_cost_bps: float) -> float:
    """Half the cost on each price leg, matching the monitoring outcome labels."""
    gross, cost = _number(gross_return_pct), _number(round_trip_cost_bps)
    if gross < -100 or not 0 <= cost <= 1000:
        raise ValueError('return or cost is outside supported bounds')
    return gross - cost / 200 * (2 + gross / 100)


def _vector(features: dict[str, Any]) -> np.ndarray:
    return np.asarray([_number(features[name]) for name in FEATURE_NAMES], dtype=float)


def _ridge(x: np.ndarray, y: np.ndarray, weights: np.ndarray) -> np.ndarray:
    penalty = np.eye(x.shape[1])
    penalty[0, 0] = 0
    return np.linalg.solve(x.T @ (weights[:, None] * x) + penalty, x.T @ (weights * y))


def _sigmoid(value: np.ndarray | float) -> np.ndarray:
    return 1 / (1 + np.exp(-np.clip(value, -30, 30)))


def _logistic_coefficients(design: np.ndarray, positive: np.ndarray, weights: np.ndarray) -> np.ndarray:
    prior = float(np.clip(weights @ positive, 1e-6, 1 - 1e-6))
    coefficients = np.zeros(design.shape[1])
    coefficients[0] = math.log(prior / (1 - prior))
    penalty = np.eye(design.shape[1])
    penalty[0, 0] = 0
    for _ in range(40):
        probability = _sigmoid(design @ coefficients)
        gradient = design.T @ (weights * (probability - positive)) + penalty @ coefficients
        curvature = weights * np.maximum(probability * (1 - probability), 1e-8)
        step = np.linalg.solve(design.T @ (curvature[:, None] * design) + penalty, gradient)
        coefficients -= step
        if np.max(np.abs(step)) < 1e-8:
            break
    return coefficients


def fit_fill_probability_model(
    examples: list[dict], *, training_cutoff: date, minimum_sessions: int = 40,
) -> dict:
    """Estimate an eligible limit-price touch, not a verified broker fill.

    The adapter defines the fixed price-through and opening-gap assumptions.
    Unknown next-session observations are excluded from fitting, never relabeled
    as an unfilled order. Portfolio validation must retain selected unknowns.
    """
    cutoff = _date(training_cutoff)
    eligible, seen = [], set()
    for row in examples:
        source, end = _date(row['source_date']), _date(row['label_end_date'])
        if end <= source:
            raise ValueError('a touch outcome must follow its source date')
        if end >= cutoff or row.get('filled') is None:
            continue
        if type(row['filled']) is not bool:
            raise ValueError('touch outcomes must be true, false, or unknown')
        key = (str(row['symbol']), source)
        if key in seen:
            raise ValueError('duplicate symbol and source date in touch training')
        seen.add(key)
        eligible.append((source, end, row))
    eligible.sort(key=lambda item: (item[0], str(item[2]['symbol'])))
    dates = Counter(row[0] for row in eligible)
    model = {
        'schema_version': SCHEMA_VERSION, 'feature_version': FEATURE_VERSION,
        'feature_names': list(FEATURE_NAMES),
        'target': 'next_session_eligible_limit_touch_under_daily_bar_assumptions',
        'training_cutoff': cutoff.isoformat(), 'training_sample_count': len(eligible),
        'training_session_count': len(dates),
        'last_outcome_date': max(row[1] for row in eligible).isoformat() if eligible else None,
        'calibration_status': 'uncalibrated_model_estimate',
    }
    if len(dates) < minimum_sessions:
        return {**model, 'status': 'insufficient_training_history'}
    x = np.stack([_vector(row[2]['features']) for row in eligible])
    weights = np.asarray([1 / dates[row[0]] for row in eligible]) / len(dates)
    center = weights @ x
    scale = np.sqrt(weights @ ((x - center) ** 2))
    scale[scale < 1e-12] = 1
    design = np.column_stack((np.ones(len(x)), (x - center) / scale))
    positive = np.asarray([float(row[2]['filled']) for row in eligible])
    model.update(status='fitted', train_mean=center.tolist(), train_scale=scale.tolist(),
                 probability_coef=_logistic_coefficients(design, positive, weights).tolist())
    json.dumps(model, allow_nan=False)
    return model


def _state(features: dict[str, Any], median_volatility: float) -> int:
    return (4 * (_number(features['market_ret5_pct']) > 0)
            + 2 * (_number(features['ret20_pct']) > 0)
            + (_number(features['vol20_pct']) >= median_volatility))


def fit_outcome_model(
    examples: list[dict], *, role: str, horizon: int, training_cutoff: date,
    family: str = 'ridge', minimum_sessions: int = 40,
) -> dict:
    """Fit only resolved, earlier outcomes; each source date has equal mass.

    Admission, the exact exchange-calendar label and the common bar-prefix
    feature producer belong to the data adapter, not to this numeric routine.
    """
    if role not in ROLES or family not in FAMILIES or horizon not in {1, 3}:
        raise ValueError('unsupported role, family, or horizon')
    cutoff = _date(training_cutoff)
    if isinstance(minimum_sessions, bool) or minimum_sessions < 1:
        raise ValueError('minimum_sessions must be positive')
    eligible = []
    seen = set()
    for row in examples:
        source, end = _date(row['source_date']), _date(row['label_end_date'])
        if end <= source:
            raise ValueError('an outcome must follow its source date')
        if end >= cutoff:
            continue
        if row.get('role') not in (None, role):
            continue
        if row.get('horizon') not in (None, horizon):
            continue
        key = (str(row['symbol']), source)
        if key in seen:
            raise ValueError('duplicate symbol and source date in training')
        seen.add(key)
        value = _number(row['gross_return_pct'])
        if value < -100:
            raise ValueError('gross return cannot be less than -100 percent')
        eligible.append((source, end, row, value))
    eligible.sort(key=lambda item: (item[0], str(item[2]['symbol'])))
    dates = Counter(item[0] for item in eligible)
    model = {
        'schema_version': SCHEMA_VERSION, 'feature_version': FEATURE_VERSION,
        'feature_names': list(FEATURE_NAMES), 'family': family, 'role': role,
        'horizon': horizon, 'entry_basis': 'next_session_open',
        'target': 'fixed_horizon_close', 'training_cutoff': cutoff.isoformat(),
        'training_sample_count': len(eligible), 'training_session_count': len(dates),
        'training_symbol_count': len({row[2]['symbol'] for row in eligible}),
        'last_source_date': max(dates).isoformat() if dates else None,
        'last_outcome_date': max(row[1] for row in eligible).isoformat() if eligible else None,
        'validation': {'status': 'not_evaluated'},
        'execution_authority': False,
    }
    if len(dates) < minimum_sessions:
        return {**model, 'status': 'insufficient_training_history'}
    x = np.stack([_vector(row[2]['features']) for row in eligible])
    y = np.clip(np.asarray([row[3] for row in eligible]), -20, 20)
    weights = np.asarray([1 / dates[row[0]] for row in eligible]) / len(dates)
    center = weights @ x
    scale = np.sqrt(weights @ ((x - center) ** 2))
    scale[scale < 1e-12] = 1
    design = np.column_stack((np.ones(len(x)), (x - center) / scale))
    model.update(status='fitted', train_mean=center.tolist(), train_scale=scale.tolist(),
                 regularization=1.0, training_target_clip_pct=20.0)
    downside = np.maximum(-y, 0)
    model['loss_coef'] = _ridge(design, downside, weights).tolist()
    if family == 'ridge':
        model['return_coef'] = _ridge(design, y, weights).tolist()
    elif family == 'logistic':
        stressed = np.asarray([net_return_pct(value, 80) for value in y])
        positive = (stressed > 0).astype(float)
        coefficients = _logistic_coefficients(design, positive, weights)
        win_mass = float(weights @ positive)
        loss_mass = 1 - win_mass
        model.update(
            probability_coef=coefficients.tolist(), probability_cost_bps=80.0,
            mean_positive_net_return_pct=float(weights @ (stressed * positive) / win_mass) if win_mass else 0.0,
            mean_nonpositive_net_return_pct=float(weights @ (stressed * (1 - positive)) / loss_mass) if loss_mass else 0.0,
            calibration_status='uncalibrated_model_estimate',
        )
    else:
        volatility = x[:, FEATURE_NAMES.index('vol20_pct')]
        ordering = np.argsort(volatility, kind='stable')
        median = float(volatility[ordering[np.searchsorted(np.cumsum(weights[ordering]), 0.5)]])
        states = np.asarray([_state(row[2]['features'], median) for row in eligible])
        means, losses = [], []
        day_weights = weights * len(dates)
        for state in range(8):
            selected = states == state
            mass = float(day_weights[selected].sum())
            means.append(float((day_weights[selected] @ y[selected] + 10 * (weights @ y)) / (mass + 10)))
            losses.append(float((day_weights[selected] @ downside[selected] + 10 * (weights @ downside)) / (mass + 10)))
        model.update(state_median_volatility=median, state_prior_sessions=10,
                     state_return_means=means, state_loss_means=losses)
    # Reject overflow before a model can be persisted or supplied to a decider.
    json.dumps(model, allow_nan=False)
    return model


def predict_outcome_fields(model: dict, features: dict) -> dict:
    """Numeric prediction for an experiment; does not confer eligibility."""
    if (model.get('schema_version') != SCHEMA_VERSION or model.get('feature_version') != FEATURE_VERSION
            or model.get('feature_names') != list(FEATURE_NAMES) or model.get('status') != 'fitted'):
        raise ValueError('incompatible or unfitted outcome model')
    vector = _vector(features)
    center, scale = np.asarray(model['train_mean']), np.asarray(model['train_scale'])
    if center.shape != vector.shape or scale.shape != vector.shape or not np.all(np.isfinite(scale)) or np.any(scale <= 0):
        raise ValueError('invalid model preprocessing')
    design = np.r_[1.0, (vector - center) / scale]
    probability = None
    family = model['family']
    loss = max(0.0, float(design @ np.asarray(model['loss_coef'])))
    if family == 'ridge':
        gross = float(design @ np.asarray(model['return_coef']))
    elif family == 'logistic':
        if model.get('probability_cost_bps') != 80:
            raise ValueError('unsupported probability cost scenario')
        probability = float(_sigmoid(design @ np.asarray(model['probability_coef'])))
        expected_net = (probability * model['mean_positive_net_return_pct']
                        + (1 - probability) * model['mean_nonpositive_net_return_pct'])
        gross = (expected_net + 0.8) / (1 - 80 / 20000)
    elif family == 'state':
        state = _state(features, model['state_median_volatility'])
        gross, loss = model['state_return_means'][state], model['state_loss_means'][state]
    else:
        raise ValueError('unsupported model family')
    if not all(math.isfinite(value) for value in (gross, loss)) or gross < -100:
        raise ValueError('invalid model prediction')
    result = {
        'expected_gross_return_pct': gross, 'expected_gross_downside_pct': loss,
        'positive_probability': probability,
        'positive_probability_cost_bps': model.get('probability_cost_bps') if family == 'logistic' else None,
        'positive_probability_target': (
            'net_return_above_zero_at_the_stated_cost_scenario' if family == 'logistic' else None
        ),
        'calibration_status': model.get('calibration_status', 'no_probability_model'),
    }
    if model.get('entry_basis') == 'next_session_atr_pullback_limit':
        touch = model['fill_model']
        if (touch.get('status') != 'fitted' or touch.get('feature_version') != FEATURE_VERSION
                or touch.get('feature_names') != list(FEATURE_NAMES)):
            raise ValueError('incompatible or unfitted touch model')
        mean, scale = np.asarray(touch['train_mean']), np.asarray(touch['train_scale'])
        if mean.shape != vector.shape or scale.shape != vector.shape or np.any(scale <= 0):
            raise ValueError('invalid touch preprocessing')
        probability = float(_sigmoid(np.r_[1.0, (vector - mean) / scale] @ np.asarray(touch['probability_coef'])))
        if not math.isfinite(probability):
            raise ValueError('invalid touch prediction')
        result.update(fill_probability=probability,
                      fill_probability_calibration_status=touch['calibration_status'],
                      probability_target=touch['target'],
                      fill_assumption='strict_daily_price_through_not_verified_order_fill')
    return result


def evaluate_candidate(
    model: dict, feature_row: dict, *, as_of: date,
    cost_bps: float = 50, stress_cost_bps: float = 80,
) -> dict:
    """As-of guarded, cost-aware selection for advisory use only."""
    neutral = {'schema_version': SCHEMA_VERSION, 'authority': 'advisory_only',
               'execution_authority': False, 'selection': 'insufficient_evidence'}
    try:
        cutoff = _date(as_of)
        if (feature_row.get('status') != 'available' or feature_row.get('feature_version') != FEATURE_VERSION
                or _date(feature_row['source_date']) != cutoff
                or _date(model['training_cutoff']) > cutoff
                or _date(model['last_outcome_date']) >= cutoff):
            return {**neutral, 'reason': 'feature_or_model_asof_mismatch'}
        prediction = predict_outcome_fields(model, feature_row['features'])
        if model.get('entry_basis') == 'next_session_atr_pullback_limit':
            touch = model['fill_model']
            if _date(touch['training_cutoff']) > cutoff or _date(touch['last_outcome_date']) >= cutoff:
                return {**neutral, 'reason': 'touch_model_asof_mismatch'}
        expected = net_return_pct(prediction['expected_gross_return_pct'], cost_bps)
        stressed = net_return_pct(prediction['expected_gross_return_pct'], stress_cost_bps)
        if stress_cost_bps < cost_bps:
            raise ValueError('stress cost must not be smaller than base cost')
        shadow_selection = 'select' if stressed > 0 else 'avoid'
        supported = model.get('validation', {}).get('status') == 'supported_chronological_evidence'
        result = {
            **neutral, **prediction, 'status': 'available',
            'selection': shadow_selection if supported else 'insufficient_evidence',
            'shadow_selection': shadow_selection,
            'reason': 'positive_cost_stressed_outlook' if stressed > 0 else 'nonpositive_cost_stressed_outlook',
            'expected_net_return_pct': expected, 'stress_net_return_pct': stressed,
            'expected_downside_proxy_pct': prediction['expected_gross_downside_pct'] + stress_cost_bps / 100,
            'downside_interpretation': 'gross_loss_head_plus_cost_proxy_not_a_quantile_or_confidence_bound',
            'cost_bps': float(cost_bps), 'stress_cost_bps': float(stress_cost_bps),
            'entry_basis': model['entry_basis'], 'target': model['target'],
            'role': model['role'], 'horizon': model['horizon'],
            'training_cutoff': model['training_cutoff'], 'last_outcome_date': model['last_outcome_date'],
            'training_sample_count': model['training_sample_count'],
            'training_session_count': model['training_session_count'],
            'validation_status': model.get('validation', {}).get('status'),
            'feature_version': FEATURE_VERSION, 'features_as_of': cutoff.isoformat(),
            'model_sha256': hashlib.sha256(json.dumps(model, sort_keys=True, allow_nan=False, separators=(',', ':')).encode()).hexdigest(),
        }
        if model.get('entry_basis') == 'next_session_atr_pullback_limit':
            parameters = model['entry_parameters']
            if parameters != {'offset_atr': 0.5, 'gap_abort_atr': 1.0, 'valid_sessions': 1}:
                return {**neutral, 'reason': 'unsupported_price_touch_protocol'}
            anchor = _number(feature_row['source_close'])
            atr = _number(feature_row['features']['atr14_pct'])
            limit = anchor * (1 - 0.5 * atr / 100)
            abort = anchor * (1 - atr / 100)
            if anchor <= 0 or abort <= 0 or not abort < limit < anchor:
                return {**neutral, 'reason': 'invalid_price_touch_geometry'}
            result.update(
                suggested_entry_limit_price=limit, opening_gap_abort_price=abort,
                entry_parameters=dict(parameters),
                expected_order_net_return_pct=prediction['fill_probability'] * expected,
                stress_order_net_return_pct=prediction['fill_probability'] * stressed,
            )
        return result
    except (ValueError, TypeError, KeyError, OverflowError, np.linalg.LinAlgError):
        return {**neutral, 'reason': 'unavailable_or_invalid_outcome_model'}
