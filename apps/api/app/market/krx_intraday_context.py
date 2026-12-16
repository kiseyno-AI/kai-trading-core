"""Bounded, descriptive KRX observations carried by the existing snapshot cache."""
from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import datetime, time
from zoneinfo import ZoneInfo


SCHEMA_VERSION = 'krx_market_intraday_v1'
KIS_BREADTH_RISK_BASIS = 'observed_only'
LEGACY_KIS_BREADTH_RISK_BASIS = 'unobserved_as_decliners'
SOURCE = 'kis_index_intraday_bar'
SEOUL = ZoneInfo('Asia/Seoul')
WINDOW_SECONDS = 1200
MAX_OBSERVATIONS = 12


def _timestamp(value: object) -> datetime | None:
    try:
        result = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
        return result if result.utcoffset() is not None else None
    except ValueError:
        return None


def _number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value) if math.isfinite(value) else None


def build_krx_intraday_context(
    row: Mapping[str, object],
    previous_row: Mapping[str, object] | None,
    *,
    checked_at: datetime,
) -> dict[str, object]:
    """Keep current-session verified observations; missing proof never implies recovery."""
    market = row.get('label')
    index_code = row.get('index_code')
    observed = _timestamp(row.get('provider_observed_at'))
    index_leg = row.get('index_leg')
    proof = row.get('breadth_completeness')
    proof = proof if isinstance(proof, Mapping) else {}
    universe = proof.get('expected_universe')
    universe = universe if isinstance(universe, Mapping) else {}
    fingerprint = universe.get('membership_sha256')
    session_date = observed.astimezone(SEOUL).date().isoformat() if observed else None
    result: dict[str, object] = {
        'schema_version': SCHEMA_VERSION, 'source': SOURCE,
        'risk_count_basis': KIS_BREADTH_RISK_BASIS,
        'market': market, 'index_code': index_code, 'session_date': session_date,
        'observed_at': row.get('provider_observed_at'),
        'status': 'unavailable', 'reason': 'current_verified_observation_missing',
        'observations': [], 'window_seconds': 0,
    }
    expected = proof.get('expected_symbol_count')
    buckets = row.get('breadth_raw_buckets')
    names = ('advancers', 'unchanged', 'decliners', 'upper_limit_count', 'lower_limit_count')
    if (
        market not in {'KOSPI', 'KOSDAQ'}
        or index_code != {'KOSPI': '0001', 'KOSDAQ': '1001'}.get(market)
        or observed is None or checked_at.utcoffset() is None
        or observed.astimezone(SEOUL).date() != checked_at.astimezone(SEOUL).date()
        or observed.astimezone(SEOUL).weekday() >= 5
        or not time(9) <= observed.astimezone(SEOUL).time().replace(tzinfo=None) <= time(15, 30)
        or not 0 <= (checked_at - observed).total_seconds() <= 360
        or not isinstance(index_leg, Mapping)
        or index_leg.get('status') != 'ready'
        or index_leg.get('observation_source') != SOURCE
        or index_leg.get('observation_payload_match') is not True
        or _timestamp(index_leg.get('provider_observed_at')) != observed
        or proof.get('status') not in {'bounded', 'verified'}
        or proof.get('risk_count_basis') != KIS_BREADTH_RISK_BASIS
        or proof.get('limit_bucket_semantics') != 'included_in_direction_counts'
        or isinstance(expected, bool) or not isinstance(expected, int) or expected < 20
        or universe.get('market_date') != session_date
        or not isinstance(fingerprint, str) or len(fingerprint) != 64
        or not isinstance(buckets, Mapping)
        or any(type(buckets.get(name)) is not int or buckets[name] < 0
               or buckets[name] != row.get(name) for name in names)
    ):
        return result
    observed_count = sum(buckets[name] for name in names[:3])
    value = _number(row.get('value'))
    change = _number(row.get('change_percent'))
    if (
        value is None or value <= 0 or change is None or change <= -100
        or not 20 <= observed_count <= expected
        or observed_count != proof.get('observed_symbol_count')
        or buckets['upper_limit_count'] > buckets['advancers']
        or buckets['lower_limit_count'] > buckets['decliners']
    ):
        return result
    up_ratio = buckets['advancers'] / observed_count
    current = {
        'observed_at': observed.isoformat(), 'value': value,
        # Retain both v1 fields. There is only one ratio for the observed sample.
        'change_percent': change, 'up_ratio': up_ratio, 'up_ratio_upper': up_ratio,
    }
    previous = previous_row.get('intraday_context') if isinstance(previous_row, Mapping) else None
    observations: dict[datetime, dict[str, object]] = {}
    if isinstance(previous, Mapping) and all(previous.get(key) == result[key] for key in (
        'schema_version', 'source', 'market', 'index_code', 'session_date', 'risk_count_basis',
    )) and previous.get('membership_sha256') == fingerprint:
        history = previous.get('observations')
        for item in history[-MAX_OBSERVATIONS:] if isinstance(history, list) else []:
            if not isinstance(item, Mapping):
                continue
            at = _timestamp(item.get('observed_at'))
            old_value, old_change, old_ratio, old_upper = (_number(item.get(key)) for key in (
                'value', 'change_percent', 'up_ratio', 'up_ratio_upper',
            ))
            if (at is not None and at.astimezone(SEOUL).date() == observed.astimezone(SEOUL).date()
                and time(9) <= at.astimezone(SEOUL).time().replace(tzinfo=None) <= time(15, 30)
                and 0 <= (observed - at).total_seconds() <= WINDOW_SECONDS
                and old_value is not None and old_value > 0
                and old_change is not None and old_change > -100
                and old_ratio is not None and old_upper is not None and 0 <= old_ratio == old_upper <= 1):
                observations[at] = dict(item)
    observations[observed] = current
    ordered = sorted(observations.items())[-MAX_OBSERVATIONS:]
    window_seconds = int((observed - ordered[0][0]).total_seconds())
    first = ordered[0][1]
    ready = len(ordered) >= 3 and window_seconds >= 600
    result.update({
        'status': 'ready' if ready else 'warming',
        'reason': None if ready else 'same_session_history_warming',
        'membership_sha256': fingerprint,
        'observations': [item for _, item in ordered], 'window_seconds': window_seconds,
        'index_change_delta_pp': change - first['change_percent'],
        'up_ratio_delta': up_ratio - first['up_ratio'],
    })
    return result
