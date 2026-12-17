from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import select, text

from app.db import session_scope
from app.db_models import CurrentMarketSnapshotCache

MARKET_SNAPSHOT_CACHE_KEY = 'dashboard'
MARKET_SNAPSHOT_CACHE_WRITE_LOCK_KEY = 0x4B41494D534E4150
MARKET_SNAPSHOT_OBSERVATION_REGRESSED = 'market_snapshot_observation_regressed'
MARKET_SNAPSHOT_OBSERVATION_MISSING = 'market_snapshot_provider_observation_missing'

_SNAPSHOT_QUALITY_RANK = {
    'ready': 4,
    'partial': 3,
    'stale': 2,
    'missing': 1,
    'unavailable': 1,
}



def build_market_snapshot_metadata(
    *, market_rows: list[Mapping[str, Any]],
    usd_krw_snapshot: Mapping[str, Any], fx_leg_status: str,
) -> dict[str, Any]:
    missing_fields: list[str] = []
    index_statuses = [
        str((row.get('index_leg') or {}).get('status'))
        for row in market_rows
    ]
    flow_statuses = [
        str((row.get('flow_leg') or {}).get('status'))
        for row in market_rows
    ]
    index_leg_status = (
        'ready'
        if index_statuses and all(status == 'ready' for status in index_statuses)
        else 'unavailable'
        if index_statuses and all(status == 'unavailable' for status in index_statuses)
        else 'unverified'
        if index_statuses and all(status == 'unverified' for status in index_statuses)
        else 'partial'
    )
    flow_leg_status = (
        'ready'
        if flow_statuses and all(status == 'ready' for status in flow_statuses)
        else 'cached'
        if flow_statuses and all(status == 'cached' for status in flow_statuses)
        else 'unverified'
        if flow_statuses and all(status == 'unverified' for status in flow_statuses)
        else 'unavailable'
        if flow_statuses and all(status == 'unavailable' for status in flow_statuses)
        else 'partial'
    )
    if flow_leg_status != 'ready':
        missing_fields.append('markets.investor_flow')
    if usd_krw_snapshot.get('rate') is None:
        missing_fields.append('usd_krw.rate')
    if usd_krw_snapshot.get('effective_date') is None:
        missing_fields.append('usd_krw.effective_date')

    if index_leg_status != 'ready' or missing_fields:
        status = 'partial'
    elif usd_krw_snapshot.get('status') == 'stale':
        status = 'stale'
    else:
        status = 'ready'

    return {
        'status': status,
        'missing_fields': missing_fields,
        'stale_reason': usd_krw_snapshot.get('stale_reason'),
        'legs': {
            'index': {'status': index_leg_status},
            'flow': {'status': flow_leg_status},
            'fx': {'status': fx_leg_status},
        },
    }



def _normalize_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not isinstance(value, str):
        return None
    normalized = value.strip()
    if not normalized:
        return None
    if normalized.endswith('Z'):
        normalized = normalized[:-1] + '+00:00'
    try:
        return datetime.fromisoformat(normalized)
    except ValueError:
        return None


def _comparable_datetime(value: Any) -> datetime | None:
    parsed = _normalize_datetime(value)
    if parsed is None or parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(timezone.utc)


def _payload_observation_order(
    payload: dict[str, Any] | None,
) -> tuple[datetime, datetime] | None:
    if not isinstance(payload, dict):
        return None
    provider_observed_at = _comparable_datetime(payload.get('as_of'))
    if provider_observed_at is None:
        return None
    collected_at = _comparable_datetime(payload.get('collected_at'))
    return provider_observed_at, collected_at or provider_observed_at


def _payload_market_observations(
    payload: dict[str, Any] | None,
) -> dict[str, datetime] | None:
    if not isinstance(payload, dict):
        return {}
    markets = payload.get('markets')
    if markets is None:
        return {}
    if not isinstance(markets, dict):
        return None

    observations: dict[str, datetime] = {}
    seen_market_keys: set[str] = set()
    for raw_market_key, raw_market in markets.items():
        market_key = str(raw_market_key).strip().lower()
        if (
            not market_key
            or market_key in seen_market_keys
            or not isinstance(raw_market, dict)
        ):
            return None
        seen_market_keys.add(market_key)
        raw_observed_at = raw_market.get('provider_observed_at')
        leg = raw_market.get('index_leg')
        if raw_observed_at is None and isinstance(leg, dict) and leg.get('status') == 'unavailable':
            # This is only an ordering floor. No prior quote or timestamp is current proof.
            raw_observed_at = leg.get('last_provider_observed_at')
        if raw_observed_at in (None, ''):
            continue
        observed_at = _comparable_datetime(raw_observed_at)
        if observed_at is None:
            return None
        observations[market_key] = observed_at
    return observations


def _market_observations_do_not_regress(
    *,
    current: dict[str, Any],
    candidate: dict[str, Any],
) -> bool:
    current_observations = _payload_market_observations(current)
    candidate_observations = _payload_market_observations(candidate)
    if candidate_observations is None:
        return False
    if not current_observations:
        return True
    return all(
        candidate_observations.get(market_key) is not None
        and candidate_observations[market_key] >= current_observed_at
        for market_key, current_observed_at in current_observations.items()
    )


def _snapshot_quality(payload: dict[str, Any] | None) -> int:
    if not isinstance(payload, dict):
        return 0
    return _SNAPSHOT_QUALITY_RANK.get(
        str(payload.get('status') or '').strip().lower(),
        0,
    )


def invalidate_market_snapshot_indices(
    payload: dict[str, Any], *, reason: str,
) -> dict[str, Any]:
    invalidated = deepcopy(payload)
    markets = invalidated.get('markets')
    changed = False
    for row in markets.values() if isinstance(markets, dict) else ():
        if isinstance(row, dict) and isinstance(row.get('index_leg'), dict):
            row['index_leg'].update(status='unavailable', error=reason)
            changed = True
    if changed:
        invalidated['status'] = 'stale'
        invalidated['stale_reason'] = reason
        legs = invalidated.get('legs')
        if not isinstance(legs, dict):
            legs = {}
            invalidated['legs'] = legs
        legs['index'] = {'status': 'unavailable'}
    return invalidated


def _payload_can_replace(
    *,
    current: dict[str, Any] | None,
    candidate: dict[str, Any] | None,
) -> bool:
    current_order = _payload_observation_order(current)
    candidate_order = _payload_observation_order(candidate)
    if current is None:
        return candidate is None or candidate_order is not None
    if candidate is None:
        return current_order is None
    if not _market_observations_do_not_regress(
        current=current,
        candidate=candidate,
    ):
        return False
    if current_order is None:
        return candidate_order is not None
    if candidate_order is None:
        return False
    if candidate_order != current_order:
        return candidate_order > current_order
    current_quality = _snapshot_quality(current)
    candidate_quality = _snapshot_quality(candidate)
    if candidate_quality != current_quality:
        return candidate_quality > current_quality
    return candidate == current


def _failed_refresh_overlay(
    *,
    current: dict[str, Any] | None,
    candidate: dict[str, Any] | None,
    current_attempt: datetime | None,
    candidate_attempt: datetime | None,
    current_success: datetime | None,
    last_refresh_status: str,
) -> dict[str, Any] | None:
    current_order = _payload_observation_order(current)
    candidate_order = _payload_observation_order(candidate)
    if (
        current is None
        or candidate is None
        or str(last_refresh_status).strip().lower() != 'error'
        or str(candidate.get('status') or '').strip().lower() != 'stale'
        or not str(candidate.get('stale_reason') or '').strip()
        or candidate_attempt is None
        or (current_attempt is not None and candidate_attempt < current_attempt)
        or (current_success is not None and candidate_attempt <= current_success)
        or current_order is None
        or candidate_order != current_order
    ):
        return None
    current_market_observations = _payload_market_observations(current)
    candidate_market_observations = _payload_market_observations(candidate)
    if (
        current_market_observations is None
        or candidate_market_observations is None
        or candidate_market_observations != current_market_observations
    ):
        return None

    overlay = deepcopy(current)
    overlay['status'] = 'stale'
    overlay['stale_reason'] = candidate['stale_reason']
    for key, row in (candidate.get('markets') or {}).items():
        index_leg = row.get('index_leg') if isinstance(row, dict) else None
        if isinstance(index_leg, dict) and index_leg.get('status') == 'unavailable':
            overlay['markets'][key]['index_leg'] = deepcopy(index_leg)
    candidate_index_leg = (candidate.get('legs') or {}).get('index')
    if isinstance(candidate_index_leg, dict) and candidate_index_leg.get('status') == 'unavailable':
        overlay.setdefault('legs', {})['index'] = deepcopy(candidate_index_leg)
    return overlay


_FLOW_FIELDS = (
    'flow_leg', 'foreign_net_quantity', 'foreign_net_value',
    'institution_net_quantity', 'institution_net_value', 'investor_flow_value_unit',
)


def merge_market_snapshot_optional_legs(
    index_payload: dict[str, Any], optional_payload: dict[str, Any],
    *, prefer_optional_on_equal: bool = True,
) -> dict[str, Any]:
    """Merge independently collected legs without changing any index evidence."""
    merged = deepcopy(index_payload)
    for payload in (index_payload, optional_payload):
        if any(key in payload and not isinstance(payload[key], dict) for key in ('markets', 'usd_krw', 'legs')):
            return merged
        for row in (payload.get('markets') or {}).values():
            if not isinstance(row, dict) or any(
                key in row and not isinstance(row[key], dict) for key in ('index_leg', 'flow_leg')
            ):
                return merged
    changed = False
    base_optional_at = _comparable_datetime(merged.get('optional_legs_refreshed_at'))
    optional_at = _comparable_datetime(optional_payload.get('optional_legs_refreshed_at'))
    if optional_at is not None and (
        base_optional_at is None or optional_at > base_optional_at
        or (prefer_optional_on_equal and optional_at == base_optional_at)
    ):
        for key in ('usd_krw', 'optional_legs_refreshed_at'):
            if key in optional_payload:
                merged[key] = deepcopy(optional_payload[key])
        changed = True
        fx_status = ((optional_payload.get('legs') or {}).get('fx') or {}).get('status')
    else:
        fx_status = ((merged.get('legs') or {}).get('fx') or {}).get('status')
    for key, row in (merged.get('markets') or {}).items():
        candidate = (optional_payload.get('markets') or {}).get(key)
        if not isinstance(row, dict) or not isinstance(candidate, dict):
            continue
        current_flow_at = _comparable_datetime((row.get('flow_leg') or {}).get('collected_at'))
        candidate_flow_at = _comparable_datetime((candidate.get('flow_leg') or {}).get('collected_at'))
        if candidate_flow_at is not None and (
            current_flow_at is None or candidate_flow_at > current_flow_at
            or (prefer_optional_on_equal and candidate_flow_at == current_flow_at)
        ):
            row.update({field: deepcopy(candidate[field]) for field in _FLOW_FIELDS if field in candidate})
            changed = True
    if changed:
        original_stale_reason = merged.get('stale_reason')
        preserve_index_failure = bool(
            merged.get('status') == 'stale' and original_stale_reason
            and original_stale_reason != (index_payload.get('usd_krw') or {}).get('stale_reason')
        )
        merged.update(build_market_snapshot_metadata(
            market_rows=list((merged.get('markets') or {}).values()),
            usd_krw_snapshot=merged.get('usd_krw') or {},
            fx_leg_status=str(fx_status or 'unavailable'),
        ))
        if preserve_index_failure:
            merged['status'] = 'stale'
            merged['stale_reason'] = original_stale_reason
    return merged


@dataclass(frozen=True)
class MarketSnapshotCacheRecord:
    payload: dict[str, Any] | None
    snapshot_status: str | None
    stale_reason: str | None
    as_of: datetime | None
    last_refresh_attempted_at: datetime | None
    last_refresh_succeeded_at: datetime | None
    last_refresh_status: str
    last_refresh_error: str | None
    refresh_trigger: str | None
    created_at: datetime | None
    updated_at: datetime | None


class MarketSnapshotCacheStore:
    @staticmethod
    def _lock_snapshot_row(session) -> CurrentMarketSnapshotCache | None:
        session.execute(
            text('SELECT pg_advisory_xact_lock(:lock_key)'),
            {'lock_key': MARKET_SNAPSHOT_CACHE_WRITE_LOCK_KEY},
        )
        return session.execute(
            select(CurrentMarketSnapshotCache)
            .where(CurrentMarketSnapshotCache.cache_key == MARKET_SNAPSHOT_CACHE_KEY)
            .with_for_update()
        ).scalar_one_or_none()

    def load(self) -> MarketSnapshotCacheRecord | None:
        with session_scope() as session:
            row = session.execute(
                select(CurrentMarketSnapshotCache).where(
                    CurrentMarketSnapshotCache.cache_key == MARKET_SNAPSHOT_CACHE_KEY
                )
            ).scalar_one_or_none()
            if row is None:
                return None
            return self._to_record(row)

    def try_claim_refresh_bucket(
        self,
        *,
        bucket_started_at: datetime,
        attempted_at: datetime,
        refresh_trigger: str | None,
    ) -> bool:
        comparable_bucket = _comparable_datetime(bucket_started_at)
        comparable_attempt = _comparable_datetime(attempted_at)
        if comparable_bucket is None or comparable_attempt is None:
            raise ValueError('Market snapshot refresh claims require timezone-aware timestamps')
        if comparable_attempt < comparable_bucket:
            raise ValueError('Market snapshot refresh attempt cannot precede its bucket')

        with session_scope() as session:
            row = self._lock_snapshot_row(session)
            if row is None:
                row = CurrentMarketSnapshotCache(cache_key=MARKET_SNAPSHOT_CACHE_KEY)
                session.add(row)
                session.flush()
            current_attempt = _comparable_datetime(row.last_refresh_attempted_at)
            if current_attempt is not None and current_attempt >= comparable_bucket:
                return False
            row.last_refresh_attempted_at = attempted_at
            row.refresh_trigger = refresh_trigger
            session.flush()
            return True

    def save(
        self,
        *,
        payload: dict[str, Any] | None,
        last_refresh_attempted_at: datetime | None,
        last_refresh_succeeded_at: datetime | None,
        last_refresh_status: str,
        last_refresh_error: str | None,
        refresh_trigger: str | None,
        preserve_indices: bool = False,
    ) -> MarketSnapshotCacheRecord:
        with session_scope() as session:
            row = self._lock_snapshot_row(session)
            if row is None:
                row = CurrentMarketSnapshotCache(cache_key=MARKET_SNAPSHOT_CACHE_KEY)
                session.add(row)
                session.flush()

            stored_payload = deepcopy(payload) if isinstance(payload, dict) else None
            current_attempt = _comparable_datetime(row.last_refresh_attempted_at)
            candidate_attempt = _comparable_datetime(last_refresh_attempted_at)
            current_payload = deepcopy(row.payload) if isinstance(row.payload, dict) else None
            preserves_current_indices = preserve_indices and current_payload is not None and stored_payload is not None
            if preserves_current_indices:
                stored_payload = merge_market_snapshot_optional_legs(current_payload, stored_payload)
                last_refresh_succeeded_at = row.last_refresh_succeeded_at
                if current_attempt is not None and (candidate_attempt is None or candidate_attempt <= current_attempt):
                    candidate_attempt = current_attempt
                    last_refresh_attempted_at = row.last_refresh_attempted_at
                    if row.last_refresh_status == 'error':
                        last_refresh_status = row.last_refresh_status
                        last_refresh_error = row.last_refresh_error
            elif last_refresh_status != 'error' and current_payload is not None and stored_payload is not None:
                stored_payload = merge_market_snapshot_optional_legs(
                    stored_payload, current_payload, prefer_optional_on_equal=False,
                )
            if current_attempt is not None and (
                candidate_attempt is None or candidate_attempt < current_attempt
            ):
                return self._to_record(row)

            current_success = _comparable_datetime(row.last_refresh_succeeded_at)
            failed_overlay = _failed_refresh_overlay(
                current=current_payload,
                candidate=stored_payload,
                current_attempt=current_attempt,
                candidate_attempt=candidate_attempt,
                current_success=current_success,
                last_refresh_status=last_refresh_status,
            )
            if failed_overlay is not None and not preserves_current_indices:
                stored_payload = failed_overlay
            elif not preserves_current_indices and not _payload_can_replace(
                current=current_payload,
                candidate=stored_payload,
            ):
                row.last_refresh_attempted_at = last_refresh_attempted_at
                row.last_refresh_status = 'error'
                row.last_refresh_error = (
                    MARKET_SNAPSHOT_OBSERVATION_MISSING
                    if isinstance(stored_payload, dict)
                    and _payload_observation_order(stored_payload) is None
                    else MARKET_SNAPSHOT_OBSERVATION_REGRESSED
                )
                if current_payload is not None and candidate_attempt is not None and (
                    current_success is None or candidate_attempt >= current_success
                ):
                    retained = invalidate_market_snapshot_indices(
                        current_payload, reason=row.last_refresh_error,
                    )
                    row.payload = retained
                    row.snapshot_status = retained.get('status')
                    row.stale_reason = retained.get('stale_reason')
                row.refresh_trigger = refresh_trigger
                session.flush()
                return self._to_record(row)

            row.payload = stored_payload
            row.snapshot_status = stored_payload.get('status') if stored_payload is not None else None
            row.stale_reason = stored_payload.get('stale_reason') if stored_payload is not None else None
            row.as_of = _normalize_datetime(stored_payload.get('as_of')) if stored_payload is not None else None
            row.last_refresh_attempted_at = last_refresh_attempted_at
            candidate_success = _comparable_datetime(last_refresh_succeeded_at)
            row.last_refresh_succeeded_at = (
                last_refresh_succeeded_at
                if candidate_success is not None
                and (current_success is None or candidate_success >= current_success)
                else row.last_refresh_succeeded_at
            )
            row.last_refresh_status = last_refresh_status
            row.last_refresh_error = last_refresh_error
            row.refresh_trigger = refresh_trigger
            session.flush()
            return self._to_record(row)

    def _to_record(self, row: CurrentMarketSnapshotCache) -> MarketSnapshotCacheRecord:
        payload = deepcopy(row.payload) if isinstance(row.payload, dict) else None
        return MarketSnapshotCacheRecord(
            payload=payload,
            snapshot_status=row.snapshot_status,
            stale_reason=row.stale_reason,
            as_of=row.as_of,
            last_refresh_attempted_at=row.last_refresh_attempted_at,
            last_refresh_succeeded_at=row.last_refresh_succeeded_at,
            last_refresh_status=row.last_refresh_status,
            last_refresh_error=row.last_refresh_error,
            refresh_trigger=row.refresh_trigger,
            created_at=row.created_at,
            updated_at=row.updated_at,
        )


market_snapshot_cache_store = MarketSnapshotCacheStore()
