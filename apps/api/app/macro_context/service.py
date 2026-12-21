from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from math import isfinite
import threading
from typing import Any, Sequence

from sqlalchemy.exc import SQLAlchemyError

from app.core.audit_logging import exception_message
from app.core.settings import settings
from app.eod.live_progress import daily_pipeline_live_progress
from app.integrations.fred.client import FREDAPIError, FREDClient, FREDConfigurationError
from app.integrations.world_bank.client import WorldBankAPIError, WorldBankClient
from app.macro_context.store import MacroContextObservationRecord, MacroContextObservationStore, macro_context_observation_store

WORLD_BANK_SOURCE = 'world_bank'
FRED_SOURCE = 'fred'
MACRO_CONTEXT_SCHEMA_VERSION = 'macro_context_v1'
REFRESH_FAILURE_STATUS_PREFIX = 'refresh_failed_at='
FRED_YOY_OBSERVATION_LIMIT = 15


def _has_pending_refresh_failure(
    record: MacroContextObservationRecord | None,
) -> bool:
    if record is None:
        return False
    return str(record.status_detail or '').startswith(
        REFRESH_FAILURE_STATUS_PREFIX
    )


def _latest_refresh_check_at(record: MacroContextObservationRecord) -> datetime:
    fetched = record.fetched_at
    fetched = fetched if fetched.tzinfo else fetched.replace(tzinfo=timezone.utc)
    raw = (record.payload or {}).get('raw_observation') or {}
    availability = raw.get('yoy_availability') or {}
    try:
        checked = datetime.fromisoformat(availability.get('checked_at') or '')
    except (TypeError, ValueError):
        return fetched
    checked = checked if checked.tzinfo else checked.replace(tzinfo=timezone.utc)
    return max(fetched, checked)


@dataclass(frozen=True)
class MacroSeriesConfig:
    source: str
    series_id: str
    series_name: str
    country_code: str | None = None
    unit: str | None = None
    frequency: str | None = None
    regime_key: str | None = None
    # 'yoy_percent': store the change against the observation 12 periods
    # earlier (monthly index levels such as CPI) instead of the raw level.
    transform: str | None = None


DEFAULT_WORLD_BANK_SERIES: dict[str, MacroSeriesConfig] = {
    'NY.GDP.MKTP.KD.ZG': MacroSeriesConfig(
        source=WORLD_BANK_SOURCE,
        series_id='NY.GDP.MKTP.KD.ZG',
        series_name='Korea real GDP growth',
        country_code='KOR',
        unit='percent',
        frequency='annual',
        regime_key='growth',
    ),
    'FP.CPI.TOTL.ZG': MacroSeriesConfig(
        source=WORLD_BANK_SOURCE,
        series_id='FP.CPI.TOTL.ZG',
        series_name='Korea consumer inflation',
        country_code='KOR',
        unit='percent',
        frequency='annual',
        regime_key='inflation',
    ),
    'SL.UEM.TOTL.ZS': MacroSeriesConfig(
        source=WORLD_BANK_SOURCE,
        series_id='SL.UEM.TOTL.ZS',
        series_name='Korea unemployment rate',
        country_code='KOR',
        unit='percent',
        frequency='annual',
        regime_key='labor',
    ),
}



def _fred(series_id: str, name: str, unit: str, frequency: str, regime_key: str, transform: str | None = None) -> MacroSeriesConfig:
    return MacroSeriesConfig(
        source=FRED_SOURCE,
        series_id=series_id,
        series_name=name,
        unit=unit,
        frequency=frequency,
        regime_key=regime_key,
        transform=transform,
    )


# US/global drivers of Korean equities: rates, curve, risk appetite, credit,
# oil, US inflation/labor, and the won.
DEFAULT_FRED_SERIES: dict[str, MacroSeriesConfig] = {
    config.series_id: config
    for config in (
        _fred('DEXKOUS', 'USD/KRW exchange rate from FRED', 'KRW per USD', 'daily', 'fx'),
        _fred('DFF', 'US effective federal funds rate', 'percent', 'daily', 'us_policy_rate'),
        _fred('DGS10', 'US 10-year Treasury yield', 'percent', 'daily', 'us_10y'),
        _fred('DGS2', 'US 2-year Treasury yield', 'percent', 'daily', 'us_2y'),
        _fred('T10Y2Y', 'US 10y minus 2y Treasury spread', 'percentage points', 'daily', 'us_curve'),
        _fred('VIXCLS', 'CBOE VIX volatility index', 'index', 'daily', 'risk'),
        _fred('BAMLH0A0HYM2', 'US high-yield option-adjusted spread', 'percent', 'daily', 'credit'),
        _fred('DCOILWTICO', 'WTI crude oil spot price', 'USD per barrel', 'daily', 'oil'),
        _fred('CPIAUCSL', 'US CPI inflation (year over year)', 'percent YoY', 'monthly', 'us_inflation', 'yoy_percent'),
        _fred('UNRATE', 'US unemployment rate', 'percent', 'monthly', 'us_labor'),
    )
}


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _run_coroutine(coro) -> Any:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)

    result: dict[str, Any] = {}
    error: dict[str, BaseException] = {}

    def _runner() -> None:
        try:
            result['value'] = asyncio.run(coro)
        except BaseException as exc:  # pragma: no cover - defensive bridge for non-threadpool callers.
            error['value'] = exc

    thread = threading.Thread(target=_runner, daemon=True)
    thread.start()
    thread.join()
    if 'value' in error:
        raise error['value']
    return result.get('value')


def _to_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        normalized = value.strip().replace(',', '')
        if not normalized or normalized == '.':
            return None
        try:
            return float(normalized)
        except ValueError:
            return None
    return None


def _series_list(raw_value: str, defaults: dict[str, MacroSeriesConfig]) -> list[MacroSeriesConfig]:
    series_ids = [item.strip() for item in str(raw_value or '').split(',') if item.strip()]
    if not series_ids:
        return list(defaults.values())
    configs: list[MacroSeriesConfig] = []
    for series_id in series_ids:
        default = defaults.get(series_id)
        if default is not None:
            configs.append(default)
            continue
        configs.append(
            MacroSeriesConfig(
                source=next(iter(defaults.values())).source if defaults else 'unknown',
                series_id=series_id,
                series_name=series_id,
            )
        )
    return configs


def _observation_date_from_period(period: str) -> date:
    normalized = str(period or '').strip()
    if len(normalized) == 4 and normalized.isdigit():
        return date(int(normalized), 12, 31)
    if len(normalized) == 7 and normalized[4] == '-':
        year = int(normalized[:4])
        month = int(normalized[5:7])
        if month == 12:
            return date(year, 12, 31)
        return date(year, month + 1, 1) - timedelta(days=1)
    return date.fromisoformat(normalized[:10])


def _age_hours(fetched_at: datetime | None, *, now: datetime) -> float | None:
    if fetched_at is None:
        return None
    comparable = fetched_at if fetched_at.tzinfo is not None else fetched_at.replace(tzinfo=timezone.utc)
    return round(max((now - comparable.astimezone(timezone.utc)).total_seconds(), 0.0) / 3600.0, 3)


def _historical_knowledge_cutoff_at(as_of_date: date, *, now: datetime) -> datetime | None:
    comparable_now = now if now.tzinfo is not None else now.replace(tzinfo=timezone.utc)
    if as_of_date >= comparable_now.astimezone(timezone.utc).date():
        return None
    return datetime.combine(as_of_date + timedelta(days=1), time.min, tzinfo=timezone.utc)


def _context_status(statuses: Sequence[str]) -> str:
    normalized = [str(status or '').strip().lower() for status in statuses]
    if not normalized or all(status in {'missing', 'unavailable'} for status in normalized):
        return 'unavailable'
    if any(status == 'missing' for status in normalized):
        return 'partial'
    if any(status == 'stale' for status in normalized):
        return 'stale'
    if all(status == 'available' for status in normalized):
        return 'available'
    return 'partial'


def _source_status_from_series(series_items: Sequence[dict[str, Any]]) -> str:
    statuses = [str(item.get('status') or '') for item in series_items]
    return _context_status(statuses)


def _series_item(
    *,
    config: MacroSeriesConfig,
    record: MacroContextObservationRecord | None,
    now: datetime,
    stale_after_hours: int,
    knowledge_cutoff_at: datetime | None = None,
) -> dict[str, Any]:
    if record is None:
        return {
            'source': config.source,
            'series_id': config.series_id,
            'series_name': config.series_name,
            'status': 'missing',
            'source_status': 'missing_source_row',
            'latest_value': None,
            'latest_period': None,
            'observation_date': None,
            'unit': config.unit,
            'frequency': config.frequency,
            'freshness': {
                'fetched_at': None,
                'age_hours': None,
                'stale_after_hours': stale_after_hours,
                'freshness_status': 'missing',
            },
        }

    age = _age_hours(record.fetched_at, now=now)
    stale = age is not None and age > stale_after_hours
    status = 'stale' if stale else 'available'
    item = {
        'source': record.source,
        'series_id': record.series_id,
        'series_name': record.series_name or config.series_name,
        'status': status,
        'source_status': record.source_status,
        'latest_value': record.value,
        'latest_period': record.observation_period,
        'observation_date': record.observation_date.isoformat(),
        'unit': record.unit or config.unit,
        'frequency': record.frequency or config.frequency,
        'freshness': {
            'fetched_at': record.fetched_at.isoformat(),
            'age_hours': age,
            'stale_after_hours': stale_after_hours,
            'freshness_status': 'stale' if stale else 'fresh',
        },
    }
    raw = (record.payload or {}).get('raw_observation')
    if config.transform == 'yoy_percent' and isinstance(raw, dict) and isinstance(raw.get('yoy_availability'), dict):
        availability = dict(raw['yoy_availability'])
        checked_at = availability.get('checked_at')
        if not checked_at or knowledge_cutoff_at is None or datetime.fromisoformat(checked_at) < knowledge_cutoff_at:
            item['availability'] = availability
    return item


def _label_growth(value: float | None) -> str:
    if value is None:
        return 'growth_unknown'
    if value >= 2.5:
        return 'growth_expansion'
    if value <= 1.0:
        return 'growth_slowdown'
    return 'growth_steady'


def _label_inflation(value: float | None) -> str:
    if value is None:
        return 'inflation_unknown'
    if value >= 3.0:
        return 'inflation_pressure'
    if value <= 1.0:
        return 'inflation_soft'
    return 'inflation_stable'


def _label_labor(value: float | None) -> str:
    if value is None:
        return 'labor_unknown'
    if value >= 4.5:
        return 'labor_slack'
    if value <= 3.0:
        return 'labor_tight'
    return 'labor_balanced'


def _label_fx(value: float | None) -> str:
    if value is None:
        return 'fx_unknown'
    if value >= 1400.0:
        return 'usdkrw_elevated'
    if value <= 1200.0:
        return 'usdkrw_low'
    return 'usdkrw_normal'


def _band(value: float | None, unknown: str, bands: Sequence[tuple[float, str]], otherwise: str) -> str:
    """First label whose lower bound the value reaches; bands are high to low."""

    if value is None:
        return unknown
    for floor, label in bands:
        if value >= floor:
            return label
    return otherwise


def _global_labels(series_by_key: dict[str, dict[str, Any]]) -> dict[str, str]:
    def value(key: str) -> float | None:
        # Daily market drivers go stale fast: a stale or missing series is
        # unknown, never a calm reading carried forward.
        item = series_by_key.get(key) or {}
        if item.get('status') != 'available':
            return None
        return _to_float(item.get('latest_value'))

    risk = _band(value('risk'), 'risk_unknown', ((30.0, 'risk_stress'), (20.0, 'risk_elevated'), (15.0, 'risk_normal')), 'risk_calm')
    credit = _band(value('credit'), 'credit_unknown', ((6.0, 'credit_stress'), (4.5, 'credit_widening'), (3.5, 'credit_normal')), 'credit_tight')
    curve_value = value('us_curve')
    curve = _band(curve_value, 'curve_unknown', ((1.5, 'curve_steep'), (0.5, 'curve_normal'), (0.0, 'curve_flat')), 'curve_inverted')
    if 'stress' in risk or 'stress' in credit:
        global_risk = 'global_risk_off'
    elif risk == 'risk_elevated' or credit == 'credit_widening':
        global_risk = 'global_risk_caution'
    elif risk == 'risk_calm' and credit == 'credit_tight':
        global_risk = 'global_risk_on'
    elif 'unknown' in risk and 'unknown' in credit:
        global_risk = 'global_risk_unknown'
    else:
        global_risk = 'global_risk_neutral'
    return {
        'us_policy_label': _band(value('us_policy_rate'), 'us_policy_unknown', ((4.0, 'us_policy_restrictive'), (2.0, 'us_policy_neutral')), 'us_policy_accommodative'),
        'us_10y_label': _band(value('us_10y'), 'us_10y_unknown', ((4.5, 'us_10y_high'), (3.0, 'us_10y_normal')), 'us_10y_low'),
        'us_curve_label': curve,
        'risk_label': risk,
        'credit_label': credit,
        'oil_label': _band(value('oil'), 'oil_unknown', ((90.0, 'oil_high'), (60.0, 'oil_normal')), 'oil_low'),
        'us_inflation_label': _band(value('us_inflation'), 'us_inflation_unknown', ((3.5, 'us_inflation_hot'), (2.5, 'us_inflation_above_target'), (1.5, 'us_inflation_on_target')), 'us_inflation_soft'),
        'us_labor_label': _band(value('us_labor'), 'us_labor_unknown', ((5.0, 'us_labor_weak'), (4.0, 'us_labor_balanced')), 'us_labor_tight'),
        'global_risk_label': global_risk,
    }


def replay_aged_fred_labels(original: Any, refreshed: Any) -> dict[str, str]:
    """Recompute decision-time labels from refreshed facts only for proven expiry.

    This is a fingerprint comparison aid. The live summary must still treat
    stale market drivers as unknown, and the caller must compare all raw facts.
    """
    if not isinstance(original, dict) or not isinstance(refreshed, dict):
        return {}
    before, after = original.get('series'), refreshed.get('series')
    summary = refreshed.get('macro_regime_summary')
    if not isinstance(before, list) or not isinstance(after, list) or len(before) != len(after):
        return {}
    if not isinstance(summary, dict):
        return {}

    live: dict[str, dict[str, Any]] = {}
    replay: dict[str, dict[str, Any]] = {}
    for old, row in zip(before, after):
        if not isinstance(old, dict) or not isinstance(row, dict):
            return {}
        if row.get('source') != FRED_SOURCE:
            continue
        config = DEFAULT_FRED_SERIES.get(str(row.get('series_id')))
        if not config or not config.regime_key:
            continue
        if old.get('source') != FRED_SOURCE or old.get('series_id') != config.series_id:
            return {}
        live[config.regime_key] = row
        if old.get('status') == row.get('status'):
            replay[config.regime_key] = row
            continue

        prior = old.get('freshness')
        current = row.get('freshness')
        if not isinstance(prior, dict) or not isinstance(current, dict):
            return {}
        age = _to_float(current.get('age_hours'))
        limit = _to_float(current.get('stale_after_hours'))
        if not (
            old.get('status') == 'available' and prior.get('freshness_status') == 'fresh'
            and row.get('status') == 'stale' and current.get('freshness_status') == 'stale'
            and current.get('fetched_at') and current['fetched_at'] == prior.get('fetched_at')
            and age is not None and isfinite(age)
            and limit is not None and limit == prior.get('stale_after_hours') and age > limit > 0
        ):
            return {}
        replay[config.regime_key] = {**row, 'status': 'available'}

    if live == replay or not (_global_labels(live).items() <= summary.items()):
        return {}
    return _global_labels(replay)


def _composite_label(*, growth_label: str, inflation_label: str, labor_label: str) -> str:
    if growth_label == 'growth_slowdown' and inflation_label == 'inflation_pressure':
        return 'macro_stagflation_watch'
    if growth_label == 'growth_expansion' and inflation_label in {'inflation_stable', 'inflation_soft'}:
        return 'macro_growth_supportive'
    if growth_label == 'growth_slowdown':
        return 'macro_growth_risk'
    if inflation_label == 'inflation_pressure':
        return 'macro_inflation_watch'
    if labor_label == 'labor_slack':
        return 'macro_labor_softness'
    return 'macro_balanced'


def _build_regime_summary(series_by_key: dict[str, dict[str, Any]], *, context_status: str) -> dict[str, Any]:
    growth = _to_float(series_by_key.get('growth', {}).get('latest_value'))
    inflation = _to_float(series_by_key.get('inflation', {}).get('latest_value'))
    labor = _to_float(series_by_key.get('labor', {}).get('latest_value'))
    fx = _to_float(series_by_key.get('fx', {}).get('latest_value'))
    growth_label = _label_growth(growth)
    inflation_label = _label_inflation(inflation)
    labor_label = _label_labor(labor)
    return {
        'schema_version': 'macro_regime_summary_v1',
        'method': 'deterministic_threshold_labels',
        'growth_label': growth_label,
        'inflation_label': inflation_label,
        'labor_label': labor_label,
        'fx_label': _label_fx(fx),
        **_global_labels(series_by_key),
        'composite_label': _composite_label(
            growth_label=growth_label,
            inflation_label=inflation_label,
            labor_label=labor_label,
        ),
        'freshness_label': (
            'macro_context_stale'
            if context_status == 'stale'
            else 'macro_context_partial'
            if context_status == 'partial'
            else 'macro_context_unavailable'
            if context_status == 'unavailable'
            else 'macro_context_fresh'
        ),
        'llm_generated': False,
    }


class MacroContextService:
    def __init__(
        self,
        *,
        store: MacroContextObservationStore | None = None,
        world_bank_client: WorldBankClient | None = None,
        fred_client: FREDClient | None = None,
    ) -> None:
        self.store = store or macro_context_observation_store
        self.world_bank_client = world_bank_client or WorldBankClient()
        self.fred_client = fred_client or FREDClient()

    def refresh_context(
        self,
        *,
        force: bool = False,
        trigger: str = 'manual',
    ) -> dict[str, Any]:
        now = _utcnow()
        if not settings.macro_context_enabled:
            return {
                'status': 'skipped',
                'reason': 'macro_context_disabled',
                'trigger': trigger,
                'source_statuses': {
                    'macro_context': {
                        'status': 'disabled',
                        'reason': 'MACRO_CONTEXT_ENABLED=false',
                    }
                },
                'observations_upserted': 0,
                'observations_failed': 0,
                'context': self.get_context(now=now),
            }

        latest_fetched_at = self.store.latest_fetched_at()
        min_interval = timedelta(hours=max(0, int(settings.macro_context_refresh_min_interval_hours or 0)))
        retry_series_keys: set[tuple[str, str]] | None = None
        retry_scope: dict[str, Any] | None = None
        if not force and latest_fetched_at is not None and min_interval.total_seconds() > 0:
            comparable = latest_fetched_at if latest_fetched_at.tzinfo else latest_fetched_at.replace(tzinfo=timezone.utc)
            refresh_configs = self._enabled_refresh_series()
            latest_by_series = self.store.load_latest_by_series(
                series_keys=[(config.source, config.series_id) for config in refresh_configs],
                as_of_date=now.date(),
            )
            cutoff = now - min_interval
            retry_series_keys = {
                (config.source, config.series_id)
                for config in refresh_configs
                if (
                    (record := latest_by_series.get((config.source, config.series_id))) is None
                    or _has_pending_refresh_failure(record)
                    or _latest_refresh_check_at(record) <= cutoff
                )
            }
            if not retry_series_keys:
                next_check = min(
                    (_latest_refresh_check_at(record) for record in latest_by_series.values()),
                    default=comparable,
                )
                return {
                    'status': 'skipped',
                    'reason': 'macro_context_refresh_not_due',
                    'trigger': trigger,
                    'latest_fetched_at': latest_fetched_at.isoformat(),
                    'next_due_at': (next_check + min_interval).isoformat(),
                    'observations_upserted': 0,
                    'observations_failed': 0,
                    'source_statuses': self._configured_source_statuses(),
                    'context': self.get_context(now=now),
                }
            retry_scope = {
                'mode': 'missing_or_due_series',
                'missing_or_due_series': [list(key) for key in sorted(retry_series_keys)],
                'recent_series_skipped': len(refresh_configs) - len(retry_series_keys),
            }

        source_result = _run_coroutine(
            self._refresh_sources(now=now, only_series_keys=retry_series_keys)
        )
        observations_upserted = int(source_result.get('observations_upserted') or 0)
        observations_failed = int(source_result.get('observations_failed') or 0)
        observations_unavailable = int(source_result.get('observations_unavailable') or 0)
        context = self.get_context(now=now)
        if observations_failed == 0 and (context.get('status') == 'available' or observations_unavailable > 0):
            status = 'completed'
        elif observations_upserted > 0 or context.get('status') in {'partial', 'stale'}:
            status = 'partial'
        else:
            status = 'unavailable'
        result = {
            'status': status,
            'trigger': trigger,
            'fetched_at': now.isoformat(),
            'observations_upserted': observations_upserted,
            'observations_failed': observations_failed,
            'observations_unavailable': observations_unavailable,
            'source_statuses': source_result.get('source_statuses') or {},
            'series_statuses': source_result.get('series_statuses') or [],
            'context': context,
        }
        if retry_scope is not None:
            result['retry_scope'] = retry_scope
        return result

    def get_context(
        self,
        *,
        as_of_date: str | date | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        resolved_now = now or _utcnow()
        resolved_as_of = self._normalize_as_of_date(as_of_date, now=resolved_now)
        knowledge_cutoff_at = _historical_knowledge_cutoff_at(resolved_as_of, now=resolved_now)
        stale_after_hours = max(1, int(settings.macro_context_stale_after_hours or 72))
        configs = self._context_series()
        latest = self.store.load_latest_by_series(
            series_keys=[(config.source, config.series_id) for config in configs],
            as_of_date=resolved_as_of,
            fetched_at_before=knowledge_cutoff_at,
        )

        series_items: list[dict[str, Any]] = []
        series_by_regime_key: dict[str, dict[str, Any]] = {}
        for config in configs:
            item = _series_item(
                config=config,
                record=latest.get((config.source, config.series_id)),
                now=resolved_now,
                stale_after_hours=stale_after_hours,
                knowledge_cutoff_at=knowledge_cutoff_at,
            )
            series_items.append(item)
            if config.regime_key:
                series_by_regime_key.setdefault(config.regime_key, item)

        status = _context_status([item['status'] for item in series_items])
        latest_fetched_at = max(
            (
                item['freshness']['fetched_at']
                for item in series_items
                if item.get('freshness') and item['freshness'].get('fetched_at')
            ),
            default=None,
        )
        source_statuses = self._configured_source_statuses()
        for source in sorted({item['source'] for item in series_items}):
            source_items = [item for item in series_items if item['source'] == source]
            source_statuses[source] = {
                **source_statuses.get(source, {}),
                'status': _source_status_from_series(source_items),
                'series_count': len(source_items),
                'available_count': sum(1 for item in source_items if item['status'] == 'available'),
                'stale_count': sum(1 for item in source_items if item['status'] == 'stale'),
                'missing_count': sum(1 for item in source_items if item['status'] == 'missing'),
            }
        return {
            'schema_version': MACRO_CONTEXT_SCHEMA_VERSION,
            'status': status,
            'as_of_date': resolved_as_of.isoformat(),
            'generated_at': resolved_now.isoformat(),
            'latest_fetched_at': latest_fetched_at,
            'freshness': {
                'stale_after_hours': stale_after_hours,
                'status': 'stale' if status == 'stale' else 'fresh' if status == 'available' else status,
                'knowledge_cutoff_at': knowledge_cutoff_at.isoformat() if knowledge_cutoff_at else None,
                'knowledge_cutoff_applied': knowledge_cutoff_at is not None,
            },
            'source_statuses': source_statuses,
            'series': series_items,
            'macro_regime_summary': _build_regime_summary(series_by_regime_key, context_status=status),
            'usage_policy': {
                'contextual_input_only': True,
                'direct_buy_sell_signal': False,
                'llm_generated': False,
            },
        }

    def count_for_status(self, *, market_date: str | date) -> dict[str, Any]:
        now = _utcnow()
        resolved_market_date = self._normalize_as_of_date(market_date, now=now)
        knowledge_cutoff_at = _historical_knowledge_cutoff_at(resolved_market_date, now=now)
        return self.store.count_for_date(
            as_of_date=resolved_market_date,
            fetched_at_before=knowledge_cutoff_at,
        )

    async def _refresh_sources(
        self,
        *,
        now: datetime,
        only_series_keys: set[tuple[str, str]] | None = None,
    ) -> dict[str, Any]:
        source_statuses: dict[str, dict[str, Any]] = {}
        series_statuses: list[dict[str, Any]] = []
        observations_upserted = 0
        observations_failed = 0

        world_bank_configs = self._world_bank_series()
        fred_configs = self._fred_series()
        if only_series_keys is not None:
            world_bank_configs = [
                config
                for config in world_bank_configs
                if (config.source, config.series_id) in only_series_keys
            ]
            if not (
                settings.macro_context_fred_enabled
                and not settings.fred_api_key.strip()
            ):
                fred_configs = [
                    config
                    for config in fred_configs
                    if (config.source, config.series_id) in only_series_keys
                ]

        world_bank_result = await self._refresh_world_bank(now=now, configs=world_bank_configs)
        source_statuses[WORLD_BANK_SOURCE] = world_bank_result['source_status']
        series_statuses.extend(world_bank_result['series_statuses'])
        observations_upserted += int(world_bank_result['observations_upserted'])
        observations_failed += int(world_bank_result['observations_failed'])

        fred_result = await self._refresh_fred(now=now, configs=fred_configs)
        source_statuses[FRED_SOURCE] = fred_result['source_status']
        series_statuses.extend(fred_result['series_statuses'])
        observations_upserted += int(fred_result['observations_upserted'])
        observations_failed += int(fred_result['observations_failed'])

        return {
            'source_statuses': source_statuses,
            'series_statuses': series_statuses,
            'observations_upserted': observations_upserted,
            'observations_failed': observations_failed,
            'observations_unavailable': int(fred_result.get('observations_unavailable') or 0),
        }

    async def _refresh_world_bank(
        self,
        *,
        now: datetime,
        configs: Sequence[MacroSeriesConfig] | None = None,
    ) -> dict[str, Any]:
        configs = list(self._world_bank_series() if configs is None else configs)
        if not settings.macro_context_world_bank_enabled:
            return {
                'source_status': {
                    'status': 'disabled',
                    'reason': 'MACRO_CONTEXT_WORLD_BANK_ENABLED=false',
                    'observations_upserted': 0,
                    'observations_failed': 0,
                },
                'series_statuses': [],
                'observations_upserted': 0,
                'observations_failed': 0,
            }

        series_statuses: list[dict[str, Any]] = []
        observations_upserted = 0
        observations_failed = 0
        for index, config in enumerate(configs):
            daily_pipeline_live_progress.thread_stage_progress(
                {
                    'processed': index,
                    'total': len(configs),
                    'current_symbol': config.series_id,
                    'current_step': f'fetch_{config.source}_series',
                }
            )
            try:
                payload = await self.world_bank_client.fetch_indicator(
                    country=config.country_code or settings.macro_context_world_bank_country,
                    indicator=config.series_id,
                    mrnev=settings.macro_context_world_bank_mrnev,
                )
                row = self._select_first_numeric_world_bank_row(payload.get('rows') or [])
                if row is None:
                    raise WorldBankAPIError('World Bank returned no numeric observations')
                value = _to_float(row.get('value'))
                if value is None:
                    raise WorldBankAPIError('World Bank returned an empty latest value')
                period = str(row.get('date') or '').strip()
                if not period:
                    raise WorldBankAPIError('World Bank returned an empty observation period')
                try:
                    observation_date = _observation_date_from_period(period)
                except ValueError as exc:
                    raise WorldBankAPIError(
                        'World Bank returned an invalid observation period'
                    ) from exc
                record = self.store.upsert_observation(
                    source=WORLD_BANK_SOURCE,
                    series_id=config.series_id,
                    series_name=config.series_name,
                    country_code=config.country_code or settings.macro_context_world_bank_country,
                    observation_period=period,
                    observation_date=observation_date,
                    value=value,
                    unit=config.unit,
                    frequency=config.frequency,
                    fetched_at=now,
                    source_status='available',
                    status_detail=None,
                    payload={
                        'provider': WORLD_BANK_SOURCE,
                        'metadata': payload.get('metadata') or {},
                        'raw_observation': row,
                    },
                )
                observations_upserted += 1
                series_statuses.append(
                    {
                        'source': WORLD_BANK_SOURCE,
                        'series_id': config.series_id,
                        'status': 'available',
                        'observation_period': record.observation_period,
                        'observation_date': record.observation_date.isoformat(),
                        'fetched_at': record.fetched_at.isoformat(),
                    }
                )
            except SQLAlchemyError:
                raise
            except WorldBankAPIError as exc:
                observations_failed += 1
                reason = exception_message(exc)
                self.store.mark_refresh_failure(
                    source=WORLD_BANK_SOURCE,
                    series_id=config.series_id,
                    failed_at=now,
                    reason=reason,
                )
                series_statuses.append(
                    {
                        'source': WORLD_BANK_SOURCE,
                        'series_id': config.series_id,
                        'status': 'failed',
                        'reason': reason,
                        'error_type': type(exc).__name__,
                        'retryable': True,
                        'action_required': 'automatic_retry_pending',
                    }
                )

        if observations_upserted == len(configs) and observations_failed == 0:
            status = 'available'
        elif observations_upserted > 0:
            status = 'partial'
        else:
            status = 'unavailable'
        return {
            'source_status': {
                'status': status,
                'series_count': len(configs),
                'observations_upserted': observations_upserted,
                'observations_failed': observations_failed,
            },
            'series_statuses': series_statuses,
            'observations_upserted': observations_upserted,
            'observations_failed': observations_failed,
        }

    async def _refresh_fred(
        self,
        *,
        now: datetime,
        configs: Sequence[MacroSeriesConfig] | None = None,
    ) -> dict[str, Any]:
        configs = list(self._fred_series() if configs is None else configs)
        if not settings.macro_context_fred_enabled:
            return self._fred_disabled_result(status='disabled', reason='MACRO_CONTEXT_FRED_ENABLED=false')
        if not settings.fred_api_key.strip():
            return self._fred_disabled_result(
                status='blocked_missing_credential',
                reason='FRED_API_KEY is not configured',
                configs=configs,
                configuration_blocked=True,
            )
        if not configs:
            return self._fred_disabled_result(status='disabled_no_series', reason='MACRO_CONTEXT_FRED_SERIES is empty')

        series_statuses: list[dict[str, Any]] = []
        observations_upserted = 0
        observations_failed = 0
        observations_unavailable = 0
        for index, config in enumerate(configs):
            daily_pipeline_live_progress.thread_stage_progress(
                {
                    'processed': index,
                    'total': len(configs),
                    'current_symbol': config.series_id,
                    'current_step': f'fetch_{config.source}_series',
                }
            )
            try:
                payload = await self.fred_client.fetch_latest_observations(
                    series_id=config.series_id,
                    limit=FRED_YOY_OBSERVATION_LIMIT if config.transform == 'yoy_percent' else 5,
                )
                row, value = self._fred_latest_value(config, payload.get('observations') or [])
                availability = row.get('yoy_availability')
                if value is None:
                    self.store.mark_refresh_unavailable(
                        source=FRED_SOURCE, series_id=config.series_id,
                        checked_at=now, availability=availability,
                    )
                    observations_unavailable += 1
                    series_statuses.append({
                        'source': FRED_SOURCE, 'series_id': config.series_id,
                        'status': 'unavailable', 'reason': 'fred_reported_missing_observation',
                        'retryable': False, 'action_required': 'await_new_observation',
                        'availability': availability,
                    })
                    continue
                period = str(row.get('date') or '').strip()
                if not period:
                    raise FREDAPIError('FRED returned an empty observation date')
                try:
                    observation_date = _observation_date_from_period(period)
                except ValueError as exc:
                    raise FREDAPIError(
                        'FRED returned an invalid observation date'
                    ) from exc
                record = self.store.upsert_observation(
                    source=FRED_SOURCE,
                    series_id=config.series_id,
                    series_name=config.series_name,
                    country_code=config.country_code,
                    observation_period=period,
                    observation_date=observation_date,
                    value=value,
                    unit=config.unit,
                    frequency=config.frequency,
                    fetched_at=now,
                    source_status='available',
                    payload={'provider': FRED_SOURCE, 'raw_observation': row},
                )
                observations_upserted += 1
                series_statuses.append(
                    {
                        'source': FRED_SOURCE,
                        'series_id': config.series_id,
                        'status': 'available',
                        'observation_period': record.observation_period,
                        'observation_date': record.observation_date.isoformat(),
                        'fetched_at': record.fetched_at.isoformat(),
                        **({'availability': availability} if isinstance(availability, dict) else {}),
                    }
                )
            except FREDConfigurationError as exc:
                return self._fred_disabled_result(
                    status='blocked_missing_credential',
                    reason=exception_message(exc),
                    configs=configs,
                    configuration_blocked=True,
                )
            except SQLAlchemyError:
                raise
            except FREDAPIError as exc:
                observations_failed += 1
                reason = exception_message(exc)
                self.store.mark_refresh_failure(
                    source=FRED_SOURCE,
                    series_id=config.series_id,
                    failed_at=now,
                    reason=reason,
                )
                series_statuses.append(
                    {
                        'source': FRED_SOURCE,
                        'series_id': config.series_id,
                        'status': 'failed',
                        'reason': reason,
                        'error_type': type(exc).__name__,
                        'retryable': True,
                        'action_required': 'automatic_retry_pending',
                    }
                )

        processed = observations_upserted + observations_unavailable
        status = 'available' if processed == len(configs) and observations_failed == 0 else 'partial' if processed > 0 else 'unavailable'
        return {
            'source_status': {
                'status': status,
                'series_count': len(configs),
                'observations_upserted': observations_upserted,
                'observations_failed': observations_failed,
                'observations_unavailable': observations_unavailable,
            },
            'series_statuses': series_statuses,
            'observations_upserted': observations_upserted,
            'observations_failed': observations_failed,
            'observations_unavailable': observations_unavailable,
        }

    @staticmethod
    def _fred_disabled_result(
        *,
        status: str,
        reason: str,
        configs: Sequence[MacroSeriesConfig] | None = None,
        configuration_blocked: bool = False,
    ) -> dict[str, Any]:
        configured_series = list(configs or [])
        observations_failed = (
            len(configured_series) if configuration_blocked else 0
        )
        series_statuses = [
            {
                'source': FRED_SOURCE,
                'series_id': config.series_id,
                'status': status,
                'reason': reason,
                **(
                    {
                        'retryable': False,
                        'action_required': 'configure_fred_api_key',
                    }
                    if configuration_blocked
                    else {}
                ),
            }
            for config in configured_series
        ]
        if not series_statuses:
            series_statuses = [
                {
                    'source': FRED_SOURCE,
                    'series_id': None,
                    'status': status,
                    'reason': reason,
                }
            ]
        return {
            'source_status': {
                'status': status,
                'reason': reason,
                'series_count': len(configured_series),
                'observations_upserted': 0,
                'observations_failed': observations_failed,
                **(
                    {
                        'retryable': False,
                        'action_required': 'configure_fred_api_key',
                    }
                    if configuration_blocked
                    else {}
                ),
            },
            'series_statuses': series_statuses,
            'observations_upserted': 0,
            'observations_failed': observations_failed,
        }

    @staticmethod
    def _select_first_numeric_world_bank_row(rows: Sequence[dict[str, Any]]) -> dict[str, Any] | None:
        for row in rows:
            if isinstance(row, dict) and _to_float(row.get('value')) is not None:
                return row
        return None

    @classmethod
    def _fred_latest_value(
        cls,
        config: MacroSeriesConfig,
        rows: Sequence[dict[str, Any]],
    ) -> tuple[dict[str, Any], float | None]:
        if config.transform == 'yoy_percent':
            return cls._fred_latest_yoy(rows)
        row = cls._select_first_numeric_fred_row(rows)
        if row is None:
            raise FREDAPIError('FRED returned no numeric observations')
        value = _to_float(row.get('value'))
        if value is None or not isfinite(value):
            raise FREDAPIError('FRED returned an empty latest value')
        return row, value

    @staticmethod
    def _fred_latest_yoy(rows: Sequence[dict[str, Any]]) -> tuple[dict[str, Any], float | None]:
        if not rows:
            raise FREDAPIError('FRED returned no observations to compute YoY')
        parsed = []
        by_date = {}
        for row in rows:
            if not isinstance(row, dict):
                raise FREDAPIError('FRED returned an invalid observation row')
            period = row.get('date')
            try:
                day = date.fromisoformat(str(period))
            except ValueError as exc:
                raise FREDAPIError('FRED returned an invalid observation date') from exc
            if day.isoformat() != period or day.day != 1 or parsed and day >= parsed[-1][0]:
                raise FREDAPIError('FRED returned invalid descending observation dates')
            value = None if row.get('value') == '.' else _to_float(row.get('value'))
            if row.get('value') != '.' and (value is None or not isfinite(value) or value <= 0):
                raise FREDAPIError('FRED returned an invalid positive YoY index level')
            parsed.append((day, row, value))
            by_date[day] = value
        unavailable = []
        latest_period = parsed[0][1]['date']
        latest_day = parsed[0][0]
        # Missing rows inside the requested monthly window are malformed, even after a valid dot.
        first_month = latest_day.year * 12 + latest_day.month - FRED_YOY_OBSERVATION_LIMIT
        first_year, first_month_index = divmod(first_month, 12)
        requested_window_start = date(first_year, first_month_index + 1, 1)
        for day, row, value in parsed:
            base_day = day.replace(year=day.year - 1)
            if value is None:
                unavailable.append({'period': row['date'], 'reason': 'observation_missing'})
                continue
            if base_day not in by_date:
                if not unavailable or base_day >= min(requested_window_start, parsed[-1][0]):
                    raise FREDAPIError(f'FRED returned no base observation for {base_day} to compute YoY')
                continue
            base = by_date[base_day]
            if base is None:
                unavailable.append({'period': row['date'], 'base_period': base_day.isoformat(), 'reason': 'base_observation_missing'})
                continue
            result = (value / base - 1.0) * 100.0
            if not isfinite(result):
                raise FREDAPIError('FRED returned an invalid YoY result')
            selected = {**row, 'level': row.get('value'), 'base_date': base_day.isoformat(), 'base_level': base}
            if unavailable:
                selected['yoy_availability'] = {
                    'status': 'fallback_previous_period', 'latest_provider_period': latest_period,
                    'selected_period': row['date'], 'unavailable_periods': unavailable,
                }
            return selected, round(result, 3)
        return {**rows[0], 'yoy_availability': {
            'status': 'unavailable', 'latest_provider_period': latest_period,
            'selected_period': None, 'unavailable_periods': unavailable,
        }}, None

    @staticmethod
    def _select_first_numeric_fred_row(rows: Sequence[dict[str, Any]]) -> dict[str, Any] | None:
        for row in rows:
            if isinstance(row, dict) and _to_float(row.get('value')) is not None:
                return row
        return None

    def _configured_source_statuses(self) -> dict[str, dict[str, Any]]:
        statuses: dict[str, dict[str, Any]] = {}
        statuses[WORLD_BANK_SOURCE] = {
            'status': 'configured' if settings.macro_context_world_bank_enabled else 'disabled',
            'country': settings.macro_context_world_bank_country,
        }
        if not settings.macro_context_fred_enabled:
            fred_status = 'disabled'
            reason = 'MACRO_CONTEXT_FRED_ENABLED=false'
        elif not settings.fred_api_key.strip():
            fred_status = 'blocked_missing_credential'
            reason = 'FRED_API_KEY is not configured'
        else:
            fred_status = 'configured'
            reason = None
        statuses[FRED_SOURCE] = {
            'status': fred_status,
            'reason': reason,
            **(
                {
                    'retryable': False,
                    'action_required': 'configure_fred_api_key',
                }
                if fred_status == 'blocked_missing_credential'
                else {}
            ),
        }
        return statuses

    def _world_bank_series(self) -> list[MacroSeriesConfig]:
        return _series_list(settings.macro_context_world_bank_series, DEFAULT_WORLD_BANK_SERIES)

    def _fred_series(self) -> list[MacroSeriesConfig]:
        return _series_list(settings.macro_context_fred_series, DEFAULT_FRED_SERIES)

    def _context_series(self) -> list[MacroSeriesConfig]:
        configs = self._world_bank_series()
        if settings.macro_context_fred_enabled and settings.fred_api_key.strip():
            configs.extend(self._fred_series())
        return configs

    def _enabled_refresh_series(self) -> list[MacroSeriesConfig]:
        configs: list[MacroSeriesConfig] = []
        if settings.macro_context_world_bank_enabled:
            configs.extend(self._world_bank_series())
        if settings.macro_context_fred_enabled and settings.fred_api_key.strip():
            configs.extend(self._fred_series())
        return configs

    @staticmethod
    def _normalize_as_of_date(value: str | date | None, *, now: datetime) -> date:
        if isinstance(value, date):
            return value
        if isinstance(value, str) and value.strip():
            return date.fromisoformat(value.strip()[:10])
        return now.date()

macro_context_service = MacroContextService()
