from datetime import date, datetime
from typing import Any, Literal

from pydantic import BaseModel, Field, StrictBool, StrictFloat, StrictInt


class QuoteRequest(BaseModel):
    market: str = 'KRX'
    symbol: str


class FXRateResponse(BaseModel):
    source: str
    base_currency: str
    quote_currency: str
    rate: float | None = None
    date: str | None = None
    raw: dict | None = None


class MacroSeriesResponse(BaseModel):
    source: str
    series_id: str
    items: list[dict]


class MarketSnapshotLegStatus(BaseModel):
    status: str | None = None


class MarketSnapshotLegs(BaseModel):
    index: MarketSnapshotLegStatus | None = None
    flow: MarketSnapshotLegStatus | None = None
    fx: MarketSnapshotLegStatus | None = None


class MarketSnapshotIndexLeg(BaseModel):
    status: str | None = None
    observation_source: str | None = None
    collected_at: str | None = None
    current_before_collected_at: str | None = None
    current_after_collected_at: str | None = None
    provider_observed_at: str | None = None
    observation_age_seconds: StrictFloat | None = None
    observation_payload_match: StrictBool | None = None
    error: str | None = None


class MarketSnapshotBreadthBuckets(BaseModel):
    upper_limit_count: StrictInt | None = None
    advancers: StrictInt | None = None
    unchanged: StrictInt | None = None
    decliners: StrictInt | None = None
    lower_limit_count: StrictInt | None = None


class MarketSnapshotBreadthUniverse(BaseModel):
    provider: str | None = None
    market_date: str | None = None
    completed_at: str | None = None
    symbol_count: StrictInt | None = None
    relation_to_observed_count: str | None = None
    membership_sha256: str | None = None


class MarketSnapshotBreadthCompleteness(BaseModel):
    status: str | None = None
    reason: str | None = None
    expected_symbol_count: StrictInt | None = None
    observed_symbol_count: StrictInt | None = None
    unobserved_symbol_count: StrictInt | None = None
    coverage_ratio: StrictFloat | None = None
    risk_count_basis: str | None = None
    limit_bucket_semantics: str | None = None
    verification_basis: str | None = None
    master_count_relation: str | None = None
    expected_universe: MarketSnapshotBreadthUniverse | None = None


class MarketSnapshotMarket(BaseModel):
    label: str
    index_code: str
    value: float | None = None
    change: float | None = None
    change_percent: float | None = None
    open: float | None = None
    high: float | None = None
    low: float | None = None
    volume: int | None = None
    trading_value: int | None = Field(
        default=None,
        description='Cumulative trading value from KIS `acml_tr_pbmn`, expressed in million KRW.',
    )
    trading_value_unit: Literal['million_krw'] = Field(
        default='million_krw',
        description='Unit for `trading_value`.',
    )
    advancers: StrictInt | None = None
    unchanged: StrictInt | None = None
    decliners: StrictInt | None = None
    upper_limit_count: StrictInt | None = None
    lower_limit_count: StrictInt | None = None
    breadth_raw_buckets: MarketSnapshotBreadthBuckets | None = None
    breadth_completeness: MarketSnapshotBreadthCompleteness | None = None
    provider_observed_at: str | None = None
    provider_business_date: str | None = None
    provider_session_time: str | None = None
    index_leg: MarketSnapshotIndexLeg | None = None
    intraday_context: dict | None = Field(
        default=None,
        description='Bounded same-session KRX index/breadth observations; unavailable or warming is not recovery evidence.',
    )
    foreign_net_quantity: int | None = None
    foreign_net_value: int | None = Field(
        default=None,
        description='Foreign net trading value in KRW, normalized from KIS `frgn_ntby_tr_pbmn`.',
    )
    institution_net_quantity: int | None = None
    institution_net_value: int | None = Field(
        default=None,
        description='Institutional net trading value in KRW, normalized from KIS `orgn_ntby_tr_pbmn`.',
    )
    investor_flow_value_unit: Literal['krw'] = Field(
        default='krw',
        description='Unit for `foreign_net_value` and `institution_net_value`.',
    )
    flow_leg: dict | None = Field(
        default=None,
        description='Investor-flow freshness and current-session provenance.',
    )


class MarketSnapshotFX(BaseModel):
    pair: str
    rate: float | None = None
    effective_date: str | None = None
    fallback_applied: bool
    status: Literal['ready', 'stale', 'missing'] = 'ready'
    source: Literal['live', 'cache', 'unavailable'] = 'live'
    stale_reason: str | None = None
    detail: str | None = None
    captured_at: datetime | None = None


class MarketSnapshotFreshness(BaseModel):
    served_from_cache: bool = True
    refresh_interval_seconds: int
    last_refresh_attempted_at: datetime | None = None
    last_refresh_succeeded_at: datetime | None = None
    next_refresh_due_at: datetime | None = None
    last_refresh_status: Literal['never', 'success', 'degraded', 'error', 'unknown'] = 'never'
    last_refresh_error: str | None = None


class MarketSnapshotResponse(BaseModel):
    as_of: datetime
    status: Literal['ready', 'partial', 'stale'] = 'ready'
    missing_fields: list[str] = Field(default_factory=list)
    stale_reason: str | None = None
    legs: MarketSnapshotLegs | None = None
    markets: dict[str, MarketSnapshotMarket]
    usd_krw: MarketSnapshotFX
    freshness: MarketSnapshotFreshness


class LiveSectorProjectionResponse(BaseModel):
    schema_version: Literal['live_sector_projection_v1']
    status: Literal['ready', 'pending_current_session', 'unavailable', 'identity_only']
    reason: str | None = None
    symbol: str
    market: str | None = None
    market_date: date | None = None
    source_market_date: date
    observed_at: datetime | None = None
    source: str
    sector_identity: dict[str, Any] | None = None
    cohort: dict[str, Any]
    benchmark: dict[str, Any] | None = None
    projection: dict[str, Any]
    missing_fields: list[str] = Field(default_factory=list)
    served_from_cache: bool = False
