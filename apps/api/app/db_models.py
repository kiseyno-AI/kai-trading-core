from datetime import date, datetime
from decimal import Decimal

from sqlalchemy import (
    JSON,
    BigInteger,
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    PrimaryKeyConstraint,
    String,
    Text,
    UniqueConstraint,
    desc,
    func,
    text,
)
from sqlalchemy.ext.mutable import MutableDict
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from app.orders.domain import BrokerOrderStatus, OrderRequestSubmissionStatus, OrderRequestValidationStatus


class Base(DeclarativeBase):
    pass


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class Symbol(Base, TimestampMixin):
    __tablename__ = 'symbols'
    __table_args__ = (
        UniqueConstraint('symbol', name='symbols_symbol_key'),
        Index('ix_symbols_symbol', 'symbol'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False)
    standard_code: Mapped[str | None] = mapped_column(String(32))
    name_ko: Mapped[str] = mapped_column(String(255), nullable=False)
    name_en: Mapped[str | None] = mapped_column(String(255))
    market: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    country_code: Mapped[str | None] = mapped_column(String(2), index=True)
    currency_code: Mapped[str | None] = mapped_column(String(3), index=True)
    exchange_code: Mapped[str | None] = mapped_column(String(32), index=True)
    regulatory_id: Mapped[str | None] = mapped_column(String(32), index=True)
    source_payload: Mapped[dict] = mapped_column(MutableDict.as_mutable(JSON), nullable=False, default=dict)
    instrument_type: Mapped[str] = mapped_column(String(32), default='equity', nullable=False)
    source: Mapped[str] = mapped_column(String(32), default='app', nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    last_refreshed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class TrackedSymbol(Base):
    __tablename__ = 'tracked_symbols'
    __table_args__ = (UniqueConstraint('symbol_id', name='uq_tracked_symbols_symbol_id'),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    sort_order: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class FavoriteSymbol(Base):
    __tablename__ = 'favorite_symbols'
    __table_args__ = (UniqueConstraint('symbol_id', name='uq_favorite_symbols_symbol_id'),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    sort_order: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class QuoteSnapshot(Base):
    __tablename__ = 'quote_snapshots'

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_state: Mapped[str] = mapped_column(String(32), nullable=False)
    price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    change: Mapped[int] = mapped_column(BigInteger, nullable=False)
    change_pct: Mapped[float] = mapped_column(Numeric(12, 4), nullable=False)
    volume: Mapped[int] = mapped_column(BigInteger, nullable=False)
    turnover: Mapped[int] = mapped_column(BigInteger, nullable=False)
    company_name: Mapped[str | None] = mapped_column(String(255))
    as_of: Mapped[str | None] = mapped_column(String(32))
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    is_live: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    fallback: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False, index=True)


class CurrentQuoteCache(Base):
    __tablename__ = 'current_quote_cache'
    __table_args__ = (UniqueConstraint('symbol_id', name='uq_current_quote_cache_symbol_id'),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_state: Mapped[str] = mapped_column(String(32), nullable=False)
    price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    change: Mapped[int] = mapped_column(BigInteger, nullable=False)
    change_pct: Mapped[float] = mapped_column(Numeric(12, 4), nullable=False)
    volume: Mapped[int] = mapped_column(BigInteger, nullable=False)
    turnover: Mapped[int] = mapped_column(BigInteger, nullable=False)
    company_name: Mapped[str | None] = mapped_column(String(255))
    as_of: Mapped[str | None] = mapped_column(String(32))
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    is_live: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    fallback: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


class KISIntradaySnapshot(Base):
    __tablename__ = 'kis_intraday_snapshots'
    __table_args__ = (
        Index('ix_kis_intraday_snapshots_availability_status', 'availability_status'),
        Index('ix_kis_intraday_snapshots_as_of_market_date', 'as_of_market_date'),
        Index('ix_kis_intraday_snapshots_symbol_captured_at', 'symbol_id', 'captured_at'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_code: Mapped[str] = mapped_column(String(8), nullable=False, default='J')
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='kis_intraday_snapshot_v1')
    feature_version: Mapped[str] = mapped_column(String(32), nullable=False, default='kis_intraday_snapshot_v1')
    availability_status: Mapped[str] = mapped_column(String(16), nullable=False, default='available')
    freshness_status: Mapped[str] = mapped_column(String(16), nullable=False, default='fresh')
    as_of_market_date: Mapped[date | None] = mapped_column(Date)
    as_of_timestamp: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    snapshot_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False, index=True)


class CurrentKISIntradaySnapshotCache(Base, TimestampMixin):
    __tablename__ = 'current_kis_intraday_snapshot_cache'
    __table_args__ = (
        UniqueConstraint('symbol_id', name='uq_current_kis_intraday_snapshot_cache_symbol_id'),
        Index('ix_current_kis_intraday_snapshot_cache_availability_status', 'availability_status'),
        Index('ix_current_kis_intraday_snapshot_cache_as_of_market_date', 'as_of_market_date'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_code: Mapped[str] = mapped_column(String(8), nullable=False, default='J')
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='kis_intraday_snapshot_v1')
    feature_version: Mapped[str] = mapped_column(String(32), nullable=False, default='kis_intraday_snapshot_v1')
    availability_status: Mapped[str] = mapped_column(String(16), nullable=False, default='available')
    freshness_status: Mapped[str] = mapped_column(String(16), nullable=False, default='fresh')
    as_of_market_date: Mapped[date | None] = mapped_column(Date)
    as_of_timestamp: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    snapshot_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class ExternalNewsItem(Base, TimestampMixin):
    __tablename__ = 'external_news_items'
    __table_args__ = (
        UniqueConstraint('provider', 'url', name='uq_external_news_items_provider_url'),
        UniqueConstraint('provider', 'provider_item_id', name='uq_external_news_items_provider_item_id'),
        Index('ix_external_news_items_collected_at', 'collected_at'),
        Index('ix_external_news_items_collected_symbol', 'collected_at', 'symbol_id'),
        Index('ix_external_news_items_symbol_published', 'symbol_id', 'published_at'),
        Index('ix_external_news_items_symbol_collected_published', 'symbol_id', 'collected_at', 'published_at'),
        Index('ix_external_news_items_provider_collected', 'provider', 'collected_at'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    provider: Mapped[str] = mapped_column(String(64), nullable=False)
    provider_item_id: Mapped[str | None] = mapped_column(String(128))
    source: Mapped[str] = mapped_column(String(64), nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    url: Mapped[str] = mapped_column(String(2048), nullable=False)
    source_url: Mapped[str | None] = mapped_column(String(2048))
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)
    collected_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    payload: Mapped[dict | None] = mapped_column(JSON)


class ExternalNewsItemSymbol(Base):
    """Point-in-time attribution of one immutable article to one symbol."""

    __tablename__ = 'external_news_item_symbols'
    __table_args__ = (
        PrimaryKeyConstraint(
            'external_news_item_id',
            'symbol_id',
            name='pk_external_news_item_symbols',
        ),
        Index(
            'ix_external_news_item_symbols_symbol_associated',
            'symbol_id',
            'associated_at',
            'external_news_item_id',
        ),
    )

    external_news_item_id: Mapped[int] = mapped_column(
        ForeignKey('external_news_items.id', ondelete='CASCADE'),
        nullable=False,
    )
    symbol_id: Mapped[int] = mapped_column(
        ForeignKey('symbols.id', ondelete='CASCADE'),
        nullable=False,
    )
    # Legacy rows use the immutable article's original source.
    source: Mapped[str | None] = mapped_column(String(64), nullable=True)
    associated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )


class ExternalNewsItemClassification(Base):
    """Append-only classifier output for an immutable news observation."""

    __tablename__ = 'external_news_item_classifications'
    __table_args__ = (
        UniqueConstraint(
            'external_news_item_id',
            'classifier_version',
            name='uq_external_news_item_classifications_item_version',
        ),
        Index(
            'ix_external_news_item_classifications_item_classified',
            'external_news_item_id',
            'classified_at',
            'id',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    external_news_item_id: Mapped[int] = mapped_column(
        ForeignKey('external_news_items.id', ondelete='CASCADE'),
        nullable=False,
    )
    classifier_version: Mapped[str] = mapped_column(String(64), nullable=False)
    classified_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    classification_payload: Mapped[dict] = mapped_column(JSON, nullable=False)


class KrxCalendarDayRecord(Base):
    __tablename__ = 'krx_calendar_days'
    __table_args__ = (
        CheckConstraint("source = 'kis_chk_holiday'", name='ck_krx_calendar_days_source'),
    )

    calendar_date: Mapped[date] = mapped_column(Date, primary_key=True)
    is_open: Mapped[bool] = mapped_column(Boolean, nullable=False)
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class MarketStatusSnapshot(Base):
    __tablename__ = 'market_status_snapshots'

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    state: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    is_trading_day: Mapped[bool] = mapped_column(Boolean, nullable=False)
    is_open: Mapped[bool] = mapped_column(Boolean, nullable=False)
    reason: Mapped[str | None] = mapped_column(String(255))
    server_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False, index=True)
    session_open_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    session_close_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    source: Mapped[str] = mapped_column(String(32), default='app', nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class CurrentMarketSnapshotCache(Base, TimestampMixin):
    __tablename__ = 'current_market_snapshot_cache'
    __table_args__ = (UniqueConstraint('cache_key', name='uq_current_market_snapshot_cache_key'),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    cache_key: Mapped[str] = mapped_column(String(64), nullable=False, default='dashboard')
    payload: Mapped[dict | None] = mapped_column(JSON)
    snapshot_status: Mapped[str | None] = mapped_column(String(32))
    stale_reason: Mapped[str | None] = mapped_column(String(64))
    as_of: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_refresh_attempted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_refresh_succeeded_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_refresh_status: Mapped[str] = mapped_column(String(32), nullable=False, default='never')
    last_refresh_error: Mapped[str | None] = mapped_column(Text)
    refresh_trigger: Mapped[str | None] = mapped_column(String(64))


class USIndexInputSnapshot(Base):
    __tablename__ = 'us_index_input_snapshots'
    __table_args__ = (
        Index(
            'ix_us_index_input_snapshots_index_session_collected',
            'index_code',
            'session_date',
            'collected_at',
        ),
        CheckConstraint(
            'collected_at >= as_of',
            name='ck_us_index_input_snapshots_capture_order',
        ),
    )

    snapshot_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    index_code: Mapped[str] = mapped_column(String(16), nullable=False)
    session_date: Mapped[date] = mapped_column(Date, nullable=False)
    as_of: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    collected_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    snapshot_json: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False,
    )


class CurrentFXRateSnapshot(Base, TimestampMixin):
    __tablename__ = 'current_fx_rate_snapshots'
    __table_args__ = (
        UniqueConstraint('provider', 'currency_pair', name='uq_current_fx_rate_snapshots_provider_pair'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    provider: Mapped[str] = mapped_column(String(32), nullable=False)
    currency_pair: Mapped[str] = mapped_column(String(32), nullable=False)
    base_currency: Mapped[str] = mapped_column(String(16), nullable=False)
    quote_currency: Mapped[str] = mapped_column(String(16), nullable=False)
    exchange_rate: Mapped[float] = mapped_column(Numeric(20, 6), nullable=False)
    requested_date: Mapped[date] = mapped_column(Date, nullable=False)
    effective_date: Mapped[date] = mapped_column(Date, nullable=False)
    fallback_applied: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    snapshot_status: Mapped[str] = mapped_column(String(32), nullable=False, default='ready')
    stale_reason: Mapped[str | None] = mapped_column(String(64))
    detail: Mapped[str | None] = mapped_column(Text)
    payload: Mapped[dict | None] = mapped_column(JSON)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class MacroContextObservation(Base, TimestampMixin):
    __tablename__ = 'macro_context_observations'
    __table_args__ = (
        UniqueConstraint(
            'source',
            'series_id',
            'observation_period',
            name='uq_macro_context_observations_source_series_period',
        ),
        Index('ix_macro_context_observations_source_series_date', 'source', 'series_id', 'observation_date'),
        Index('ix_macro_context_observations_fetched_at', 'fetched_at'),
        Index('ix_macro_context_observations_source_status', 'source_status'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    source: Mapped[str] = mapped_column(String(64), nullable=False)
    series_id: Mapped[str] = mapped_column(String(128), nullable=False)
    series_name: Mapped[str | None] = mapped_column(String(255))
    country_code: Mapped[str | None] = mapped_column(String(16))
    observation_period: Mapped[str] = mapped_column(String(32), nullable=False)
    observation_date: Mapped[date] = mapped_column(Date, nullable=False)
    value: Mapped[float] = mapped_column(Numeric(24, 8), nullable=False)
    unit: Mapped[str | None] = mapped_column(String(64))
    frequency: Mapped[str | None] = mapped_column(String(32))
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source_status: Mapped[str] = mapped_column(String(64), nullable=False)
    status_detail: Mapped[str | None] = mapped_column(Text)
    payload: Mapped[dict | None] = mapped_column(JSON)


class PortfolioAssetSnapshot(Base):
    __tablename__ = 'portfolio_asset_snapshots'
    __table_args__ = (
        Index(
            'ix_portfolio_asset_snapshots_account_captured',
            'account_reference',
            'captured_at',
        ),
        Index('ix_portfolio_asset_snapshots_captured_at', 'captured_at'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    account_reference: Mapped[str] = mapped_column(String(64), nullable=False)
    account_label: Mapped[str | None] = mapped_column(String(128))
    total_assets: Mapped[Decimal] = mapped_column(Numeric(20, 2), nullable=False)
    currency: Mapped[str] = mapped_column(String(16), nullable=False)
    as_of: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source: Mapped[str] = mapped_column(String(64), nullable=False)
    snapshot_payload: Mapped[dict | None] = mapped_column(JSON)


class EODCollectionRun(Base):
    __tablename__ = 'eod_collection_runs'
    __table_args__ = (
        Index(
            'ix_eod_collection_runs_market_trade_source_started_id',
            'market',
            'trade_date',
            'source',
            desc('started_at'),
            desc('id'),
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market: Mapped[str] = mapped_column(String(32), nullable=False, default='KRX')
    trade_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='kis')
    trigger: Mapped[str] = mapped_column(String(32), nullable=False, default='manual')
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='running', index=True)
    symbols_total: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    symbols_succeeded: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    symbols_failed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_message: Mapped[str | None] = mapped_column(Text)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    run_metadata: Mapped[dict | None] = mapped_column(JSON)


class DailyPipelineRun(Base, TimestampMixin):
    __tablename__ = 'daily_pipeline_runs'
    __table_args__ = (
        Index('ix_daily_pipeline_runs_market_date_status_started', 'market_date', 'status', 'started_at'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    trigger: Mapped[str] = mapped_column(String(64), nullable=False, default='manual')
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='running', index=True)
    current_stage: Mapped[str | None] = mapped_column(String(64), index=True)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False, index=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    error_message: Mapped[str | None] = mapped_column(Text)
    run_metadata: Mapped[dict | None] = mapped_column(MutableDict.as_mutable(JSON))


class DailyPipelineStageRun(Base, TimestampMixin):
    __tablename__ = 'daily_pipeline_stage_runs'
    __table_args__ = (
        UniqueConstraint('pipeline_run_id', 'stage_id', name='uq_daily_pipeline_stage_runs_run_stage'),
        Index('ix_daily_pipeline_stage_runs_stage_status', 'stage_id', 'status'),
        Index('ix_daily_pipeline_stage_runs_market_stage_status', 'market_date', 'stage_id', 'status'),
        Index('ix_daily_pipeline_stage_runs_market_stage_updated', 'market_date', 'stage_id', 'updated_at', 'id'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    pipeline_run_id: Mapped[int] = mapped_column(
        ForeignKey('daily_pipeline_runs.id', ondelete='CASCADE'),
        nullable=False,
        index=True,
    )
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    stage_id: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='running', index=True)
    processed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    total: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    succeeded: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    remaining: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    current_step: Mapped[str | None] = mapped_column(String(128))
    current_activity: Mapped[str | None] = mapped_column(Text)
    current_symbol: Mapped[str | None] = mapped_column(String(32))
    current_period: Mapped[str | None] = mapped_column(String(32))
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False, index=True)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    error_message: Mapped[str | None] = mapped_column(Text)
    source_run_ids: Mapped[dict | None] = mapped_column(MutableDict.as_mutable(JSON))
    details: Mapped[dict | None] = mapped_column(MutableDict.as_mutable(JSON))


class OrderRequest(Base, TimestampMixin):
    __tablename__ = 'order_requests'
    __table_args__ = (
        UniqueConstraint(
            'broker_name',
            'account_reference',
            'client_order_id',
            name='uq_order_requests_broker_account_client_order_id',
        ),
        Index(
            'ix_order_requests_account_submission_created',
            'account_reference',
            'submission_status',
            'created_at',
        ),
        Index(
            'ix_order_requests_account_validation_created',
            'account_reference',
            'validation_status',
            'created_at',
        ),
        Index('ix_order_requests_symbol_created', 'symbol', 'created_at'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    broker_name: Mapped[str] = mapped_column(String(32), nullable=False, default='kis')
    client_order_id: Mapped[str] = mapped_column(String(128), nullable=False)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='manual')
    account_reference: Mapped[str] = mapped_column(String(128), nullable=False)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False)
    side: Mapped[str] = mapped_column(String(16), nullable=False)
    order_type: Mapped[str] = mapped_column(String(32), nullable=False)
    requested_quantity: Mapped[float] = mapped_column(Numeric(20, 8), nullable=False)
    requested_price: Mapped[float | None] = mapped_column(Numeric(20, 8))
    time_in_force: Mapped[str | None] = mapped_column(String(32))
    strategy_context_payload: Mapped[dict | None] = mapped_column(JSON)
    request_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    validation_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=OrderRequestValidationStatus.PENDING.value,
    )
    validation_payload: Mapped[dict | None] = mapped_column(JSON)
    submission_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=OrderRequestSubmissionStatus.PENDING_SUBMIT.value,
    )
    submission_payload: Mapped[dict | None] = mapped_column(MutableDict.as_mutable(JSON))
    submission_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_submission_error: Mapped[str | None] = mapped_column(Text)
    submitted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class BrokerOrder(Base, TimestampMixin):
    __tablename__ = 'broker_orders'
    __table_args__ = (
        UniqueConstraint(
            'broker_name',
            'account_reference',
            'client_order_id',
            name='uq_broker_orders_broker_account_client_order_id',
        ),
        UniqueConstraint(
            'broker_name',
            'account_reference',
            'broker_order_id',
            name='uq_broker_orders_broker_account_broker_order_id',
        ),
        Index(
            'ix_broker_orders_account_status_updated',
            'account_reference',
            'current_status',
            'updated_at',
        ),
        Index(
            'ix_broker_orders_symbol_status_updated',
            'symbol',
            'current_status',
            'updated_at',
        ),
        Index('ix_broker_orders_account_updated', 'account_reference', 'updated_at'),
        Index('ix_broker_orders_last_broker_update_at', 'last_broker_update_at'),
        Index('ix_broker_orders_last_reconciled_at', 'last_reconciled_at'),
        Index(
            'ix_broker_orders_account_reconcile_status',
            'account_reference',
            'last_reconcile_status',
            'last_reconciled_at',
        ),
        Index('ix_broker_orders_order_request_id', 'order_request_id'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    order_request_id: Mapped[int | None] = mapped_column(
        ForeignKey('order_requests.id', ondelete='SET NULL'),
        nullable=True,
    )
    broker_name: Mapped[str] = mapped_column(String(32), nullable=False, default='kis')
    broker_order_id: Mapped[str | None] = mapped_column(String(128))
    client_order_id: Mapped[str] = mapped_column(String(128), nullable=False)
    account_reference: Mapped[str] = mapped_column(String(128), nullable=False)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False)
    side: Mapped[str] = mapped_column(String(16), nullable=False)
    order_type: Mapped[str] = mapped_column(String(32), nullable=False)
    requested_quantity: Mapped[float] = mapped_column(Numeric(20, 8), nullable=False)
    requested_price: Mapped[float | None] = mapped_column(Numeric(20, 8))
    accepted_quantity: Mapped[float | None] = mapped_column(Numeric(20, 8))
    accepted_price: Mapped[float | None] = mapped_column(Numeric(20, 8))
    filled_quantity: Mapped[float] = mapped_column(Numeric(20, 8), nullable=False, default=0)
    remaining_quantity: Mapped[float | None] = mapped_column(Numeric(20, 8))
    average_fill_price: Mapped[float | None] = mapped_column(Numeric(20, 8))
    time_in_force: Mapped[str | None] = mapped_column(String(32))
    current_status: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default=BrokerOrderStatus.PENDING_SUBMIT.value,
    )
    status_reason: Mapped[str | None] = mapped_column(Text)
    first_submitted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_broker_update_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_fill_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_reconciled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_reconcile_status: Mapped[str | None] = mapped_column(String(32))
    last_reconcile_trigger: Mapped[str | None] = mapped_column(String(32))
    last_reconcile_payload: Mapped[dict | None] = mapped_column(JSON)
    raw_latest_payload: Mapped[dict | None] = mapped_column(JSON)
    snapshot_payload: Mapped[dict | None] = mapped_column(JSON)


class BrokerOrderEvent(Base):
    __tablename__ = 'broker_order_events'
    __table_args__ = (
        UniqueConstraint(
            'broker_order_row_id',
            'event_dedup_key',
            name='uq_broker_order_events_broker_order_dedup_key',
        ),
        Index(
            'ix_broker_order_events_order_timeline',
            'broker_order_row_id',
            'event_occurred_at',
            'id',
        ),
        Index(
            'ix_broker_order_events_account_recency',
            'account_reference',
            'event_occurred_at',
        ),
        Index(
            'ix_broker_order_events_symbol_recency',
            'symbol',
            'event_occurred_at',
        ),
        Index(
            'ix_broker_order_events_client_order_recency',
            'client_order_id',
            'event_occurred_at',
        ),
        Index(
            'ix_broker_order_events_broker_order_recency',
            'broker_order_id',
            'event_occurred_at',
        ),
        Index(
            'ix_broker_order_events_status_recency',
            'resulting_status',
            'event_occurred_at',
        ),
        Index('ix_broker_order_events_order_request_id', 'order_request_id'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    broker_order_row_id: Mapped[int] = mapped_column(
        ForeignKey('broker_orders.id', ondelete='CASCADE'),
        nullable=False,
    )
    order_request_id: Mapped[int | None] = mapped_column(
        ForeignKey('order_requests.id', ondelete='SET NULL'),
        nullable=True,
    )
    broker_name: Mapped[str] = mapped_column(String(32), nullable=False, default='kis')
    broker_order_id: Mapped[str | None] = mapped_column(String(128))
    client_order_id: Mapped[str] = mapped_column(String(128), nullable=False)
    account_reference: Mapped[str] = mapped_column(String(128), nullable=False)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    event_sequence: Mapped[str | None] = mapped_column(String(64))
    broker_event_id: Mapped[str | None] = mapped_column(String(128))
    resulting_status: Mapped[str | None] = mapped_column(String(32))
    event_occurred_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    quantity_delta: Mapped[float | None] = mapped_column(Numeric(20, 8))
    cumulative_filled_quantity: Mapped[float | None] = mapped_column(Numeric(20, 8))
    fill_price: Mapped[float | None] = mapped_column(Numeric(20, 8))
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    event_dedup_key: Mapped[str] = mapped_column(String(255), nullable=False)
    raw_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    normalized_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyPriceBar(Base):
    __tablename__ = 'daily_price_bars'
    __table_args__ = (
        UniqueConstraint('symbol_id', 'trade_date', name='uq_daily_price_bars_symbol_trade_date'),
        Index('ix_daily_price_bars_trade_date_symbol', 'trade_date', 'symbol_id'),
        Index(
            'ix_daily_price_bars_repair_origin_eod_run_id',
            'repair_origin_eod_run_id',
            postgresql_where=text('repair_origin_eod_run_id IS NOT NULL'),
        ),
        Index(
            'ix_daily_price_bars_symbol_trade_date_desc_cover',
            'symbol_id',
            desc('trade_date'),
            postgresql_include=[
                'open_price',
                'high_price',
                'low_price',
                'close_price',
                'volume',
                'turnover',
                'pbr',
                'per',
                'dividend_yield',
            ],
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    eod_run_id: Mapped[int | None] = mapped_column(ForeignKey('eod_collection_runs.id', ondelete='SET NULL'), index=True)
    repair_origin_eod_run_id: Mapped[int | None] = mapped_column(
        ForeignKey(
            'eod_collection_runs.id',
            name='fk_daily_price_bars_repair_origin_eod_run_id_eod_run',
            ondelete='SET NULL',
        ),
    )
    repair_origin_source: Mapped[str | None] = mapped_column(String(32))
    repair_unpaired_volume: Mapped[int | None] = mapped_column(BigInteger)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    open_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    high_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    low_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    close_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    volume: Mapped[int] = mapped_column(BigInteger, nullable=False)
    turnover: Mapped[int] = mapped_column(BigInteger, nullable=False)
    per: Mapped[float | None] = mapped_column(Numeric(18, 6))
    pbr: Mapped[float | None] = mapped_column(Numeric(18, 6))
    bps: Mapped[float | None] = mapped_column(Numeric(18, 6))
    eps: Mapped[float | None] = mapped_column(Numeric(18, 6))
    dividend_yield: Mapped[float | None] = mapped_column(Numeric(18, 6))
    dps: Mapped[float | None] = mapped_column(Numeric(18, 6))
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='kis')
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyPriceBarRepairBatch(Base):
    """Durable repair batch state retained until dependent rebuilds are verified."""

    __tablename__ = 'daily_price_bar_repair_batches'
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending', 'completed')",
            name='ck_daily_price_bar_repair_batches_status',
        ),
        CheckConstraint(
            'repaired_row_count > 0',
            name='ck_daily_price_bar_repair_batches_positive_row_count',
        ),
        Index(
            'ix_daily_price_bar_repair_batches_status_created',
            'status',
            'created_at',
        ),
    )

    repair_batch_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='pending')
    affected_symbols: Mapped[list] = mapped_column(JSON, nullable=False)
    affected_trade_dates: Mapped[list] = mapped_column(JSON, nullable=False)
    required_rebuild_trade_dates: Mapped[list] = mapped_column(JSON, nullable=False)
    required_evaluation_market_date_from: Mapped[date] = mapped_column(
        Date,
        nullable=False,
    )
    required_evaluation_market_date_to: Mapped[date] = mapped_column(
        Date,
        nullable=False,
    )
    evaluation_rebuilt_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True)
    )
    evaluation_rebuild_metadata: Mapped[dict | None] = mapped_column(JSON)
    factor_rebuild_metadata: Mapped[dict | None] = mapped_column(JSON)
    repaired_row_count: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    verification_metadata: Mapped[dict | None] = mapped_column(JSON)


class DailyPriceBarRepairAudit(Base):
    """Append-only before/after evidence for an official KIS final-bar repair."""

    __tablename__ = 'daily_price_bar_repair_audits'
    __table_args__ = (
        UniqueConstraint(
            'repair_batch_id',
            'daily_price_bar_id',
            name='uq_daily_price_bar_repair_audits_batch_bar',
        ),
        CheckConstraint(
            "provider = 'kis' AND provider_market_code = 'J' "
            "AND provider_adjusted_price = '1' "
            "AND provider_price_mode = 'original'",
            name='ck_daily_price_bar_repair_audits_kis_original',
        ),
        CheckConstraint(
            'old_open_price >= 0 AND old_high_price >= 0 '
            'AND old_low_price >= 0 AND old_close_price >= 0 '
            'AND old_volume >= 0 AND old_turnover >= 0 '
            'AND new_open_price >= 0 AND new_high_price >= 0 '
            'AND new_low_price >= 0 AND new_close_price >= 0 '
            'AND new_volume >= 0 AND new_turnover >= 0',
            name='ck_daily_price_bar_repair_audits_nonnegative',
        ),
        CheckConstraint(
            '(old_open_price, old_high_price, old_low_price, old_close_price, '
            'old_volume, old_turnover) <> '
            '(new_open_price, new_high_price, new_low_price, new_close_price, '
            'new_volume, new_turnover)',
            name='ck_daily_price_bar_repair_audits_changed',
        ),
        Index(
            'ix_daily_price_bar_repair_audits_trade_symbol',
            'trade_date',
            'symbol',
        ),
        Index(
            'ix_daily_price_bar_repair_audits_bar_repaired',
            'daily_price_bar_id',
            'repaired_at',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    daily_price_bar_id: Mapped[int] = mapped_column(
        ForeignKey('daily_price_bars.id', ondelete='RESTRICT'),
        nullable=False,
    )
    repair_batch_id: Mapped[str] = mapped_column(
        ForeignKey(
            'daily_price_bar_repair_batches.repair_batch_id',
            ondelete='RESTRICT',
        ),
        nullable=False,
    )
    symbol: Mapped[str] = mapped_column(String(32), nullable=False)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False)
    provider: Mapped[str] = mapped_column(String(32), nullable=False, default='kis')
    provider_market_code: Mapped[str] = mapped_column(String(8), nullable=False, default='J')
    provider_adjusted_price: Mapped[str] = mapped_column(String(8), nullable=False, default='1')
    provider_price_mode: Mapped[str] = mapped_column(String(16), nullable=False, default='original')
    old_open_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    old_high_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    old_low_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    old_close_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    old_volume: Mapped[int] = mapped_column(BigInteger, nullable=False)
    old_turnover: Mapped[int] = mapped_column(BigInteger, nullable=False)
    new_open_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    new_high_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    new_low_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    new_close_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    new_volume: Mapped[int] = mapped_column(BigInteger, nullable=False)
    new_turnover: Mapped[int] = mapped_column(BigInteger, nullable=False)
    original_source: Mapped[str] = mapped_column(String(32), nullable=False)
    original_captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    original_eod_run_id: Mapped[int | None] = mapped_column(Integer)
    root_source: Mapped[str | None] = mapped_column(String(32))
    root_eod_run_id: Mapped[int | None] = mapped_column(Integer)
    repaired_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )


class USMarketDataCollectionRun(Base, TimestampMixin):
    __tablename__ = 'us_market_data_collection_runs'
    __table_args__ = (
        Index('ix_us_market_data_runs_date_status', 'market_date', 'status'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='running', index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='kis')
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    universe_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    price_history_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    price_eligible_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    fundamental_eligible_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    summary_payload: Mapped[dict] = mapped_column(MutableDict.as_mutable(JSON), nullable=False, default=dict)


class USEquityPriceBar(Base):
    __tablename__ = 'us_equity_price_bars'
    __table_args__ = (
        UniqueConstraint('symbol_id', 'trade_date', 'source', name='uq_us_equity_price_bars_symbol_date_source'),
        Index('ix_us_equity_price_bars_date_symbol', 'trade_date', 'symbol_id'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    collection_run_id: Mapped[int | None] = mapped_column(
        ForeignKey('us_market_data_collection_runs.id', ondelete='SET NULL'),
        index=True,
    )
    trade_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    open_price: Mapped[Decimal] = mapped_column(Numeric(20, 6), nullable=False)
    high_price: Mapped[Decimal] = mapped_column(Numeric(20, 6), nullable=False)
    low_price: Mapped[Decimal] = mapped_column(Numeric(20, 6), nullable=False)
    close_price: Mapped[Decimal] = mapped_column(Numeric(20, 6), nullable=False)
    volume: Mapped[int] = mapped_column(BigInteger, nullable=False)
    turnover_usd: Mapped[Decimal] = mapped_column(Numeric(24, 6), nullable=False)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='kis')
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class USEquityFundamentalSnapshot(Base, TimestampMixin):
    __tablename__ = 'us_equity_fundamental_snapshots'
    __table_args__ = (
        UniqueConstraint('symbol_id', 'accession_number', name='uq_us_fundamentals_symbol_accession'),
        Index('ix_us_fundamentals_filed_symbol', 'filed_date', 'symbol_id'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    cik: Mapped[str] = mapped_column(String(10), nullable=False, index=True)
    accession_number: Mapped[str] = mapped_column(String(32), nullable=False)
    form: Mapped[str] = mapped_column(String(16), nullable=False)
    filed_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    period_end_date: Mapped[date | None] = mapped_column(Date)
    fiscal_year: Mapped[int | None] = mapped_column(Integer)
    fiscal_period: Mapped[str | None] = mapped_column(String(16))
    revenue_usd: Mapped[Decimal | None] = mapped_column(Numeric(28, 6))
    operating_cash_flow_usd: Mapped[Decimal | None] = mapped_column(Numeric(28, 6))
    net_income_usd: Mapped[Decimal | None] = mapped_column(Numeric(28, 6))
    assets_usd: Mapped[Decimal | None] = mapped_column(Numeric(28, 6))
    liabilities_usd: Mapped[Decimal | None] = mapped_column(Numeric(28, 6))
    equity_usd: Mapped[Decimal | None] = mapped_column(Numeric(28, 6))
    shares_outstanding: Mapped[Decimal | None] = mapped_column(Numeric(28, 6))
    source_payload: Mapped[dict] = mapped_column(MutableDict.as_mutable(JSON), nullable=False, default=dict)


class USEquityScreeningSnapshot(Base, TimestampMixin):
    __tablename__ = 'us_equity_screening_snapshots'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id', 'market_date', 'stage',
            name='uq_us_equity_screening_symbol_date_stage',
        ),
        Index('ix_us_screening_date_eligible_rank', 'market_date', 'eligible_for_agent', 'rank'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    collection_run_id: Mapped[int | None] = mapped_column(
        ForeignKey('us_market_data_collection_runs.id', ondelete='SET NULL'),
        index=True,
    )
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    stage: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    eligible_for_agent: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    rank: Mapped[int | None] = mapped_column(Integer)
    composite_score: Mapped[Decimal | None] = mapped_column(Numeric(12, 6))
    metrics_payload: Mapped[dict] = mapped_column(MutableDict.as_mutable(JSON), nullable=False, default=dict)
    decision_payload: Mapped[dict] = mapped_column(MutableDict.as_mutable(JSON), nullable=False, default=dict)


class USAgentFeedback(Base, TimestampMixin):
    __tablename__ = 'us_agent_feedback'
    __table_args__ = (
        UniqueConstraint(
            'run_id', 'market_date', 'symbol_id', 'agent_name',
            name='uq_us_agent_feedback_run_date_symbol_agent',
        ),
        Index('ix_us_agent_feedback_date_agent', 'market_date', 'agent_name'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    agent_name: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    run_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='completed', index=True)
    context_payload: Mapped[dict] = mapped_column(MutableDict.as_mutable(JSON), nullable=False, default=dict)
    response_payload: Mapped[dict] = mapped_column(MutableDict.as_mutable(JSON), nullable=False, default=dict)
    normalized_feedback_payload: Mapped[dict] = mapped_column(MutableDict.as_mutable(JSON), nullable=False, default=dict)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class USEquityPipelineRun(Base, TimestampMixin):
    __tablename__ = 'us_equity_pipeline_runs'
    __table_args__ = (
        UniqueConstraint('market_date', 'pipeline_version', name='uq_us_equity_pipeline_date_version'),
        Index('ix_us_equity_pipeline_status_heartbeat', 'status', 'heartbeat_at'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    pipeline_version: Mapped[str] = mapped_column(String(32), nullable=False)
    run_id: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    heartbeat_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    stages_payload: Mapped[dict] = mapped_column(MutableDict.as_mutable(JSON), nullable=False, default=dict)
    last_error: Mapped[str | None] = mapped_column(Text)


class DailyPriceContext(Base, TimestampMixin):
    __tablename__ = 'daily_price_contexts'
    __table_args__ = (UniqueConstraint('symbol_id', 'market_date', name='uq_daily_price_contexts_symbol_market_date'),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    eod_run_id: Mapped[int | None] = mapped_column(ForeignKey('eod_collection_runs.id', ondelete='SET NULL'), index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='pykrx')
    context_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyTechnicalSnapshot(Base, TimestampMixin):
    __tablename__ = 'daily_technical_snapshots'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id',
            'market_date',
            name='uq_daily_technical_snapshots_symbol_market_date',
        ),
        Index(
            'ix_daily_technical_snapshots_eod_run_captured_id',
            'eod_run_id',
            desc('captured_at'),
            'id',
        ),
        Index(
            'ix_daily_technical_snapshots_eod_run_symbol_captured',
            'eod_run_id',
            'symbol_id',
            'captured_at',
        ),
        Index(
            'ix_daily_technical_snapshots_market_symbol',
            'market_date',
            'symbol_id',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    eod_run_id: Mapped[int | None] = mapped_column(ForeignKey('eod_collection_runs.id', ondelete='SET NULL'), index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='pykrx')
    close_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    volume: Mapped[int] = mapped_column(BigInteger, nullable=False)
    trend_state: Mapped[str] = mapped_column(String(32), nullable=False, default='insufficient_history', index=True)
    ma_alignment: Mapped[str] = mapped_column(String(32), nullable=False, default='insufficient_history', index=True)
    breakout_20d: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    breakdown_20d: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    return_5d: Mapped[float | None] = mapped_column(Numeric(12, 4))
    return_20d: Mapped[float | None] = mapped_column(Numeric(12, 4))
    volume_ratio_20d: Mapped[float | None] = mapped_column(Numeric(12, 4))
    atr_14: Mapped[float | None] = mapped_column(Numeric(14, 4))
    atr_pct_14: Mapped[float | None] = mapped_column(Numeric(12, 4))
    signal_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)



class DailyActionSummary(Base, TimestampMixin):
    __tablename__ = 'daily_action_summaries'
    __table_args__ = (UniqueConstraint('symbol_id', 'market_date', name='uq_daily_action_summaries_symbol_market_date'),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    technical_snapshot_id: Mapped[int | None] = mapped_column(
        ForeignKey('daily_technical_snapshots.id', ondelete='SET NULL'),
        index=True,
    )
    eod_run_id: Mapped[int | None] = mapped_column(ForeignKey('eod_collection_runs.id', ondelete='SET NULL'), index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='pykrx')
    action_label: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    bias_direction: Mapped[str] = mapped_column(String(16), nullable=False, default='neutral', index=True)
    signal_score: Mapped[int] = mapped_column(Integer, nullable=False, default=0, index=True)
    confidence_tier: Mapped[str] = mapped_column(String(16), nullable=False, default='low', index=True)
    risk_tier: Mapped[str] = mapped_column(String(16), nullable=False, default='medium', index=True)
    trigger_price: Mapped[float | None] = mapped_column(Numeric(14, 4))
    invalidation_price: Mapped[float | None] = mapped_column(Numeric(14, 4))
    support_price: Mapped[float | None] = mapped_column(Numeric(14, 4))
    resistance_price: Mapped[float | None] = mapped_column(Numeric(14, 4))
    reasons: Mapped[list] = mapped_column(JSON, nullable=False)
    summary_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyTrendingRank(Base, TimestampMixin):
    __tablename__ = 'daily_trending_ranks'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id',
            'market_date',
            'period',
            name='uq_daily_trending_ranks_symbol_market_date_period',
        ),
        Index('ix_daily_trending_ranks_market_period_absolute', 'market_date', 'period', 'absolute_rank'),
        Index('ix_daily_trending_ranks_market_period_up', 'market_date', 'period', 'up_rank'),
        Index('ix_daily_trending_ranks_market_period_down', 'market_date', 'period', 'down_rank'),
        Index('ix_daily_trending_ranks_eod_run_captured', 'eod_run_id', 'captured_at'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    eod_run_id: Mapped[int | None] = mapped_column(ForeignKey('eod_collection_runs.id', ondelete='SET NULL'), index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    period: Mapped[str] = mapped_column(String(8), nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='pykrx')
    metric_name: Mapped[str] = mapped_column(String(64), nullable=False)
    metric_value: Mapped[float] = mapped_column(Numeric(14, 4), nullable=False)
    trend_direction: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    absolute_rank: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    up_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    down_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    price_payload: Mapped[dict | None] = mapped_column(JSON)
    technical_payload: Mapped[dict | None] = mapped_column(JSON)
    action_summary_payload: Mapped[dict | None] = mapped_column(JSON)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailySignalFeature(Base, TimestampMixin):
    __tablename__ = 'daily_signal_features'
    __table_args__ = (
        UniqueConstraint('symbol_id', 'market_date', name='uq_daily_signal_features_symbol_market_date'),
        Index(
            'ix_daily_signal_features_symbol_recent',
            'symbol_id',
            'market_date',
            'captured_at',
            'id',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='kis_ranking')
    signal_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, index=True)
    volume_power_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    volume_power: Mapped[float | None] = mapped_column(Numeric(12, 4))
    overtime_volume_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    overtime_volume: Mapped[int | None] = mapped_column(BigInteger)
    overtime_fluctuation_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    overtime_fluctuation_rate: Mapped[float | None] = mapped_column(Numeric(12, 4))
    feature_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyMarketRiskSnapshot(Base, TimestampMixin):
    __tablename__ = 'daily_market_risk_snapshots'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id',
            'market_date',
            name='uq_daily_market_risk_snapshots_symbol_market_date',
        ),
        Index('ix_daily_market_risk_snapshots_market_warning', 'market_date', 'market_warning_code'),
        Index('ix_daily_market_risk_snapshots_market_halted', 'market_date', 'is_trade_halted'),
        Index('ix_daily_market_risk_snapshots_market_management', 'market_date', 'is_management_item'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    eod_run_id: Mapped[int | None] = mapped_column(ForeignKey('eod_collection_runs.id', ondelete='SET NULL'), index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='kis_quote2_snapshot_v1')
    market_code: Mapped[str] = mapped_column(String(8), nullable=False, default='J')
    source_endpoint: Mapped[str] = mapped_column(String(64), nullable=False, default='inquire-price-2')
    market_warning_code: Mapped[str | None] = mapped_column(String(8))
    market_warning_name: Mapped[str | None] = mapped_column(String(64))
    is_management_item: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_investment_caution: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_short_overheated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    short_overheat_class_code: Mapped[str | None] = mapped_column(String(8))
    is_short_sale_overheated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    vi_class_code: Mapped[str | None] = mapped_column(String(8))
    is_vi_triggered: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_dishonest_disclosure: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_trade_halted: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    snapshot_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyMarketRiskFilterResult(Base, TimestampMixin):
    __tablename__ = 'daily_market_risk_filter_results'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id',
            'market_date',
            name='uq_daily_market_risk_filter_results_symbol_market_date',
        ),
        Index('ix_daily_market_risk_filter_results_market_passed', 'market_date', 'passed_filter'),
        Index('ix_daily_market_risk_filter_results_market_watchlist', 'market_date', 'watchlist_flagged'),
        Index('ix_daily_market_risk_filter_results_market_state', 'market_date', 'risk_state'),
        Index('ix_daily_market_risk_filter_results_market_symbol', 'market_date', 'symbol_id'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    eod_run_id: Mapped[int | None] = mapped_column(ForeignKey('eod_collection_runs.id', ondelete='SET NULL'), index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='kis_market_risk_v1')
    risk_state: Mapped[str] = mapped_column(String(16), nullable=False, default='pass', index=True)
    passed_filter: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    watchlist_flagged: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    market_warning_code: Mapped[str | None] = mapped_column(String(8))
    market_warning_name: Mapped[str | None] = mapped_column(String(64))
    is_management_item: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_investment_caution: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_short_overheated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    short_overheat_class_code: Mapped[str | None] = mapped_column(String(8))
    is_short_sale_overheated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    vi_class_code: Mapped[str | None] = mapped_column(String(8))
    is_vi_triggered: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_dishonest_disclosure: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_trade_halted: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    filter_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyPiotroskiFilterResult(Base, TimestampMixin):
    __tablename__ = 'daily_piotroski_filter_results'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id',
            'market_date',
            name='uq_daily_piotroski_filter_results_symbol_market_date',
        ),
        Index('ix_daily_piotroski_filter_results_market_passed', 'market_date', 'passed_filter'),
        Index('ix_daily_piotroski_filter_results_market_pbr_rank', 'market_date', 'pbr_percentile_rank'),
        Index('ix_daily_piotroski_filter_results_market_score', 'market_date', 'piotroski_score'),
        Index('ix_daily_piotroski_filter_results_market_date_cover', 'market_date', 'id'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='strategy_piotroski_v1')
    pbr: Mapped[float | None] = mapped_column(Numeric(18, 6))
    valuation_available: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    valuation_source_status: Mapped[str | None] = mapped_column(String(32))
    pbr_percentile_rank: Mapped[float | None] = mapped_column(Numeric(12, 6))
    is_low_pbr: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    has_profitability_issue: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    has_capital_impairment: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    has_audit_issue: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    piotroski_score: Mapped[int | None] = mapped_column(Integer)
    passes_piotroski_score: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    momentum_percentile_rank: Mapped[float | None] = mapped_column(Numeric(12, 6))
    is_bottom_momentum: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    passed_filter: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    filter_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyLowRiskFactorResult(Base, TimestampMixin):
    __tablename__ = 'daily_low_risk_factor_results'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id',
            'market_date',
            name='uq_daily_low_risk_factor_results_symbol_market_date',
        ),
        Index('ix_daily_low_risk_factor_results_market_eligible', 'market_date', 'is_low_risk_eligible'),
        Index('ix_daily_low_risk_factor_results_market_score', 'market_date', 'low_risk_score'),
        Index('ix_daily_low_risk_factor_results_symbol_recent', 'symbol_id', 'market_date', 'captured_at', 'id'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='low_risk_v1')
    volatility_60d: Mapped[float | None] = mapped_column(Numeric(12, 6))
    volatility_120d: Mapped[float | None] = mapped_column(Numeric(12, 6))
    max_drawdown_120d: Mapped[float | None] = mapped_column(Numeric(12, 6))
    avg_trading_value_20d: Mapped[float | None] = mapped_column(Numeric(24, 4))
    volatility_60d_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    volatility_120d_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    max_drawdown_120d_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    liquidity_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    volatility_60d_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    volatility_120d_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    max_drawdown_120d_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    liquidity_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    passes_liquidity_floor: Mapped[bool | None] = mapped_column(Boolean)
    low_risk_score: Mapped[float | None] = mapped_column(Numeric(12, 6))
    low_risk_classification: Mapped[str] = mapped_column(String(32), nullable=False, default='insufficient_history', index=True)
    is_low_risk_eligible: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    history_days_available: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    factor_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyBetaFactorResult(Base, TimestampMixin):
    __tablename__ = 'daily_beta_factor_results'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id',
            'market_date',
            name='uq_daily_beta_factor_results_symbol_market_date',
        ),
        Index('ix_daily_beta_factor_results_market_eligible', 'market_date', 'is_low_beta_eligible'),
        Index('ix_daily_beta_factor_results_market_score', 'market_date', 'low_beta_score'),
        Index('ix_daily_beta_factor_results_symbol_recent', 'symbol_id', 'market_date', 'captured_at', 'id'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='beta_v1')
    benchmark_id: Mapped[str] = mapped_column(String(32), nullable=False, default='KRX_EQW')
    benchmark_market: Mapped[str] = mapped_column(String(32), nullable=False, default='KRX')
    beta_60d: Mapped[float | None] = mapped_column(Numeric(12, 6))
    beta_120d: Mapped[float | None] = mapped_column(Numeric(12, 6))
    beta_60d_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    beta_120d_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    beta_60d_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    beta_120d_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    low_beta_score: Mapped[float | None] = mapped_column(Numeric(12, 6))
    low_beta_classification: Mapped[str] = mapped_column(
        String(32),
        nullable=False,
        default='insufficient_history',
        index=True,
    )
    is_low_beta_eligible: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    history_days_available: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    factor_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyValueFactorResult(Base, TimestampMixin):
    __tablename__ = 'daily_value_factor_results'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id',
            'market_date',
            name='uq_daily_value_factor_results_symbol_market_date',
        ),
        Index('ix_daily_value_factor_results_market_rank', 'market_date', 'value_rank'),
        Index('ix_daily_value_factor_results_market_score', 'market_date', 'value_score'),
        Index('ix_daily_value_factor_results_market_status', 'market_date', 'value_status'),
        Index('ix_daily_value_factor_results_symbol_recent', 'symbol_id', 'market_date', 'captured_at', 'id'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='value_factor_v1')
    per: Mapped[float | None] = mapped_column(Numeric(18, 6))
    pbr: Mapped[float | None] = mapped_column(Numeric(18, 6))
    dividend_yield: Mapped[float | None] = mapped_column(Numeric(18, 6))
    per_status: Mapped[str] = mapped_column(String(32), nullable=False, default='missing', index=True)
    per_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    pbr_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    dividend_yield_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    per_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    pbr_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    dividend_yield_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    value_score: Mapped[float | None] = mapped_column(Numeric(12, 6))
    value_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    value_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    value_status: Mapped[str] = mapped_column(String(32), nullable=False, default='missing_metric')
    factor_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyAdvancedValueFactorResult(Base, TimestampMixin):
    __tablename__ = 'daily_advanced_value_factor_results'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id',
            'market_date',
            name='uq_daily_advanced_value_factor_results_symbol_market_date',
        ),
        Index('ix_daily_advanced_value_factor_results_market_rank', 'market_date', 'advanced_value_rank'),
        Index('ix_daily_advanced_value_factor_results_market_score', 'market_date', 'advanced_value_score'),
        Index(
            'ix_daily_advanced_value_factor_results_market_eligible',
            'market_date',
            'is_advanced_value_eligible',
        ),
        Index(
            'ix_daily_advanced_value_factor_results_market_classification',
            'market_date',
            'advanced_value_classification',
        ),
        Index(
            'ix_daily_advanced_value_factor_results_symbol_recent',
            'symbol_id',
            'market_date',
            'captured_at',
            'id',
        ),
        Index(
            'ix_daily_advanced_value_factor_results_fcf_yield_valid__ba82',
            'fcf_yield_valid_for_scoring',
        ),
        Index(
            'ix_daily_advanced_value_factor_results_ev_to_ebitda_val_13f1',
            'ev_to_ebitda_valid_for_scoring',
        ),
        Index(
            'ix_daily_advanced_value_factor_results_advanced_value_c_0a02',
            'advanced_value_classification',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='advanced_value_v1')
    market_cap_proxy: Mapped[float | None] = mapped_column(Numeric(24, 4))
    enterprise_value: Mapped[float | None] = mapped_column(Numeric(24, 4))
    ebitda: Mapped[float | None] = mapped_column(Numeric(24, 4))
    free_cash_flow: Mapped[float | None] = mapped_column(Numeric(24, 4))
    fcf_yield: Mapped[float | None] = mapped_column(Numeric(18, 6))
    ev_to_ebitda: Mapped[float | None] = mapped_column(Numeric(18, 6))
    fcf_yield_status: Mapped[str] = mapped_column(String(48), nullable=False, default='missing_metric', index=True)
    ev_to_ebitda_status: Mapped[str] = mapped_column(
        String(48),
        nullable=False,
        default='missing_metric',
        index=True,
    )
    fcf_yield_valid_for_scoring: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    ev_to_ebitda_valid_for_scoring: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    fcf_yield_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    ev_to_ebitda_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    fcf_yield_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    ev_to_ebitda_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    advanced_value_score: Mapped[float | None] = mapped_column(Numeric(12, 6))
    advanced_value_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    advanced_value_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    advanced_value_components_used: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    advanced_value_classification: Mapped[str] = mapped_column(
        String(48),
        nullable=False,
        default='insufficient_components',
    )
    is_advanced_value_eligible: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    factor_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyUnifiedValueFactorResult(Base, TimestampMixin):
    __tablename__ = 'daily_unified_value_factor_results'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id',
            'market_date',
            name='uq_daily_unified_value_factor_results_symbol_market_date',
        ),
        Index('ix_daily_unified_value_factor_results_market_rank', 'market_date', 'unified_value_rank'),
        Index('ix_daily_unified_value_factor_results_market_score', 'market_date', 'unified_value_score'),
        Index('ix_daily_unified_value_factor_results_market_status', 'market_date', 'unified_value_status'),
        Index(
            'ix_daily_unified_value_factor_results_symbol_recent',
            'symbol_id',
            'market_date',
            'captured_at',
            'id',
        ),
        Index('ix_daily_unified_value_factor_results_dividend_yield_rank', 'dividend_yield_rank'),
        Index('ix_daily_unified_value_factor_results_ev_to_ebitda_rank', 'ev_to_ebitda_rank'),
        Index('ix_daily_unified_value_factor_results_fcf_yield_rank', 'fcf_yield_rank'),
        Index('ix_daily_unified_value_factor_results_pbr_rank', 'pbr_rank'),
        Index('ix_daily_unified_value_factor_results_per_rank', 'per_rank'),
        Index('ix_daily_unified_value_factor_results_unified_value_rank', 'unified_value_rank'),
        Index('ix_daily_unified_value_factor_results_unified_value_status', 'unified_value_status'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='unified_value_v1')
    per: Mapped[float | None] = mapped_column(Numeric(18, 6))
    pbr: Mapped[float | None] = mapped_column(Numeric(18, 6))
    dividend_yield: Mapped[float | None] = mapped_column(Numeric(18, 6))
    fcf_yield: Mapped[float | None] = mapped_column(Numeric(18, 6))
    ev_to_ebitda: Mapped[float | None] = mapped_column(Numeric(18, 6))
    per_status: Mapped[str] = mapped_column(String(48), nullable=False, default='missing', index=True)
    pbr_status: Mapped[str] = mapped_column(String(48), nullable=False, default='missing', index=True)
    dividend_yield_status: Mapped[str] = mapped_column(String(48), nullable=False, default='missing', index=True)
    fcf_yield_status: Mapped[str] = mapped_column(String(48), nullable=False, default='missing_metric', index=True)
    ev_to_ebitda_status: Mapped[str] = mapped_column(String(48), nullable=False, default='missing_metric', index=True)
    per_rank: Mapped[int | None] = mapped_column(Integer)
    pbr_rank: Mapped[int | None] = mapped_column(Integer)
    dividend_yield_rank: Mapped[int | None] = mapped_column(Integer)
    fcf_yield_rank: Mapped[int | None] = mapped_column(Integer)
    ev_to_ebitda_rank: Mapped[int | None] = mapped_column(Integer)
    per_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    pbr_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    dividend_yield_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    fcf_yield_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    ev_to_ebitda_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    unified_value_score: Mapped[float | None] = mapped_column(Numeric(12, 6))
    unified_value_rank: Mapped[int | None] = mapped_column(Integer)
    unified_value_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    components_used: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    unified_value_status: Mapped[str] = mapped_column(
        String(48),
        nullable=False,
        default='insufficient_components',
    )
    factor_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyQualityFactorResult(Base, TimestampMixin):
    __tablename__ = 'daily_quality_factor_results'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id',
            'market_date',
            name='uq_daily_quality_factor_results_symbol_market_date',
        ),
        Index('ix_daily_quality_factor_results_market_rank', 'market_date', 'quality_rank'),
        Index('ix_daily_quality_factor_results_market_score', 'market_date', 'quality_score'),
        Index('ix_daily_quality_factor_results_market_status', 'market_date', 'quality_status'),
        Index('ix_daily_quality_factor_results_symbol_recent', 'symbol_id', 'market_date', 'captured_at', 'id'),
        Index('ix_daily_quality_factor_results_accruals_ratio_rank', 'accruals_ratio_rank'),
        Index('ix_daily_quality_factor_results_debt_ratio_rank', 'debt_ratio_rank'),
        Index(
            'ix_daily_quality_factor_results_gross_profit_to_assets_rank',
            'gross_profit_to_assets_rank',
        ),
        Index(
            'ix_daily_quality_factor_results_operating_cash_flow_to__24ef',
            'operating_cash_flow_to_net_income_rank',
        ),
        Index('ix_daily_quality_factor_results_roa_rank', 'roa_rank'),
        Index('ix_daily_quality_factor_results_roe_rank', 'roe_rank'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='quality_v1')
    roe: Mapped[float | None] = mapped_column(Numeric(18, 6))
    roa: Mapped[float | None] = mapped_column(Numeric(18, 6))
    gross_profit_to_assets: Mapped[float | None] = mapped_column(Numeric(18, 6))
    operating_cash_flow_to_net_income: Mapped[float | None] = mapped_column(Numeric(18, 6))
    debt_ratio: Mapped[float | None] = mapped_column(Numeric(18, 6))
    accruals_ratio: Mapped[float | None] = mapped_column(Numeric(18, 6))
    roe_status: Mapped[str] = mapped_column(String(48), nullable=False, default='missing_metric')
    roa_status: Mapped[str] = mapped_column(String(48), nullable=False, default='missing_metric')
    gross_profit_to_assets_status: Mapped[str] = mapped_column(String(48), nullable=False, default='missing_metric')
    operating_cash_flow_to_net_income_status: Mapped[str] = mapped_column(
        String(48),
        nullable=False,
        default='missing_metric',
    )
    debt_ratio_status: Mapped[str] = mapped_column(String(48), nullable=False, default='missing_metric')
    accruals_ratio_status: Mapped[str] = mapped_column(String(48), nullable=False, default='missing_metric')
    roe_rank: Mapped[int | None] = mapped_column(Integer)
    roa_rank: Mapped[int | None] = mapped_column(Integer)
    gross_profit_to_assets_rank: Mapped[int | None] = mapped_column(Integer)
    operating_cash_flow_to_net_income_rank: Mapped[int | None] = mapped_column(Integer)
    debt_ratio_rank: Mapped[int | None] = mapped_column(Integer)
    accruals_ratio_rank: Mapped[int | None] = mapped_column(Integer)
    roe_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    roa_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    gross_profit_to_assets_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    operating_cash_flow_to_net_income_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    debt_ratio_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    accruals_ratio_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    quality_score: Mapped[float | None] = mapped_column(Numeric(12, 6))
    quality_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    quality_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    components_possible: Mapped[int] = mapped_column(Integer, nullable=False, default=6)
    components_used: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    is_quality_score_complete: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    quality_status: Mapped[str] = mapped_column(
        String(48),
        nullable=False,
        default='insufficient_components',
        index=True,
    )
    factor_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyCompositeFactorResult(Base, TimestampMixin):
    __tablename__ = 'daily_composite_factor_results'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id',
            'market_date',
            name='uq_daily_composite_factor_results_symbol_market_date',
        ),
        Index('ix_daily_composite_factor_results_market_rank', 'market_date', 'composite_rank'),
        Index('ix_daily_composite_factor_results_market_score', 'market_date', 'composite_score'),
        Index('ix_daily_composite_factor_results_market_eligible', 'market_date', 'is_composite_eligible'),
        Index(
            'ix_daily_composite_factor_results_market_classification',
            'market_date',
            'composite_classification',
        ),
        Index('ix_daily_composite_factor_results_symbol_recent', 'symbol_id', 'market_date', 'captured_at', 'id'),
        Index(
            'ix_daily_composite_factor_results_composite_classification',
            'composite_classification',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='composite_v1')
    momentum_input: Mapped[float | None] = mapped_column(Numeric(12, 6))
    value_input: Mapped[float | None] = mapped_column(Numeric(12, 6))
    advanced_value_input: Mapped[float | None] = mapped_column(Numeric(12, 6))
    low_risk_input: Mapped[float | None] = mapped_column(Numeric(12, 6))
    low_beta_input: Mapped[float | None] = mapped_column(Numeric(12, 6))
    momentum_contribution: Mapped[float | None] = mapped_column(Numeric(12, 6))
    value_contribution: Mapped[float | None] = mapped_column(Numeric(12, 6))
    advanced_value_contribution: Mapped[float | None] = mapped_column(Numeric(12, 6))
    low_risk_contribution: Mapped[float | None] = mapped_column(Numeric(12, 6))
    low_beta_contribution: Mapped[float | None] = mapped_column(Numeric(12, 6))
    valid_factor_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    available_base_weight: Mapped[float] = mapped_column(Numeric(12, 6), nullable=False, default=0.0)
    has_required_inputs: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_hard_excluded: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    composite_score: Mapped[float | None] = mapped_column(Numeric(12, 6))
    composite_rank: Mapped[int | None] = mapped_column(Integer, index=True)
    composite_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    composite_classification: Mapped[str] = mapped_column(
        String(48),
        nullable=False,
        default='insufficient_inputs',
    )
    is_composite_eligible: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    factor_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyMomentumFactorResult(Base, TimestampMixin):
    __tablename__ = 'daily_momentum_factor_results'
    __table_args__ = (
        UniqueConstraint(
            'symbol_id',
            'market_date',
            name='uq_daily_momentum_factor_results_symbol_market_date',
        ),
        Index('ix_daily_momentum_factor_results_market_rank', 'market_date', 'momentum_rank'),
        Index('ix_daily_momentum_factor_results_market_percentile', 'market_date', 'momentum_percentile'),
        Index(
            'ix_daily_momentum_factor_results_market_top_percentile',
            'market_date',
            'passes_momentum_top_percentile',
        ),
        Index('ix_daily_momentum_factor_results_market_eligible', 'market_date', 'is_momentum_eligible'),
        Index('ix_daily_momentum_factor_results_symbol_recent', 'symbol_id', 'market_date', 'captured_at', 'id'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'), nullable=False, index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='daily_price_bars')
    close_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    ma_60: Mapped[float | None] = mapped_column(Numeric(18, 6))
    ma_120: Mapped[float | None] = mapped_column(Numeric(18, 6))
    momentum_12_1: Mapped[float | None] = mapped_column(Numeric(18, 6))
    return_5d: Mapped[float | None] = mapped_column(Numeric(18, 6))
    has_sufficient_history: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_price_above_ma120: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_ma60_above_ma120: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_recent_overheated: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    momentum_rank: Mapped[int | None] = mapped_column(Integer)
    momentum_percentile: Mapped[float | None] = mapped_column(Numeric(12, 6))
    momentum_percentile_threshold: Mapped[float] = mapped_column(Numeric(12, 6), nullable=False, default=0.80)
    passes_momentum_top_percentile: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_momentum_eligible: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    factor_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyMarketParticipationContext(Base, TimestampMixin):
    __tablename__ = 'daily_market_participation_contexts'
    __table_args__ = (
        UniqueConstraint(
            'market',
            'market_date',
            name='uq_daily_market_participation_contexts_market_market_date',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market: Mapped[str] = mapped_column(String(32), nullable=False, default='KRX', index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='kis_ranking')
    context_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DailyPykrxEnrichmentRow(Base, TimestampMixin):
    __tablename__ = 'daily_pykrx_enrichment_rows'
    __table_args__ = (
        UniqueConstraint(
            'market_date',
            'category',
            'scope_type',
            'scope_key',
            'source',
            name='uq_daily_pykrx_enrichment_rows_scope',
        ),
        Index('ix_daily_pykrx_enrichment_rows_market_category', 'market_date', 'category'),
        Index('ix_daily_pykrx_enrichment_rows_symbol_market_category', 'symbol_id', 'market_date', 'category'),
        Index('ix_daily_pykrx_enrichment_rows_category', 'category'),
        Index('ix_daily_pykrx_enrichment_rows_market', 'market'),
        Index('ix_daily_pykrx_enrichment_rows_market_date', 'market_date'),
        Index('ix_daily_pykrx_enrichment_rows_scope_key', 'scope_key'),
        Index('ix_daily_pykrx_enrichment_rows_scope_type', 'scope_type'),
        Index('ix_daily_pykrx_enrichment_rows_source', 'source'),
        Index('ix_daily_pykrx_enrichment_rows_symbol_id', 'symbol_id'),
        Index(
            'ix_pykrx_enrichment_market_category_order',
            'market_date',
            'category',
            'market',
            'scope_type',
            'scope_key',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol_id: Mapped[int | None] = mapped_column(ForeignKey('symbols.id', ondelete='CASCADE'))
    market_date: Mapped[date] = mapped_column(Date, nullable=False)
    market: Mapped[str] = mapped_column(String(32), nullable=False, default='KRX')
    category: Mapped[str] = mapped_column(String(64), nullable=False)
    scope_type: Mapped[str] = mapped_column(String(32), nullable=False)
    scope_key: Mapped[str] = mapped_column(String(64), nullable=False)
    source: Mapped[str] = mapped_column(String(32), nullable=False, default='pykrx')
    payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class AgentContextFeedback(Base, TimestampMixin):
    __tablename__ = 'agent_context_feedback'
    __table_args__ = (
        UniqueConstraint('market_date', 'symbol', 'agent_name', name='uq_agent_context_feedback_market_symbol_agent'),
        Index(
            'ix_agent_context_feedback_market_symbol_agent_received',
            'market_date',
            'symbol',
            'agent_name',
            'received_at',
        ),
        Index(
            'ix_agent_context_feedback_symbol_agent_recent',
            'symbol',
            'agent_name',
            'market_date',
            'received_at',
            'id',
        ),
        Index(
            'ix_agent_context_feedback_market_agent_symbol_received_desc',
            'market_date',
            'agent_name',
            'symbol',
            desc('received_at'),
            desc('id'),
        ),
        Index(
            'ix_agent_context_feedback_symbol_agent_market_received',
            'symbol',
            'agent_name',
            desc('market_date'),
            desc('received_at'),
        ),
        Index(
            'ix_agent_context_feedback_symbol_market_received',
            'symbol',
            desc('market_date'),
            desc('received_at'),
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    agent_name: Mapped[str] = mapped_column(String(64), nullable=False, default='openclaw', index=True)
    agent_version: Mapped[str | None] = mapped_column(String(64))
    run_id: Mapped[str | None] = mapped_column(String(128), index=True)
    summary_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    feedback_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    normalized_feedback_payload: Mapped[dict | None] = mapped_column(JSON)
    details_payload: Mapped[dict | None] = mapped_column(JSON)
    breadth_context_payload: Mapped[dict | None] = mapped_column(JSON)
    leaders_laggards_payload: Mapped[dict | None] = mapped_column(JSON)
    price_action_payload: Mapped[dict | None] = mapped_column(JSON)
    trend_context_payload: Mapped[dict | None] = mapped_column(JSON)
    support_resistance_payload: Mapped[dict | None] = mapped_column(JSON)
    anomalies_and_gaps_payload: Mapped[dict | None] = mapped_column(JSON)
    data_gaps_payload: Mapped[dict | None] = mapped_column(JSON)
    fundamental_backdrop_payload: Mapped[dict | None] = mapped_column(JSON)
    conservative_take_payload: Mapped[dict | None] = mapped_column(JSON)
    improvement_notes_payload: Mapped[list | dict | None] = mapped_column(JSON)
    missing_data_categories_payload: Mapped[list | None] = mapped_column(JSON)
    context_payload: Mapped[dict | None] = mapped_column(JSON)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False, index=True)


class SignalDeciderDecisionSnapshot(Base, TimestampMixin):
    __tablename__ = 'signal_decider_decision_snapshots'
    __table_args__ = (
        Index(
            'ix_signal_decider_decision_snapshots_market_symbol_created',
            'market_date',
            'symbol',
            'created_at',
        ),
        Index(
            'ix_signal_decider_decision_snapshots_policy_action_created',
            'policy_version',
            'decision_action',
            'created_at',
        ),
        Index(
            'ix_signal_decider_snapshots_market_agent_symbol_created',
            'market_date',
            'agent_name',
            'symbol',
            'created_at',
            'id',
        ),
        Index(
            'ix_signal_decider_snapshots_agent_market_created',
            'agent_name',
            desc('market_date'),
            desc('created_at'),
            desc('id'),
        ),
        Index(
            'ix_signal_decider_snapshots_market_symbol_agent_created_desc',
            'market_date',
            'symbol',
            'agent_name',
            desc('created_at'),
            desc('id'),
        ),
        Index(
            'uq_signal_decider_snapshots_content_fingerprint',
            'content_fingerprint',
            unique=True,
            postgresql_where=text('content_fingerprint IS NOT NULL'),
            sqlite_where=text('content_fingerprint IS NOT NULL'),
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    feedback_id: Mapped[int | None] = mapped_column(
        ForeignKey('agent_context_feedback.id', ondelete='SET NULL'),
        index=True,
    )
    content_fingerprint: Mapped[str | None] = mapped_column(String(64))
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    agent_name: Mapped[str] = mapped_column(String(64), nullable=False, default='signal-decider', index=True)
    agent_version: Mapped[str | None] = mapped_column(String(64))
    decision_run_id: Mapped[str | None] = mapped_column(String(128), index=True)
    feedback_received_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)
    policy_version: Mapped[str] = mapped_column(String(128), nullable=False, default='signal_decider_policy_v1', index=True)
    decision_action: Mapped[str] = mapped_column(String(16), nullable=False, default='wait', index=True)
    preferred_action: Mapped[str] = mapped_column(String(16), nullable=False, default='wait')
    next_day_open_action: Mapped[str] = mapped_column(String(16), nullable=False, default='wait')
    entry_price_basis: Mapped[str] = mapped_column(String(32), nullable=False, default='next_open')
    target_price: Mapped[int | None] = mapped_column(BigInteger)
    expected_return_pct: Mapped[float | None] = mapped_column(Numeric(12, 6))
    stop_loss_price: Mapped[int | None] = mapped_column(BigInteger)
    suggested_holding_period: Mapped[str | None] = mapped_column(String(64))
    confidence_score_10: Mapped[float | None] = mapped_column(Numeric(12, 6))
    conviction_score_10: Mapped[float | None] = mapped_column(Numeric(12, 6))
    thesis_summary: Mapped[str] = mapped_column(Text, nullable=False)
    supporting_evidence_payload: Mapped[list | dict] = mapped_column(JSON, nullable=False)
    decision_risks_payload: Mapped[list | dict] = mapped_column(JSON, nullable=False)
    invalidation_conditions_payload: Mapped[list | dict] = mapped_column(JSON, nullable=False)
    data_quality_warnings_payload: Mapped[list | dict] = mapped_column(JSON, nullable=False)
    specialist_disagreement_payload: Mapped[list | dict] = mapped_column(JSON, nullable=False)
    traceability_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    input_feature_snapshot_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    request_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    response_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    response_summary_payload: Mapped[dict] = mapped_column(JSON, nullable=False)


class SignalDeciderWaitRecheckEvent(Base, TimestampMixin):
    __tablename__ = 'signal_decider_wait_recheck_events'
    __table_args__ = (
        UniqueConstraint(
            'target_trade_date',
            'symbol',
            'agent_name',
            'source_snapshot_id',
            name='uq_signal_decider_wait_recheck_target_symbol_agent_source',
        ),
        CheckConstraint(
            'generation >= 1 '
            'AND ((generation = 1 AND rearmed_from_event_id IS NULL) '
            'OR (generation > 1 AND rearmed_from_event_id IS NOT NULL)) '
            'AND (rearmed_from_event_id IS NULL OR rearmed_from_event_id <> id)',
            name='ck_signal_decider_wait_recheck_generation_lineage',
        ),
        CheckConstraint(
            "status IN ('queued', 'running', 'completed', 'failed', 'expired')",
            name='ck_signal_decider_wait_recheck_status',
        ),
        CheckConstraint(
            'trigger_price > 0 '
            'AND (chase_limit_price IS NULL OR '
            '(chase_limit_price >= trigger_price AND target_price > chase_limit_price)) '
            'AND target_price > trigger_price AND stop_loss_price < trigger_price',
            name='ck_signal_decider_wait_recheck_price_band',
        ),
        CheckConstraint(
            'observed_price >= trigger_price AND observed_price < target_price '
            'AND (chase_limit_price IS NULL OR observed_price <= chase_limit_price)',
            name='ck_signal_decider_wait_recheck_observed_band',
        ),
        Index(
            'ix_signal_decider_wait_recheck_target_status_updated',
            'target_trade_date',
            'status',
            'updated_at',
        ),
        Index(
            'ix_signal_decider_wait_recheck_source_snapshot',
            'source_snapshot_id',
        ),
        Index(
            'ix_signal_decider_wait_recheck_rearmed_from',
            'rearmed_from_event_id',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    generation: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=1,
        server_default=text('1'),
    )
    rearmed_from_event_id: Mapped[int | None] = mapped_column(
        ForeignKey(
            'signal_decider_wait_recheck_events.id',
            ondelete='RESTRICT',
            name='fk_signal_decider_wait_recheck_rearmed_from',
        ),
    )
    source_snapshot_id: Mapped[int] = mapped_column(
        ForeignKey('signal_decider_decision_snapshots.id', ondelete='RESTRICT'),
        nullable=False,
    )
    result_snapshot_id: Mapped[int | None] = mapped_column(
        ForeignKey('signal_decider_decision_snapshots.id', ondelete='SET NULL'),
    )
    source_snapshot_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    source_market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    target_trade_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    agent_name: Mapped[str] = mapped_column(String(64), nullable=False)
    trigger_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    chase_limit_price: Mapped[int | None] = mapped_column(BigInteger)
    target_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    stop_loss_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    observed_price: Mapped[int] = mapped_column(BigInteger, nullable=False)
    observed_current_price: Mapped[int | None] = mapped_column(BigInteger)
    observed_bid_price: Mapped[int | None] = mapped_column(BigInteger)
    price_basis: Mapped[str] = mapped_column(String(32), nullable=False)
    quote_source: Mapped[str] = mapped_column(String(32), nullable=False)
    price_as_of: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    observed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default='queued', index=True)
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    request_run_id: Mapped[str | None] = mapped_column(String(128), index=True)
    result_action: Mapped[str | None] = mapped_column(String(32))
    context_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    context_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    attempt_history_payload: Mapped[list | dict] = mapped_column(
        JSON,
        nullable=False,
        default=list,
        server_default=text("'[]'::json"),
    )
    last_error_payload: Mapped[dict | None] = mapped_column(JSON)
    last_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class SignalDeciderRealizedOutcome(Base, TimestampMixin):
    __tablename__ = 'signal_decider_realized_outcomes'
    __table_args__ = (
        UniqueConstraint(
            'decision_snapshot_id',
            'horizon_days',
            name='uq_signal_decider_realized_outcomes_snapshot_horizon',
        ),
        Index(
            'ix_signal_decider_realized_outcomes_market_symbol_horizon',
            'market_date',
            'symbol',
            'horizon_days',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    decision_snapshot_id: Mapped[int] = mapped_column(
        ForeignKey('signal_decider_decision_snapshots.id', ondelete='CASCADE'),
        nullable=False,
        index=True,
    )
    feedback_id: Mapped[int | None] = mapped_column(
        ForeignKey('agent_context_feedback.id', ondelete='SET NULL'),
        nullable=True,
        index=True,
    )
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    policy_version: Mapped[str] = mapped_column(String(128), nullable=False, default='signal_decider_policy_v1', index=True)
    decision_action: Mapped[str] = mapped_column(String(16), nullable=False, default='wait', index=True)
    horizon_days: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    outcome_status: Mapped[str] = mapped_column(String(32), nullable=False, default='pending', index=True)
    entry_trade_date: Mapped[date | None] = mapped_column(Date, index=True)
    exit_trade_date: Mapped[date | None] = mapped_column(Date, index=True)
    bars_observed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    entry_price: Mapped[int | None] = mapped_column(BigInteger)
    exit_price: Mapped[int | None] = mapped_column(BigInteger)
    max_high_price: Mapped[int | None] = mapped_column(BigInteger)
    min_low_price: Mapped[int | None] = mapped_column(BigInteger)
    close_return_pct: Mapped[float | None] = mapped_column(Numeric(12, 6))
    max_upside_return_pct: Mapped[float | None] = mapped_column(Numeric(12, 6))
    max_drawdown_return_pct: Mapped[float | None] = mapped_column(Numeric(12, 6))
    target_price: Mapped[int | None] = mapped_column(BigInteger)
    stop_loss_price: Mapped[int | None] = mapped_column(BigInteger)
    expected_return_pct: Mapped[float | None] = mapped_column(Numeric(12, 6))
    target_hit: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    stop_loss_hit: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    target_stop_collision: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    price_path_payload: Mapped[list | dict | None] = mapped_column(JSON)
    diagnostics_payload: Mapped[dict | None] = mapped_column(JSON)
    computed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class SignalDeciderEvaluation(Base, TimestampMixin):
    __tablename__ = 'signal_decider_evaluations'
    __table_args__ = (
        UniqueConstraint(
            'decision_snapshot_id',
            'horizon_days',
            'evaluation_version',
            name='uq_signal_decider_evaluations_snapshot_horizon_version',
        ),
        Index(
            'ix_signal_decider_evaluations_market_symbol_horizon_version',
            'market_date',
            'symbol',
            'horizon_days',
            'evaluation_version',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    decision_snapshot_id: Mapped[int] = mapped_column(
        ForeignKey('signal_decider_decision_snapshots.id', ondelete='CASCADE'),
        nullable=False,
        index=True,
    )
    feedback_id: Mapped[int | None] = mapped_column(
        ForeignKey('agent_context_feedback.id', ondelete='SET NULL'),
        nullable=True,
        index=True,
    )
    realized_outcome_id: Mapped[int | None] = mapped_column(
        ForeignKey('signal_decider_realized_outcomes.id', ondelete='SET NULL'),
        index=True,
    )
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    policy_version: Mapped[str] = mapped_column(String(128), nullable=False, default='signal_decider_policy_v1', index=True)
    decision_action: Mapped[str] = mapped_column(String(16), nullable=False, default='wait', index=True)
    horizon_days: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    evaluation_version: Mapped[str] = mapped_column(String(64), nullable=False, default='signal_decider_eval_v1', index=True)
    evaluation_status: Mapped[str] = mapped_column(String(32), nullable=False, default='pending', index=True)
    grade_label: Mapped[str] = mapped_column(String(64), nullable=False, default='pending_horizon', index=True)
    grade_score: Mapped[float | None] = mapped_column(Numeric(12, 6))
    missed_opportunity: Mapped[bool | None] = mapped_column(Boolean)
    counterfactual_action: Mapped[str | None] = mapped_column(String(16))
    rationale_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    diagnostics_payload: Mapped[dict | None] = mapped_column(JSON)
    evaluated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DeciderPostDecisionEvaluation(Base, TimestampMixin):
    __tablename__ = 'decider_post_decision_evaluations'
    __table_args__ = (
        UniqueConstraint(
            'feedback_id',
            'window_days',
            name='uq_decider_post_decision_evaluations_feedback_window',
        ),
        Index(
            'ix_decider_post_decision_evaluations_market_agent_window',
            'market_date',
            'agent_name',
            'window_days',
        ),
        Index(
            'ix_decider_post_decision_evaluations_symbol_market',
            'symbol',
            'market_date',
        ),
        Index(
            'ix_decider_post_decision_evaluations_label_market',
            'outcome_label',
            'market_date',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    feedback_id: Mapped[int] = mapped_column(
        ForeignKey('agent_context_feedback.id', ondelete='CASCADE'),
        nullable=False,
        index=True,
    )
    decision_snapshot_id: Mapped[int | None] = mapped_column(
        ForeignKey('signal_decider_decision_snapshots.id', ondelete='SET NULL'),
        nullable=True,
        index=True,
    )
    agent_name: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    window_days: Mapped[int] = mapped_column(Integer, nullable=False, default=5, index=True)
    decision_action: Mapped[str] = mapped_column(String(32), nullable=False, default='wait', index=True)
    entry_trade_date: Mapped[date | None] = mapped_column(Date, index=True)
    entry_price: Mapped[int | None] = mapped_column(BigInteger)
    target_price: Mapped[int | None] = mapped_column(BigInteger)
    stop_loss_price: Mapped[int | None] = mapped_column(BigInteger)
    first_target_hit_trade_date: Mapped[date | None] = mapped_column(Date, index=True)
    first_stop_hit_trade_date: Mapped[date | None] = mapped_column(Date, index=True)
    mfe_pct: Mapped[float | None] = mapped_column(Numeric(12, 6))
    mae_pct: Mapped[float | None] = mapped_column(Numeric(12, 6))
    outcome_label: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    outcome_reason: Mapped[str] = mapped_column(Text, nullable=False)
    data_quality_warnings_payload: Mapped[list] = mapped_column(JSON, nullable=False)
    metadata_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    computed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class SignalDeciderCalendarReviewRun(Base, TimestampMixin):
    __tablename__ = 'signal_decider_calendar_review_runs'
    __table_args__ = (
        Index(
            'ix_signal_decider_calendar_review_runs_window_status_created',
            'market_date_from',
            'market_date_to',
            'status',
            'created_at',
        ),
        Index(
            'ix_signal_decider_calendar_review_runs_asof_status_created',
            'as_of_market_date',
            'status',
            'created_at',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market_date_from: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    market_date_to: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    as_of_market_date: Mapped[date | None] = mapped_column(Date, index=True)
    lookback_days: Mapped[int | None] = mapped_column(Integer)
    evaluation_version: Mapped[str] = mapped_column(String(64), nullable=False, default='signal_decider_eval_v1', index=True)
    horizons_payload: Mapped[list | dict] = mapped_column(JSON, nullable=False)
    primary_horizons_payload: Mapped[list | dict] = mapped_column(JSON, nullable=False)
    symbols_payload: Mapped[list | dict | None] = mapped_column(JSON)
    trigger: Mapped[str] = mapped_column(String(64), nullable=False, default='manual', index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='running', index=True)
    force_recompute: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    summary_payload: Mapped[dict | None] = mapped_column(JSON)
    error_message: Mapped[str | None] = mapped_column(Text)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)


class SignalDeciderCalendarReviewItem(Base, TimestampMixin):
    __tablename__ = 'signal_decider_calendar_review_items'
    __table_args__ = (
        UniqueConstraint(
            'decision_snapshot_id',
            'evaluation_version',
            'primary_horizon_days',
            name='uq_sd_cal_review_items_snapshot_eval_horizon',
        ),
        Index(
            'ix_signal_decider_calendar_review_items_market_version_primary',
            'market_date',
            'evaluation_version',
            'primary_horizon_days',
        ),
        Index(
            'ix_signal_decider_calendar_review_items_symbol_market_primary',
            'symbol',
            'market_date',
            'primary_horizon_days',
        ),
        Index(
            'ix_signal_decider_calendar_review_items_status_market',
            'review_status',
            'market_date',
        ),
        Index(
            'ix_signal_decider_calendar_review_items_insight_market',
            'insight_code',
            'market_date',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    decision_snapshot_id: Mapped[int] = mapped_column(
        ForeignKey('signal_decider_decision_snapshots.id', ondelete='CASCADE'),
        nullable=False,
        index=True,
    )
    review_run_id: Mapped[int | None] = mapped_column(
        ForeignKey('signal_decider_calendar_review_runs.id', ondelete='SET NULL'),
        index=True,
    )
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    policy_version: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    decision_action: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    evaluation_version: Mapped[str] = mapped_column(String(64), nullable=False, default='signal_decider_eval_v1', index=True)
    primary_horizon_days: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    review_status: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    insight_code: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    insight_priority: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    quality_verdict: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    quality_reason_code: Mapped[str | None] = mapped_column(String(64))
    quality_reason_text: Mapped[str | None] = mapped_column(Text)
    review_conclusion: Mapped[str] = mapped_column(Text, nullable=False)
    review_summary_text: Mapped[str] = mapped_column(Text, nullable=False)
    path_outcome: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    intraday_path_result: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    item_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    detail_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    refreshed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False, index=True)


class SignalDeciderPolicyVersion(Base, TimestampMixin):
    __tablename__ = 'signal_decider_policy_versions'
    __table_args__ = (
        UniqueConstraint('policy_version', name='uq_signal_decider_policy_versions_version'),
        Index(
            'ix_signal_decider_policy_versions_status_created',
            'status',
            'created_at',
        ),
        Index(
            'ix_signal_decider_policy_versions_parent_status',
            'parent_policy_version',
            'status',
        ),
        Index(
            'uq_signal_decider_policy_versions_one_active',
            'status',
            unique=True,
            postgresql_where=text("status = 'active'"),
            sqlite_where=text("status = 'active'"),
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    policy_version: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='draft', index=True)
    parent_policy_version: Mapped[str | None] = mapped_column(String(128), index=True)
    source_candidate_version: Mapped[str | None] = mapped_column(String(128), index=True)
    change_summary: Mapped[str] = mapped_column(Text, nullable=False)
    rule_bundle_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    metadata_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    created_by: Mapped[str] = mapped_column(String(128), nullable=False, default='system:bootstrap')
    activated_by: Mapped[str | None] = mapped_column(String(128), index=True)
    activated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)
    retired_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)


class SignalDeciderPolicyCandidate(Base, TimestampMixin):
    __tablename__ = 'signal_decider_policy_candidates'
    __table_args__ = (
        UniqueConstraint('candidate_version', name='uq_signal_decider_policy_candidates_version'),
        Index(
            'ix_signal_decider_policy_candidates_policy_status_generated',
            'base_policy_version',
            'status',
            'generated_at',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    candidate_version: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    base_policy_version: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    evaluation_version: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    market_date_from: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    market_date_to: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    horizon_days: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    focus_action: Mapped[str | None] = mapped_column(String(16), index=True)
    candidate_kind: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    feature_key: Mapped[str | None] = mapped_column(String(128), index=True)
    feature_value: Mapped[str | None] = mapped_column(String(128), index=True)
    affected_decisions_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    support_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    contradiction_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    support_ratio: Mapped[float | None] = mapped_column(Numeric(12, 6))
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='generated', index=True)
    activation_mode: Mapped[str] = mapped_column(String(32), nullable=False, default='manual_only')
    summary: Mapped[str] = mapped_column(Text, nullable=False)
    hypothesis: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    recommendation_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    generated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False, index=True)
    activated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)


class SignalDeciderExecutionPlanItem(Base, TimestampMixin):
    __tablename__ = 'signal_decider_execution_plan_items'
    __table_args__ = (
        UniqueConstraint(
            'execution_window',
            'target_trade_date',
            'account_reference',
            'symbol',
            'decision_agent_name',
            name='uq_signal_decider_execution_plan_items_scope',
        ),
        Index(
            'ix_signal_decider_execution_plan_items_target_status',
            'target_trade_date',
            'eligibility_status',
            'execution_status',
        ),
        Index(
            'ix_signal_decider_execution_plan_items_target_account',
            'target_trade_date',
            'account_reference',
        ),
        Index(
            'ix_signal_decider_plan_next_open_lookup',
            'execution_window',
            'target_trade_date',
            'account_reference',
            'decision_agent_name',
            'symbol',
            'id',
        ),
        Index(
            'ix_signal_decider_plan_next_open_status_lookup',
            'execution_window',
            'target_trade_date',
            'eligibility_status',
            'execution_status',
            'account_reference',
            'decision_agent_name',
            'symbol',
        ),
        Index(
            'ix_signal_decider_plan_source_block_lookup',
            'execution_window',
            'target_trade_date',
            'source_market_date',
            'execution_status',
            'decision_agent_name',
        ),
        Index(
            'ix_signal_decider_plan_source_date_lookup',
            'execution_window',
            'target_trade_date',
            'source_market_date',
            'id',
        ),
        Index(
            'ix_signal_decider_plan_history_submission_lookup',
            'execution_window',
            'decision_agent_name',
            'target_trade_date',
            'submitted_at',
            'id',
            postgresql_where=text('submission_payload is not null'),
        ),
        Index(
            'ix_signal_decider_plan_account_discovery_lookup',
            'execution_window',
            'decision_agent_name',
            'target_trade_date',
            'submitted_at',
            'id',
        ),
        Index(
            'ix_signal_decider_plan_linked_source_lookup',
            'execution_window',
            'decision_agent_name',
            'account_reference',
            'symbol',
            'planned_side',
            'target_trade_date',
            'submitted_at',
            'id',
        ),
        Index(
            'ix_signal_decider_plan_intraday_watch_lookup',
            'execution_window',
            'target_trade_date',
            'account_reference',
            'symbol',
            'id',
        ),
        Index(
            'ix_signal_decider_plan_active_symbol_lookup',
            'symbol',
            'target_trade_date',
            'execution_status',
            'id',
        ),
        Index(
            'ix_signal_decider_execution_plan_items_snapshot',
            'decision_snapshot_id',
        ),
        Index(
            'ix_signal_decider_execution_plan_items_order_request',
            'order_request_id',
        ),
        Index(
            'ix_signal_decider_execution_plan_items_broker_order',
            'broker_order_row_id',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    execution_window: Mapped[str] = mapped_column(String(32), nullable=False, default='next_open', index=True)
    decision_agent_name: Mapped[str] = mapped_column(String(64), nullable=False, default='signal-decider', index=True)
    decision_snapshot_id: Mapped[int] = mapped_column(
        ForeignKey('signal_decider_decision_snapshots.id', ondelete='CASCADE'),
        nullable=False,
        index=True,
    )
    order_request_id: Mapped[int | None] = mapped_column(
        ForeignKey('order_requests.id', ondelete='SET NULL'),
        nullable=True,
    )
    broker_order_row_id: Mapped[int | None] = mapped_column(
        ForeignKey('broker_orders.id', ondelete='SET NULL'),
        nullable=True,
    )
    broker_name: Mapped[str] = mapped_column(String(32), nullable=False, default='kis')
    target_trade_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    source_market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    account_reference: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    account_label: Mapped[str | None] = mapped_column(String(64))
    symbol: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    policy_version: Mapped[str] = mapped_column(String(128), nullable=False, index=True)
    planned_side: Mapped[str] = mapped_column(String(16), nullable=False, default='buy')
    planned_order_type: Mapped[str] = mapped_column(String(32), nullable=False, default='market')
    planned_time_in_force: Mapped[str] = mapped_column(String(32), nullable=False, default='day')
    allocation_budget_krw: Mapped[float] = mapped_column(Numeric(20, 2), nullable=False)
    estimated_reference_price: Mapped[int | None] = mapped_column(BigInteger)
    planned_quantity: Mapped[float | None] = mapped_column(Numeric(20, 8))
    estimated_notional_krw: Mapped[float | None] = mapped_column(Numeric(20, 2))
    eligibility_status: Mapped[str] = mapped_column(String(32), nullable=False, default='blocked', index=True)
    execution_status: Mapped[str] = mapped_column(String(32), nullable=False, default='planned', index=True)
    client_order_id: Mapped[str | None] = mapped_column(String(128), index=True)
    validation_payload: Mapped[dict | None] = mapped_column(JSON)
    traceability_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    submission_payload: Mapped[dict | None] = mapped_column(JSON)
    first_ready_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_evaluated_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)
    submitted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)


class CoreExecBuyAuthorityState(Base, TimestampMixin):
    __tablename__ = 'core_exec_buy_authority_states'
    __table_args__ = (
        UniqueConstraint(
            'provider',
            'market',
            'currency',
            'runtime_mode',
            'account_reference',
            name='uq_core_exec_buy_authority_states_scope',
        ),
        CheckConstraint(
            "provider = 'kis' AND market = 'KRX' AND currency = 'KRW'",
            name='ck_core_exec_buy_authority_states_krx_scope',
        ),
    )

    scope_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    provider: Mapped[str] = mapped_column(String(32), nullable=False)
    market: Mapped[str] = mapped_column(String(32), nullable=False)
    currency: Mapped[str] = mapped_column(String(16), nullable=False)
    runtime_mode: Mapped[str] = mapped_column(String(16), nullable=False)
    account_reference: Mapped[str] = mapped_column(String(128), nullable=False)
    latest_observation_id: Mapped[str] = mapped_column(String(128), nullable=False)
    latest_delivery_sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    latest_material_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    latest_action: Mapped[str] = mapped_column(String(32), nullable=False)
    market_date: Mapped[date] = mapped_column(Date, nullable=False)
    source_observed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    evaluated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    delivery_status: Mapped[str] = mapped_column(String(32), nullable=False)
    remote_scope_fingerprint: Mapped[str | None] = mapped_column(String(64))
    remote_fence_active: Mapped[bool | None] = mapped_column(Boolean)
    last_acknowledged_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(Text)


class CoreExecBuyAuthorityOutbox(Base, TimestampMixin):
    __tablename__ = 'core_exec_buy_authority_outbox'
    __table_args__ = (
        UniqueConstraint(
            'scope_key',
            'delivery_sequence',
            name='uq_core_exec_buy_authority_outbox_scope_sequence',
        ),
        Index(
            'ix_core_exec_buy_authority_outbox_pending',
            'scope_key',
            'status',
            'created_at',
        ),
    )

    observation_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    scope_key: Mapped[str] = mapped_column(
        ForeignKey('core_exec_buy_authority_states.scope_key', ondelete='CASCADE'),
        nullable=False,
    )
    delivery_sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    material_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='pending')
    attempt_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_attempted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    acknowledged_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    ack_payload: Mapped[dict | None] = mapped_column(JSON)
    last_error: Mapped[str | None] = mapped_column(Text)


class SignalDeciderActualExecutionOutcome(Base, TimestampMixin):
    __tablename__ = 'signal_decider_actual_execution_outcomes'
    __table_args__ = (
        UniqueConstraint(
            'entry_plan_item_id',
            name='uq_sdao_entry_plan',
        ),
        Index(
            'ix_sdao_mkt_sym_status',
            'market_date',
            'symbol',
            'lifecycle_status',
        ),
        Index(
            'ix_sdao_acct_target_status',
            'account_reference',
            'target_trade_date',
            'lifecycle_status',
        ),
        Index(
            'ix_sdao_snapshot',
            'decision_snapshot_id',
        ),
        Index(
            'ix_sdao_symbol',
            'symbol',
        ),
        Index(
            'ix_sdao_policy',
            'policy_version',
        ),
        Index(
            'ix_sdao_lifecycle',
            'lifecycle_status',
        ),
        Index(
            'ix_sdao_exit_reason',
            'exit_reason',
        ),
        Index(
            'ix_sdao_exit_plan',
            'exit_plan_item_id',
        ),
        Index(
            'ix_sdao_entry_order_req',
            'entry_order_request_id',
        ),
        Index(
            'ix_sdao_entry_broker_order',
            'entry_broker_order_row_id',
        ),
        Index(
            'ix_sdao_exit_order_req',
            'exit_order_request_id',
        ),
        Index(
            'ix_sdao_exit_broker_order',
            'exit_broker_order_row_id',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    decision_snapshot_id: Mapped[int] = mapped_column(
        ForeignKey('signal_decider_decision_snapshots.id', ondelete='CASCADE'),
        nullable=False,
    )
    entry_plan_item_id: Mapped[int] = mapped_column(
        ForeignKey('signal_decider_execution_plan_items.id', ondelete='CASCADE'),
        nullable=False,
    )
    exit_plan_item_id: Mapped[int | None] = mapped_column(
        ForeignKey('signal_decider_execution_plan_items.id', ondelete='SET NULL'),
        nullable=True,
    )
    entry_order_request_id: Mapped[int | None] = mapped_column(
        ForeignKey('order_requests.id', ondelete='SET NULL'),
        nullable=True,
    )
    entry_broker_order_row_id: Mapped[int | None] = mapped_column(
        ForeignKey('broker_orders.id', ondelete='SET NULL'),
        nullable=True,
    )
    exit_order_request_id: Mapped[int | None] = mapped_column(
        ForeignKey('order_requests.id', ondelete='SET NULL'),
        nullable=True,
    )
    exit_broker_order_row_id: Mapped[int | None] = mapped_column(
        ForeignKey('broker_orders.id', ondelete='SET NULL'),
        nullable=True,
    )
    broker_name: Mapped[str] = mapped_column(String(32), nullable=False, default='kis')
    market_date: Mapped[date] = mapped_column(Date, nullable=False)
    source_market_date: Mapped[date] = mapped_column(Date, nullable=False)
    target_trade_date: Mapped[date] = mapped_column(Date, nullable=False)
    account_reference: Mapped[str] = mapped_column(String(128), nullable=False)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False)
    policy_version: Mapped[str] = mapped_column(String(128), nullable=False)
    entry_side: Mapped[str] = mapped_column(String(16), nullable=False, default='buy')
    exit_side: Mapped[str] = mapped_column(String(16), nullable=False, default='sell')
    lifecycle_status: Mapped[str] = mapped_column(String(32), nullable=False, default='planned')
    exit_reason: Mapped[str | None] = mapped_column(String(64))
    entry_submitted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    entry_filled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    exit_submitted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    exit_filled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    entry_filled_quantity: Mapped[float | None] = mapped_column(Numeric(20, 8))
    exit_filled_quantity: Mapped[float | None] = mapped_column(Numeric(20, 8))
    closed_quantity: Mapped[float | None] = mapped_column(Numeric(20, 8))
    open_quantity: Mapped[float | None] = mapped_column(Numeric(20, 8))
    entry_average_fill_price: Mapped[float | None] = mapped_column(Numeric(20, 8))
    exit_average_fill_price: Mapped[float | None] = mapped_column(Numeric(20, 8))
    entry_notional_krw: Mapped[float | None] = mapped_column(Numeric(20, 2))
    exit_notional_krw: Mapped[float | None] = mapped_column(Numeric(20, 2))
    realized_pnl_krw: Mapped[float | None] = mapped_column(Numeric(20, 2))
    realized_return_pct: Mapped[float | None] = mapped_column(Numeric(12, 6))
    diagnostics_payload: Mapped[dict | None] = mapped_column(JSON)
    computed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class SignalDeciderWeeklyLearningArtifact(Base):
    __tablename__ = 'signal_decider_weekly_learning_artifacts'
    __table_args__ = (
        UniqueConstraint(
            'artifact_version',
            name='uq_signal_decider_weekly_learning_artifact_version',
        ),
        UniqueConstraint(
            'source_fingerprint',
            name='uq_signal_decider_weekly_learning_source_fingerprint',
        ),
        CheckConstraint(
            "publication_status IN ('published', 'ineligible')",
            name='ck_signal_decider_weekly_learning_publication_status',
        ),
        Index(
            'ix_signal_decider_weekly_learning_latest_published',
            'publication_status',
            desc('week_end'),
            desc('published_at'),
            desc('id'),
        ),
        Index(
            'ix_signal_decider_weekly_learning_week',
            'week_end',
            'week_start',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    artifact_version: Mapped[str] = mapped_column(String(128), nullable=False)
    schema_version: Mapped[str] = mapped_column(String(64), nullable=False)
    week_start: Mapped[date] = mapped_column(Date, nullable=False)
    week_end: Mapped[date] = mapped_column(Date, nullable=False)
    valid_through: Mapped[date] = mapped_column(Date, nullable=False)
    horizon_days: Mapped[int] = mapped_column(Integer, nullable=False)
    evaluation_version: Mapped[str] = mapped_column(String(64), nullable=False)
    min_sample_size: Mapped[int] = mapped_column(Integer, nullable=False)
    source_fingerprint: Mapped[str] = mapped_column(String(64), nullable=False)
    content_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    publication_status: Mapped[str] = mapped_column(String(16), nullable=False)
    eligibility_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    learning_context_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    evidence_manifest_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    source_report_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    generated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class AgentContextFeedbackFailure(Base, TimestampMixin):
    __tablename__ = 'agent_context_feedback_failures'
    __table_args__ = (
        UniqueConstraint('market_date', 'symbol', 'agent_name', name='uq_agent_context_feedback_failures_market_symbol_agent'),
        Index(
            'ix_agent_context_feedback_failures_market_symbol_agent_received',
            'market_date',
            'symbol',
            'agent_name',
            'received_at',
        ),
        Index(
            'ix_agent_context_feedback_failures_symbol_agent_recent',
            'symbol',
            'agent_name',
            'market_date',
            'received_at',
            'id',
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    agent_name: Mapped[str] = mapped_column(String(64), nullable=False, default='openclaw', index=True)
    run_id: Mapped[str | None] = mapped_column(String(128), index=True)
    failure_kind: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    retryable: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True, index=True)
    summary_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    context_payload: Mapped[dict | None] = mapped_column(JSON)
    received_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False, index=True)


class AgentContextFeedbackRun(Base, TimestampMixin):
    __tablename__ = 'agent_context_feedback_runs'
    __table_args__ = (
        UniqueConstraint('run_id', name='uq_agent_context_feedback_runs_run_id'),
        Index('ix_agent_context_feedback_runs_market_date_status_started', 'market_date', 'status', 'started_at'),
        Index(
            'ix_agent_context_feedback_runs_market_started_desc',
            'market_date',
            desc('started_at'),
            desc('id'),
        ),
        Index(
            'ix_agent_context_feedback_runs_market_started_id',
            'market_date',
            desc('started_at'),
            desc('id'),
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    run_id: Mapped[str] = mapped_column(String(128), nullable=False, unique=True, index=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='running', index=True)
    symbols_total: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    completed_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    failed_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    request_payload: Mapped[dict | None] = mapped_column(JSON)
    summary_payload: Mapped[dict | None] = mapped_column(JSON)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class AgentFeedbackSessionCleanupFailure(Base, TimestampMixin):
    __tablename__ = 'agent_feedback_session_cleanup_failures'
    __table_args__ = (
        UniqueConstraint('session_key', name='uq_agent_feedback_session_cleanup_failures_session_key'),
        Index('ix_agent_feedback_session_cleanup_failures_next_attempt', 'next_attempt_at'),
        Index('ix_agent_feedback_session_cleanup_failures_market_agent', 'market_date', 'agent_name'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    symbol: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    agent_name: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    run_id: Mapped[str | None] = mapped_column(String(128), index=True)
    session_key: Mapped[str] = mapped_column(String(255), nullable=False)
    provider: Mapped[str] = mapped_column(String(32), nullable=False, default='openclaw')
    delete_transcript: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    emit_lifecycle_hooks: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    cleanup_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    last_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)
    next_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), index=True)
    last_error: Mapped[str | None] = mapped_column(Text)
    cleanup_result: Mapped[dict | None] = mapped_column(JSON)

class DartDisclosureSyncRun(Base):
    __tablename__ = 'dart_disclosure_sync_runs'

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    trigger: Mapped[str] = mapped_column(String(32), nullable=False, default='manual')
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='running', index=True)
    window_start: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    window_end: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    page_size: Mapped[int] = mapped_column(Integer, nullable=False, default=100)
    pages_fetched: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    events_seen: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    events_inserted: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    events_updated: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    financial_report_events: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_message: Mapped[str | None] = mapped_column(Text)
    run_metadata: Mapped[dict | None] = mapped_column(JSON)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class DartDisclosureEvent(Base, TimestampMixin):
    __tablename__ = 'dart_disclosure_events'
    __table_args__ = (
        UniqueConstraint('rcept_no', name='dart_disclosure_events_rcept_no_key'),
        Index('ix_dart_disclosure_events_rcept_no', 'rcept_no'),
        Index(
            'ix_dart_disclosure_events_financial_status_symbol_receipt',
            'is_financial_report',
            'fundamentals_capture_status',
            'stock_code',
            'receipt_date',
            'id',
        ),
        Index(
            'ix_dart_disclosure_events_stock_receipt_updated',
            'stock_code',
            'receipt_date',
            'updated_at',
        ),
        Index(
            'ix_dart_disclosure_events_failed_attempt_stock',
            'fundamentals_last_attempt_at',
            'stock_code',
            postgresql_where=text(
                "is_financial_report IS TRUE "
                "AND stock_code IS NOT NULL "
                "AND fundamentals_capture_status = 'failed'"
            ),
            sqlite_where=text(
                "is_financial_report IS 1 "
                "AND stock_code IS NOT NULL "
                "AND fundamentals_capture_status = 'failed'"
            ),
        ),
        Index(
            'ix_dart_events_captured_stock_receipt_id',
            'stock_code',
            desc('receipt_date').nulls_last(),
            'id',
            postgresql_where=text("fundamentals_capture_status = 'captured'"),
        ).ddl_if(dialect='postgresql'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    rcept_no: Mapped[str] = mapped_column(String(32), nullable=False)
    corp_code: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    corp_name: Mapped[str] = mapped_column(String(255), nullable=False)
    stock_code: Mapped[str | None] = mapped_column(String(16), index=True)
    corp_cls: Mapped[str | None] = mapped_column(String(8))
    report_nm: Mapped[str] = mapped_column(String(255), nullable=False)
    filing_category: Mapped[str] = mapped_column(String(64), nullable=False, default='other', index=True)
    is_financial_report: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False, index=True)
    filer_name: Mapped[str | None] = mapped_column(String(255))
    receipt_date: Mapped[date | None] = mapped_column(Date, index=True)
    remark: Mapped[str | None] = mapped_column(String(255))
    payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    first_seen_run_id: Mapped[int | None] = mapped_column(
        ForeignKey('dart_disclosure_sync_runs.id', ondelete='SET NULL'),
        index=True,
    )
    last_seen_run_id: Mapped[int | None] = mapped_column(
        ForeignKey('dart_disclosure_sync_runs.id', ondelete='SET NULL'),
        index=True,
    )
    fundamentals_capture_status: Mapped[str] = mapped_column(String(32), nullable=False, default='pending', index=True)
    fundamentals_capture_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    fundamentals_last_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    fundamentals_last_success_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    fundamentals_last_error: Mapped[str | None] = mapped_column(Text)


class DartFundamentalsCaptureRun(Base):
    __tablename__ = 'dart_fundamentals_capture_runs'

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    trigger: Mapped[str] = mapped_column(String(32), nullable=False, default='manual')
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='running', index=True)
    limit_requested: Mapped[int | None] = mapped_column(Integer)
    force: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    fs_div: Mapped[str] = mapped_column(String(8), nullable=False, default='CFS')
    events_seen: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    events_captured: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    events_failed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    events_skipped: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_message: Mapped[str | None] = mapped_column(Text)
    run_metadata: Mapped[dict | None] = mapped_column(JSON)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class DartFundamentalsRefreshRun(Base):
    __tablename__ = 'dart_fundamentals_refresh_runs'

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    market_date: Mapped[date] = mapped_column(Date, nullable=False, index=True)
    trigger: Mapped[str] = mapped_column(String(64), nullable=False, default='manual')
    status: Mapped[str] = mapped_column(String(32), nullable=False, default='running', index=True)
    fs_div: Mapped[str] = mapped_column(String(8), nullable=False, default='CFS')
    force: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    symbol_limit: Mapped[int | None] = mapped_column(Integer)
    symbol_offset: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    symbols_total: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    symbols_checked: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    symbols_missing: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    symbols_stale: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    symbols_fresh: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    symbols_refreshed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    symbols_failed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    events_detected: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    events_captured: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    events_failed: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_message: Mapped[str | None] = mapped_column(Text)
    run_metadata: Mapped[dict | None] = mapped_column(JSON)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class DartFundamentalsSnapshot(Base, TimestampMixin):
    __tablename__ = 'dart_fundamentals_snapshots'
    __table_args__ = (
        UniqueConstraint(
            'disclosure_event_id',
            'business_year',
            'report_code',
            'fs_div',
            name='uq_dart_fundamentals_snapshots_event_period_fs_div',
        ),
        Index(
            'ix_dart_fundamentals_snapshots_symbol_fs_year_report',
            'stock_code',
            'fs_div',
            'business_year',
            'report_code',
            'id',
        ),
        Index(
            'ix_dart_fundamentals_snapshots_fs_updated_stock',
            'fs_div',
            'updated_at',
            'stock_code',
        ),
        Index(
            'ix_dart_fund_snap_fs_report_period_year_captured',
            'fs_div',
            'report_code',
            'period_type',
            'business_year',
            desc('captured_at'),
            'disclosure_event_id',
        ),
        Index(
            'ix_dart_fund_snap_symbol_fs_event_order',
            'stock_code',
            'fs_div',
            'disclosure_event_id',
            desc('business_year'),
            desc('report_code'),
            desc('id'),
        ),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    disclosure_event_id: Mapped[int] = mapped_column(
        ForeignKey('dart_disclosure_events.id', ondelete='CASCADE'),
        nullable=False,
        index=True,
    )
    capture_run_id: Mapped[int | None] = mapped_column(
        ForeignKey('dart_fundamentals_capture_runs.id', ondelete='SET NULL'),
        index=True,
    )
    rcept_no: Mapped[str] = mapped_column(String(32), nullable=False, index=True)
    corp_code: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    stock_code: Mapped[str | None] = mapped_column(String(16), index=True)
    corp_name: Mapped[str] = mapped_column(String(255), nullable=False)
    business_year: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    report_code: Mapped[str] = mapped_column(String(8), nullable=False, index=True)
    filing_category: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    fs_div: Mapped[str] = mapped_column(String(8), nullable=False)
    statement_type: Mapped[str] = mapped_column(String(32), nullable=False)
    period_type: Mapped[str] = mapped_column(String(32), nullable=False)
    period_end_month: Mapped[int | None] = mapped_column(Integer)
    currency: Mapped[str | None] = mapped_column(String(16))
    source_status: Mapped[str | None] = mapped_column(String(8))
    source_message: Mapped[str | None] = mapped_column(Text)
    request_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    response_payload: Mapped[dict] = mapped_column(JSON, nullable=False)
    captured_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)


class DartFundamentalsRow(Base, TimestampMixin):
    __tablename__ = 'dart_fundamentals_rows'
    __table_args__ = (
        UniqueConstraint('snapshot_id', 'row_key', name='uq_dart_fundamentals_rows_snapshot_row_key'),
        Index('ix_dart_fundamentals_rows_snapshot_order', 'snapshot_id', 'row_order', 'id'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    snapshot_id: Mapped[int] = mapped_column(
        ForeignKey('dart_fundamentals_snapshots.id', ondelete='CASCADE'),
        nullable=False,
        index=True,
    )
    row_key: Mapped[str] = mapped_column(String(255), nullable=False)
    receipt_number: Mapped[str | None] = mapped_column(String(32))
    report_code: Mapped[str | None] = mapped_column(String(8))
    business_year: Mapped[str | None] = mapped_column(String(8))
    statement_type: Mapped[str | None] = mapped_column(String(32))
    statement_name: Mapped[str | None] = mapped_column(String(255))
    account_id: Mapped[str | None] = mapped_column(String(255))
    account_name: Mapped[str | None] = mapped_column(String(255))
    account_detail: Mapped[str | None] = mapped_column(String(255))
    current_period_name: Mapped[str | None] = mapped_column(String(255))
    current_amount: Mapped[int | None] = mapped_column(BigInteger)
    current_cumulative_amount: Mapped[int | None] = mapped_column(BigInteger)
    prior_period_name: Mapped[str | None] = mapped_column(String(255))
    prior_amount: Mapped[int | None] = mapped_column(BigInteger)
    prior_quarter_name: Mapped[str | None] = mapped_column(String(255))
    prior_quarter_amount: Mapped[int | None] = mapped_column(BigInteger)
    prior_cumulative_amount: Mapped[int | None] = mapped_column(BigInteger)
    pre_prior_period_name: Mapped[str | None] = mapped_column(String(255))
    pre_prior_amount: Mapped[int | None] = mapped_column(BigInteger)
    row_order: Mapped[int | None] = mapped_column(Integer)
    currency: Mapped[str | None] = mapped_column(String(16))
    payload: Mapped[dict] = mapped_column(JSON, nullable=False)


class DartFundamentalsHighlight(Base, TimestampMixin):
    __tablename__ = 'dart_fundamentals_highlights'
    __table_args__ = (
        UniqueConstraint('snapshot_id', 'metric_key', name='uq_dart_fundamentals_highlights_snapshot_metric_key'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    snapshot_id: Mapped[int] = mapped_column(
        ForeignKey('dart_fundamentals_snapshots.id', ondelete='CASCADE'),
        nullable=False,
        index=True,
    )
    metric_key: Mapped[str] = mapped_column(String(64), nullable=False)
    metric_type: Mapped[str] = mapped_column(String(32), nullable=False)
    statement_type: Mapped[str | None] = mapped_column(String(32))
    statement_name: Mapped[str | None] = mapped_column(String(255))
    account_id: Mapped[str | None] = mapped_column(String(255))
    account_name: Mapped[str | None] = mapped_column(String(255))
    current_amount: Mapped[int | None] = mapped_column(BigInteger)
    current_cumulative_amount: Mapped[int | None] = mapped_column(BigInteger)
    prior_amount: Mapped[int | None] = mapped_column(BigInteger)
    prior_cumulative_amount: Mapped[int | None] = mapped_column(BigInteger)
    pre_prior_amount: Mapped[int | None] = mapped_column(BigInteger)
    currency: Mapped[str | None] = mapped_column(String(16))
    ratio_value: Mapped[float | None] = mapped_column(Numeric(18, 4))
    source_api: Mapped[str | None] = mapped_column(String(64))
    index_code: Mapped[str | None] = mapped_column(String(64))
    index_class_code: Mapped[str | None] = mapped_column(String(64))
    index_class_name: Mapped[str | None] = mapped_column(String(255))
    period_end_date: Mapped[date | None] = mapped_column(Date)
    detail_payload: Mapped[dict | None] = mapped_column(JSON)


class DartAuditSignal(Base, TimestampMixin):
    __tablename__ = 'dart_audit_signals'
    __table_args__ = (
        UniqueConstraint('rcept_no', name='uq_dart_audit_signals_rcept_no'),
        Index('ix_dart_audit_signals_stock_receipt', 'stock_code', 'receipt_date'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    disclosure_event_id: Mapped[int | None] = mapped_column(ForeignKey('dart_disclosure_events.id', ondelete='SET NULL'))
    rcept_no: Mapped[str] = mapped_column(String(32), nullable=False)
    corp_code: Mapped[str] = mapped_column(String(16), nullable=False)
    stock_code: Mapped[str | None] = mapped_column(String(16))
    corp_name: Mapped[str] = mapped_column(String(255), nullable=False)
    receipt_date: Mapped[date | None] = mapped_column(Date)
    report_nm: Mapped[str | None] = mapped_column(String(255))
    opinion_code: Mapped[str | None] = mapped_column(String(32))
    opinion_label: Mapped[str | None] = mapped_column(String(64))
    has_audit_issue: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    source_section: Mapped[str | None] = mapped_column(String(255))
    evidence_text: Mapped[str | None] = mapped_column(Text)
    payload: Mapped[dict | None] = mapped_column(JSON)


class DartDilutionSignal(Base, TimestampMixin):
    __tablename__ = 'dart_dilution_signals'
    __table_args__ = (
        UniqueConstraint('rcept_no', name='uq_dart_dilution_signals_rcept_no'),
        Index('ix_dart_dilution_signals_stock_receipt', 'stock_code', 'receipt_date'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    disclosure_event_id: Mapped[int | None] = mapped_column(ForeignKey('dart_disclosure_events.id', ondelete='SET NULL'))
    rcept_no: Mapped[str] = mapped_column(String(32), nullable=False)
    corp_code: Mapped[str] = mapped_column(String(16), nullable=False)
    stock_code: Mapped[str | None] = mapped_column(String(16))
    corp_name: Mapped[str] = mapped_column(String(255), nullable=False)
    receipt_date: Mapped[date | None] = mapped_column(Date)
    report_nm: Mapped[str | None] = mapped_column(String(255))
    signal_type: Mapped[str] = mapped_column(String(64), nullable=False)
    has_dilution_signal: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    security_type: Mapped[str | None] = mapped_column(String(64))
    reason: Mapped[str | None] = mapped_column(String(255))
    payload: Mapped[dict | None] = mapped_column(JSON)


class MarketNewsItem(Base, TimestampMixin):
    """One article returned for one market/business-line news topic.

    ``first_seen_at`` is when Core first observed it (the point-in-time
    cutoff); ``published_at`` is the publisher's time when known.
    """

    __tablename__ = 'market_news_items'
    __table_args__ = (
        UniqueConstraint('topic_key', 'url_hash', name='uq_market_news_items_topic_url'),
        Index('ix_market_news_items_topic_published', 'topic_key', 'published_at'),
        Index('ix_market_news_items_published_at', 'published_at'),
        Index('ix_market_news_items_first_seen_at', 'first_seen_at'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    topic_key: Mapped[str] = mapped_column(String(64), nullable=False)
    region: Mapped[str] = mapped_column(String(16), nullable=False)
    provider: Mapped[str] = mapped_column(String(64), nullable=False)
    url: Mapped[str] = mapped_column(Text, nullable=False)
    url_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    title: Mapped[str] = mapped_column(Text, nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    first_seen_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    payload: Mapped[dict | None] = mapped_column(JSON)


class SymbolIndustryProfile(Base, TimestampMixin):
    """Industry and business line of one symbol from ``effective_from`` on.

    A new row is written only when the KSIC code or business line changes,
    so past dates can be classified with what was known then.
    """

    __tablename__ = 'symbol_industry_profiles'
    __table_args__ = (
        UniqueConstraint('symbol', 'effective_from', name='uq_symbol_industry_profiles_symbol_from'),
        Index('ix_symbol_industry_profiles_business_line', 'business_line'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    symbol: Mapped[str] = mapped_column(String(16), nullable=False, index=True)
    corp_code: Mapped[str | None] = mapped_column(String(16))
    corp_name: Mapped[str | None] = mapped_column(String(255))
    ksic_code: Mapped[str | None] = mapped_column(String(16))
    krx_sector: Mapped[str | None] = mapped_column(String(64))
    business_line: Mapped[str] = mapped_column(String(64), nullable=False)
    line_source: Mapped[str] = mapped_column(String(32), nullable=False)
    effective_from: Mapped[date] = mapped_column(Date, nullable=False)
    last_verified_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    payload: Mapped[dict | None] = mapped_column(JSON)


class MacroSeriesHistory(Base, TimestampMixin):
    """Research history of macro series with the date each value became public.

    ``released_on`` comes from ALFRED first releases where FRED serves them
    (``release_basis='alfred_initial_release'``); dense daily market series
    are public the same US day after the close (``'same_day_close'``).
    """

    __tablename__ = 'macro_series_history'
    __table_args__ = (
        UniqueConstraint('source', 'series_id', 'observation_date', name='uq_macro_series_history_obs'),
        Index('ix_macro_series_history_series_released', 'series_id', 'released_on'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    series_id: Mapped[str] = mapped_column(String(64), nullable=False)
    observation_date: Mapped[date] = mapped_column(Date, nullable=False)
    value: Mapped[float] = mapped_column(Numeric(24, 8), nullable=False)
    released_on: Mapped[date] = mapped_column(Date, nullable=False)
    release_basis: Mapped[str] = mapped_column(String(32), nullable=False)
    fetched_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class BusinessLineDailyMetric(Base, TimestampMixin):
    """Equal-weight daily return of one business line against the market."""

    __tablename__ = 'business_line_daily_metrics'
    __table_args__ = (
        UniqueConstraint('trade_date', 'business_line', name='uq_business_line_daily_metrics_day_line'),
        Index('ix_business_line_daily_metrics_line_day', 'business_line', 'trade_date'),
    )

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    trade_date: Mapped[date] = mapped_column(Date, nullable=False)
    business_line: Mapped[str] = mapped_column(String(64), nullable=False)
    symbols: Mapped[int] = mapped_column(Integer, nullable=False)
    ew_return: Mapped[float] = mapped_column(Numeric(18, 10), nullable=False)
    market_ew_return: Mapped[float] = mapped_column(Numeric(18, 10), nullable=False)
    excess_return: Mapped[float] = mapped_column(Numeric(18, 10), nullable=False)
    advancers_ratio: Mapped[float] = mapped_column(Numeric(10, 6), nullable=False)
    turnover: Mapped[float | None] = mapped_column(Numeric(24, 2))
    turnover_share: Mapped[float | None] = mapped_column(Numeric(10, 6))
    classification_basis: Mapped[str] = mapped_column(String(32), nullable=False)


class MonitoringWaitView(Base):
    """Display observations only. Never supplies order or sizing authority."""
    __tablename__ = 'monitoring_wait_views'

    market_date: Mapped[date] = mapped_column(Date, primary_key=True)
    source_market_date: Mapped[date] = mapped_column(Date, nullable=False)
    revision: Mapped[str] = mapped_column(String(64), nullable=False)
    observations: Mapped[list] = mapped_column(JSON, nullable=False)
    built_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
