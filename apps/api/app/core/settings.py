from datetime import date
from decimal import Decimal
from typing import Literal, Optional

from pydantic import AliasChoices, Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        case_sensitive=False,
        extra='ignore',
    )

    app_name: str = 'kai-trading-core-api'
    app_env: str = 'development'
    app_debug: bool = True
    # Comma-separated browser origins allowed by CORS. The default '*' keeps the
    # historical permissive behavior for local development; set explicit
    # origins (for example the operator UI origin) before exposing the API.
    cors_allowed_origins: str = '*'
    upstream_bearer_token: Optional[str] = None
    api_request_logging_enabled: bool = True
    upstream_http_logging_enabled: bool = True
    app_log_level: str = 'INFO'
    api_log_directory: str = 'var/log'
    api_request_log_file_name: str = 'api-requests.log'
    upstream_http_log_file_name: str = 'upstream-http.log'
    api_log_rotation_max_bytes: int = 20 * 1024 * 1024
    api_log_rotation_backup_count: int = 10
    startup_maintenance_enabled: bool = True
    background_runner_enabled: bool = True
    # Parse optional strategy configuration in its job, so bad values cannot stop Core startup.
    us_rebound_mode: str = 'disabled'
    us_rebound_enabled_from: Optional[str] = None
    us_rebound_state_dir: str = 'var/us-index-preopen'
    us_rebound_execution_enabled: str | bool = False
    us_rebound_execution_account_reference: Optional[str] = None
    us_rebound_execution_policy_file: Optional[str] = None
    us_rebound_execution_destination_base_url: Optional[str] = None
    us_rebound_execution_bearer_token: Optional[str] = None
    us_rebound_execution_authority_id: Optional[str] = None
    us_rebound_execution_authority_until: Optional[str] = None
    # Hourly read-only check that the latest trading day's derived tables cover the
    # price-bar universe (see app/internal/daily_coverage_audit.py). It only logs and
    # reports through the runner snapshot; it never changes pipeline behavior.
    daily_coverage_audit_enabled: bool = True
    # First market date decided by the current generation of trading agents (personas
    # and decider contracts replaced on 2026-11-07, #705/#707). Agent-performance
    # measurements (signal lab agent rows, the postmortem analyst) never pool rows from
    # before this date with rows after it. Move it forward whenever the agents are
    # replaced again; leave it unset to pool everything.
    agent_generation_start_date: Optional[date] = date(2026, 11, 7)
    # Once per finalized session, compare a date-seeded sample of stored daily bars
    # with past-date KRX regular-session OHLC (one ticker frame per market)
    # and warn on a price difference (see app/eod/daily_bar_reconciliation.py). Read-only.
    daily_bar_reconciliation_enabled: bool = True
    # Weekly agent improvement loop (docs/AGENT_IMPROVEMENT_LOOP.md), started by the
    # background runner on Saturday from 09:00 KST, once per ISO week.
    agent_improvement_loop_enabled: bool = True
    # Independent weekly monitor-learning report: Saturday 09:00 KST with catch-up,
    # checked hourly without gating the daily pipeline or trading readiness.
    monitor_learning_enabled: bool = True
    daily_bar_reconciliation_sample_size: int = Field(default=3000, ge=1, le=3000)

    db_auto_upgrade: bool = True
    database_url: Optional[str] = None
    db_pool_size: int = Field(default=10, ge=1, le=200)
    db_max_overflow: int = Field(default=10, ge=0, le=200)
    db_pool_timeout_seconds: int = Field(default=5, ge=1, le=120)
    db_pool_recycle_seconds: int = Field(default=900, ge=0, le=86_400)
    db_pool_use_lifo: bool = True
    db_connect_timeout_seconds: int = Field(default=5, ge=1, le=120)
    db_healthcheck_timeout_seconds: float = Field(default=2.0, gt=0, le=30)
    db_long_checkout_warning_seconds: float = Field(default=10.0, gt=0, le=3600)
    db_statement_timeout_ms: int = 3000
    db_lock_timeout_ms: int = 5000
    agent_feedback_db_statement_timeout_ms: int = Field(default=30_000, ge=3_000, le=300_000)
    agent_feedback_db_lock_timeout_ms: int = Field(default=15_000, ge=1_000, le=120_000)
    signal_decider_db_statement_timeout_ms: int = Field(default=300_000, ge=3_000, le=900_000)
    signal_decider_db_lock_timeout_ms: int = Field(default=30_000, ge=1_000, le=120_000)
    price_bar_repair_db_statement_timeout_ms: int = Field(
        default=300_000,
        ge=60_000,
        le=900_000,
    )
    db_pool_watchdog_enabled: bool = False
    db_pool_watchdog_cancel_enabled: bool = False
    db_pool_watchdog_interval_seconds: float = 10.0
    db_pool_watchdog_cancel_after_seconds: int = 30
    db_pool_watchdog_active_connection_threshold: int = 8
    db_pool_watchdog_cancel_limit: int = 10
    postgres_host: str = 'localhost'
    postgres_port: int = 5432
    postgres_db: str = 'kai_trading'
    postgres_user: str = 'kai_trading_app'
    postgres_password: str = 'kai_trading_dev'

    kis_app_key: str = ''
    kis_app_secret: str = ''
    kis_base_url: str = 'https://openapi.koreainvestment.com:9443'
    kis_mock_base_url: str = 'https://openapivts.koreainvestment.com:29443'
    kis_use_mock: bool = True
    market_snapshot_kis_use_real: bool = True
    market_snapshot_refresh_interval_seconds: int = 3600
    market_snapshot_open_drive_refresh_interval_seconds: int = Field(default=15, ge=10, le=600)
    market_snapshot_open_drive_max_age_seconds: int = Field(default=360, ge=60, le=900)
    market_snapshot_investor_flow_refresh_interval_seconds: int = Field(default=300, ge=60, le=3600)
    kis_hts_id: str = ''
    kis_token_refresh_margin_seconds: int = Field(default=300, ge=0, le=172_799)
    kis_token_failure_cooldown_seconds: int = Field(default=60, ge=60, le=3600)
    kis_token_request_timeout_seconds: int = Field(default=15, ge=1, le=120)
    kis_token_issuance_lease_seconds: int = Field(default=90, ge=75, le=3600)
    kis_token_min_issue_interval_seconds: int = Field(default=60, ge=60, le=3600)
    kis_token_cache_directory: str = '~/.cache/kai-trading/kis-oauth-tokens'
    # Minimum spacing between Core's KIS REST requests (seconds); 0 disables the
    # limiter. Independent caller pacing remains in addition to the same-host
    # per-application REST budget shared with Exec through the OAuth cache directory.
    kis_min_request_interval_seconds: float = Field(default=0.1, ge=0, le=10, allow_inf_nan=False)
    kis_shared_rest_real_interval_seconds: float = Field(default=0.1, ge=0.1, le=10, allow_inf_nan=False)
    kis_shared_rest_demo_interval_seconds: float = Field(default=1.0, ge=1.0, le=10, allow_inf_nan=False)
    kis_ledger_read_min_interval_seconds: float = Field(default=1.0, ge=0, le=10, allow_inf_nan=False)
    kis_realtime_trending_cache_ttl_seconds: int = 20
    kis_realtime_order_notice_enabled: bool = True
    kis_realtime_price_enabled: bool = True
    krx_research_tape_dir: str = ''
    krx_opening_panel_dir: str = ''
    kis_realtime_price_tr_id: str = 'H0STCNT0'
    kis_realtime_price_max_subscriptions: int = 40
    kis_realtime_price_subscription_refresh_seconds: float = 30.0
    kis_realtime_price_idle_poll_seconds: float = 5.0
    kis_realtime_price_stale_after_seconds: float = Field(
        default=30.0,
        gt=0,
        le=300,
        allow_inf_nan=False,
    )
    kis_realtime_price_subscribe_pause_seconds: float = 0.05
    kis_realtime_price_unsubscribe_tr_type: str = '2'
    kis_realtime_price_sse_interval_seconds: float = 1.0
    kis_realtime_ws_url: str = 'ws://ops.koreainvestment.com:21000'
    kis_realtime_mock_ws_url: str = 'ws://ops.koreainvestment.com:31000'
    kis_realtime_reconnect_base_delay_seconds: float = 3.0
    kis_realtime_reconnect_max_delay_seconds: float = 30.0
    us_equity_price_prefilter_cap: int = Field(default=600, ge=50, le=3000)
    us_equity_ranking_max_pages: int = Field(default=3, ge=1, le=20)
    us_equity_history_max_pages: int = Field(default=4, ge=1, le=10)
    us_equity_history_concurrency: int = Field(default=2, ge=1, le=10)
    us_equity_history_request_pause_seconds: float = Field(default=0.12, ge=0, le=5)
    us_equity_sec_concurrency: int = Field(default=8, ge=1, le=10)
    kis_order_reconcile_enabled: bool = True
    kis_order_reconcile_startup_enabled: bool = True
    kis_order_reconcile_on_reconnect_enabled: bool = True
    kis_order_reconcile_interval_seconds: int = 300
    kis_order_reconcile_stale_after_minutes: int = 15
    kis_order_reconcile_recent_days: int = 3
    kis_order_reconcile_batch_limit: int = 100
    kis_intraday_snapshot_enabled: bool = True
    kis_intraday_snapshot_market_code: str = 'J'
    kis_intraday_snapshot_max_ranking_pages: int = 2
    kis_intraday_snapshot_news_pages: int = 2
    kis_intraday_snapshot_news_limit: int = 5
    portfolio_account_references: str = ''
    portfolio_summary_cache_ttl_seconds: int = 60
    # Core-side direct broker order routes (POST /trading/orders/buy, /sell and
    # /{id}/amend). Normal trading is delegated to kai-trading-exec, so these
    # stay closed unless an operator deliberately opens them. Cancel is a
    # risk-reducing action and is not gated.
    trading_direct_order_api_enabled: bool = False
    signal_decider_next_open_enabled: bool = False
    signal_decider_next_open_dry_run: bool = True
    signal_decider_next_open_account_targets: str = ''
    core_quantity_sizing_enabled: bool = True
    signal_rebound_enabled: bool = False
    core_quantity_expectancy_enabled: bool = False
    core_quantity_stock_strength_enabled: bool = False
    core_quantity_refresh_seconds: int = Field(default=7200, ge=60, le=86400)
    core_quantity_event_refresh_seconds: int = Field(default=300, ge=60, le=7200)
    core_quantity_risk_fraction: float = Field(default=0.015, gt=0, le=0.015, allow_inf_nan=False)
    core_quantity_max_symbol_fraction: float = Field(default=0.30, gt=0, le=1, allow_inf_nan=False)
    signal_decider_next_open_min_confidence_score_10: float = Field(
        default=6.0,
        ge=0,
        le=10,
        allow_inf_nan=False,
    )
    signal_decider_next_open_min_expected_return_pct: float = Field(
        default=0.0,
        ge=0,
        allow_inf_nan=False,
    )
    signal_decider_next_open_min_reward_risk_ratio: float = Field(default=1.30, gt=0, le=10)
    signal_decider_next_open_non_spread_round_trip_cost_bps: float = Field(
        default=50.0,
        ge=0,
        le=1000,
    )
    signal_decider_next_open_require_active_policy: bool = True
    signal_decider_next_open_block_on_data_warnings: bool = True
    signal_decider_next_open_require_target_and_stop: bool = True
    signal_decider_exec_integration_mode: str = 'disabled'
    signal_decider_exec_base_url: str = 'http://127.0.0.1:8010'
    signal_decider_exec_bearer_token: Optional[str] = None
    signal_decider_exec_dispatch_source: Literal['kai-trading-core'] = 'kai-trading-core'
    signal_decider_exec_runtime_mode: str = 'mock'
    signal_decider_exec_request_timeout_seconds: float = 10.0
    us_equity_execution_enabled: bool = False
    us_equity_exec_max_candidates: int = Field(default=10, ge=1, le=80)
    us_equity_exec_per_symbol_budget_usd: Decimal = Field(default=Decimal('100'), gt=0)
    us_equity_exec_min_confidence_score_10: float = Field(default=7.0, ge=1, le=10)
    us_equity_exec_min_reward_risk_ratio: float = Field(default=1.5, gt=0, le=10)
    us_equity_exec_limit_buffer_pct: Decimal = Field(default=Decimal('0.50'), ge=0, le=5)
    us_equity_auto_pipeline_enabled: bool = False
    us_equity_auto_pipeline_local_time: str = '18:00'
    us_equity_auto_pipeline_interval_seconds: int = Field(default=60, ge=15, le=3600)
    us_equity_auto_pipeline_exec_dry_run: bool = True
    us_equity_auto_pipeline_stale_after_minutes: int = Field(default=180, ge=30, le=1440)
    signal_decider_exec_dashboard_cache_ttl_seconds: int = 5
    signal_decider_exec_dashboard_refresh_debounce_seconds: float = 15.0
    signal_decider_exec_dashboard_refresh_timeout_seconds: float = 30.0
    signal_decider_intraday_auto_sell_enabled: bool = False
    signal_decider_intraday_auto_sell_dry_run: bool = True
    signal_decider_intraday_auto_sell_cooldown_seconds: int = 120

    bok_ecos_api_key: str = Field(
        default='',
        validation_alias=AliasChoices('BOK_ECOS_API_KEY', 'BOK_API_KEY'),
    )
    bok_ecos_base_url: str = Field(
        default='https://ecos.bok.or.kr/api',
        validation_alias=AliasChoices('BOK_ECOS_BASE_URL', 'BOK_BASE_URL'),
    )

    koreaexim_api_key: str = ''
    koreaexim_base_url: str = 'https://oapi.koreaexim.go.kr/site/program/financial/exchangeJSON'
    koreaexim_fallback_days: int = 2

    # Optional TimesFM 3.0 research evidence for the two final deciders.
    # Model dependencies live in the optional worker environment, not base API requirements.
    timesfm_enabled: bool = False
    timesfm_python_executable: str = ''
    timesfm_context_length: int = Field(default=512, ge=128, le=2048)
    timesfm_min_context_length: int = Field(default=128, ge=32, le=2048)
    timesfm_batch_size: int = Field(default=32, ge=1, le=32)
    timesfm_timeout_seconds: float = Field(default=120.0, gt=0, le=600)

    macro_context_enabled: bool = True
    macro_context_refresh_min_interval_hours: int = 24
    macro_context_stale_after_hours: int = 72
    macro_context_request_timeout_seconds: float = 15.0
    macro_context_world_bank_enabled: bool = True
    macro_context_world_bank_base_url: str = 'https://api.worldbank.org/v2'
    macro_context_world_bank_country: str = 'KOR'
    macro_context_world_bank_series: str = 'NY.GDP.MKTP.KD.ZG,FP.CPI.TOTL.ZG,SL.UEM.TOTL.ZS'
    macro_context_world_bank_mrnev: int = 1
    macro_context_fred_enabled: bool = True
    macro_context_fred_series: str = 'DEXKOUS,DFF,DGS10,DGS2,T10Y2Y,VIXCLS,BAMLH0A0HYM2,DCOILWTICO,CPIAUCSL,UNRATE'
    fred_api_key: str = ''
    fred_base_url: str = 'https://api.stlouisfed.org'

    upbit_base_url: str = 'https://api.upbit.com'
    upbit_request_timeout_seconds: float = 10.0
    upbit_market_whitelist: str = 'KRW-BTC,KRW-ETH'

    naver_search_client_id: str = ''
    naver_search_client_secret: str = ''
    naver_search_base_url: str = 'https://openapi.naver.com/v1/search/news.json'
    external_news_default_display: int = 10
    external_news_request_timeout_seconds: float = 10.0
    external_news_context_enabled: bool = True
    external_news_context_limit: int = 3
    external_news_context_lookback_days: int = 14
    external_news_collect_throttle_seconds: float = 0.15
    market_news_enabled: bool = True
    market_news_collect_interval_minutes: int = 60
    market_news_display: int = 50

    dart_api_key: str = ''
    dart_base_url: str = 'https://opendart.fss.or.kr/api'
    dart_corp_code_cache_ttl_seconds: int = 86400
    dart_corp_code_cache_file: str = '~/.cache/kai-trading/dart/corp-codes.xml'
    dart_sync_recent_days: int = 7
    dart_sync_page_count: int = 100
    dart_fundamentals_min_business_year: int = 2015
    dart_fundamentals_default_report_code: str = '11011'
    dart_fundamentals_default_fs_div: str = 'CFS'
    dart_fundamentals_daily_retry_cycles: int = 3
    dart_fundamentals_event_timeout_seconds: int = 60
    # Annual-report capture downloads and parses the audit document first. Large
    # filings (financial holdings' amended reports) measured 73-120s, so the
    # generic 60s limit made them time out on every retry, forever.
    dart_fundamentals_annual_event_timeout_seconds: int = Field(default=240, ge=1, le=900)
    dart_fundamentals_stale_run_minutes: int = 60
    dart_fundamentals_daily_initial_backfill_enabled: bool = False
    dart_global_share_issuance_enabled: bool = False
    # Probe every symbol without fundamentals daily (~140 on 2026-11-06). A
    # limit below that count left a rotating handful as retry debt each day,
    # so the DART stage was partial every day.
    dart_fundamentals_daily_missing_symbol_probe_limit: int = Field(default=500, ge=0, le=500)
    # Post-close gap fill (docs/DATA_GAP_FILL.md). On by default since
    # 2026-11-08 (operator decision): detects gaps and repairs the Tier A kinds
    # under the existing writer fences; Tier B price rewrites stay report-only.
    data_gap_fill_enabled: bool = True
    data_gap_fill_apply: bool = True
    data_gap_fill_lookback_trading_days: int = Field(default=10, ge=1, le=60)
    data_gap_fill_window_start: str = Field(default='16:00', pattern=r'^\d{2}:\d{2}$')
    data_gap_fill_window_end: str = Field(default='18:00', pattern=r'^\d{2}:\d{2}$')
    data_gap_fill_min_interval_seconds: int = Field(default=1800, ge=60)
    data_gap_fill_budget_seconds: int = Field(default=900, ge=30, le=3600)
    data_gap_fill_failure_cooldown_seconds: int = Field(default=6 * 3600, ge=60)
    data_gap_fill_provider_check_sessions: int = Field(default=2, ge=0, le=10)
    # A symbol with no positive-volume bar over this many consecutive market
    # sessions is treated as not tradable (trading halt, long suspension,
    # wind-down) and is kept out of candidate screening. Data collection keeps
    # running so a resumption clears the exclusion by itself.
    market_risk_dormant_lookback_trading_days: int = Field(default=10, ge=3, le=60)
    dart_fundamentals_daily_incremental_lookback_days: int = 45
    dart_fundamentals_daily_stale_drain_limit: int = Field(default=100, ge=0, le=500)

    sec_edgar_user_agent: str = ''
    sec_edgar_data_base_url: str = 'https://data.sec.gov'
    sec_edgar_www_base_url: str = 'https://www.sec.gov'
    sec_edgar_request_timeout_seconds: float = 20.0
    sec_edgar_requests_per_second: float = Field(default=8.0, gt=0, le=10)

    nasdaq_trader_base_url: str = 'https://www.nasdaqtrader.com'
    nasdaq_trader_request_timeout_seconds: float = 20.0
    us_equity_universe_min_nasdaq_rows: int = 1_000
    us_equity_universe_min_kis_rows: int = 1_000
    us_equity_universe_min_sec_rows: int = 1_000
    us_equity_universe_min_integrated_rows: int = 100

    kis_overseas_master_base_url: str = 'https://new.real.download.dws.co.kr'
    kis_overseas_master_request_timeout_seconds: float = 30.0

    eod_auto_pykrx_enabled: bool = True
    eod_auto_pykrx_poll_seconds: int = 60
    eod_auto_pykrx_after_close_minutes: int = Field(default=280, ge=280, le=1_440)
    eod_auto_pykrx_markets: str = 'KOSPI,KOSDAQ'
    eod_auto_pykrx_refresh_universe: bool = True
    eod_auto_pykrx_stale_run_minutes: int = 30
    eod_auto_pykrx_expired_current_only_admission_enabled: bool = False
    eod_pykrx_request_timeout_seconds: int = 20
    eod_pykrx_enrichment_pause_seconds: float = 0.05
    eod_pykrx_enrichment_retry_count: int = 2
    eod_pykrx_enrichment_retry_backoff_seconds: float = 0.5

    openclaw_base_url: str = 'http://127.0.0.1:18789'
    openclaw_gateway_token: Optional[str] = None
    openclaw_state_dir: str = '~/.openclaw'
    openclaw_signal_decider_expected_model: str = 'openai/gpt-6.1-sol'
    openclaw_short_term_decider_expected_model: str = 'openai/gpt-6.1-sol'
    openclaw_agent_timeout_seconds: float = 0.0

    side_agents_output_dir: str = ''
    side_agents_timeout_seconds: float = 900.0
    side_agents_max_daily_attempts: int = 3
    side_agents_news_max_symbols: int = 30
    side_agents_news_batch_size: int = 10
    side_agents_news_lookback_hours: int = 36
    openclaw_agent_max_retries: int = 0
    openclaw_agent_retry_backoff_seconds: float = 30.0
    openclaw_agent_min_dispatch_interval_seconds: float = Field(
        default=0.0,
        ge=0.0,
        le=3_600.0,
    )
    openclaw_agent_rate_limit_fallback_cooldown_seconds: int = Field(
        default=900,
        ge=1,
        le=7 * 24 * 60 * 60,
    )
    openclaw_agent_parallel_subtasks: int = 1
    openclaw_agent_symbol_chunk_size: int = 1
    krx_daily_codex_enabled: bool = False
    krx_daily_technical_codex_enabled: bool = False
    krx_codex_decider_binary: str = 'codex'
    krx_codex_decider_parallel_subtasks: int | None = Field(default=None, ge=1, le=3)
    openclaw_agent_max_prompt_chars: int = 125_000
    openclaw_feedback_trigger_after_fundamentals_refresh: bool = False
    openclaw_feedback_retry_max_cycles: int = 3
    openclaw_feedback_retry_outer_batch_size: int = 20
    openclaw_feedback_broad_candidate_cap_percentile: float = Field(
        default=0.10,
        validation_alias=AliasChoices(
            'OPENCLAW_FEEDBACK_BROAD_CANDIDATE_CAP_PERCENTILE',
            'OPENCLAW_FEEDBACK_CANDIDATE_CAP_PERCENTILE',
        ),
    )
    openclaw_feedback_broad_candidate_cap_min_symbols: int = Field(
        default=150,
        validation_alias=AliasChoices(
            'OPENCLAW_FEEDBACK_BROAD_CANDIDATE_CAP_MIN_SYMBOLS',
            'OPENCLAW_FEEDBACK_CANDIDATE_CAP_MIN_SYMBOLS',
        ),
    )
    openclaw_feedback_broad_candidate_cap_max_symbols: int = Field(
        default=200,
        validation_alias=AliasChoices(
            'OPENCLAW_FEEDBACK_BROAD_CANDIDATE_CAP_MAX_SYMBOLS',
            'OPENCLAW_FEEDBACK_CANDIDATE_CAP_MAX_SYMBOLS',
        ),
    )
    openclaw_feedback_candidate_cap_percentile: float = 0.10
    openclaw_feedback_candidate_cap_min_symbols: int = 150
    openclaw_feedback_candidate_cap_max_symbols: int = 300
    openclaw_feedback_role_cap_eod_summarizer: int = 200
    openclaw_feedback_role_cap_technical_summarizer: int = 150
    openclaw_feedback_role_cap_fundamental_summarizer: int = 120
    openclaw_feedback_role_cap_short_term_decider: int = 80
    openclaw_feedback_role_cap_signal_decider: int = 80
    openclaw_feedback_requested_scope_cap_bypass_max_symbols: int = 50
    openclaw_feedback_force_include_holdings_enabled: bool = True
    openclaw_feedback_force_include_active_watch_enabled: bool = True
    openclaw_feedback_force_include_prior_decisions_enabled: bool = True
    openclaw_feedback_force_include_prior_missed_opportunities_enabled: bool = True
    openclaw_feedback_force_include_prior_missed_opportunities_broad_scope_enabled: bool = False
    openclaw_feedback_force_include_abnormal_movement_broad_scope_enabled: bool = False
    openclaw_feedback_force_include_over_role_cap_broad_scope_enabled: bool = False
    openclaw_feedback_force_include_event_symbols_enabled: bool = True
    openclaw_feedback_upstream_reuse_enabled: bool = True
    openclaw_feedback_prior_block_history_enabled: bool = True
    openclaw_feedback_fast_path_bypass_prerequisite_gate: bool = False
    openclaw_agent_subtask_poll_seconds: float = 2.0
    openclaw_agent_batch_timeout_seconds: float = 300.0
    openclaw_agent_slot_cooldown_seconds: float = 600.0
    openclaw_dispatch_min_free_bytes: int = Field(
        default=20 * 1024 * 1024 * 1024,
        ge=0,
        le=10 * 1024 * 1024 * 1024 * 1024,
    )
    openclaw_session_cleanup_enabled: bool = True
    openclaw_session_cleanup_timeout_seconds: float = Field(
        default=30.0,
        gt=0,
        le=40,
    )
    openclaw_session_cleanup_batch_limit: int = Field(default=100, ge=1, le=1000)
    openclaw_session_cleanup_run_budget_seconds: float = Field(
        default=40.0,
        gt=0,
        le=40,
    )

    @field_validator('upstream_bearer_token', 'signal_decider_exec_bearer_token', 'us_rebound_execution_bearer_token', mode='before')
    @classmethod
    def normalize_optional_bearer_token(cls, value):
        if value is None:
            return None
        normalized = str(value).strip()
        return normalized or None

    @model_validator(mode='after')
    def apply_codex_decider_defaults(self):
        # Explicit role pins still win, including a deliberately invalid value (fail closed).
        if self.krx_daily_codex_enabled:
            for key in ('openclaw_signal_decider_expected_model', 'openclaw_short_term_decider_expected_model'):
                if key not in self.model_fields_set:
                    setattr(self, key, 'openai/gpt-6.3-astra')
        return self

    @model_validator(mode='after')
    def validate_market_snapshot_open_drive_timing(self):
        if (
            self.market_snapshot_open_drive_refresh_interval_seconds
            > self.market_snapshot_open_drive_max_age_seconds
        ):
            raise ValueError(
                'MARKET_SNAPSHOT_OPEN_DRIVE_REFRESH_INTERVAL_SECONDS cannot exceed '
                'MARKET_SNAPSHOT_OPEN_DRIVE_MAX_AGE_SECONDS'
            )
        return self

    @model_validator(mode='after')
    def validate_kis_token_issuance_timing(self):
        required_lease_seconds = (
            self.kis_token_request_timeout_seconds
            + self.kis_token_min_issue_interval_seconds
        )
        if self.kis_token_issuance_lease_seconds < required_lease_seconds:
            raise ValueError(
                'KIS_TOKEN_ISSUANCE_LEASE_SECONDS must be at least '
                'KIS_TOKEN_REQUEST_TIMEOUT_SECONDS + '
                'KIS_TOKEN_MIN_ISSUE_INTERVAL_SECONDS'
            )
        return self



settings = Settings()
