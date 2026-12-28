"""Verify stored publications before accepting a split, same-day KRX price run."""

from datetime import date

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.db import session_scope
from app.market.daily_bar import valid_daily_ohlcv, verified_daily_turnover
from app.market.price_basis import RESET_SOURCE, SECTOR_RESET_SOURCE

# One snapshot of both owners. Each table is unique by trading day and symbol.
# A zero-volume bar can be valid even when the stock failed the risk filter.
_PUBLICATIONS = text("""
    WITH runs AS MATERIALIZED (
        SELECT id, started_at, completed_at, run_metadata::jsonb->'turnover_unpaired_by_date'->CAST(:day AS text) AS unpaired
        FROM eod_collection_runs WHERE trade_date=:day AND market='KRX' AND source='pykrx'
    )
    SELECT s.symbol, b.eod_run_id, b.volume, b.turnover, b.open_price, b.close_price, b.low_price,
           b.high_price, runs.unpaired->s.symbol = to_jsonb(b.volume) AS documented
    FROM daily_price_bars b JOIN symbols s ON s.id=b.symbol_id
    JOIN runs ON runs.id=b.eod_run_id
    JOIN daily_price_contexts c ON c.symbol_id=b.symbol_id AND c.market_date=:day
    JOIN daily_technical_snapshots t ON t.symbol_id=b.symbol_id AND t.market_date=:day
    JOIN daily_action_summaries a ON a.symbol_id=b.symbol_id AND a.market_date=:day
    JOIN daily_market_risk_snapshots k ON k.symbol_id=b.symbol_id AND k.market_date=:day
    JOIN daily_market_risk_filter_results m ON m.symbol_id=b.symbol_id AND m.market_date=:day
    WHERE b.trade_date=:day AND b.source='pykrx' AND c.source=b.source AND t.source=b.source AND a.source=b.source
      AND c.eod_run_id=b.eod_run_id AND t.eod_run_id=b.eod_run_id AND a.eod_run_id=b.eod_run_id
      AND m.eod_run_id=b.eod_run_id AND k.eod_run_id=b.eod_run_id
      AND c.context_payload::jsonb @> jsonb_build_object(
          'trade_date',b.trade_date,'open_price',b.open_price,'high_price',b.high_price,
          'low_price',b.low_price,'close_price',b.close_price,'volume',b.volume,'turnover',b.turnover)
      AND ((c.context_payload->>'source'=b.source AND (c.context_payload->>'captured_at')::timestamptz=b.captured_at)
           OR (c.context_payload->>'source' IN (:sector_reset,:reset) AND
               (c.context_payload->>'captured_at')::timestamptz BETWEEN b.captured_at AND c.captured_at))
      AND runs.started_at<=b.captured_at AND runs.started_at<=k.captured_at
      AND (runs.completed_at IS NULL OR greatest(m.captured_at,a.captured_at)<=runs.completed_at)
      AND b.captured_at<=c.captured_at AND c.captured_at<=t.captured_at AND t.captured_at<=a.captured_at
      AND t.close_price=b.close_price AND t.volume=b.volume AND a.technical_snapshot_id=t.id
      AND t.signal_payload::jsonb @> jsonb_build_object(
          'symbol',s.symbol,'market_date',b.trade_date,'source',b.source,'close_price',b.close_price,
          'volume',jsonb_build_object('current',b.volume),'price_bar_context',c.context_payload)
      AND a.summary_payload::jsonb @> jsonb_build_object('symbol',s.symbol,'market_date',b.trade_date)
      AND k.source='kis_quote2_snapshot_v1' AND k.market_code='J' AND k.source_endpoint='inquire-price-2'
      AND k.snapshot_payload::jsonb @> jsonb_build_object(
          'feature_version',k.source,'market_code',k.market_code,'source_endpoint',k.source_endpoint)
      AND k.snapshot_payload->'raw'->>'stck_prpr' ~ '^[1-9][0-9]*$'
      AND m.source='kis_market_risk_v1' AND m.captured_at>=k.captured_at
      AND m.filter_payload::jsonb @> jsonb_build_object(
          'feature_version',m.source,'snapshot_source',k.source,'snapshot_feature_version',k.source,
          'snapshot_market_date',k.market_date,'snapshot_market_code',k.market_code,
          'snapshot_source_endpoint',k.source_endpoint)
      AND (m.filter_payload->>'snapshot_captured_at')::timestamptz=k.captured_at
      AND m.passed_filter=(json_array_length(m.filter_payload->'blocking_reasons')=0)
      AND m.watchlist_flagged=(json_array_length(m.filter_payload->'watchlist_reasons')>0)
      AND (m.is_trade_halted,m.is_management_item,m.is_investment_caution,m.is_short_overheated,
           m.is_short_sale_overheated,m.is_dishonest_disclosure,m.is_vi_triggered,m.vi_class_code,
           m.market_warning_code,m.market_warning_name,m.short_overheat_class_code)
          IS NOT DISTINCT FROM
          (k.is_trade_halted,k.is_management_item,k.is_investment_caution,k.is_short_overheated,
           k.is_short_sale_overheated,k.is_dishonest_disclosure,k.is_vi_triggered,k.vi_class_code,
           k.market_warning_code,k.market_warning_name,k.short_overheat_class_code)
      AND NOT EXISTS (
          SELECT 1 FROM dart_fundamentals_refresh_runs WHERE market_date=:day
          UNION ALL SELECT 1 FROM daily_piotroski_filter_results WHERE market_date=:day
          UNION ALL SELECT 1 FROM daily_momentum_factor_results WHERE market_date=:day
          UNION ALL SELECT 1 FROM daily_value_factor_results WHERE market_date=:day
          UNION ALL SELECT 1 FROM daily_low_risk_factor_results WHERE market_date=:day
          UNION ALL SELECT 1 FROM daily_beta_factor_results WHERE market_date=:day
          UNION ALL SELECT 1 FROM daily_advanced_value_factor_results WHERE market_date=:day
          UNION ALL SELECT 1 FROM daily_unified_value_factor_results WHERE market_date=:day
          UNION ALL SELECT 1 FROM daily_quality_factor_results WHERE market_date=:day
          UNION ALL SELECT 1 FROM daily_composite_factor_results WHERE market_date=:day
          UNION ALL SELECT 1 FROM daily_signal_features WHERE market_date=:day
      )
""")


def split_price_publications_match(*, market_date: str, owners: dict[str, int], positive_volume: set[str]) -> bool:
    """All numeric prerequisites must belong to the expected per-symbol EOD attempt."""
    if not owners or not positive_volume or any(type(v) is not int or v <= 0 for v in owners.values()):
        return False
    try:
        params = {
            'day': date.fromisoformat(market_date),
            'sector_reset': SECTOR_RESET_SOURCE,
            'reset': RESET_SOURCE,
        }
        with session_scope(statement_timeout_ms=5000, lock_timeout_ms=500) as db:
            db.execute(text('SET TRANSACTION READ ONLY'))
            rows = db.execute(_PUBLICATIONS, params).mappings().all()
    except (ValueError, SQLAlchemyError):
        return False
    if len(rows) != len(owners) or {r['symbol']: r['eod_run_id'] for r in rows} != owners:
        return False
    if {r['symbol'] for r in rows if r['volume'] > 0} != positive_volume:
        return False
    for row in rows:
        if not valid_daily_ohlcv(row):
            return False
        if not row['volume'] or (row['turnover'] == 0 and row['documented']):
            continue
        if (
            verified_daily_turnover(
                low=row['low_price'],
                high=row['high_price'],
                volume=row['volume'],
                source_volume=row['volume'],
                amount=row['turnover'],
            )
            is None
        ):
            return False
    return True
