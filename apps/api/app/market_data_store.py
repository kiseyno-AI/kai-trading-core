from __future__ import annotations

import hashlib
import json
from contextlib import contextmanager
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Callable, Mapping, Sequence

from sqlalchemy import (
    Boolean,
    Numeric,
    and_,
    bindparam,
    case,
    cast,
    delete,
    func,
    select,
    text,
    true,
    update,
)
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import DataError, IntegrityError
from sqlalchemy.orm import aliased

from app.db import engine, session_scope
from app.db_models import (
    CurrentKISIntradaySnapshotCache,
    CurrentMarketSnapshotCache,
    CurrentQuoteCache,
    DailyActionSummary,
    DailyAdvancedValueFactorResult,
    DailyBetaFactorResult,
    DailyCompositeFactorResult,
    DailyLowRiskFactorResult,
    DailyMarketRiskFilterResult,
    DailyMarketRiskSnapshot,
    DailyMomentumFactorResult,
    DailyMarketParticipationContext,
    DailyPykrxEnrichmentRow,
    DailyPiotroskiFilterResult,
    DailyPriceBar,
    DailyPriceContext,
    DailyQualityFactorResult,
    DailySignalFeature,
    DailyTechnicalSnapshot,
    DailyTrendingRank,
    DailyUnifiedValueFactorResult,
    DailyValueFactorResult,
    EODCollectionRun,
    FavoriteSymbol,
    KISIntradaySnapshot,
    MarketStatusSnapshot,
    QuoteSnapshot,
    Symbol,
    TrackedSymbol,
)
from app.eod.finality import validate_finalized_krx_write_date
from app.eod.market_membership import (
    MARKET_MEMBERSHIP_SCHEMA_VERSION,
    has_master_fallback,
    market_membership_sha256,
    validate_market_membership_snapshot,
)
from app.market.clock import MarketState
from app.market.daily_bar import KRX_AFTER_MARKET_START, valid_daily_ohlcv, verified_daily_turnover
from app.market.symbol_codes import normalize_krx_short_code
from app.repositories.eod_run_repository import (
    advisory_eod_collection_lock,
    advisory_eod_collection_locks,
    complete_eod_collection_run,
    count_daily_action_summaries_for_live_symbols,
    count_daily_price_bars_for_date,
    count_daily_price_bars_for_live_symbols,
    count_daily_price_contexts_for_live_symbols,
    count_daily_technical_snapshots_for_live_symbols,
    count_eod_collection_runs,
    count_eod_run_persisted_symbols,
    count_live_symbols,
    create_eod_collection_run,
    daily_price_bar_writer_admission,
    daily_price_bar_has_current_eod_run_provenance,
    load_eod_run_persisted_symbols,
    load_eod_run_stage_counts,
    load_latest_available_daily_action_summary_date,
    load_latest_available_daily_price_trade_date,
    load_latest_available_daily_technical_snapshot_date,
    load_latest_eod_collection_run,
    load_recent_daily_price_trade_dates,
    update_eod_collection_run_progress,
)
from app.repositories.symbol_repository import (
    ensure_symbol,
    load_favorite_symbols,
    load_symbols,
    load_tracked_symbols,
    remove_favorite_symbol,
    replace_tracked_symbols,
    upsert_master_symbols,
    upsert_symbol_universe,
)
from app.scanner.state import scanner_state
from app.signals.signal_feature_readiness import (
    direct_signal_source_is_decision_usable,
)
from app.eod.live_progress import daily_pipeline_live_progress


EXACT_SCOPE_ROW_LOCAL_ERRORS = (
    ArithmeticError,
    DataError,
    IntegrityError,
    KeyError,
    TypeError,
    ValueError,
)


def _parse_trade_date(value: str) -> date:
    return date.fromisoformat(value)


def _normalize_trade_date(value: str | date) -> date:
    if isinstance(value, date):
        return value
    return _parse_trade_date(value)


def _normalize_optional_trade_date(value: str | date | None) -> date | None:
    if value in (None, ''):
        return None
    return _normalize_trade_date(value)


def _parse_datetime(value: str | None) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(value)


def _as_decimal(value: float | int | str) -> Decimal:
    return Decimal(str(value))


def _decimal_to_float(value) -> float | None:
    if value is None:
        return None
    return float(value)


def _round_float(value, digits: int = 4) -> float | None:
    converted = _decimal_to_float(value)
    if converted is None:
        return None
    return round(converted, digits)


def _trend_direction(value: float | None) -> str:
    if value is None or value == 0:
        return 'flat'
    return 'up' if value > 0 else 'down'


def _rank_percentile_desc(rank: int, total: int) -> float | None:
    if rank <= 0 or total <= 0:
        return None
    if total == 1:
        return 1.0
    return round(1.0 - ((rank - 1) / (total - 1)), 6)


DAY_BASED_TRENDING_PERIODS = ('1d', '5d', '20d')
TRENDING_RANK_INSERT_CHUNK_SIZE = 50
TRENDING_RANK_PERSIST_LIMIT = 250
DAILY_SIGNAL_FEATURE_UPSERT_CHUNK_SIZE = 50
RECENT_PRICE_BARS_SYMBOL_CHUNK_SIZE = 200
FACTOR_RESULT_UPSERT_CHUNK_SIZE = 400

DAILY_EXACT_SCOPE_RESULT_MODELS = {
    'price_contexts': DailyPriceContext,
    'technical_snapshots': DailyTechnicalSnapshot,
    'action_summaries': DailyActionSummary,
    'signal_features': DailySignalFeature,
    'market_risk_snapshots': DailyMarketRiskSnapshot,
    'market_risk_filter': DailyMarketRiskFilterResult,
    'piotroski_filter': DailyPiotroskiFilterResult,
    'momentum_factors': DailyMomentumFactorResult,
    'value_factors': DailyValueFactorResult,
    'low_risk_factors': DailyLowRiskFactorResult,
    'beta_factors': DailyBetaFactorResult,
    'advanced_value_factors': DailyAdvancedValueFactorResult,
    'unified_value_factors': DailyUnifiedValueFactorResult,
    'quality_factors': DailyQualityFactorResult,
    'composite_factors': DailyCompositeFactorResult,
}

DAILY_DERIVED_RESULT_CONSTRAINTS = {
    'market_risk_snapshots': (
        'uq_daily_market_risk_snapshots_symbol_market_date'
    ),
    'market_risk_filter': (
        'uq_daily_market_risk_filter_results_symbol_market_date'
    ),
    'piotroski_filter': (
        'uq_daily_piotroski_filter_results_symbol_market_date'
    ),
    'momentum_factors': (
        'uq_daily_momentum_factor_results_symbol_market_date'
    ),
    'value_factors': 'uq_daily_value_factor_results_symbol_market_date',
    'low_risk_factors': (
        'uq_daily_low_risk_factor_results_symbol_market_date'
    ),
    'beta_factors': 'uq_daily_beta_factor_results_symbol_market_date',
    'advanced_value_factors': (
        'uq_daily_advanced_value_factor_results_symbol_market_date'
    ),
    'unified_value_factors': (
        'uq_daily_unified_value_factor_results_symbol_market_date'
    ),
    'quality_factors': (
        'uq_daily_quality_factor_results_symbol_market_date'
    ),
    'composite_factors': (
        'uq_daily_composite_factor_results_symbol_market_date'
    ),
}

DAILY_DERIVED_MARKET_SCOPE_AUTHORITY_SCHEMA_VERSION = (
    'daily_derived_market_scope_authority_v1'
)
DAILY_DERIVED_ALL_MARKET_AUTHORITY = frozenset(
    {'KOSPI', 'KOSDAQ', 'KONEX'}
)


def build_daily_derived_market_scope_authority(
    *,
    market_date: str | date,
    exact_symbols: Sequence[str],
    market_membership_snapshot: Mapping[str, Any],
) -> dict[str, Any]:
    """Bind a point-in-time snapshot to replacement in proven markets.

    A bare symbol list is intentionally insufficient authority to remove rows
    outside that list: an exact repair can be a same-market subset.  This
    proof is only valid when the supplied PyKRX membership snapshot contains
    the identical symbol set with per-market counts and hashes.  A partial-
    market proof remains destructive only for those exact members.  Removing
    rows outside that set additionally requires all-market authority.
    """

    normalized_symbols = tuple(
        sorted({_normalize_symbol_code(str(symbol)) for symbol in exact_symbols})
    )
    if not normalized_symbols:
        raise ValueError('market-scope authority requires a non-empty membership')
    raw_markets = market_membership_snapshot.get('markets')
    markets = (
        tuple(sorted(str(market).strip().upper() for market in raw_markets))
        if isinstance(raw_markets, Mapping)
        else ()
    )
    if not markets:
        raise ValueError('market-scope authority requires explicit markets')
    validated = validate_market_membership_snapshot(
        dict(market_membership_snapshot),
        requested_symbols=normalized_symbols,
        markets=markets,
    )
    if validated is None:
        raise ValueError('invalid authoritative market membership snapshot')
    return {
        'schema_version': DAILY_DERIVED_MARKET_SCOPE_AUTHORITY_SCHEMA_VERSION,
        'scope_kind': 'proven_markets',
        'market_date': _normalize_trade_date(market_date).isoformat(),
        'symbol_count': len(normalized_symbols),
        'membership_sha256': market_membership_sha256(normalized_symbols),
        'market_membership_snapshot': deepcopy(dict(market_membership_snapshot)),
    }


def _validate_daily_derived_market_scope_authority(
    proof: Mapping[str, Any],
    *,
    market_date: date,
    exact_symbols: Sequence[str],
) -> dict[str, list[str]]:
    normalized_symbols = tuple(
        sorted({_normalize_symbol_code(str(symbol)) for symbol in exact_symbols})
    )
    snapshot = proof.get('market_membership_snapshot')
    raw_markets = snapshot.get('markets') if isinstance(snapshot, Mapping) else None
    markets = (
        tuple(sorted(str(market).strip().upper() for market in raw_markets))
        if isinstance(raw_markets, Mapping)
        else ()
    )
    if (
        proof.get('schema_version')
        != DAILY_DERIVED_MARKET_SCOPE_AUTHORITY_SCHEMA_VERSION
        or proof.get('scope_kind') != 'proven_markets'
        or proof.get('market_date') != market_date.isoformat()
        or isinstance(proof.get('symbol_count'), bool)
        or proof.get('symbol_count') != len(normalized_symbols)
        or proof.get('membership_sha256')
        != market_membership_sha256(normalized_symbols)
        or not isinstance(snapshot, Mapping)
        or not markets
    ):
        raise ValueError('invalid daily derived market-scope authority proof')
    validated = validate_market_membership_snapshot(
        dict(snapshot),
        requested_symbols=normalized_symbols,
        markets=markets,
    )
    if validated is None:
        raise ValueError('invalid daily derived market-scope membership proof')
    return validated


def _utcnow() -> datetime:
    return datetime.now(timezone.utc)


def _get_symbol(session, symbol: str) -> Symbol | None:
    return session.execute(select(Symbol).where(Symbol.symbol == symbol)).scalar_one_or_none()


def finalize_daily_derived_stage_exact_scope(
    *,
    market_date: str | date,
    stage_id: str,
    exact_symbols: Sequence[str],
    successful_symbols: Sequence[str],
    authoritative_market_scope: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Atomically remove stale rows after a scoped daily-stage attempt.

    A partial provider or persistence failure must not leave a same-date
    success row authoritative for the failed member.  By default deletion is
    restricted to the exact requested symbols.  Removing rows outside that
    set requires an explicit, date-bound, hashed all-market membership proof.
    A partial-market or bare same-market subset is never destructive
    authority outside its exact point-in-time members.
    """

    with session_scope() as session:
        return _finalize_daily_derived_stage_exact_scope_in_session(
            session,
            market_date=market_date,
            stage_id=stage_id,
            exact_symbols=exact_symbols,
            successful_symbols=successful_symbols,
            authoritative_market_scope=authoritative_market_scope,
        )


def _finalize_daily_derived_stage_exact_scope_in_session(
    session,
    *,
    market_date: str | date,
    stage_id: str,
    exact_symbols: Sequence[str],
    successful_symbols: Sequence[str],
    authoritative_market_scope: Mapping[str, Any] | None = None,
    acquire_table_lock: bool = True,
) -> dict[str, Any]:
    """Finalize one exact stage scope inside the caller's transaction."""

    model = DAILY_EXACT_SCOPE_RESULT_MODELS.get(stage_id)
    if model is None:
        raise ValueError(f'unsupported exact-scope stage: {stage_id}')
    normalized_exact = tuple(
        sorted(
            {
                _normalize_symbol_code(str(symbol))
                for symbol in exact_symbols
            }
        )
    )
    normalized_successful = tuple(
        sorted(
            {
                _normalize_symbol_code(str(symbol))
                for symbol in successful_symbols
            }
        )
    )
    if not normalized_exact:
        raise ValueError('exact stage scope must not be empty')
    exact_set = set(normalized_exact)
    outside_success = sorted(set(normalized_successful) - exact_set)
    if outside_success:
        raise ValueError(
            'successful stage symbols must be contained in exact scope: '
            + ','.join(outside_success[:20])
        )

    normalized_date = _normalize_trade_date(market_date)
    validated_market_scope = (
        _validate_daily_derived_market_scope_authority(
            authoritative_market_scope,
            market_date=normalized_date,
            exact_symbols=normalized_exact,
        )
        if authoritative_market_scope is not None
        else None
    )
    authoritative_markets = tuple(
        sorted(validated_market_scope)
        if validated_market_scope is not None
        else ()
    )
    all_market_authority = (
        set(authoritative_markets) == DAILY_DERIVED_ALL_MARKET_AUTHORITY
    )
    if acquire_table_lock:
        # Serialize finalization with concurrent writers to this result table.
        session.execute(
            text(
                f'LOCK TABLE {model.__tablename__} '
                'IN SHARE ROW EXCLUSIVE MODE'
            )
        )
    symbol_rows = session.execute(
        select(Symbol.id, Symbol.symbol, Symbol.market).where(
            Symbol.symbol.in_(normalized_exact)
        )
    ).all()
    symbol_ids = {
        str(symbol): int(symbol_id)
        for symbol_id, symbol, _market in symbol_rows
    }
    exact_markets = tuple(
        sorted({str(market) for _, _, market in symbol_rows})
    )
    missing_master_symbols = sorted(exact_set - set(symbol_ids))
    if missing_master_symbols:
        raise RuntimeError(
            'exact stage scope contains symbols missing from master: '
            + ','.join(missing_master_symbols[:20])
        )
    successful_ids = [
        symbol_ids[symbol]
        for symbol in normalized_successful
    ]
    delete_condition = model.market_date == normalized_date
    if not all_market_authority:
        delete_condition = and_(
            delete_condition,
            model.symbol_id.in_(list(symbol_ids.values())),
        )
    # A partial-market point-in-time snapshot proves only the members inside
    # ``normalized_exact``.  The current Symbol.market value cannot classify
    # an outside row historically: a KONEX member may since have transferred
    # to KOSPI (or vice versa).  Keep the destructive boundary at the proven
    # exact IDs unless the snapshot covers every supported KRX market.  A
    # full all-market snapshot proves that every outside row is outside the
    # authoritative KRX universe for this date, so date-wide cleanup is safe.
    if successful_ids:
        delete_condition = and_(
            delete_condition,
            model.symbol_id.not_in(successful_ids),
        )
    deleted_count = int(
        session.execute(delete(model).where(delete_condition)).rowcount or 0
    )
    remaining_query = (
        select(Symbol.symbol)
        .join(model, model.symbol_id == Symbol.id)
        .where(model.market_date == normalized_date)
        .order_by(Symbol.symbol.asc())
    )
    if not all_market_authority:
        remaining_query = remaining_query.where(
            model.symbol_id.in_(list(symbol_ids.values()))
        )
    remaining_rows = session.execute(remaining_query).scalars().all()
    remaining_symbols = tuple(str(symbol) for symbol in remaining_rows)
    if remaining_symbols != normalized_successful:
        raise RuntimeError(
            'exact stage finalization persistence mismatch: '
            f'stage={stage_id}, expected={len(normalized_successful)}, '
            f'observed={len(remaining_symbols)}'
        )
    return {
        'stage': stage_id,
        'market_date': normalized_date.isoformat(),
        'exact_symbol_count': len(normalized_exact),
        'exact_markets': list(exact_markets),
        'authoritative_market_scope': validated_market_scope is not None,
        'authoritative_markets': list(authoritative_markets),
        'all_market_authority': all_market_authority,
        'exact_membership_sha256': market_membership_sha256(
            normalized_exact
        ),
        'successful_symbol_count': len(normalized_successful),
        'successful_membership_sha256': market_membership_sha256(
            normalized_successful
        ),
        'deleted_stale_row_count': deleted_count,
        'ready': True,
    }


def _normalize_symbol_code(symbol: str) -> str:
    normalized = symbol.strip().upper()
    if not normalized:
        raise ValueError('symbol is required')
    return normalized


def persist_quote_snapshot(payload: dict) -> None:
    with session_scope() as session:
        symbol = _get_symbol(session, payload['symbol'])
        if symbol is None:
            symbol = Symbol(
                symbol=payload['symbol'],
                market='KRX',
                name_ko=payload.get('company_name') or payload['symbol'],
                instrument_type='equity',
                source='quote',
                is_active=True,
                last_refreshed_at=_utcnow(),
            )
            session.add(symbol)
            session.flush()
        elif payload.get('company_name'):
            symbol.name_ko = payload['company_name']
            symbol.last_refreshed_at = _utcnow()

        snapshot = QuoteSnapshot(
            symbol_id=symbol.id,
            market_state=payload['market_state'],
            price=payload['price'],
            change=payload['change'],
            change_pct=_as_decimal(payload['change_pct']),
            volume=payload['volume'],
            turnover=payload['turnover'],
            company_name=payload.get('company_name'),
            as_of=payload.get('as_of'),
            source=payload.get('source', 'app'),
            is_live=payload.get('is_live', False),
            fallback=payload.get('fallback', False),
            payload=payload,
        )
        session.add(snapshot)

        current = session.execute(select(CurrentQuoteCache).where(CurrentQuoteCache.symbol_id == symbol.id)).scalar_one_or_none()
        if current is None:
            current = CurrentQuoteCache(
                symbol_id=symbol.id,
                market_state=payload['market_state'],
                price=payload['price'],
                change=payload['change'],
                change_pct=_as_decimal(payload['change_pct']),
                volume=payload['volume'],
                turnover=payload['turnover'],
                company_name=payload.get('company_name'),
                as_of=payload.get('as_of'),
                source=payload.get('source', 'app'),
                is_live=payload.get('is_live', False),
                fallback=payload.get('fallback', False),
                payload=payload,
            )
            session.add(current)
            return

        current.market_state = payload['market_state']
        current.price = payload['price']
        current.change = payload['change']
        current.change_pct = _as_decimal(payload['change_pct'])
        current.volume = payload['volume']
        current.turnover = payload['turnover']
        current.company_name = payload.get('company_name')
        current.as_of = payload.get('as_of')
        current.source = payload.get('source', 'app')
        current.is_live = payload.get('is_live', False)
        current.fallback = payload.get('fallback', False)
        current.payload = payload
        current.captured_at = _utcnow()


def _serialize_current_quote_cache_row(row: CurrentQuoteCache, *, symbol: str) -> dict:
    payload = dict(row.payload or {})
    payload['symbol'] = symbol
    payload['cached_at'] = row.updated_at.isoformat()
    payload['captured_at'] = row.captured_at.isoformat() if row.captured_at else None
    return payload


def load_current_quote(symbol: str) -> dict | None:
    with session_scope() as session:
        row = session.execute(
            select(CurrentQuoteCache)
            .join(Symbol, Symbol.id == CurrentQuoteCache.symbol_id)
            .where(Symbol.symbol == symbol)
        ).scalar_one_or_none()
        if row is None:
            return None
        return _serialize_current_quote_cache_row(row, symbol=symbol)


def load_current_quotes(
    *,
    symbols: list[str] | None = None,
    limit: int = 100,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(CurrentQuoteCache, Symbol.symbol)
            .join(Symbol, Symbol.id == CurrentQuoteCache.symbol_id)
            .order_by(Symbol.symbol.asc())
            .limit(limit)
        )
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))

        rows = session.execute(stmt).all()
        return [
            _serialize_current_quote_cache_row(row, symbol=symbol)
            for row, symbol in rows
        ]


def load_current_market_snapshot_context() -> dict[str, Any] | None:
    """Load the persisted KIS market snapshot with its cache-write provenance."""
    with session_scope() as session:
        row = session.execute(
            select(CurrentMarketSnapshotCache).where(
                CurrentMarketSnapshotCache.cache_key == 'dashboard'
            )
        ).scalar_one_or_none()
        if row is None or not isinstance(row.payload, dict):
            return None
        return {
            'source': 'kis_market_snapshot_v1',
            'source_table': 'current_market_snapshot_cache',
            'payload': deepcopy(row.payload),
            'snapshot_status': row.snapshot_status,
            'stale_reason': row.stale_reason,
            'as_of': row.as_of.isoformat() if row.as_of else None,
            'last_refresh_attempted_at': (
                row.last_refresh_attempted_at.isoformat()
                if row.last_refresh_attempted_at
                else None
            ),
            'last_refresh_succeeded_at': (
                row.last_refresh_succeeded_at.isoformat()
                if row.last_refresh_succeeded_at
                else None
            ),
            'last_refresh_status': row.last_refresh_status,
            'last_refresh_error': row.last_refresh_error,
            'refresh_trigger': row.refresh_trigger,
            'cached_at': row.updated_at.isoformat() if row.updated_at else None,
        }


def persist_kis_intraday_snapshot(snapshot: dict) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        symbol = _get_symbol(session, snapshot['symbol'])
        if symbol is None:
            symbol = Symbol(
                symbol=snapshot['symbol'],
                market=snapshot.get('market') or 'KRX',
                name_ko=snapshot.get('name_ko') or snapshot['symbol'],
                instrument_type='equity',
                source=snapshot.get('source', 'kis_intraday_snapshot_v1'),
                is_active=True,
                last_refreshed_at=refreshed_at,
            )
            session.add(symbol)
            session.flush()
        elif snapshot.get('name_ko') and symbol.name_ko == symbol.symbol:
            symbol.name_ko = snapshot['name_ko']
            symbol.last_refreshed_at = refreshed_at

        values = {
            'symbol_id': symbol.id,
            'market_code': snapshot.get('market_code', 'J'),
            'source': snapshot.get('source', 'kis_intraday_snapshot_v1'),
            'feature_version': snapshot.get('feature_version', snapshot.get('source', 'kis_intraday_snapshot_v1')),
            'availability_status': snapshot.get('availability_status', 'available'),
            'freshness_status': snapshot.get('freshness_status', 'fresh'),
            'as_of_market_date': _normalize_optional_trade_date(snapshot.get('as_of_market_date')),
            'as_of_timestamp': _parse_datetime(snapshot.get('as_of_timestamp')),
            'snapshot_payload': snapshot['snapshot_payload'],
        }
        session.add(KISIntradaySnapshot(**values))

        current = session.execute(
            select(CurrentKISIntradaySnapshotCache).where(CurrentKISIntradaySnapshotCache.symbol_id == symbol.id)
        ).scalar_one_or_none()
        if current is None:
            session.add(
                CurrentKISIntradaySnapshotCache(
                    **values,
                    captured_at=refreshed_at,
                )
            )
            return

        current.market_code = values['market_code']
        current.source = values['source']
        current.feature_version = values['feature_version']
        current.availability_status = values['availability_status']
        current.freshness_status = values['freshness_status']
        current.as_of_market_date = values['as_of_market_date']
        current.as_of_timestamp = values['as_of_timestamp']
        current.snapshot_payload = values['snapshot_payload']
        current.captured_at = refreshed_at


def _serialize_current_kis_intraday_snapshot_cache_row(
    row: CurrentKISIntradaySnapshotCache,
    *,
    symbol: str,
    name_ko: str | None,
    market: str | None,
) -> dict:
    payload = dict(row.snapshot_payload or {})
    payload['symbol'] = symbol
    payload['name_ko'] = payload.get('name_ko') or name_ko
    payload['market'] = payload.get('market') or market
    payload['market_code'] = payload.get('market_code') or row.market_code
    payload['source'] = payload.get('source') or row.source
    payload['feature_version'] = payload.get('feature_version') or row.feature_version
    payload['availability_status'] = payload.get('availability_status') or row.availability_status
    payload['freshness_status'] = payload.get('freshness_status') or row.freshness_status
    payload['as_of_market_date'] = (
        payload.get('as_of_market_date')
        or row.as_of_market_date.isoformat()
        if row.as_of_market_date
        else payload.get('as_of_market_date')
    )
    payload['as_of_timestamp'] = (
        payload.get('as_of_timestamp')
        or row.as_of_timestamp.isoformat()
        if row.as_of_timestamp
        else payload.get('as_of_timestamp')
    )
    payload['captured_at'] = row.captured_at.isoformat() if row.captured_at else None
    payload['cached_at'] = row.updated_at.isoformat() if row.updated_at else None
    return payload


def load_current_kis_intraday_snapshot(symbol: str) -> dict | None:
    with session_scope() as session:
        row = session.execute(
            select(CurrentKISIntradaySnapshotCache, Symbol.symbol, Symbol.name_ko, Symbol.market)
            .join(Symbol, Symbol.id == CurrentKISIntradaySnapshotCache.symbol_id)
            .where(Symbol.symbol == symbol)
        ).one_or_none()
        if row is None:
            return None
        cache_row, resolved_symbol, name_ko, market = row
        return _serialize_current_kis_intraday_snapshot_cache_row(
            cache_row,
            symbol=resolved_symbol,
            name_ko=name_ko,
            market=market,
        )


def load_current_kis_intraday_snapshots(
    *,
    symbols: list[str] | None = None,
    limit: int = 100,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(
                CurrentKISIntradaySnapshotCache,
                Symbol.symbol,
                Symbol.name_ko,
                Symbol.market,
            )
            .join(Symbol, Symbol.id == CurrentKISIntradaySnapshotCache.symbol_id)
            .order_by(Symbol.symbol.asc())
            .limit(limit)
        )
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))

        rows = session.execute(stmt).all()
        return [
            _serialize_current_kis_intraday_snapshot_cache_row(
                row,
                symbol=symbol,
                name_ko=name_ko,
                market=market,
            )
            for row, symbol, name_ko, market in rows
        ]


def persist_market_status_snapshot(state: MarketState, *, source: str = 'api') -> None:
    with session_scope() as session:
        session.add(
            MarketStatusSnapshot(
                market=state.market,
                state=state.state,
                is_trading_day=state.is_trading_day,
                is_open=state.is_open,
                reason=state.reason,
                server_time=_parse_datetime(state.server_time) or _utcnow(),
                session_open_at=_parse_datetime(state.session_open_at),
                session_close_at=_parse_datetime(state.session_close_at),
                source=source,
            )
        )


def persist_daily_price_bar(snapshot: dict, *, run_id: int | None = None) -> None:
    if not valid_daily_ohlcv(snapshot):
        raise ValueError('Invalid daily OHLCV snapshot')
    with session_scope() as session:
        symbol = _get_symbol(session, snapshot['symbol'])
        if symbol is None:
            symbol = Symbol(
                symbol=snapshot['symbol'],
                market=snapshot.get('market') or 'KRX',
                name_ko=snapshot['symbol'],
                instrument_type='equity',
                source=snapshot.get('source', 'kis'),
                is_active=True,
                last_refreshed_at=_utcnow(),
            )
            session.add(symbol)
            session.flush()

        row = session.execute(
            select(DailyPriceBar).where(
                DailyPriceBar.symbol_id == symbol.id,
                DailyPriceBar.trade_date == _parse_trade_date(snapshot['business_date']),
            )
        ).scalar_one_or_none()
        if row is None:
            row = DailyPriceBar(
                symbol_id=symbol.id,
                eod_run_id=run_id,
                trade_date=_parse_trade_date(snapshot['business_date']),
                open_price=snapshot['open_price'],
                high_price=snapshot['high_price'],
                low_price=snapshot['low_price'],
                close_price=snapshot['close_price'],
                volume=snapshot['volume'],
                turnover=snapshot['turnover'],
                per=_as_decimal(snapshot['per']) if snapshot.get('per') is not None else None,
                pbr=_as_decimal(snapshot['pbr']) if snapshot.get('pbr') is not None else None,
                bps=_as_decimal(snapshot['bps']) if snapshot.get('bps') is not None else None,
                eps=_as_decimal(snapshot['eps']) if snapshot.get('eps') is not None else None,
                dividend_yield=_as_decimal(snapshot['dividend_yield']) if snapshot.get('dividend_yield') is not None else None,
                dps=_as_decimal(snapshot['dps']) if snapshot.get('dps') is not None else None,
                source=snapshot.get('source', 'kis'),
            )
            session.add(row)
            return

        # A KIS chart can include the evening session. Even an exact match
        # must keep the regular-session bar's original run and valuation.
        if (
            snapshot.get('source', 'kis') == 'kis'
            and 'pykrx' in (row.source, row.repair_origin_source)
            and row.trade_date >= KRX_AFTER_MARKET_START
            and symbol.instrument_type == 'equity'
            and symbol.market in ('KOSPI', 'KOSDAQ', 'KRX', 'J')
        ):
            fields = ('open_price', 'high_price', 'low_price', 'close_price', 'volume', 'turnover')
            if any(getattr(row, field) != int(snapshot[field]) for field in fields):
                raise ValueError(f'KIS conflicts with PyKRX for {symbol.symbol} on {row.trade_date}')
            return

        row.eod_run_id = run_id
        row.repair_origin_eod_run_id = None
        row.repair_origin_source = None
        row.repair_unpaired_volume = None
        row.open_price = snapshot['open_price']
        row.high_price = snapshot['high_price']
        row.low_price = snapshot['low_price']
        row.close_price = snapshot['close_price']
        row.volume = snapshot['volume']
        row.turnover = snapshot['turnover']
        row.per = _as_decimal(snapshot['per']) if snapshot.get('per') is not None else None
        row.pbr = _as_decimal(snapshot['pbr']) if snapshot.get('pbr') is not None else None
        row.bps = _as_decimal(snapshot['bps']) if snapshot.get('bps') is not None else None
        row.eps = _as_decimal(snapshot['eps']) if snapshot.get('eps') is not None else None
        row.dividend_yield = _as_decimal(snapshot['dividend_yield']) if snapshot.get('dividend_yield') is not None else None
        row.dps = _as_decimal(snapshot['dps']) if snapshot.get('dps') is not None else None
        row.source = snapshot.get('source', 'kis')
        row.captured_at = _utcnow()


def persist_daily_price_bars(
    symbol: str,
    bars: list[dict],
    *,
    market: str,
    source: str,
    run_id: int | None = None,
    name_ko: str | None = None,
    standard_code: str | None = None,
    update_current_symbol_state: bool = True,
) -> int:
    if not bars:
        return 0
    for bar in bars:
        if not valid_daily_ohlcv(bar):
            raise ValueError(f"Invalid daily OHLCV for {symbol} on {bar.get('trade_date')}")

    refreshed_at = _utcnow()
    with session_scope() as session:
        record = _get_symbol(session, symbol)
        if record is None:
            record = Symbol(
                symbol=symbol,
                market=market,
                name_ko=name_ko or symbol,
                standard_code=standard_code,
                instrument_type='equity',
                source=source,
                is_active=update_current_symbol_state,
                last_refreshed_at=refreshed_at,
            )
            session.add(record)
            session.flush()
        elif update_current_symbol_state:
            if name_ko:
                record.name_ko = name_ko
            if standard_code:
                record.standard_code = standard_code
            record.market = market
            record.instrument_type = 'equity'
            record.source = source
            record.is_active = True
            record.last_refreshed_at = refreshed_at

        values = [
            {
                'symbol_id': record.id,
                'eod_run_id': run_id,
                'trade_date': _normalize_trade_date(item['trade_date']),
                'open_price': int(item['open_price']),
                'high_price': int(item['high_price']),
                'low_price': int(item['low_price']),
                'close_price': int(item['close_price']),
                'volume': int(item['volume']),
                'turnover': int(item['turnover']),
                'per': _as_decimal(item['per']) if item.get('per') is not None else None,
                'pbr': _as_decimal(item['pbr']) if item.get('pbr') is not None else None,
                'bps': _as_decimal(item['bps']) if item.get('bps') is not None else None,
                'eps': _as_decimal(item['eps']) if item.get('eps') is not None else None,
                'dividend_yield': _as_decimal(item['dividend_yield']) if item.get('dividend_yield') is not None else None,
                'dps': _as_decimal(item['dps']) if item.get('dps') is not None else None,
                'source': source,
            }
            for item in bars
        ]
        statement = pg_insert(DailyPriceBar).values(values)
        session.execute(
            statement.on_conflict_do_update(
                index_elements=[DailyPriceBar.symbol_id, DailyPriceBar.trade_date],
                set_={
                    'eod_run_id': statement.excluded.eod_run_id,
                    'repair_origin_eod_run_id': None,
                    'repair_origin_source': None,
                    'repair_unpaired_volume': None,
                    'open_price': statement.excluded.open_price,
                    'high_price': statement.excluded.high_price,
                    'low_price': statement.excluded.low_price,
                    'close_price': statement.excluded.close_price,
                    'volume': statement.excluded.volume,
                    'turnover': case(
                        (
                            and_(
                                statement.excluded.volume > 0,
                                statement.excluded.turnover == 0,
                                DailyPriceBar.volume == statement.excluded.volume,
                                DailyPriceBar.turnover.between(
                                    statement.excluded.low_price * cast(statement.excluded.volume, Numeric),
                                    statement.excluded.high_price * cast(statement.excluded.volume, Numeric),
                                ),
                            ),
                            DailyPriceBar.turnover,
                        ),
                        else_=statement.excluded.turnover,
                    ),
                    'per': statement.excluded.per,
                    'pbr': statement.excluded.pbr,
                    'bps': statement.excluded.bps,
                    'eps': statement.excluded.eps,
                    'dividend_yield': statement.excluded.dividend_yield,
                    'dps': statement.excluded.dps,
                    'source': statement.excluded.source,
                    'captured_at': refreshed_at,
                },
            )
        )
    return len(values)


def _normalize_turnover_repair_symbol(value: object) -> str:
    symbol = normalize_krx_short_code(value)
    if symbol is None:
        raise ValueError(f'invalid KRX turnover-repair symbol: {value!r}')
    return symbol


def _turnover_repair_symbol_preview(symbols: Sequence[str]) -> list[str]:
    return list(symbols[:20])


# Reasons that describe individual rows.  With ``allow_partial_verified`` they
# only exclude those rows; every other reason is a whole-date structural block.
_TURNOVER_REPAIR_ROW_LEVEL_REASONS = frozenset(
    {
        'missing_price_bars',
        'provider_stored_ohlc_mismatch',
        'provider_stored_volume_mismatch',
        'invalid_provider_liquidity',
        'provider_volume_decreased',
        'provider_turnover_decreased',
        # Rows outside the provider membership (typically trading-halted
        # symbols the provider omits) are never part of the update set.
        'active_stored_rows_outside_provider_membership',
    }
)


def repair_daily_price_bar_turnovers(
    *,
    market_date: str | date,
    expected_symbols: Sequence[str],
    turnover_by_symbol: Mapping[str, int],
    provider_volume_by_symbol: Mapping[str, int],
    provider_ohlc_by_symbol: Mapping[str, Sequence[int]],
    apply: bool = False,
    allow_partial_verified: bool = False,
    fill_missing_turnover_only: bool = False,
) -> dict[str, Any]:
    """Repair final volume and turnover without rewriting price/fundamental data.

    The caller must provide exact-date market membership.  Coverage validation
    and the update share one transaction.  The paired liquidity fields are
    updated only when the provider OHLC exactly matches the stored OHLC for
    every expected bar; this prevents current adjusted history from being
    mixed into the point-in-time price series.  Provider liquidity must be
    complete and monotonic relative to the stored partial-close values.
    Automated gap fill sets ``fill_missing_turnover_only`` to require an active
    traded bar, zero stored turnover and identical provider volume.

    By default any gap blocks the whole date.  ``allow_partial_verified`` is an
    explicit operator choice for dates that can never be complete (for example
    symbols with no stored bar): rows that individually pass every check are
    still written, rows that fail any check are left untouched and reported.
    A provider membership mismatch (the provider payload is missing or has
    unexpected symbols) still blocks the date.
    """

    normalized_market_date = _normalize_trade_date(market_date)
    normalized_expected = [
        _normalize_turnover_repair_symbol(symbol) for symbol in expected_symbols
    ]
    if not normalized_expected:
        raise ValueError('turnover repair requires exact-date membership')
    if len(normalized_expected) != len(set(normalized_expected)):
        raise ValueError('turnover repair membership contains duplicate symbols')

    normalized_turnovers: dict[str, int] = {}
    for raw_symbol, raw_turnover in turnover_by_symbol.items():
        symbol = _normalize_turnover_repair_symbol(raw_symbol)
        if symbol in normalized_turnovers:
            raise ValueError(
                f'turnover repair provider payload contains duplicate symbol: {symbol}'
            )
        if isinstance(raw_turnover, bool) or not isinstance(raw_turnover, int):
            raise ValueError(
                f'turnover repair requires integer turnover for {symbol}'
            )
        if raw_turnover < 0:
            raise ValueError(
                f'turnover repair requires non-negative turnover for {symbol}'
            )
        normalized_turnovers[symbol] = raw_turnover

    normalized_provider_volumes: dict[str, int] = {}
    for raw_symbol, raw_volume in provider_volume_by_symbol.items():
        symbol = _normalize_turnover_repair_symbol(raw_symbol)
        if symbol in normalized_provider_volumes:
            raise ValueError(
                'turnover repair provider volume payload contains duplicate '
                f'symbol: {symbol}'
            )
        if isinstance(raw_volume, bool) or not isinstance(raw_volume, int):
            raise ValueError(
                f'turnover repair requires integer provider volume for {symbol}'
            )
        if raw_volume < 0:
            raise ValueError(
                f'turnover repair requires non-negative provider volume for {symbol}'
            )
        normalized_provider_volumes[symbol] = raw_volume

    normalized_provider_ohlc: dict[str, tuple[int, int, int, int]] = {}
    for raw_symbol, raw_ohlc in provider_ohlc_by_symbol.items():
        symbol = _normalize_turnover_repair_symbol(raw_symbol)
        if symbol in normalized_provider_ohlc:
            raise ValueError(
                'turnover repair provider OHLC payload contains duplicate '
                f'symbol: {symbol}'
            )
        values = tuple(raw_ohlc)
        if len(values) != 4 or any(
            isinstance(value, bool) or not isinstance(value, int) or value < 0
            for value in values
        ):
            raise ValueError(
                f'turnover repair requires four non-negative OHLC integers for {symbol}'
            )
        normalized_provider_ohlc[symbol] = values

    expected_set = set(normalized_expected)
    provider_sets = {
        'turnover': set(normalized_turnovers),
        'volume': set(normalized_provider_volumes),
        'ohlc': set(normalized_provider_ohlc),
    }
    missing_provider_symbols = sorted(
        set().union(
            *(expected_set.difference(symbols) for symbols in provider_sets.values())
        )
    )
    unexpected_provider_symbols = sorted(
        set().union(
            *(symbols.difference(expected_set) for symbols in provider_sets.values())
        )
    )

    with session_scope() as session:
        rows = session.execute(
            select(
                DailyPriceBar.id.label('bar_id'),
                Symbol.symbol,
                DailyPriceBar.volume,
                DailyPriceBar.turnover,
                DailyPriceBar.open_price,
                DailyPriceBar.high_price,
                DailyPriceBar.low_price,
                DailyPriceBar.close_price,
                Symbol.is_active,
            )
            .join(Symbol, Symbol.id == DailyPriceBar.symbol_id)
            .where(
                DailyPriceBar.trade_date == normalized_market_date,
                Symbol.market.in_(('KOSPI', 'KOSDAQ')),
            )
            .with_for_update(of=DailyPriceBar)
        ).all()

        stored_by_symbol: dict[str, Any] = {}
        active_stored_outside_membership_symbols: list[str] = []
        inactive_stored_outside_membership_symbols: list[str] = []
        for row in rows:
            symbol = _normalize_turnover_repair_symbol(row.symbol)
            if symbol in stored_by_symbol:
                raise RuntimeError(
                    f'duplicate stored daily price bar for turnover repair: {symbol}'
                )
            if symbol in expected_set:
                stored_by_symbol[symbol] = row
            elif bool(row.is_active):
                active_stored_outside_membership_symbols.append(symbol)
            else:
                inactive_stored_outside_membership_symbols.append(symbol)

        missing_price_bar_symbols = sorted(
            expected_set.difference(stored_by_symbol)
        )
        invalid_provider_liquidity_symbols: list[str] = []
        provider_stored_ohlc_mismatch_symbols: list[str] = []
        stored_volume_changed_symbols: list[str] = []
        stored_turnover_changed_symbols: list[str] = []
        provider_volume_decrease_symbols: list[str] = []
        provider_turnover_decrease_symbols: list[str] = []
        update_parameters: list[dict[str, int]] = []
        unchanged_count = 0

        for symbol in normalized_expected:
            row = stored_by_symbol.get(symbol)
            if row is None:
                continue
            volume = int(row.volume)
            if volume < 0:
                raise RuntimeError(
                    f'negative stored volume blocks turnover repair for {symbol}'
                )
            if fill_missing_turnover_only and (not row.is_active or not volume or row.turnover != 0):
                unchanged_count += 1
                continue
            provider_volume = normalized_provider_volumes.get(symbol)
            provider_ohlc = normalized_provider_ohlc.get(symbol)
            stored_ohlc = (
                int(row.open_price),
                int(row.high_price),
                int(row.low_price),
                int(row.close_price),
            )
            if provider_volume is None or provider_ohlc is None:
                provider_stored_ohlc_mismatch_symbols.append(symbol)
                continue
            if provider_ohlc != stored_ohlc:
                provider_stored_ohlc_mismatch_symbols.append(symbol)
                continue
            if provider_volume != volume:
                stored_volume_changed_symbols.append(symbol)
                if fill_missing_turnover_only:
                    continue
            provider_turnover = normalized_turnovers.get(symbol)
            if provider_turnover is None:
                invalid_provider_liquidity_symbols.append(symbol)
                continue
            if (provider_volume == 0 and provider_turnover != 0) or (
                provider_volume > 0 and verified_daily_turnover(
                    low=stored_ohlc[2], high=stored_ohlc[1], volume=provider_volume,
                    source_volume=provider_volume, amount=provider_turnover,
                ) is None
            ):
                invalid_provider_liquidity_symbols.append(symbol)
                continue
            stored_turnover = int(row.turnover)
            if provider_volume < volume:
                provider_volume_decrease_symbols.append(symbol)
                continue
            if provider_turnover < stored_turnover:
                provider_turnover_decrease_symbols.append(symbol)
                continue
            if stored_turnover != provider_turnover:
                stored_turnover_changed_symbols.append(symbol)
            if volume == provider_volume and stored_turnover == provider_turnover:
                unchanged_count += 1
                continue
            update_parameters.append(
                {
                    'repair_bar_id': int(row.bar_id),
                    'repair_volume': provider_volume,
                    'repair_turnover': provider_turnover,
                }
            )

        active_stored_outside_membership_symbols.sort()
        inactive_stored_outside_membership_symbols.sort()
        invalid_provider_liquidity_symbols.sort()
        provider_stored_ohlc_mismatch_symbols.sort()
        stored_volume_changed_symbols.sort()
        stored_turnover_changed_symbols.sort()
        provider_volume_decrease_symbols.sort()
        provider_turnover_decrease_symbols.sort()
        blocked_reasons = []
        if missing_provider_symbols or unexpected_provider_symbols:
            blocked_reasons.append('provider_membership_mismatch')
        if missing_price_bar_symbols:
            blocked_reasons.append('missing_price_bars')
        if active_stored_outside_membership_symbols:
            blocked_reasons.append('active_stored_rows_outside_provider_membership')
        if invalid_provider_liquidity_symbols:
            blocked_reasons.append('invalid_provider_liquidity')
        if provider_stored_ohlc_mismatch_symbols:
            blocked_reasons.append('provider_stored_ohlc_mismatch')
        if fill_missing_turnover_only and stored_volume_changed_symbols:
            blocked_reasons.append('provider_stored_volume_mismatch')
        if provider_volume_decrease_symbols:
            blocked_reasons.append('provider_volume_decreased')
        if provider_turnover_decrease_symbols:
            blocked_reasons.append('provider_turnover_decreased')

        structural_blocked_reasons = [
            reason
            for reason in blocked_reasons
            if reason not in _TURNOVER_REPAIR_ROW_LEVEL_REASONS
        ]
        partial_verified = (
            allow_partial_verified
            and bool(blocked_reasons)
            and not structural_blocked_reasons
        )
        effective_blocked_reasons = [] if partial_verified else blocked_reasons

        result: dict[str, Any] = {
            'market_date': normalized_market_date.isoformat(),
            'status': (
                'blocked'
                if effective_blocked_reasons
                else 'ready_partial'
                if partial_verified
                else 'ready'
            ),
            'reason': (
                'incomplete_repair_coverage'
                if effective_blocked_reasons
                else 'partial_verified_rows_only'
                if partial_verified
                else None
            ),
            'blocked_reasons': effective_blocked_reasons,
            'partial_skipped_reasons': blocked_reasons if partial_verified else [],
            'unverified_symbol_count': len(
                set(missing_price_bar_symbols)
                | set(provider_stored_ohlc_mismatch_symbols)
                | set(invalid_provider_liquidity_symbols)
                | (set(stored_volume_changed_symbols) if fill_missing_turnover_only else set())
                | set(provider_volume_decrease_symbols)
                | set(provider_turnover_decrease_symbols)
            ),
            'applied': False,
            'membership_sha256': market_membership_sha256(normalized_expected),
            'expected_symbol_count': len(normalized_expected),
            'stored_symbol_count': len(stored_by_symbol),
            'stored_domestic_symbol_count': len(rows),
            'provider_symbol_count': len(normalized_turnovers),
            'would_update_count': len(update_parameters),
            'updated_count': 0,
            'unchanged_count': unchanged_count,
            'missing_price_bar_count': len(missing_price_bar_symbols),
            'missing_price_bar_symbols': _turnover_repair_symbol_preview(
                missing_price_bar_symbols
            ),
            'missing_provider_symbol_count': len(missing_provider_symbols),
            'missing_provider_symbols': _turnover_repair_symbol_preview(
                missing_provider_symbols
            ),
            'active_stored_outside_membership_count': len(
                active_stored_outside_membership_symbols
            ),
            'active_stored_outside_membership_symbols': (
                _turnover_repair_symbol_preview(
                    active_stored_outside_membership_symbols
                )
            ),
            'inactive_stored_outside_membership_count': len(
                inactive_stored_outside_membership_symbols
            ),
            'inactive_stored_outside_membership_symbols': (
                _turnover_repair_symbol_preview(
                    inactive_stored_outside_membership_symbols
                )
            ),
            'invalid_provider_liquidity_count': len(
                invalid_provider_liquidity_symbols
            ),
            'invalid_provider_liquidity_symbols': _turnover_repair_symbol_preview(
                invalid_provider_liquidity_symbols
            ),
            'provider_stored_ohlc_mismatch_count': len(
                provider_stored_ohlc_mismatch_symbols
            ),
            'provider_stored_ohlc_mismatch_symbols': (
                _turnover_repair_symbol_preview(
                    provider_stored_ohlc_mismatch_symbols
                )
            ),
            'stored_volume_changed_count': len(stored_volume_changed_symbols),
            'stored_volume_changed_symbols': _turnover_repair_symbol_preview(
                stored_volume_changed_symbols
            ),
            'stored_turnover_changed_count': len(
                stored_turnover_changed_symbols
            ),
            'stored_turnover_changed_symbols': _turnover_repair_symbol_preview(
                stored_turnover_changed_symbols
            ),
            'provider_volume_decrease_count': len(
                provider_volume_decrease_symbols
            ),
            'provider_volume_decrease_symbols': _turnover_repair_symbol_preview(
                provider_volume_decrease_symbols
            ),
            'provider_turnover_decrease_count': len(
                provider_turnover_decrease_symbols
            ),
            'provider_turnover_decrease_symbols': _turnover_repair_symbol_preview(
                provider_turnover_decrease_symbols
            ),
            'unexpected_provider_symbol_count': len(
                unexpected_provider_symbols
            ),
            'unexpected_provider_symbols': _turnover_repair_symbol_preview(
                unexpected_provider_symbols
            ),
        }
        if effective_blocked_reasons or not apply:
            return result

        if update_parameters:
            update_statement = (
                update(DailyPriceBar.__table__)
                .where(
                    and_(
                        DailyPriceBar.__table__.c.id
                        == bindparam('repair_bar_id'),
                        DailyPriceBar.__table__.c.trade_date
                        == normalized_market_date,
                    )
                )
                .values(
                    volume=bindparam('repair_volume'),
                    turnover=bindparam('repair_turnover'),
                    repair_unpaired_volume=None,
                )
            )
            update_result = session.execute(update_statement, update_parameters)
            rowcount = int(update_result.rowcount or 0)
            if rowcount >= 0 and rowcount != len(update_parameters):
                raise RuntimeError(
                    'turnover repair update count changed after coverage validation'
                )

        result.update(
            {
                'status': 'completed_partial' if partial_verified else 'completed',
                'applied': True,
                'updated_count': len(update_parameters),
            }
        )
        return result


def load_daily_price_bar_dates_for_symbol(
    symbol: str,
    *,
    start_date: str | date | None = None,
    end_date: str | date | None = None,
) -> list[date]:
    with session_scope() as session:
        stmt = (
            select(DailyPriceBar.trade_date)
            .join(Symbol, Symbol.id == DailyPriceBar.symbol_id)
            .where(Symbol.symbol == symbol)
            .order_by(DailyPriceBar.trade_date.asc())
        )
        if start_date is not None:
            stmt = stmt.where(DailyPriceBar.trade_date >= _normalize_trade_date(start_date))
        if end_date is not None:
            stmt = stmt.where(DailyPriceBar.trade_date <= _normalize_trade_date(end_date))
        rows = session.execute(stmt).all()
        return [row.trade_date for row in rows]


def update_daily_price_bar_fundamentals(
    symbol: str,
    fundamentals_by_date: dict[date, dict[str, float | None]],
    *,
    source: str = 'pykrx',
) -> int:
    if not fundamentals_by_date:
        return 0

    with session_scope() as session:
        record = _get_symbol(session, symbol)
        if record is None:
            return 0

        updated_count = 0
        for trade_date, fundamentals in fundamentals_by_date.items():
            result = session.execute(
                update(DailyPriceBar)
                .where(
                    and_(
                        DailyPriceBar.symbol_id == record.id,
                        DailyPriceBar.trade_date == _normalize_trade_date(trade_date),
                    )
                )
                .values(
                    per=_as_decimal(fundamentals['per']) if fundamentals.get('per') is not None else None,
                    pbr=_as_decimal(fundamentals['pbr']) if fundamentals.get('pbr') is not None else None,
                    bps=_as_decimal(fundamentals['bps']) if fundamentals.get('bps') is not None else None,
                    eps=_as_decimal(fundamentals['eps']) if fundamentals.get('eps') is not None else None,
                    dividend_yield=_as_decimal(fundamentals['dividend_yield']) if fundamentals.get('dividend_yield') is not None else None,
                    dps=_as_decimal(fundamentals['dps']) if fundamentals.get('dps') is not None else None,
                )
            )
            updated_count += int(result.rowcount or 0)
        return updated_count


def list_symbols_with_daily_bars_in_range(*, start_date: str | date | None = None, end_date: str | date | None = None) -> list[str]:
    with session_scope() as session:
        stmt = (
            select(Symbol.symbol)
            .join(DailyPriceBar, DailyPriceBar.symbol_id == Symbol.id)
            .group_by(Symbol.symbol)
            .order_by(Symbol.symbol.asc())
        )
        if start_date is not None:
            stmt = stmt.where(DailyPriceBar.trade_date >= _normalize_trade_date(start_date))
        if end_date is not None:
            stmt = stmt.where(DailyPriceBar.trade_date <= _normalize_trade_date(end_date))
        rows = session.execute(stmt).all()
        return [row.symbol for row in rows]

def list_symbols_with_daily_bar_on_date(trade_date: str) -> list[str]:
    with session_scope() as session:
        rows = session.execute(
            select(Symbol.symbol)
            .join(DailyPriceBar, DailyPriceBar.symbol_id == Symbol.id)
            .where(DailyPriceBar.trade_date == _normalize_trade_date(trade_date))
            .order_by(Symbol.symbol.asc())
        ).all()
        return [row[0] for row in rows]


def load_latest_daily_closes(*, symbols: Sequence[str], end_date: date) -> dict[str, dict]:
    """One indexed lookup per symbol in a single statement, preserving raw bar semantics."""
    if not symbols:
        return {}
    latest = (
        select(DailyPriceBar.trade_date, DailyPriceBar.close_price)
        .where(DailyPriceBar.symbol_id == Symbol.id, DailyPriceBar.trade_date <= end_date)
        .order_by(DailyPriceBar.trade_date.desc())
        .limit(1)
        .lateral()
    )
    with session_scope() as session:
        rows = session.execute(
            select(Symbol.symbol, latest.c.trade_date, latest.c.close_price)
            .select_from(Symbol).join(latest, true())
            .where(Symbol.symbol.in_(symbols))
        )
        return {
            row.symbol: {'trade_date': row.trade_date.isoformat(), 'close_price': row.close_price}
            for row in rows
        }


def load_daily_bars_for_symbol(
    symbol: str,
    *,
    end_date: str | date,
    limit: int = 60,
    for_derived: bool = False,
) -> list[dict]:
    if for_derived:
        newest_first = load_recent_price_bars_by_symbol(
            market_date=end_date, symbols=[symbol], history_days=limit,
        )
        return list(reversed(newest_first.get(symbol, [])))
    with session_scope() as session:
        symbol_id = session.execute(select(Symbol.id).where(Symbol.symbol == symbol).limit(1)).scalar_one_or_none()
        if symbol_id is None:
            return []
        rows = session.execute(
            select(
                DailyPriceBar.trade_date,
                DailyPriceBar.open_price,
                DailyPriceBar.high_price,
                DailyPriceBar.low_price,
                DailyPriceBar.close_price,
                DailyPriceBar.volume,
                DailyPriceBar.turnover,
                DailyPriceBar.per,
                DailyPriceBar.pbr,
                DailyPriceBar.bps,
                DailyPriceBar.eps,
                DailyPriceBar.dividend_yield,
                DailyPriceBar.dps,
            )
            .where(
                DailyPriceBar.symbol_id == symbol_id,
                DailyPriceBar.trade_date <= _normalize_trade_date(end_date),
            )
            .order_by(DailyPriceBar.trade_date.desc())
            .limit(limit)
        ).all()
        items = [
            {
                'trade_date': row.trade_date.isoformat(),
                'open_price': int(row.open_price),
                'high_price': int(row.high_price),
                'low_price': int(row.low_price),
                'close_price': int(row.close_price),
                'volume': int(row.volume),
                'turnover': int(row.turnover),
                'per': _round_float(row.per, 6),
                'pbr': _round_float(row.pbr, 6),
                'bps': _round_float(row.bps, 6),
                'eps': _round_float(row.eps, 6),
                'dividend_yield': _round_float(row.dividend_yield, 6),
                'dps': _round_float(row.dps, 6),
            }
            for row in reversed(rows)
        ]
        return items


def load_daily_bars_for_symbol_range(
    symbol: str,
    *,
    start_date: str | date | None = None,
    end_date: str | date | None = None,
    limit: int | None = None,
    prefer_recent_limit: bool = True,
) -> list[dict]:
    with session_scope() as session:
        symbol_id = session.execute(select(Symbol.id).where(Symbol.symbol == symbol).limit(1)).scalar_one_or_none()
        if symbol_id is None:
            return []
        descending_window = limit is not None and prefer_recent_limit
        stmt = (
            select(
                DailyPriceBar.trade_date,
                DailyPriceBar.open_price,
                DailyPriceBar.high_price,
                DailyPriceBar.low_price,
                DailyPriceBar.close_price,
                DailyPriceBar.volume,
                DailyPriceBar.turnover,
                DailyPriceBar.per,
                DailyPriceBar.pbr,
                DailyPriceBar.bps,
                DailyPriceBar.eps,
                DailyPriceBar.dividend_yield,
                DailyPriceBar.dps,
                DailyPriceBar.source,
                DailyPriceBar.captured_at,
            )
            .where(DailyPriceBar.symbol_id == symbol_id)
            .order_by(DailyPriceBar.trade_date.desc() if descending_window else DailyPriceBar.trade_date.asc())
        )
        if start_date is not None:
            stmt = stmt.where(DailyPriceBar.trade_date >= _normalize_trade_date(start_date))
        if end_date is not None:
            stmt = stmt.where(DailyPriceBar.trade_date <= _normalize_trade_date(end_date))
        if limit is not None:
            stmt = stmt.limit(limit)

        rows = session.execute(stmt).all()
        ordered_rows = reversed(rows) if descending_window else rows
        return [
            {
                'trade_date': row.trade_date.isoformat(),
                'open_price': int(row.open_price),
                'high_price': int(row.high_price),
                'low_price': int(row.low_price),
                'close_price': int(row.close_price),
                'volume': int(row.volume),
                'turnover': int(row.turnover),
                'per': _round_float(row.per, 6),
                'pbr': _round_float(row.pbr, 6),
                'bps': _round_float(row.bps, 6),
                'eps': _round_float(row.eps, 6),
                'dividend_yield': _round_float(row.dividend_yield, 6),
                'dps': _round_float(row.dps, 6),
                'source': row.source,
                'captured_at': row.captured_at.isoformat() if row.captured_at else None,
            }
            for row in ordered_rows
        ]


def _build_recent_price_bars_query(
    *,
    symbol_ids: Sequence[int],
    market_date: date,
    history_days: int,
):
    date_predicate = (
        DailyPriceBar.trade_date == market_date
        if history_days == 1
        else DailyPriceBar.trade_date <= market_date
    )
    symbol_scope = (
        select(Symbol.id.label('symbol_id'))
        .where(Symbol.id.in_(symbol_ids))
        .subquery('recent_price_bar_symbols')
    )
    recent_rows = (
        select(
            DailyPriceBar.symbol_id.label('symbol_id'),
            DailyPriceBar.trade_date.label('trade_date'),
            DailyPriceBar.open_price.label('open_price'),
            DailyPriceBar.high_price.label('high_price'),
            DailyPriceBar.low_price.label('low_price'),
            DailyPriceBar.close_price.label('close_price'),
            DailyPriceBar.volume.label('volume'),
            DailyPriceBar.turnover.label('turnover'),
            DailyPriceBar.per.label('per'),
            DailyPriceBar.pbr.label('pbr'),
            DailyPriceBar.bps.label('bps'),
            DailyPriceBar.eps.label('eps'),
            DailyPriceBar.dividend_yield.label('dividend_yield'),
            DailyPriceBar.dps.label('dps'),
            DailyPriceBar.source.label('source'),
            DailyPriceBar.captured_at.label('captured_at'),
        )
        .where(
            DailyPriceBar.symbol_id == symbol_scope.c.symbol_id,
            date_predicate,
        )
        .order_by(DailyPriceBar.trade_date.desc())
        .limit(history_days)
        .lateral('recent_price_bars')
    )
    return (
        select(
            recent_rows.c.symbol_id,
            recent_rows.c.trade_date,
            recent_rows.c.open_price,
            recent_rows.c.high_price,
            recent_rows.c.low_price,
            recent_rows.c.close_price,
            recent_rows.c.volume,
            recent_rows.c.turnover,
            recent_rows.c.per,
            recent_rows.c.pbr,
            recent_rows.c.bps,
            recent_rows.c.eps,
            recent_rows.c.dividend_yield,
            recent_rows.c.dps,
            recent_rows.c.source,
            recent_rows.c.captured_at,
        )
        .select_from(symbol_scope.join(recent_rows, true()))
        .order_by(recent_rows.c.symbol_id.asc(), recent_rows.c.trade_date.desc())
    )


def load_recent_price_bars_by_symbol(
    *,
    market_date: str | date,
    symbols: list[str],
    history_days: int = 2,
) -> dict[str, list[dict]]:
    """Indicator inputs. Forecast validation separately chooses its original source version."""
    from app.forecast_context.close_projection import project_derived_history
    from app.market.price_basis import trim_reference_resets, trim_sector_breaks

    grouped = load_stored_price_bars_by_symbol(
        market_date=market_date, symbols=symbols, history_days=history_days,
    )
    if grouped:
        project_derived_history(grouped, _normalize_trade_date(market_date))
        # Preserve recent windows without manufacturing a return across a legacy zero close.
        for bars in grouped.values():
            for index, bar in enumerate(bars):
                # Older bars can pair market-wide cash with regular-session volume.
                # Keep the price and the window position when only the cash is unusable.
                if bar['turnover']:
                    bar['turnover'] = verified_daily_turnover(
                        low=bar['low_price'], high=bar['high_price'], volume=bar['volume'],
                        source_volume=bar['volume'], amount=bar['turnover'],
                    )
                if not bar['close_price'] or bar['close_price'] < 0:
                    del bars[index:]
                    break
        cutoff = _utcnow()
        trim_reference_resets(grouped, list(grouped), cutoff, guard_pending_resumptions=True)
        trim_sector_breaks(grouped, list(grouped), cutoff)
    return grouped


def load_stored_price_bars_by_symbol(
    *,
    market_date: str | date,
    symbols: list[str],
    history_days: int = 2,
) -> dict[str, list[dict]]:
    if history_days <= 0 or not symbols:
        return {}

    normalized_symbols = list(dict.fromkeys(symbols))
    normalized_market_date = _normalize_trade_date(market_date)
    grouped: dict[str, list[dict]] = {symbol: [] for symbol in normalized_symbols}
    if history_days == 1 and len(normalized_symbols) > 100:
        requested_symbol_set = set(normalized_symbols)
        with session_scope() as session:
            session.execute(text("SET LOCAL statement_timeout = '300s'"))
            rows = session.execute(
                select(
                    Symbol.symbol.label('symbol'),
                    DailyPriceBar.trade_date.label('trade_date'),
                    DailyPriceBar.open_price.label('open_price'),
                    DailyPriceBar.high_price.label('high_price'),
                    DailyPriceBar.low_price.label('low_price'),
                    DailyPriceBar.close_price.label('close_price'),
                    DailyPriceBar.volume.label('volume'),
                    DailyPriceBar.turnover.label('turnover'),
                    DailyPriceBar.per.label('per'),
                    DailyPriceBar.pbr.label('pbr'),
                    DailyPriceBar.bps.label('bps'),
                    DailyPriceBar.eps.label('eps'),
                    DailyPriceBar.dividend_yield.label('dividend_yield'),
                    DailyPriceBar.dps.label('dps'),
                    DailyPriceBar.source.label('source'),
                    DailyPriceBar.captured_at.label('captured_at'),
                )
                .join(Symbol, Symbol.id == DailyPriceBar.symbol_id)
                .where(DailyPriceBar.trade_date == normalized_market_date)
                .order_by(Symbol.symbol.asc())
            ).mappings().all()
        for row in rows:
            symbol = row['symbol']
            if symbol not in requested_symbol_set:
                continue
            grouped[symbol].append(
                {
                    'trade_date': row['trade_date'].isoformat() if row['trade_date'] else None,
                    'open_price': int(row['open_price']) if row['open_price'] is not None else None,
                    'high_price': int(row['high_price']) if row['high_price'] is not None else None,
                    'low_price': int(row['low_price']) if row['low_price'] is not None else None,
                    'close_price': int(row['close_price']) if row['close_price'] is not None else None,
                    'volume': int(row['volume']) if row['volume'] is not None else None,
                    'turnover': int(row['turnover']) if row['turnover'] is not None else None,
                    'per': _round_float(row['per'], 6),
                    'pbr': _round_float(row['pbr'], 6),
                    'bps': _round_float(row['bps'], 6),
                    'eps': _round_float(row['eps'], 6),
                    'dividend_yield': _round_float(row['dividend_yield'], 6),
                    'dps': _round_float(row['dps'], 6),
                    'source': row['source'],
                    'captured_at': row['captured_at'].isoformat() if row['captured_at'] else None,
                }
            )
        return grouped
    for start in range(0, len(normalized_symbols), RECENT_PRICE_BARS_SYMBOL_CHUNK_SIZE):
        symbol_chunk = normalized_symbols[start:start + RECENT_PRICE_BARS_SYMBOL_CHUNK_SIZE]
        with session_scope() as session:
            session.execute(text("SET LOCAL statement_timeout = '300s'"))
            symbol_id_rows = session.execute(
                select(Symbol.id, Symbol.symbol).where(Symbol.symbol.in_(symbol_chunk))
            ).all()
            symbol_by_id = {row.id: row.symbol for row in symbol_id_rows}
            symbol_ids = list(symbol_by_id)
            if not symbol_ids:
                continue
            stmt = _build_recent_price_bars_query(
                symbol_ids=symbol_ids,
                market_date=normalized_market_date,
                history_days=history_days,
            )
            rows = session.execute(stmt).mappings().all()
        for row in rows:
            symbol = symbol_by_id.get(row['symbol_id'])
            if symbol is None:
                continue
            if len(grouped.setdefault(symbol, [])) >= history_days:
                continue
            grouped[symbol].append(
                {
                    'trade_date': row['trade_date'].isoformat() if row['trade_date'] else None,
                    'open_price': int(row['open_price']) if row['open_price'] is not None else None,
                    'high_price': int(row['high_price']) if row['high_price'] is not None else None,
                    'low_price': int(row['low_price']) if row['low_price'] is not None else None,
                    'close_price': int(row['close_price']) if row['close_price'] is not None else None,
                    'volume': int(row['volume']) if row['volume'] is not None else None,
                    'turnover': int(row['turnover']) if row['turnover'] is not None else None,
                    'per': _round_float(row['per'], 6),
                    'pbr': _round_float(row['pbr'], 6),
                    'bps': _round_float(row['bps'], 6),
                    'eps': _round_float(row['eps'], 6),
                    'dividend_yield': _round_float(row['dividend_yield'], 6),
                    'dps': _round_float(row['dps'], 6),
                    'source': row['source'],
                    'captured_at': row['captured_at'].isoformat() if row['captured_at'] else None,
                }
            )
    return grouped


def _sector_breaks_on(market_date: date, prior_dates: dict[str, date]) -> set[str]:
    from app.market.price_basis import sector_reference_breaks
    from app.market.session import KRX_EXCHANGE_CALENDAR

    if not KRX_EXCHANGE_CALENDAR.is_session(market_date.isoformat()):
        return set()
    prior = KRX_EXCHANGE_CALENDAR.previous_session(market_date.isoformat()).date()
    symbols = [s for s, day in prior_dates.items() if day == prior]
    return {symbol for symbol, _ in sector_reference_breaks(symbols, prior, market_date, _utcnow())}


def _incomparable_resumptions(market_date: date, prior_dates: dict[str, date]) -> set[str]:
    """Recheck only possible halt resumptions through the shared price-basis guard."""
    if not prior_dates:
        return set()
    histories = load_recent_price_bars_by_symbol(
        market_date=market_date, symbols=list(prior_dates), history_days=2,
    )
    return {
        symbol for symbol, prior_date in prior_dates.items()
        if [bar['trade_date'] for bar in histories.get(symbol, [])]
        != [market_date.isoformat(), prior_date.isoformat()]
    }


def load_daily_market_relative_contexts(
    *,
    market_date: str | date,
    symbols: list[str],
    markets: Sequence[str] | None = None,
    statement_timeout_ms: int | None = None,
) -> list[dict]:
    from app.forecast_context.close_projection import SESSION

    normalized_symbols = list(dict.fromkeys(symbols))
    if not normalized_symbols:
        return []

    normalized_market_date = _normalize_trade_date(market_date)
    session_options = (
        {'statement_timeout_ms': statement_timeout_ms}
        if statement_timeout_ms is not None
        else {}
    )
    with session_scope(**session_options) as session:
        target_markets = list(
            dict.fromkeys(
                str(market).strip().upper()
                for market in (markets or [])
                if str(market).strip()
            )
        )
        if not target_markets:
            target_markets = [
                market
                for market, in session.execute(
                    select(Symbol.market)
                    .where(Symbol.symbol.in_(normalized_symbols))
                    .distinct()
                ).all()
                if market
            ]
        if not target_markets:
            return []

        rows = session.execute(
            _build_daily_market_relative_rows_query(
                target_markets=target_markets,
                market_date=normalized_market_date,
            )
        ).all()

    # The SQL window contains both market sessions for all peers, not just requested names.
    incident_symbols = [row._mapping['symbol'] for row in rows if row._mapping['trade_date'] == SESSION]
    verified = load_recent_price_bars_by_symbol(
        market_date=SESSION, symbols=incident_symbols, history_days=1,
    ) if incident_symbols else {}
    history_by_symbol: dict[str, list[dict[str, Any]]] = {}
    market_by_symbol: dict[str, str] = {}
    for row in rows:
        mapping = row._mapping
        symbol = str(mapping['symbol'])
        market_by_symbol.setdefault(symbol, str(mapping['market']))
        prices = mapping
        if mapping['trade_date'] == SESSION:
            bars = verified.get(symbol)
            if not bars or bars[0]['trade_date'] != SESSION.isoformat():
                continue
            prices = bars[0]
        if not prices['close_price'] or prices['close_price'] < 0:
            continue
        history_by_symbol.setdefault(symbol, []).append(
            {
                'trade_date': mapping['trade_date'],
                'close_price': int(prices['close_price']),
                'volume': int(prices['volume']) if prices['volume'] is not None else None,
            }
        )

    excluded = _incomparable_resumptions(normalized_market_date, {
        symbol: bars[1]['trade_date'] for symbol, bars in history_by_symbol.items()
        if len(bars) == 2 and bars[1]['volume'] == 0 and (bars[0]['volume'] or 0) > 0
    })
    excluded.update(_sector_breaks_on(normalized_market_date, {
        symbol: bars[1]['trade_date'] for symbol, bars in history_by_symbol.items()
        if len(bars) == 2 and (bars[1]['volume'] or 0) > 0 and (bars[0]['volume'] or 0) > 0
    }))
    market_entries: dict[str, list[dict[str, Any]]] = {}
    requested_entry_by_symbol: dict[str, dict[str, Any]] = {}
    for symbol, bars in history_by_symbol.items():
        if not bars or bars[0].get('trade_date') != normalized_market_date:
            continue
        current = bars[0]
        previous = bars[1] if len(bars) > 1 and symbol not in excluded else None
        previous_close = previous.get('close_price') if previous else None
        close_price = current.get('close_price')
        volume = current.get('volume')
        return_pct = None
        if close_price is not None and previous_close not in (None, 0):
            return_pct = round(((float(close_price) - float(previous_close)) / float(previous_close)) * 100.0, 6)

        market = market_by_symbol.get(symbol)
        if not market:
            continue
        entry = {
            'symbol': symbol,
            'market': market,
            'return_pct': return_pct,
            'volume': volume,
            'has_previous_close': previous_close not in (None, 0),
        }
        market_entries.setdefault(market, []).append(entry)
        if symbol in normalized_symbols:
            requested_entry_by_symbol[symbol] = entry

    summaries_by_market: dict[str, dict[str, Any]] = {}
    for market, entries in market_entries.items():
        up_count = sum(1 for entry in entries if entry.get('return_pct') is not None and entry['return_pct'] > 0)
        down_count = sum(1 for entry in entries if entry.get('return_pct') is not None and entry['return_pct'] < 0)
        flat_count = sum(1 for entry in entries if entry.get('return_pct') == 0)
        missing_previous_close_count = sum(1 for entry in entries if not entry.get('has_previous_close'))
        comparable_return_entries = sorted(
            [entry for entry in entries if entry.get('return_pct') is not None],
            key=lambda item: (-float(item['return_pct']), item['symbol']),
        )
        comparable_volume_entries = sorted(
            [entry for entry in entries if entry.get('volume') is not None],
            key=lambda item: (-int(item['volume']), item['symbol']),
        )
        return_rank_by_symbol = {
            item['symbol']: rank
            for rank, item in enumerate(comparable_return_entries, start=1)
        }
        volume_rank_by_symbol = {
            item['symbol']: rank
            for rank, item in enumerate(comparable_volume_entries, start=1)
        }
        summaries_by_market[market] = {
            'market_symbol_count': len(entries),
            'up_count': up_count,
            'down_count': down_count,
            'flat_count': flat_count,
            'missing_previous_close_count': missing_previous_close_count,
            'return_rank_by_symbol': return_rank_by_symbol,
            'volume_rank_by_symbol': volume_rank_by_symbol,
            'return_population': len(comparable_return_entries),
            'volume_population': len(comparable_volume_entries),
        }

    items: list[dict] = []
    for symbol in normalized_symbols:
        entry = requested_entry_by_symbol.get(symbol)
        if entry is None:
            items.append(
                {
                    'symbol': symbol,
                    'market_date': normalized_market_date.isoformat(),
                    'status': 'unavailable',
                    'market': market_by_symbol.get(symbol),
                    'breadth': None,
                    'relative_strength': None,
                }
            )
            continue

        market = entry['market']
        market_summary = summaries_by_market.get(market) or {}
        return_rank = market_summary.get('return_rank_by_symbol', {}).get(symbol)
        return_population = int(market_summary.get('return_population') or 0)
        volume_rank = market_summary.get('volume_rank_by_symbol', {}).get(symbol)
        volume_population = int(market_summary.get('volume_population') or 0)
        status = 'available'
        if return_rank is None or volume_rank is None:
            status = 'partial'

        items.append(
            {
                'symbol': symbol,
                'market_date': normalized_market_date.isoformat(),
                'status': status,
                'market': market,
                'breadth': {
                    'basis': 'close_vs_previous_close',
                    'market_symbol_count': int(market_summary.get('market_symbol_count') or 0),
                    'up_count': int(market_summary.get('up_count') or 0),
                    'down_count': int(market_summary.get('down_count') or 0),
                    'flat_count': int(market_summary.get('flat_count') or 0),
                    'missing_previous_close_count': int(market_summary.get('missing_previous_close_count') or 0),
                },
                'relative_strength': {
                    'return_pct': entry.get('return_pct'),
                    'return_rank': return_rank,
                    'return_percentile': (
                        _rank_percentile_desc(return_rank, return_population)
                        if return_rank is not None and return_population > 0
                        else None
                    ),
                    'return_population': return_population,
                    'volume': entry.get('volume'),
                    'volume_rank': volume_rank,
                    'volume_percentile': (
                        _rank_percentile_desc(volume_rank, volume_population)
                        if volume_rank is not None and volume_population > 0
                        else None
                    ),
                    'volume_population': volume_population,
                },
            }
        )
    return items


def _build_prior_market_turnover_baselines_query(
    *,
    markets: list[str],
    market_date: date,
):
    del markets
    return (
        select(
            EODCollectionRun.id.label('run_id'),
            EODCollectionRun.trade_date,
            EODCollectionRun.status,
            EODCollectionRun.symbols_total,
            EODCollectionRun.symbols_succeeded,
            EODCollectionRun.symbols_failed,
            EODCollectionRun.completed_at,
            EODCollectionRun.run_metadata,
        )
        .where(
            EODCollectionRun.market == 'KRX',
            EODCollectionRun.trade_date < market_date,
            EODCollectionRun.source == 'pykrx',
            EODCollectionRun.status == 'completed',
            EODCollectionRun.completed_at.is_not(None),
            EODCollectionRun.symbols_failed == 0,
            EODCollectionRun.symbols_total > 0,
            EODCollectionRun.symbols_succeeded == EODCollectionRun.symbols_total,
            EODCollectionRun.run_metadata['limited_run'].as_boolean().is_(False),
            EODCollectionRun.run_metadata['universe_snapshot']['complete'].as_boolean().is_(True),
        )
        .order_by(
            EODCollectionRun.trade_date.desc(),
            EODCollectionRun.started_at.desc(),
            EODCollectionRun.id.desc(),
        )
        .limit(8)
    )


def _build_prior_market_turnover_bars_query(
    *,
    run_id: int,
    trade_date: date,
    markets: list[str],
):
    # Read the whole run membership, not merely the requested markets. Exact
    # set equality against run_metadata is the completeness proof; filtering
    # first would let a same-count missing-name error pass unnoticed.
    del markets, trade_date
    return (
        select(
            Symbol.symbol,
            DailyPriceBar.trade_date,
            DailyPriceBar.turnover.label('turnover_krw'),
        )
        .join(Symbol, Symbol.id == DailyPriceBar.symbol_id)
        .where(
            daily_price_bar_has_current_eod_run_provenance(
                run_id,
                original_source='pykrx',
            ),
        )
        .order_by(Symbol.symbol.asc())
    )


def _mapping_for_row(row: Any) -> dict[str, Any]:
    mapping = getattr(row, '_mapping', None)
    if mapping is not None:
        return dict(mapping)
    if isinstance(row, dict):
        return row
    return {}


def _completed_eod_turnover_run_is_eligible(
    row: dict[str, Any],
    *,
    markets: list[str],
) -> tuple[bool, list[str], dict[str, list[str]]]:
    metadata = row.get('run_metadata') if isinstance(row.get('run_metadata'), dict) else {}
    universe = metadata.get('universe_snapshot') if isinstance(metadata.get('universe_snapshot'), dict) else {}
    requested_symbol_values = metadata.get('requested_symbols')
    requested_market_values = metadata.get('markets')
    universe_market_values = universe.get('markets')
    failed_symbol_values = metadata.get('failed_symbols')
    unattempted_symbol_values = metadata.get('unattempted_symbols')
    if not all(
        isinstance(value, list)
        for value in (
            requested_symbol_values,
            requested_market_values,
            universe_market_values,
            failed_symbol_values,
            unattempted_symbol_values,
        )
    ):
        return False, [], {}
    requested_symbols = [
        str(symbol).strip().upper()
        for symbol in requested_symbol_values
        if str(symbol).strip()
    ]
    requested_markets = {
        str(market).strip().upper()
        for market in requested_market_values
        if str(market).strip()
    }
    universe_markets = {
        str(market).strip().upper()
        for market in universe_market_values
        if str(market).strip()
    }
    required_markets = set(markets)
    numeric_proof_values = (
        row.get('symbols_total'),
        row.get('symbols_succeeded'),
        row.get('symbols_failed'),
        universe.get('symbol_count'),
        universe.get('persisted_count'),
    )
    if any(
        isinstance(value, bool) or not isinstance(value, int) or value < 0
        for value in numeric_proof_values
    ):
        return False, [], {}
    try:
        universe_latest_date = _normalize_optional_trade_date(universe.get('latest_trade_date'))
    except (TypeError, ValueError):
        return False, [], {}
    total, succeeded, failed, universe_symbol_count, universe_persisted_count = numeric_proof_values
    historical_point_in_time_universe = bool(
        metadata.get('mode') == 'historical_backfill'
        and universe.get('point_in_time') is True
        and universe.get('current_universe_mutated') is False
        and universe_persisted_count == 0
    )
    eligible = bool(
        row.get('status') == 'completed'
        and row.get('completed_at') is not None
        and total > 0
        and succeeded == total
        and failed == 0
        and metadata.get('limited_run') is False
        and metadata.get('symbol') in (None, '')
        and not failed_symbol_values
        and not unattempted_symbol_values
        and len(requested_symbols) == total
        and len(set(requested_symbols)) == total
        and universe.get('complete') is True
        and universe.get('source') == 'pykrx'
        and not has_master_fallback(universe or {})
        and universe.get('membership_basis') == 'end_date_snapshot'
        and isinstance(universe.get('unavailable_markets'), list)
        and not universe.get('unavailable_markets')
        and universe_symbol_count == total
        and (
            universe_persisted_count == total
            or historical_point_in_time_universe
        )
        and universe_latest_date == row.get('trade_date')
        and required_markets.issubset(requested_markets)
        and required_markets.issubset(universe_markets)
    )
    market_membership = validate_market_membership_snapshot(
        universe.get('market_membership'),
        requested_symbols=requested_symbols,
        markets=sorted(requested_markets),
    )
    eligible = eligible and market_membership is not None
    return eligible, requested_symbols, market_membership or {}


def load_prior_market_turnover_baselines(
    *,
    market_date: str | date,
    markets: Sequence[str],
) -> dict[str, dict[str, Any]]:
    normalized_market_date = _normalize_trade_date(market_date)
    normalized_markets = list(
        dict.fromkeys(str(market).strip().upper() for market in markets if str(market).strip())
    )
    if not normalized_markets:
        return {}

    result: dict[str, dict[str, Any]] = {}
    with session_scope() as session:
        candidate_rows = session.execute(
            _build_prior_market_turnover_baselines_query(
                markets=normalized_markets,
                market_date=normalized_market_date,
            )
        ).all()
        for candidate_row in candidate_rows:
            candidate = _mapping_for_row(candidate_row)
            eligible, requested_symbols, market_membership = _completed_eod_turnover_run_is_eligible(
                candidate,
                markets=normalized_markets,
            )
            if not eligible:
                continue
            bar_rows = session.execute(
                _build_prior_market_turnover_bars_query(
                    run_id=int(candidate['run_id']),
                    trade_date=candidate['trade_date'],
                    markets=normalized_markets,
                )
            ).all()
            bars = [_mapping_for_row(row) for row in bar_rows]
            if any(bar.get('trade_date') != candidate['trade_date'] for bar in bars):
                continue
            persisted_symbols = [
                str(row.get('symbol') or '').strip().upper()
                for row in bars
                if str(row.get('symbol') or '').strip()
            ]
            if (
                len(persisted_symbols) != len(requested_symbols)
                or len(set(persisted_symbols)) != len(persisted_symbols)
                or set(persisted_symbols) != set(requested_symbols)
            ):
                continue
            requested_membership_sha256 = hashlib.sha256(
                '\n'.join(sorted(requested_symbols)).encode('utf-8')
            ).hexdigest()
            persisted_membership_sha256 = hashlib.sha256(
                '\n'.join(sorted(persisted_symbols)).encode('utf-8')
            ).hexdigest()
            if requested_membership_sha256 != persisted_membership_sha256:
                continue

            symbol_to_market = {
                symbol: market
                for market, market_symbols in market_membership.items()
                for symbol in market_symbols
            }
            by_market: dict[str, list[dict[str, Any]]] = {}
            invalid_turnover = False
            for bar in bars:
                symbol = str(bar.get('symbol') or '').strip().upper()
                market = symbol_to_market.get(symbol)
                turnover = bar.get('turnover_krw')
                if (
                    market is None
                    or isinstance(turnover, bool)
                    or turnover is None
                    or int(turnover) < 0
                ):
                    invalid_turnover = True
                    break
                by_market.setdefault(market, []).append(bar)
            if invalid_turnover:
                continue

            candidate_result: dict[str, dict[str, Any]] = {}
            for market in normalized_markets:
                market_rows = by_market.get(market) or []
                turnover_krw = sum(int(row['turnover_krw']) for row in market_rows)
                if not market_rows or turnover_krw <= 0:
                    continue
                symbol_count = len(market_rows)
                expected_market_symbols = market_membership.get(market) or []
                expected_symbol_count = len(expected_market_symbols)
                if symbol_count != expected_symbol_count:
                    continue
                candidate_result[market] = {
                    'market': market,
                    'trade_date': candidate['trade_date'].isoformat(),
                    'turnover_krw': turnover_krw,
                    'observed_symbol_count': symbol_count,
                    'expected_symbol_count': expected_symbol_count,
                    'coverage_ratio': 1.0,
                    'source': 'pykrx',
                    'source_table': 'daily_price_bars',
                    'basis': 'prior_complete_market_session_positive_provider_turnover_sum',
                    'eod_run_id': int(candidate['run_id']),
                    'eod_run_status': 'completed',
                    'eod_run_completed_at': candidate['completed_at'].isoformat(),
                    'coverage_proof': {
                        'status': 'verified',
                        'membership_status': 'exact',
                        'requested_symbol_count': len(requested_symbols),
                        'persisted_symbol_count': len(persisted_symbols),
                        'market_symbol_count': symbol_count,
                        'market_membership_schema_version': MARKET_MEMBERSHIP_SCHEMA_VERSION,
                        'market_membership_source': 'eod_run_metadata',
                        'market_membership_sha256': market_membership_sha256(
                            expected_market_symbols
                        ),
                        'universe_complete': True,
                        'universe_source': 'pykrx',
                        'membership_basis': 'end_date_snapshot',
                        'membership_trade_date': candidate['trade_date'].isoformat(),
                        'requested_membership_sha256': requested_membership_sha256,
                        'persisted_membership_sha256': persisted_membership_sha256,
                    },
                }
            if candidate_result:
                result = candidate_result
                break
    return result


def _build_market_relative_trade_dates_subquery(
    *,
    target_markets: list[str],
    market_date: date,
):
    # Limit the history lookup to the two relevant trade dates per market so
    # the downstream bar read stays bounded as the historical table grows.
    market_scope = (
        select(Symbol.market.label('market'))
        .where(Symbol.market.in_(target_markets))
        .distinct()
        .subquery()
    )
    market_symbol = aliased(Symbol)
    recent_trade_dates = (
        select(DailyPriceBar.trade_date.label('trade_date'))
        .join(market_symbol, market_symbol.id == DailyPriceBar.symbol_id)
        .where(
            market_symbol.market == market_scope.c.market,
            DailyPriceBar.trade_date <= market_date,
        )
        .group_by(DailyPriceBar.trade_date)
        .order_by(DailyPriceBar.trade_date.desc())
        .limit(2)
        .lateral('recent_trade_dates')
    )
    return (
        select(
            market_scope.c.market.label('market'),
            recent_trade_dates.c.trade_date.label('trade_date'),
        )
        .select_from(market_scope.join(recent_trade_dates, true()))
        .subquery()
    )


def _build_daily_market_relative_rows_query(
    *,
    target_markets: list[str],
    market_date: date,
):
    relevant_trade_dates = _build_market_relative_trade_dates_subquery(
        target_markets=target_markets,
        market_date=market_date,
    )
    return (
        select(
            Symbol.symbol.label('symbol'),
            Symbol.market.label('market'),
            DailyPriceBar.trade_date.label('trade_date'),
            DailyPriceBar.close_price.label('close_price'),
            DailyPriceBar.volume.label('volume'),
        )
        .join(Symbol, Symbol.id == DailyPriceBar.symbol_id)
        .join(
            relevant_trade_dates,
            and_(
                relevant_trade_dates.c.market == Symbol.market,
                relevant_trade_dates.c.trade_date == DailyPriceBar.trade_date,
            ),
        )
        .where(Symbol.market.in_(target_markets))
        .order_by(Symbol.market.asc(), Symbol.symbol.asc(), DailyPriceBar.trade_date.desc())
    )


def _upsert_daily_price_context_in_session(
    session,
    item: dict,
    *,
    run_id: int | None = None,
) -> None:
    refreshed_at = _utcnow()
    symbol = _get_symbol(session, item['symbol'])
    if symbol is None:
        raise ValueError(f"Unknown symbol for daily price context: {item['symbol']}")

    values = {
        'symbol_id': symbol.id,
        'eod_run_id': run_id,
        'market_date': _normalize_trade_date(item['market_date']),
        'source': item.get('source', 'pykrx'),
        'context_payload': item['context_payload'],
        'captured_at': refreshed_at,
        'updated_at': refreshed_at,
    }
    statement = pg_insert(DailyPriceContext).values(values)
    session.execute(
        statement.on_conflict_do_update(
            constraint='uq_daily_price_contexts_symbol_market_date',
            set_={
                'eod_run_id': func.coalesce(
                    statement.excluded.eod_run_id,
                    DailyPriceContext.eod_run_id,
                ),
                'source': statement.excluded.source,
                'context_payload': statement.excluded.context_payload,
                'captured_at': statement.excluded.captured_at,
                'updated_at': refreshed_at,
            },
        )
    )


def upsert_daily_price_context(item: dict, *, run_id: int | None = None) -> None:
    with session_scope() as session:
        _upsert_daily_price_context_in_session(
            session,
            item,
            run_id=run_id,
        )


def load_daily_price_contexts(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    limit: int = 100,
) -> list[dict]:
    normalized_market_date = _normalize_trade_date(market_date)
    with session_scope() as session:
        stmt = (
            select(DailyPriceContext, Symbol.symbol)
            .join(Symbol, Symbol.id == DailyPriceContext.symbol_id)
            .where(DailyPriceContext.market_date == normalized_market_date)
            .order_by(Symbol.symbol.asc())
            .limit(limit)
        )
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'market_date': context.market_date.isoformat(),
                'source': context.source,
                'context_payload': context.context_payload,
                'captured_at': context.captured_at.isoformat() if context.captured_at else None,
            }
            for context, symbol in rows
        ]


def load_daily_price_context_history(
    *,
    market_date: str | date,
    symbols: list[str],
    history_days: int,
) -> list[dict]:
    if history_days <= 0 or not symbols:
        return []

    normalized_market_date = _normalize_trade_date(market_date)
    normalized_symbols = list(dict.fromkeys(symbols))
    with session_scope() as session:
        symbol_rows = session.execute(
            select(Symbol.id, Symbol.symbol)
            .where(Symbol.symbol.in_(normalized_symbols))
            .order_by(Symbol.symbol.asc())
        ).all()
        rows = []
        for symbol_id, symbol in symbol_rows:
            symbol_context_rows = session.execute(
                select(
                    DailyPriceContext.market_date.label('market_date'),
                    DailyPriceContext.source.label('source'),
                    DailyPriceContext.context_payload.label('context_payload'),
                    DailyPriceContext.captured_at.label('captured_at'),
                )
                .where(
                    DailyPriceContext.symbol_id == symbol_id,
                    DailyPriceContext.market_date <= normalized_market_date,
                )
                .order_by(DailyPriceContext.market_date.desc())
                .limit(history_days)
            ).all()
            rows.extend(
                {
                    'symbol': symbol,
                    'market_date': row.market_date,
                    'source': row.source,
                    'context_payload': row.context_payload,
                    'captured_at': row.captured_at,
                }
                for row in symbol_context_rows
            )
    rows.sort(key=lambda row: (row['symbol'], row['market_date']))

    return [
        {
            'symbol': row['symbol'],
            'market_date': row['market_date'].isoformat(),
            'source': row['source'],
            'context_payload': row['context_payload'],
            'captured_at': row['captured_at'].isoformat() if row['captured_at'] else None,
        }
        for row in rows
    ]


def _upsert_daily_technical_snapshot_in_session(
    session,
    snapshot: dict,
    *,
    run_id: int | None = None,
) -> None:
    refreshed_at = _utcnow()
    symbol = _get_symbol(session, snapshot['symbol'])
    if symbol is None:
        symbol = Symbol(
            symbol=snapshot['symbol'],
            market='KRX',
            name_ko=snapshot['symbol'],
            instrument_type='equity',
            source=snapshot.get('source', 'pykrx'),
            is_active=True,
            last_refreshed_at=refreshed_at,
        )
        session.add(symbol)
        session.flush()

    values = {
        'symbol_id': symbol.id,
        'eod_run_id': run_id,
        'market_date': _normalize_trade_date(snapshot['market_date']),
        'source': snapshot.get('source', 'pykrx'),
        'close_price': int(snapshot['close_price']),
        'volume': int(snapshot['volume']),
        'trend_state': snapshot['trend_state'],
        'ma_alignment': snapshot['ma_alignment'],
        'breakout_20d': bool(snapshot['breakout_20d']),
        'breakdown_20d': bool(snapshot['breakdown_20d']),
        'return_5d': snapshot.get('return_5d'),
        'return_20d': snapshot.get('return_20d'),
        'volume_ratio_20d': snapshot.get('volume_ratio_20d'),
        'atr_14': snapshot.get('atr_14'),
        'atr_pct_14': snapshot.get('atr_pct_14'),
        'signal_payload': snapshot['signal_payload'],
        'captured_at': refreshed_at,
        'updated_at': refreshed_at,
    }
    statement = pg_insert(DailyTechnicalSnapshot).values(values)
    session.execute(
        statement.on_conflict_do_update(
            constraint='uq_daily_technical_snapshots_symbol_market_date',
            set_={
                'eod_run_id': func.coalesce(
                    statement.excluded.eod_run_id,
                    DailyTechnicalSnapshot.eod_run_id,
                ),
                'source': statement.excluded.source,
                'close_price': statement.excluded.close_price,
                'volume': statement.excluded.volume,
                'trend_state': statement.excluded.trend_state,
                'ma_alignment': statement.excluded.ma_alignment,
                'breakout_20d': statement.excluded.breakout_20d,
                'breakdown_20d': statement.excluded.breakdown_20d,
                'return_5d': statement.excluded.return_5d,
                'return_20d': statement.excluded.return_20d,
                'volume_ratio_20d': statement.excluded.volume_ratio_20d,
                'atr_14': statement.excluded.atr_14,
                'atr_pct_14': statement.excluded.atr_pct_14,
                'signal_payload': statement.excluded.signal_payload,
                'captured_at': statement.excluded.captured_at,
                'updated_at': refreshed_at,
            },
        )
    )


def upsert_daily_technical_snapshot(snapshot: dict, *, run_id: int | None = None) -> None:
    with session_scope() as session:
        _upsert_daily_technical_snapshot_in_session(
            session,
            snapshot,
            run_id=run_id,
        )


def load_daily_technical_snapshots(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    limit: int = 100,
    fallback_window_days: int = 0,
) -> list[dict]:
    normalized_market_date = _normalize_trade_date(market_date)
    with session_scope() as session:
        if fallback_window_days > 0:
            ranked = (
                select(
                    DailyTechnicalSnapshot.id.label('snapshot_id'),
                    func.row_number()
                    .over(
                        partition_by=Symbol.symbol,
                        order_by=(
                            DailyTechnicalSnapshot.market_date.desc(),
                            DailyTechnicalSnapshot.id.desc(),
                        ),
                    )
                    .label('symbol_rank'),
                )
                .join(Symbol, Symbol.id == DailyTechnicalSnapshot.symbol_id)
                .where(DailyTechnicalSnapshot.market_date <= normalized_market_date)
                .where(DailyTechnicalSnapshot.market_date >= normalized_market_date - timedelta(days=fallback_window_days))
            )
            if symbols:
                ranked = ranked.where(Symbol.symbol.in_(symbols))
            ranked_subquery = ranked.subquery()

            stmt = (
                select(DailyTechnicalSnapshot, Symbol.symbol)
                .join(Symbol, Symbol.id == DailyTechnicalSnapshot.symbol_id)
                .join(ranked_subquery, DailyTechnicalSnapshot.id == ranked_subquery.c.snapshot_id)
                .where(ranked_subquery.c.symbol_rank <= 1)
                .order_by(Symbol.symbol.asc())
                .limit(limit)
            )
        else:
            stmt = (
                select(DailyTechnicalSnapshot, Symbol.symbol)
                .join(Symbol, Symbol.id == DailyTechnicalSnapshot.symbol_id)
                .where(DailyTechnicalSnapshot.market_date == normalized_market_date)
                .order_by(Symbol.symbol.asc())
                .limit(limit)
            )
            if symbols:
                stmt = stmt.where(Symbol.symbol.in_(symbols))

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'market_date': snapshot.market_date.isoformat(),
                'source': snapshot.source,
                'close_price': int(snapshot.close_price),
                'volume': int(snapshot.volume),
                'trend_state': snapshot.trend_state,
                'ma_alignment': snapshot.ma_alignment,
                'breakout_20d': snapshot.breakout_20d,
                'breakdown_20d': snapshot.breakdown_20d,
                'return_5d': _decimal_to_float(snapshot.return_5d),
                'return_20d': _decimal_to_float(snapshot.return_20d),
                'volume_ratio_20d': _decimal_to_float(snapshot.volume_ratio_20d),
                'atr_14': _decimal_to_float(snapshot.atr_14),
                'atr_pct_14': _decimal_to_float(snapshot.atr_pct_14),
                'signal_payload': snapshot.signal_payload,
                'captured_at': snapshot.captured_at.isoformat() if snapshot.captured_at else None,
            }
            for snapshot, symbol in rows
        ]



def load_daily_technical_snapshot_inputs(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    limit: int = 100,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(DailyTechnicalSnapshot, Symbol.symbol)
            .join(Symbol, Symbol.id == DailyTechnicalSnapshot.symbol_id)
            .where(DailyTechnicalSnapshot.market_date == _normalize_trade_date(market_date))
            .order_by(Symbol.symbol.asc())
            .limit(limit)
        )
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))

        rows = session.execute(stmt).all()
        return [
            {
                'technical_snapshot_id': snapshot.id,
                'symbol': symbol,
                'market_date': snapshot.market_date.isoformat(),
                'source': snapshot.source,
                'close_price': int(snapshot.close_price),
                'volume': int(snapshot.volume),
                'trend_state': snapshot.trend_state,
                'ma_alignment': snapshot.ma_alignment,
                'breakout_20d': snapshot.breakout_20d,
                'breakdown_20d': snapshot.breakdown_20d,
                'return_5d': _decimal_to_float(snapshot.return_5d),
                'return_20d': _decimal_to_float(snapshot.return_20d),
                'volume_ratio_20d': _decimal_to_float(snapshot.volume_ratio_20d),
                'atr_14': _decimal_to_float(snapshot.atr_14),
                'atr_pct_14': _decimal_to_float(snapshot.atr_pct_14),
                'signal_payload': snapshot.signal_payload,
                'captured_at': snapshot.captured_at.isoformat() if snapshot.captured_at else None,
            }
            for snapshot, symbol in rows
        ]


def _upsert_daily_action_summary_in_session(
    session,
    summary: dict,
    *,
    run_id: int | None = None,
) -> None:
    refreshed_at = _utcnow()
    symbol = _get_symbol(session, summary['symbol'])
    if symbol is None:
        symbol = Symbol(
            symbol=summary['symbol'],
            market='KRX',
            name_ko=summary['symbol'],
            instrument_type='equity',
            source=summary.get('source', 'pykrx'),
            is_active=True,
            last_refreshed_at=refreshed_at,
        )
        session.add(symbol)
        session.flush()

    values = {
        'symbol_id': symbol.id,
        'technical_snapshot_id': summary.get('technical_snapshot_id'),
        'eod_run_id': run_id,
        'market_date': _normalize_trade_date(summary['market_date']),
        'source': summary.get('source', 'pykrx'),
        'action_label': summary['action_label'],
        'bias_direction': summary['bias_direction'],
        'signal_score': int(summary['signal_score']),
        'confidence_tier': summary['confidence_tier'],
        'risk_tier': summary['risk_tier'],
        'trigger_price': summary.get('trigger_price'),
        'invalidation_price': summary.get('invalidation_price'),
        'support_price': summary.get('support_price'),
        'resistance_price': summary.get('resistance_price'),
        'reasons': summary['reasons'],
        'summary_payload': summary['summary_payload'],
        'captured_at': refreshed_at,
        'updated_at': refreshed_at,
    }
    statement = pg_insert(DailyActionSummary).values(values)
    session.execute(
        statement.on_conflict_do_update(
            constraint='uq_daily_action_summaries_symbol_market_date',
            set_={
                'technical_snapshot_id': statement.excluded.technical_snapshot_id,
                'eod_run_id': func.coalesce(
                    statement.excluded.eod_run_id,
                    DailyActionSummary.eod_run_id,
                ),
                'source': statement.excluded.source,
                'action_label': statement.excluded.action_label,
                'bias_direction': statement.excluded.bias_direction,
                'signal_score': statement.excluded.signal_score,
                'confidence_tier': statement.excluded.confidence_tier,
                'risk_tier': statement.excluded.risk_tier,
                'trigger_price': statement.excluded.trigger_price,
                'invalidation_price': statement.excluded.invalidation_price,
                'support_price': statement.excluded.support_price,
                'resistance_price': statement.excluded.resistance_price,
                'reasons': statement.excluded.reasons,
                'summary_payload': statement.excluded.summary_payload,
                'captured_at': statement.excluded.captured_at,
                'updated_at': refreshed_at,
            },
        )
    )


def upsert_daily_action_summary(summary: dict, *, run_id: int | None = None) -> None:
    with session_scope() as session:
        _upsert_daily_action_summary_in_session(
            session,
            summary,
            run_id=run_id,
        )


def _replace_daily_derived_rows_exact_scope(
    *,
    market_date: str | date,
    stage_id: str,
    rows: Sequence[Mapping[str, Any]],
    exact_symbols: Sequence[str],
    upsert_in_session: Callable[..., None],
    run_id: int | None = None,
    authoritative_market_scope: Mapping[str, Any] | None = None,
    reuse_matching_contexts: bool = False,
) -> dict[str, Any]:
    """Publish one derived stage as a serialized, all-or-nothing attempt.

    Individual malformed rows remain retry debt via savepoints.  The table
    lock, successful upserts, stale-row deletion, and exact-set verification
    all live in the same outer transaction, so a crash or verification error
    cannot expose a half-published attempt or delete a concurrent publisher's
    rows.
    """

    model = DAILY_EXACT_SCOPE_RESULT_MODELS.get(stage_id)
    if model is None:
        raise ValueError(f'unsupported exact-scope stage: {stage_id}')
    normalized_date = _normalize_trade_date(market_date)
    normalized_exact = tuple(
        sorted(
            {
                _normalize_symbol_code(str(symbol))
                for symbol in exact_symbols
            }
        )
    )
    if not normalized_exact:
        raise ValueError('exact stage scope must not be empty')
    exact_set = set(normalized_exact)

    normalized_rows: list[dict[str, Any]] = []
    seen_symbols: set[str] = set()
    for raw_row in rows:
        row = dict(raw_row)
        symbol = _normalize_symbol_code(str(row.get('symbol') or ''))
        if symbol in seen_symbols:
            raise ValueError(
                'exact derived replacement contains duplicate symbol: '
                f'{symbol}'
            )
        row_date = _normalize_trade_date(row.get('market_date'))
        if row_date != normalized_date:
            raise ValueError(
                'exact derived replacement market_date mismatch: '
                f'symbol={symbol}, expected={normalized_date.isoformat()}, '
                f'observed={row_date.isoformat()}'
            )
        seen_symbols.add(symbol)
        row['symbol'] = symbol
        normalized_rows.append(row)
    outside_scope = sorted(seen_symbols - exact_set)
    if outside_scope:
        raise ValueError(
            'exact derived publication contains symbols outside scope: '
            + ','.join(outside_scope[:20])
        )

    successful_symbols: list[str] = []
    failed_symbol_errors: list[dict[str, str]] = []
    with session_scope() as session:
        # Acquire the serialization boundary before the first row write.
        # SHARE ROW EXCLUSIVE conflicts with other publishers and ordinary
        # INSERT/UPDATE/DELETE writers, preventing write/finalize interleaving.
        session.execute(
            text(
                f'LOCK TABLE {model.__tablename__} '
                'IN SHARE ROW EXCLUSIVE MODE'
            )
        )
        # A technical recovery can follow an already committed price context
        # publication. Compare under the same lock as finalization, preserving
        # source and observation time only for identical rows of this EOD run.
        existing = {}
        if reuse_matching_contexts and stage_id == 'price_contexts' and run_id is not None:
            existing = dict(session.execute(
                select(Symbol.symbol, DailyPriceContext.context_payload)
                .join(Symbol, Symbol.id == DailyPriceContext.symbol_id)
                .where(DailyPriceContext.market_date == normalized_date,
                       DailyPriceContext.eod_run_id == run_id,
                       DailyPriceContext.source.in_(('pykrx', 'stage_orchestrator')))
            ).all())
        for row in normalized_rows:
            symbol = str(row['symbol'])
            try:
                if (
                    symbol in existing and row.get('source') == 'stage_orchestrator'
                    and json.dumps(existing[symbol], sort_keys=True)
                    == json.dumps(row['context_payload'], sort_keys=True)
                ):
                    successful_symbols.append(symbol)
                    continue
                with session.begin_nested():
                    upsert_in_session(
                        session,
                        row,
                        run_id=run_id,
                    )
                successful_symbols.append(symbol)
            except EXACT_SCOPE_ROW_LOCAL_ERRORS as exc:
                failed_symbol_errors.append(
                    {'symbol': symbol, 'error': str(exc)}
                )

        successful_symbols.sort()
        scope_finalization = (
            _finalize_daily_derived_stage_exact_scope_in_session(
                session,
                market_date=normalized_date,
                stage_id=stage_id,
                exact_symbols=normalized_exact,
                successful_symbols=successful_symbols,
                authoritative_market_scope=authoritative_market_scope,
                acquire_table_lock=False,
            )
        )

    return {
        'successful_symbols': successful_symbols,
        'failed_symbols': [
            item['symbol'] for item in failed_symbol_errors
        ],
        'failed_symbol_errors': failed_symbol_errors,
        'scope_finalization': scope_finalization,
    }


def replace_daily_price_contexts_exact_scope(
    *,
    market_date: str | date,
    rows: Sequence[Mapping[str, Any]],
    exact_symbols: Sequence[str],
    run_id: int | None = None,
    authoritative_market_scope: Mapping[str, Any] | None = None,
    reuse_matching_contexts: bool = False,
) -> dict[str, Any]:
    return _replace_daily_derived_rows_exact_scope(
        market_date=market_date,
        stage_id='price_contexts',
        rows=rows,
        exact_symbols=exact_symbols,
        upsert_in_session=_upsert_daily_price_context_in_session,
        run_id=run_id,
        reuse_matching_contexts=reuse_matching_contexts,
        authoritative_market_scope=authoritative_market_scope,
    )


def replace_daily_technical_snapshots_exact_scope(
    *,
    market_date: str | date,
    rows: Sequence[Mapping[str, Any]],
    exact_symbols: Sequence[str],
    run_id: int | None = None,
    authoritative_market_scope: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    return _replace_daily_derived_rows_exact_scope(
        market_date=market_date,
        stage_id='technical_snapshots',
        rows=rows,
        exact_symbols=exact_symbols,
        upsert_in_session=_upsert_daily_technical_snapshot_in_session,
        run_id=run_id,
        authoritative_market_scope=authoritative_market_scope,
    )


def replace_daily_action_summaries_exact_scope(
    *,
    market_date: str | date,
    rows: Sequence[Mapping[str, Any]],
    exact_symbols: Sequence[str],
    run_id: int | None = None,
    authoritative_market_scope: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    return _replace_daily_derived_rows_exact_scope(
        market_date=market_date,
        stage_id='action_summaries',
        rows=rows,
        exact_symbols=exact_symbols,
        upsert_in_session=_upsert_daily_action_summary_in_session,
        run_id=run_id,
        authoritative_market_scope=authoritative_market_scope,
    )


def load_daily_action_summaries(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    limit: int = 100,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(DailyActionSummary, Symbol.symbol)
            .join(Symbol, Symbol.id == DailyActionSummary.symbol_id)
            .where(DailyActionSummary.market_date == _normalize_trade_date(market_date))
            .order_by(Symbol.symbol.asc())
            .limit(limit)
        )
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'market_date': summary.market_date.isoformat(),
                'source': summary.source,
                'action_label': summary.action_label,
                'bias_direction': summary.bias_direction,
                'signal_score': int(summary.signal_score),
                'confidence_tier': summary.confidence_tier,
                'risk_tier': summary.risk_tier,
                'trigger_price': _decimal_to_float(summary.trigger_price),
                'invalidation_price': _decimal_to_float(summary.invalidation_price),
                'support_price': _decimal_to_float(summary.support_price),
                'resistance_price': _decimal_to_float(summary.resistance_price),
                'reasons': list(summary.reasons or []),
                'summary_payload': summary.summary_payload,
                'captured_at': summary.captured_at.isoformat() if summary.captured_at else None,
            }
            for summary, symbol in rows
        ]


def _trending_action_summary(row) -> dict | None:
    if row.action_label is None:
        return None
    return {
        'action_label': row.action_label,
        'bias_direction': row.bias_direction,
        'signal_score': int(row.signal_score) if row.signal_score is not None else None,
        'confidence_tier': row.confidence_tier,
        'risk_tier': row.risk_tier,
        'reasons': list(row.reasons or []),
        'source': row.action_source,
        'captured_at': row.action_captured_at.isoformat() if row.action_captured_at else None,
    }


def _trending_technical_context(row) -> dict:
    return {
        'close_price': int(row.close_price) if row.close_price is not None else None,
        'volume': int(row.volume) if row.volume is not None else None,
        'trend_state': row.trend_state,
        'ma_alignment': row.ma_alignment,
        'breakout_20d': row.breakout_20d,
        'breakdown_20d': row.breakdown_20d,
        'return_5d': _round_float(row.return_5d),
        'return_20d': _round_float(row.return_20d),
        'volume_ratio_20d': _round_float(row.volume_ratio_20d),
        'source': row.technical_source,
        'captured_at': row.technical_captured_at.isoformat() if row.technical_captured_at else None,
    }


def _apply_trending_order(stmt, metric_expr, *, direction: str):
    if direction == 'up':
        return stmt.where(metric_expr > 0).order_by(metric_expr.desc(), Symbol.symbol.asc())
    if direction == 'down':
        return stmt.where(metric_expr < 0).order_by(metric_expr.asc(), Symbol.symbol.asc())
    return stmt.order_by(func.abs(metric_expr).desc(), Symbol.symbol.asc())


def _sort_trending_items(items: list[dict], *, direction: str, limit: int | None) -> list[dict]:
    if direction == 'up':
        filtered = [item for item in items if (item.get('metric') or {}).get('value') is not None and item['metric']['value'] > 0]
        filtered.sort(key=lambda item: (-item['metric']['value'], item.get('symbol') or ''))
    elif direction == 'down':
        filtered = [item for item in items if (item.get('metric') or {}).get('value') is not None and item['metric']['value'] < 0]
        filtered.sort(key=lambda item: (item['metric']['value'], item.get('symbol') or ''))
    else:
        filtered = [item for item in items if (item.get('metric') or {}).get('value') is not None]
        filtered.sort(key=lambda item: (-abs(item['metric']['value']), item.get('symbol') or ''))
    if limit is not None:
        return filtered[:limit]
    return filtered


def _normalize_trending_scope_symbols(
    symbols: Sequence[str] | None,
) -> tuple[str, ...] | None:
    if symbols is None:
        return None
    normalized = tuple(
        sorted(_normalize_symbol_code(str(symbol)) for symbol in symbols)
    )
    if not normalized:
        raise ValueError('trending rank scope must not be empty')
    if len(normalized) != len(set(normalized)):
        raise ValueError('trending rank scope must be duplicate-free')
    return normalized


def _load_trending_stocks_from_daily_price_bars(
    *,
    normalized_market_date: date,
    direction: str,
    limit: int | None,
    markets: list[str] | None,
    symbols: Sequence[str] | None = None,
) -> list[dict]:
    from types import SimpleNamespace

    from app.forecast_context.close_projection import SESSION

    previous_bar = aliased(DailyPriceBar)
    with session_scope() as session:
        previous_trade_date = session.execute(
            select(func.max(previous_bar.trade_date)).where(previous_bar.trade_date < normalized_market_date)
        ).scalar_one_or_none()
        if previous_trade_date is None:
            return []
        previous_rows = session.execute(
            select(DailyPriceBar.symbol_id, DailyPriceBar.close_price, DailyPriceBar.volume)
            .where(DailyPriceBar.trade_date == previous_trade_date)
            .where(DailyPriceBar.close_price.isnot(None))
        ).all()
        previous_closes = {row.symbol_id: row.close_price for row in previous_rows}
        stopped_ids = {row.symbol_id for row in previous_rows if row.volume == 0}
        traded_ids = {row.symbol_id for row in previous_rows if (row.volume or 0) > 0}
        if not previous_closes:
            return []

    with session_scope() as session:
        stmt = (
            select(
                DailyPriceBar.symbol_id.label('symbol_id'),
                Symbol.symbol.label('symbol'),
                Symbol.name_ko.label('name_ko'),
                Symbol.market.label('market'),
                DailyPriceBar.trade_date.label('market_date'),
                DailyPriceBar.open_price.label('open_price'),
                DailyPriceBar.high_price.label('high_price'),
                DailyPriceBar.low_price.label('low_price'),
                DailyPriceBar.close_price.label('close_price'),
                DailyPriceBar.volume.label('volume'),
                DailyPriceBar.turnover.label('turnover'),
                DailyPriceBar.source.label('price_source'),
                DailyPriceBar.captured_at.label('price_captured_at'),
                DailyTechnicalSnapshot.trend_state.label('trend_state'),
                DailyTechnicalSnapshot.ma_alignment.label('ma_alignment'),
                DailyTechnicalSnapshot.breakout_20d.label('breakout_20d'),
                DailyTechnicalSnapshot.breakdown_20d.label('breakdown_20d'),
                DailyTechnicalSnapshot.return_5d.label('return_5d'),
                DailyTechnicalSnapshot.return_20d.label('return_20d'),
                DailyTechnicalSnapshot.volume_ratio_20d.label('volume_ratio_20d'),
                DailyTechnicalSnapshot.source.label('technical_source'),
                DailyTechnicalSnapshot.captured_at.label('technical_captured_at'),
                DailyActionSummary.action_label.label('action_label'),
                DailyActionSummary.bias_direction.label('bias_direction'),
                DailyActionSummary.signal_score.label('signal_score'),
                DailyActionSummary.confidence_tier.label('confidence_tier'),
                DailyActionSummary.risk_tier.label('risk_tier'),
                DailyActionSummary.reasons.label('reasons'),
                DailyActionSummary.source.label('action_source'),
                DailyActionSummary.captured_at.label('action_captured_at'),
            )
            .join(Symbol, Symbol.id == DailyPriceBar.symbol_id)
            .outerjoin(
                DailyTechnicalSnapshot,
                (DailyTechnicalSnapshot.symbol_id == DailyPriceBar.symbol_id)
                & (DailyTechnicalSnapshot.market_date == DailyPriceBar.trade_date),
            )
            .outerjoin(
                DailyActionSummary,
                (DailyActionSummary.symbol_id == DailyPriceBar.symbol_id)
                & (DailyActionSummary.market_date == DailyPriceBar.trade_date),
            )
            .where(DailyPriceBar.trade_date == normalized_market_date)
        )
        if symbols is None:
            stmt = stmt.where(Symbol.is_active.is_(True))
        else:
            stmt = stmt.where(Symbol.symbol.in_(symbols))
        if markets:
            stmt = stmt.where(Symbol.market.in_(markets))
        rows = session.execute(stmt).all()

    # The ranking query selects raw columns directly, bypassing historical bar validation.
    historical = None
    if SESSION in (normalized_market_date, previous_trade_date):
        historical = load_recent_price_bars_by_symbol(
            market_date=SESSION, symbols=[row.symbol for row in rows], history_days=1,
        )
    excluded = _incomparable_resumptions(normalized_market_date, {
        row.symbol: previous_trade_date for row in rows
        if row.symbol_id in stopped_ids and (row.volume or 0) > 0
    })
    excluded.update(_sector_breaks_on(normalized_market_date, {
        row.symbol: previous_trade_date for row in rows
        if row.symbol_id in traded_ids and (row.volume or 0) > 0
    }))
    items: list[dict] = []
    for row in rows:
        previous_close_price = previous_closes.get(row.symbol_id)
        if historical is not None:
            bars = historical.get(row.symbol)
            if not bars or bars[0]['trade_date'] != SESSION.isoformat():
                continue
            bar = bars[0]
            if previous_trade_date == SESSION:
                previous_close_price = bar['close_price']
            else:
                row = SimpleNamespace(**{
                    **row._mapping,
                    **{k: bar[k] for k in ('open_price', 'high_price', 'low_price', 'close_price', 'volume', 'turnover')},
                    'price_source': bar['source'],
                    'price_captured_at': datetime.fromisoformat(bar['captured_at']) if bar['captured_at'] else None,
                })
        if (row.symbol in excluded or previous_close_price is None
                or previous_close_price <= 0 or (row.close_price or 0) <= 0):
            continue
        change_value = row.close_price - previous_close_price
        metric_value = _round_float((Decimal(change_value) / Decimal(previous_close_price)) * Decimal(100))
        items.append(
            {
                'symbol': row.symbol,
                'name_ko': row.name_ko,
                'market': row.market,
                'market_date': row.market_date.isoformat(),
                'trend_direction': _trend_direction(metric_value),
                'metric': {
                    'period': '1d',
                    'name': 'daily_change_pct',
                    'value': metric_value,
                },
                'price': {
                    'open_price': int(row.open_price),
                    'high_price': int(row.high_price),
                    'low_price': int(row.low_price),
                    'close_price': int(row.close_price),
                    'previous_close_price': int(previous_close_price),
                    'change': int(change_value),
                    'change_pct': metric_value,
                    'volume': int(row.volume),
                    'turnover': int(row.turnover) if row.turnover is not None else None,
                    'source': row.price_source,
                    'captured_at': row.price_captured_at.isoformat() if row.price_captured_at else None,
                },
                'technical': _trending_technical_context(row),
                'action_summary': _trending_action_summary(row),
            }
        )
    return _sort_trending_items(items, direction=direction, limit=limit)


def _load_trending_stocks_from_snapshots(
    *,
    normalized_market_date: date,
    period: str,
    direction: str,
    limit: int | None,
    markets: list[str] | None,
    symbols: Sequence[str] | None = None,
) -> list[dict]:
    if period == '5d':
        metric_expr = DailyTechnicalSnapshot.return_5d
        metric_name = 'return_5d_pct'
    elif period == '20d':
        metric_expr = DailyTechnicalSnapshot.return_20d
        metric_name = 'return_20d_pct'
    else:
        metric_expr = DailyActionSummary.signal_score
        metric_name = 'signal_score'

    with session_scope() as session:
        if period == 'action_score':
            stmt = (
                select(
                    Symbol.symbol.label('symbol'),
                    Symbol.name_ko.label('name_ko'),
                    Symbol.market.label('market'),
                    DailyActionSummary.market_date.label('market_date'),
                    DailyTechnicalSnapshot.close_price.label('close_price'),
                    DailyTechnicalSnapshot.volume.label('volume'),
                    DailyTechnicalSnapshot.trend_state.label('trend_state'),
                    DailyTechnicalSnapshot.ma_alignment.label('ma_alignment'),
                    DailyTechnicalSnapshot.breakout_20d.label('breakout_20d'),
                    DailyTechnicalSnapshot.breakdown_20d.label('breakdown_20d'),
                    DailyTechnicalSnapshot.return_5d.label('return_5d'),
                    DailyTechnicalSnapshot.return_20d.label('return_20d'),
                    DailyTechnicalSnapshot.volume_ratio_20d.label('volume_ratio_20d'),
                    DailyTechnicalSnapshot.source.label('technical_source'),
                    DailyTechnicalSnapshot.captured_at.label('technical_captured_at'),
                    DailyActionSummary.action_label.label('action_label'),
                    DailyActionSummary.bias_direction.label('bias_direction'),
                    DailyActionSummary.signal_score.label('signal_score'),
                    DailyActionSummary.confidence_tier.label('confidence_tier'),
                    DailyActionSummary.risk_tier.label('risk_tier'),
                    DailyActionSummary.reasons.label('reasons'),
                    DailyActionSummary.source.label('action_source'),
                    DailyActionSummary.captured_at.label('action_captured_at'),
                    metric_expr.label('metric_value'),
                )
                .join(Symbol, Symbol.id == DailyActionSummary.symbol_id)
                .outerjoin(
                    DailyTechnicalSnapshot,
                    (DailyTechnicalSnapshot.symbol_id == DailyActionSummary.symbol_id)
                    & (DailyTechnicalSnapshot.market_date == DailyActionSummary.market_date),
                )
                .where(DailyActionSummary.market_date == normalized_market_date)
                .where(metric_expr.isnot(None))
            )
        else:
            stmt = (
                select(
                    Symbol.symbol.label('symbol'),
                    Symbol.name_ko.label('name_ko'),
                    Symbol.market.label('market'),
                    DailyTechnicalSnapshot.market_date.label('market_date'),
                    DailyTechnicalSnapshot.close_price.label('close_price'),
                    DailyTechnicalSnapshot.volume.label('volume'),
                    DailyTechnicalSnapshot.trend_state.label('trend_state'),
                    DailyTechnicalSnapshot.ma_alignment.label('ma_alignment'),
                    DailyTechnicalSnapshot.breakout_20d.label('breakout_20d'),
                    DailyTechnicalSnapshot.breakdown_20d.label('breakdown_20d'),
                    DailyTechnicalSnapshot.return_5d.label('return_5d'),
                    DailyTechnicalSnapshot.return_20d.label('return_20d'),
                    DailyTechnicalSnapshot.volume_ratio_20d.label('volume_ratio_20d'),
                    DailyTechnicalSnapshot.source.label('technical_source'),
                    DailyTechnicalSnapshot.captured_at.label('technical_captured_at'),
                    DailyActionSummary.action_label.label('action_label'),
                    DailyActionSummary.bias_direction.label('bias_direction'),
                    DailyActionSummary.signal_score.label('signal_score'),
                    DailyActionSummary.confidence_tier.label('confidence_tier'),
                    DailyActionSummary.risk_tier.label('risk_tier'),
                    DailyActionSummary.reasons.label('reasons'),
                    DailyActionSummary.source.label('action_source'),
                    DailyActionSummary.captured_at.label('action_captured_at'),
                    metric_expr.label('metric_value'),
                )
                .join(Symbol, Symbol.id == DailyTechnicalSnapshot.symbol_id)
                .outerjoin(
                    DailyActionSummary,
                    (DailyActionSummary.symbol_id == DailyTechnicalSnapshot.symbol_id)
                    & (DailyActionSummary.market_date == DailyTechnicalSnapshot.market_date),
                )
                .where(DailyTechnicalSnapshot.market_date == normalized_market_date)
                .where(metric_expr.isnot(None))
            )
        if symbols is None:
            stmt = stmt.where(Symbol.is_active.is_(True))
        else:
            stmt = stmt.where(Symbol.symbol.in_(symbols))
        if markets:
            stmt = stmt.where(Symbol.market.in_(markets))
        stmt = _apply_trending_order(stmt, metric_expr, direction=direction)
        if limit is not None:
            stmt = stmt.limit(limit)
        rows = session.execute(stmt).all()

        items: list[dict] = []
        for row in rows:
            metric_value = _round_float(row.metric_value)
            items.append(
                {
                    'symbol': row.symbol,
                    'name_ko': row.name_ko,
                    'market': row.market,
                    'market_date': row.market_date.isoformat(),
                    'trend_direction': _trend_direction(metric_value),
                    'metric': {
                        'period': period,
                        'name': metric_name,
                        'value': metric_value,
                    },
                    'price': None,
                    'technical': _trending_technical_context(row),
                    'action_summary': _trending_action_summary(row),
                }
            )
        return items


def build_daily_trending_rank_items(items: list[dict]) -> list[dict]:
    rank_entries: list[dict] = []
    for index, item in enumerate(items):
        metric = item.get('metric') or {}
        metric_value = metric.get('value')
        if metric_value is None:
            continue
        rank_entries.append(
            {
                'index': index,
                'symbol': item['symbol'],
                'metric_value': float(metric_value),
                'item': item,
            }
        )

    rank_by_index: dict[int, dict] = {
        entry['index']: {
            'absolute_rank': None,
            'up_rank': None,
            'down_rank': None,
        }
        for entry in rank_entries
    }

    absolute_entries = sorted(rank_entries, key=lambda entry: (-abs(entry['metric_value']), entry['symbol']))
    for rank, entry in enumerate(absolute_entries, start=1):
        rank_by_index[entry['index']]['absolute_rank'] = rank

    up_entries = sorted(
        [entry for entry in rank_entries if entry['metric_value'] > 0],
        key=lambda entry: (-entry['metric_value'], entry['symbol']),
    )
    for rank, entry in enumerate(up_entries, start=1):
        rank_by_index[entry['index']]['up_rank'] = rank

    down_entries = sorted(
        [entry for entry in rank_entries if entry['metric_value'] < 0],
        key=lambda entry: (entry['metric_value'], entry['symbol']),
    )
    for rank, entry in enumerate(down_entries, start=1):
        rank_by_index[entry['index']]['down_rank'] = rank

    ranked_items: list[dict] = []
    for entry in rank_entries:
        item = dict(entry['item'])
        item['stored_ranks'] = rank_by_index[entry['index']]
        ranked_items.append(item)
    return ranked_items


def replace_daily_trending_ranks(
    *,
    market_date: str | date,
    period: str,
    items: list[dict],
    source: str = 'pykrx',
    run_id: int | None = None,
) -> int:
    normalized_market_date = _normalize_trade_date(market_date)
    normalized_period = period.strip().lower()
    ranked_items = build_daily_trending_rank_items(items)
    symbols = [item['symbol'] for item in ranked_items]
    refreshed_at = _utcnow()

    with session_scope() as session:
        session.execute(
            delete(DailyTrendingRank)
            .where(DailyTrendingRank.market_date == normalized_market_date)
            .where(DailyTrendingRank.period == normalized_period)
        )

        if not ranked_items:
            return 0

        symbol_rows = session.execute(select(Symbol.symbol, Symbol.id).where(Symbol.symbol.in_(symbols))).all()

        symbol_ids = {symbol: symbol_id for symbol, symbol_id in symbol_rows}
        values = []
        for item in ranked_items:
            symbol_id = symbol_ids.get(item['symbol'])
            if symbol_id is None:
                continue
            metric = item['metric']
            stored_ranks = item['stored_ranks']
            should_persist_rank = any(
                rank is not None and rank <= TRENDING_RANK_PERSIST_LIMIT
                for rank in (
                    stored_ranks['absolute_rank'],
                    stored_ranks['up_rank'],
                    stored_ranks['down_rank'],
                )
            )
            if not should_persist_rank:
                continue
            values.append(
                {
                    'symbol_id': symbol_id,
                    'eod_run_id': run_id,
                    'market_date': normalized_market_date,
                    'period': normalized_period,
                    'source': source,
                    'metric_name': metric['name'],
                    'metric_value': metric['value'],
                    'trend_direction': item['trend_direction'],
                    'absolute_rank': stored_ranks['absolute_rank'],
                    'up_rank': stored_ranks['up_rank'],
                    'down_rank': stored_ranks['down_rank'],
                    'price_payload': item.get('price'),
                    'technical_payload': item.get('technical'),
                    'action_summary_payload': item.get('action_summary'),
                    'captured_at': refreshed_at,
                    'created_at': refreshed_at,
                    'updated_at': refreshed_at,
                }
            )

        if not values:
            return 0

        for start in range(0, len(values), TRENDING_RANK_INSERT_CHUNK_SIZE):
            session.execute(pg_insert(DailyTrendingRank).values(values[start:start + TRENDING_RANK_INSERT_CHUNK_SIZE]))
    return len(values)


@daily_price_bar_writer_admission
def compute_and_persist_daily_trending_ranks(
    *,
    market_date: str | date,
    periods: list[str] | tuple[str, ...] | None = None,
    source: str = 'pykrx',
    run_id: int | None = None,
    progress_callback: Callable[[dict], None] | None = None,
    symbols: Sequence[str] | None = None,
    authoritative_scope: bool = False,
) -> dict:
    normalized_market_date = _normalize_trade_date(market_date)
    normalized_scope_symbols = _normalize_trending_scope_symbols(symbols)
    if normalized_scope_symbols is None or not authoritative_scope:
        raise ValueError(
            'trending rank replacement requires authoritative full '
            'membership proof and an explicit non-empty scope'
        )
    expected_scope_set = set(normalized_scope_symbols or ())
    normalized_periods = [period.strip().lower() for period in (periods or DAY_BASED_TRENDING_PERIODS)]
    seen_periods: set[str] = set()
    deduped_periods: list[str] = []
    for period in normalized_periods:
        if period in seen_periods:
            continue
        if period not in DAY_BASED_TRENDING_PERIODS:
            raise ValueError('period must be one of 1d, 5d, or 20d')
        seen_periods.add(period)
        deduped_periods.append(period)

    period_results: list[dict] = []
    total_persisted = 0
    unavailable_periods: list[str] = []

    def _emit_progress(payload: dict) -> None:
        if not progress_callback:
            return
        progress_callback(payload)

    if progress_callback:
        first_period = deduped_periods[0] if deduped_periods else None
        _emit_progress(
            {
                'status': 'running' if first_period else 'completed',
                'processed': 0,
                'succeeded': 0,
                'failed': 0,
                'total': len(deduped_periods),
                'current_period': first_period,
                'current_step': 'computing_trending_period' if first_period else 'trending_ranks_completed',
                'current_activity': (
                    f'Computing daily trending ranks for {first_period}'
                    if first_period
                    else 'No day-based trending periods configured'
                ),
                'details': {
                    'rows_persisted': 0,
                    'periods_persisted': 0,
                },
            }
        )
    for period_index, period in enumerate(deduped_periods):
        daily_pipeline_live_progress.thread_stage_progress(
            {
                'processed': period_index,
                'total': len(deduped_periods),
                'current_period': period,
                'current_step': 'compute_trending_period',
            }
        )
        if period == '1d':
            items = _load_trending_stocks_from_daily_price_bars(
                normalized_market_date=normalized_market_date,
                direction='both',
                limit=None,
                markets=None,
                symbols=normalized_scope_symbols,
            )
        else:
            items = _load_trending_stocks_from_snapshots(
                normalized_market_date=normalized_market_date,
                period=period,
                direction='both',
                limit=None,
                markets=None,
                symbols=normalized_scope_symbols,
            )
        observed_symbols = {
            str(item.get('symbol') or '').strip().upper()
            for item in items
            if str(item.get('symbol') or '').strip()
        }
        missing_scope_symbols = (
            sorted(expected_scope_set - observed_symbols)
            if normalized_scope_symbols is not None
            else []
        )
        persisted_count = replace_daily_trending_ranks(
            market_date=normalized_market_date,
            period=period,
            items=items,
            source=source,
            run_id=run_id,
        )
        total_persisted += persisted_count
        # Membership bounds the cross-sectional population; it does not imply
        # every member is rankable.  New listings, suspensions, and null 5d/20d
        # metrics are terminal-not-applicable for that period, not retry debt.
        period_status = 'completed' if items else 'unavailable'
        if period_status == 'unavailable':
            unavailable_periods.append(period)
        period_results.append(
            {
                'period': period,
                'status': period_status,
                'reason': (
                    None
                    if items
                    else 'no_same_day_source_rows'
                ),
                'candidates_seen': len(items),
                'terminal_not_rankable_symbol_count': len(
                    missing_scope_symbols
                ),
                'terminal_not_rankable_symbols': missing_scope_symbols[:50],
                'trending_ranks_persisted': persisted_count,
            }
        )
        if progress_callback:
            processed_periods = len(period_results)
            next_period = deduped_periods[processed_periods] if processed_periods < len(deduped_periods) else None
            completed_periods = processed_periods - len(
                unavailable_periods
            )
            progress_status = (
                'running'
                if next_period is not None
                else (
                    'partial'
                    if unavailable_periods
                    else 'completed'
                )
            )
            _emit_progress(
                {
                    'status': progress_status,
                    'processed': processed_periods,
                    'succeeded': completed_periods,
                    'failed': len(unavailable_periods),
                    'total': len(deduped_periods),
                    'current_period': next_period,
                    'current_step': 'computing_trending_period' if next_period is not None else 'trending_ranks_completed',
                    'current_activity': (
                        f'Computing daily trending ranks for {next_period}'
                        if next_period is not None
                        else 'Completed daily trending ranks'
                    ),
                    'details': {
                        'rows_persisted': total_persisted,
                        'periods_persisted': completed_periods,
                        'periods_unavailable': len(
                            unavailable_periods
                        ),
                    },
                }
            )

    completed_periods = len(period_results) - len(unavailable_periods)
    return {
        'market_date': normalized_market_date.isoformat(),
        'source': source,
        'status': 'partial' if unavailable_periods else 'completed',
        'reason': (
            'trending_source_periods_unavailable'
            if unavailable_periods
            else None
        ),
        'periods': period_results,
        'periods_persisted': completed_periods,
        'periods_failed': 0,
        'periods_unavailable': len(unavailable_periods),
        'unavailable_periods': unavailable_periods,
        'periods_total': len(deduped_periods),
        'trending_ranks_persisted': total_persisted,
        'exact_scope': normalized_scope_symbols is not None,
        'scope_symbol_count': len(normalized_scope_symbols or ()),
        'scope_membership_sha256': market_membership_sha256(
            normalized_scope_symbols or ()
        ),
    }


def load_latest_available_daily_trending_rank_date(period: str) -> str | None:
    normalized_period = period.strip().lower()
    with session_scope() as session:
        value = session.execute(
            select(func.max(DailyTrendingRank.market_date)).where(DailyTrendingRank.period == normalized_period)
        ).scalar_one()
        return value.isoformat() if value else None


def load_persisted_trending_stocks(
    *,
    market_date: str | date,
    period: str,
    direction: str,
    limit: int = 20,
    markets: list[str] | None = None,
) -> list[dict]:
    normalized_market_date = _normalize_trade_date(market_date)
    normalized_period = period.strip().lower()
    normalized_markets = [market.upper() for market in markets] if markets else None

    with session_scope() as session:
        stmt = (
            select(
                DailyTrendingRank,
                Symbol.symbol.label('symbol'),
                Symbol.name_ko.label('name_ko'),
                Symbol.market.label('market'),
            )
            .join(Symbol, Symbol.id == DailyTrendingRank.symbol_id)
            .where(DailyTrendingRank.market_date == normalized_market_date)
            .where(DailyTrendingRank.period == normalized_period)
            .where(Symbol.is_active.is_(True))
        )
        if normalized_markets:
            stmt = stmt.where(Symbol.market.in_(normalized_markets))

        if direction == 'up':
            stmt = (
                stmt.where(DailyTrendingRank.up_rank.isnot(None))
                .order_by(DailyTrendingRank.up_rank.asc(), Symbol.symbol.asc())
            )
        elif direction == 'down':
            stmt = (
                stmt.where(DailyTrendingRank.down_rank.isnot(None))
                .order_by(DailyTrendingRank.down_rank.asc(), Symbol.symbol.asc())
            )
        else:
            stmt = stmt.order_by(DailyTrendingRank.absolute_rank.asc(), Symbol.symbol.asc())

        rows = session.execute(stmt.limit(limit)).all()
        items: list[dict] = []
        for rank, symbol, name_ko, market in rows:
            metric_value = _round_float(rank.metric_value)
            items.append(
                {
                    'symbol': symbol,
                    'name_ko': name_ko,
                    'market': market,
                    'market_date': rank.market_date.isoformat(),
                    'trend_direction': rank.trend_direction,
                    'metric': {
                        'period': rank.period,
                        'name': rank.metric_name,
                        'value': metric_value,
                    },
                    'price': rank.price_payload,
                    'technical': rank.technical_payload,
                    'action_summary': rank.action_summary_payload,
                    'stored_ranks': {
                        'absolute_rank': rank.absolute_rank,
                        'up_rank': rank.up_rank,
                        'down_rank': rank.down_rank,
                    },
                    'source': rank.source,
                    'captured_at': rank.captured_at.isoformat() if rank.captured_at else None,
                }
            )
        return items


def load_trending_stocks(
    *,
    market_date: str | date,
    period: str,
    direction: str,
    limit: int = 20,
    markets: list[str] | None = None,
) -> list[dict]:
    normalized_market_date = _normalize_trade_date(market_date)
    normalized_markets = [market.upper() for market in markets] if markets else None
    if period in DAY_BASED_TRENDING_PERIODS:
        return load_persisted_trending_stocks(
            market_date=normalized_market_date,
            period=period,
            direction=direction,
            limit=limit,
            markets=normalized_markets,
        )
    return _load_trending_stocks_from_snapshots(
        normalized_market_date=normalized_market_date,
        period=period,
        direction=direction,
        limit=limit,
        markets=normalized_markets,
    )


def upsert_daily_signal_feature(feature: dict) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        symbol = _get_symbol(session, feature['symbol'])
        if symbol is None:
            raise ValueError(
                'Daily signal features require an authoritative symbol master row; '
                f"missing symbol={feature['symbol']}"
            )
        elif feature.get('name_ko') and symbol.name_ko == symbol.symbol:
            symbol.name_ko = feature['name_ko']
            symbol.last_refreshed_at = refreshed_at

        values = {
            'symbol_id': symbol.id,
            'market_date': _normalize_trade_date(feature['market_date']),
            'source': feature.get('source', 'kis_ranking'),
            'signal_count': int(feature.get('signal_count') or 0),
            'volume_power_rank': feature.get('volume_power_rank'),
            'volume_power': feature.get('volume_power'),
            'overtime_volume_rank': feature.get('overtime_volume_rank'),
            'overtime_volume': feature.get('overtime_volume'),
            'overtime_fluctuation_rank': feature.get('overtime_fluctuation_rank'),
            'overtime_fluctuation_rate': feature.get('overtime_fluctuation_rate'),
            'feature_payload': feature['feature_payload'],
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        statement = pg_insert(DailySignalFeature).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_signal_features_symbol_market_date',
                set_={
                    'source': statement.excluded.source,
                    'signal_count': statement.excluded.signal_count,
                    'volume_power_rank': statement.excluded.volume_power_rank,
                    'volume_power': statement.excluded.volume_power,
                    'overtime_volume_rank': statement.excluded.overtime_volume_rank,
                    'overtime_volume': statement.excluded.overtime_volume,
                    'overtime_fluctuation_rank': statement.excluded.overtime_fluctuation_rank,
                    'overtime_fluctuation_rate': statement.excluded.overtime_fluctuation_rate,
                    'feature_payload': statement.excluded.feature_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )


def upsert_daily_signal_features(
    features: Sequence[dict],
    *,
    delete_rows_outside_scope: bool = True,
) -> int:
    with session_scope() as session:
        return _upsert_daily_signal_features_in_session(
            session,
            features,
            delete_rows_outside_scope=delete_rows_outside_scope,
        )


def _upsert_daily_signal_features_in_session(
    session,
    features: Sequence[dict],
    *,
    delete_rows_outside_scope: bool = True,
) -> int:
    """Upsert signal features without owning the caller's transaction."""

    if not features:
        return 0

    refreshed_at = _utcnow()
    symbols = list(dict.fromkeys(feature['symbol'] for feature in features))
    market_dates = {
        _normalize_trade_date(feature['market_date'])
        for feature in features
    }
    if len(market_dates) != 1:
        raise ValueError(
            'Daily signal feature replacement requires exactly one market_date; '
            f'market_dates={sorted(item.isoformat() for item in market_dates)}'
        )
    market_date = next(iter(market_dates))

    symbol_rows = session.execute(
        select(Symbol).where(Symbol.symbol.in_(symbols))
    ).scalars().all()
    symbol_map = {symbol.symbol: symbol for symbol in symbol_rows}
    missing_symbols = sorted(set(symbols) - set(symbol_map))
    if missing_symbols:
        raise ValueError(
            'Daily signal features require authoritative symbol master rows; '
            f'missing symbols={missing_symbols[:50]}'
        )
    for feature in features:
        symbol_code = feature['symbol']
        symbol = symbol_map.get(symbol_code)
        if (
            feature.get('name_ko')
            and symbol is not None
            and symbol.name_ko == symbol.symbol
        ):
            symbol.name_ko = feature['name_ko']
            symbol.last_refreshed_at = refreshed_at
    session.flush()

    symbol_ids = {
        symbol_code: symbol.id
        for symbol_code, symbol in symbol_map.items()
    }
    if delete_rows_outside_scope:
        authoritative_symbol_ids = list(symbol_ids.values())
        session.execute(
            delete(DailySignalFeature).where(
                DailySignalFeature.market_date == market_date,
                DailySignalFeature.symbol_id.not_in(
                    authoritative_symbol_ids
                ),
            )
        )

    values = [
        {
            'symbol_id': symbol_ids[feature['symbol']],
            'market_date': market_date,
            'source': feature.get('source', 'kis_ranking'),
            'signal_count': int(feature.get('signal_count') or 0),
            'volume_power_rank': feature.get('volume_power_rank'),
            'volume_power': feature.get('volume_power'),
            'overtime_volume_rank': feature.get('overtime_volume_rank'),
            'overtime_volume': feature.get('overtime_volume'),
            'overtime_fluctuation_rank': feature.get(
                'overtime_fluctuation_rank'
            ),
            'overtime_fluctuation_rate': feature.get(
                'overtime_fluctuation_rate'
            ),
            'feature_payload': feature['feature_payload'],
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        for feature in features
    ]
    for start in range(
        0,
        len(values),
        DAILY_SIGNAL_FEATURE_UPSERT_CHUNK_SIZE,
    ):
        statement = pg_insert(DailySignalFeature).values(
            values[start : start + DAILY_SIGNAL_FEATURE_UPSERT_CHUNK_SIZE]
        )
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_signal_features_symbol_market_date',
                set_={
                    'source': statement.excluded.source,
                    'signal_count': statement.excluded.signal_count,
                    'volume_power_rank': statement.excluded.volume_power_rank,
                    'volume_power': statement.excluded.volume_power,
                    'overtime_volume_rank': (
                        statement.excluded.overtime_volume_rank
                    ),
                    'overtime_volume': statement.excluded.overtime_volume,
                    'overtime_fluctuation_rank': (
                        statement.excluded.overtime_fluctuation_rank
                    ),
                    'overtime_fluctuation_rate': (
                        statement.excluded.overtime_fluctuation_rate
                    ),
                    'feature_payload': statement.excluded.feature_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )
    return len(values)


def replace_daily_signal_features_exact_scope(
    *,
    market_date: str | date,
    features: Sequence[dict],
    exact_symbols: Sequence[str],
    authoritative_market_scope: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Atomically publish successes and remove stale exact-scope rows.

    The bulk write is attempted behind a savepoint.  If one feature is
    malformed, per-row savepoints preserve other durable successes while the
    final stale-row cleanup remains part of the same outer transaction.
    """

    normalized_date = _normalize_trade_date(market_date)
    normalized_exact_symbols = {
        _normalize_symbol_code(str(symbol)) for symbol in exact_symbols
    }
    if not normalized_exact_symbols:
        raise ValueError('exact stage scope must not be empty')
    normalized_features: list[dict] = []
    seen_symbols: set[str] = set()
    for raw_feature in features:
        feature = dict(raw_feature)
        symbol = _normalize_symbol_code(str(feature.get('symbol') or ''))
        if symbol in seen_symbols:
            raise ValueError(
                'exact signal-feature replacement contains duplicate symbol: '
                f'{symbol}'
            )
        feature_date = _normalize_trade_date(feature.get('market_date'))
        if feature_date != normalized_date:
            raise ValueError(
                'exact signal-feature replacement market_date mismatch: '
                f'symbol={symbol}, expected={normalized_date.isoformat()}, '
                f'observed={feature_date.isoformat()}'
            )
        seen_symbols.add(symbol)
        feature['symbol'] = symbol
        normalized_features.append(feature)
    outside_exact_scope = sorted(seen_symbols - normalized_exact_symbols)
    if outside_exact_scope:
        raise ValueError(
            'exact signal-feature publication contains symbols outside scope: '
            + ','.join(outside_exact_scope[:20])
        )

    successful_symbols: list[str] = []
    failed_symbol_errors: list[dict[str, str]] = []
    batch_error: str | None = None
    with session_scope() as session:
        session.execute(
            text(
                'LOCK TABLE daily_signal_features '
                'IN SHARE ROW EXCLUSIVE MODE'
            )
        )
        if normalized_features:
            try:
                with session.begin_nested():
                    _upsert_daily_signal_features_in_session(
                        session,
                        normalized_features,
                        delete_rows_outside_scope=False,
                    )
                successful_symbols = sorted(seen_symbols)
            except EXACT_SCOPE_ROW_LOCAL_ERRORS as exc:
                batch_error = str(exc)
                for feature in normalized_features:
                    symbol = str(feature['symbol'])
                    try:
                        with session.begin_nested():
                            _upsert_daily_signal_features_in_session(
                                session,
                                [feature],
                                delete_rows_outside_scope=False,
                            )
                        successful_symbols.append(symbol)
                    except EXACT_SCOPE_ROW_LOCAL_ERRORS as item_exc:
                        failed_symbol_errors.append(
                            {
                                'symbol': symbol,
                                'error': str(item_exc),
                            }
                        )
                successful_symbols.sort()

        scope_finalization = (
            _finalize_daily_derived_stage_exact_scope_in_session(
                session,
                market_date=normalized_date,
                stage_id='signal_features',
                exact_symbols=exact_symbols,
                successful_symbols=successful_symbols,
                authoritative_market_scope=authoritative_market_scope,
                acquire_table_lock=False,
            )
        )

    return {
        'features_persisted': len(successful_symbols),
        'successful_symbols': successful_symbols,
        'failed_symbols': [
            item['symbol'] for item in failed_symbol_errors
        ],
        'failed_symbol_errors': failed_symbol_errors,
        'batch_error': batch_error,
        'scope_finalization': scope_finalization,
    }


def sanitize_daily_signal_feature_metrics(
    *,
    signal_count: int | None,
    volume_power_rank: int | None,
    volume_power: Any,
    overtime_volume_rank: int | None,
    overtime_volume: Any,
    overtime_fluctuation_rank: int | None,
) -> dict[str, Any]:
    """Remove provider placeholders from persisted strategy-facing fields.

    This read-side guard protects consumers from stale rows written before the
    source validity contract was introduced or left behind by a failed retry.
    """

    normalized_volume_power = _decimal_to_float(volume_power)
    volume_power_valid = (
        volume_power_rank is not None
        and normalized_volume_power is not None
        and normalized_volume_power > 0
        and abs(normalized_volume_power - 999.99) >= 1e-9
    )
    normalized_overtime_volume = (
        int(overtime_volume)
        if overtime_volume is not None
        else None
    )
    overtime_volume_valid = (
        overtime_volume_rank is not None
        and normalized_overtime_volume is not None
        and normalized_overtime_volume > 0
    )
    normalized_volume_power_rank = volume_power_rank if volume_power_valid else None
    normalized_overtime_volume_rank = overtime_volume_rank if overtime_volume_valid else None
    normalized_fluctuation_rank = overtime_fluctuation_rank
    has_persisted_signal_row = signal_count is not None
    normalized_signal_count = (
        sum(
            rank is not None
            for rank in (
                normalized_volume_power_rank,
                normalized_overtime_volume_rank,
                normalized_fluctuation_rank,
            )
        )
        if has_persisted_signal_row
        else None
    )
    return {
        'signal_count': normalized_signal_count,
        'volume_power_rank': normalized_volume_power_rank,
        'volume_power': normalized_volume_power if volume_power_valid else None,
        'overtime_volume_rank': normalized_overtime_volume_rank,
        'overtime_volume': normalized_overtime_volume if overtime_volume_valid else None,
        'overtime_fluctuation_rank': normalized_fluctuation_rank,
    }


def sanitize_daily_signal_feature_payload(payload: Any) -> dict[str, Any]:
    """Remove invalid legacy provider rows from nested strategy evidence.

    Older persisted rows can contain a provider placeholder in
    ``feature_payload.sources`` even when the normalized table columns are
    sanitized on read.  Returning that raw nested row would let agent context
    treat rejected provider data as evidence, so invalid direct-source entries
    are removed from the read-side copy as well.
    """

    if not isinstance(payload, Mapping):
        return {}
    sanitized = deepcopy(dict(payload))
    raw_sources = sanitized.get('sources')
    if not isinstance(raw_sources, Mapping):
        sanitized['sources'] = {}
        return sanitized
    sources = {
        str(source): deepcopy(value)
        for source, value in raw_sources.items()
        if isinstance(value, Mapping)
        and direct_signal_source_is_decision_usable(
            source=str(source),
            payload=value,
        )
    }

    sanitized['sources'] = sources
    return sanitized


def daily_signal_feature_order_by() -> tuple[Any, ...]:
    """Order persisted signal rows by the same metrics exposed to readers."""

    volume_power_valid = and_(
        DailySignalFeature.volume_power_rank.is_not(None),
        DailySignalFeature.volume_power.is_not(None),
        DailySignalFeature.volume_power > 0,
        func.abs(DailySignalFeature.volume_power - Decimal('999.99'))
        >= Decimal('0.000000001'),
    )
    overtime_volume_valid = and_(
        DailySignalFeature.overtime_volume_rank.is_not(None),
        DailySignalFeature.overtime_volume.is_not(None),
        DailySignalFeature.overtime_volume > 0,
    )
    sanitized_signal_count = (
        case((volume_power_valid, 1), else_=0)
        + case((overtime_volume_valid, 1), else_=0)
        + case(
            (DailySignalFeature.overtime_fluctuation_rank.is_not(None), 1),
            else_=0,
        )
    )
    sanitized_volume_power_rank = case(
        (volume_power_valid, DailySignalFeature.volume_power_rank),
        else_=None,
    )
    sanitized_overtime_volume_rank = case(
        (overtime_volume_valid, DailySignalFeature.overtime_volume_rank),
        else_=None,
    )
    return (
        sanitized_signal_count.desc(),
        sanitized_volume_power_rank.asc().nullslast(),
        sanitized_overtime_volume_rank.asc().nullslast(),
        DailySignalFeature.overtime_fluctuation_rank.asc().nullslast(),
    )


def upsert_daily_market_risk_snapshot(snapshot: dict) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        symbol = _get_symbol(session, snapshot['symbol'])
        if symbol is None:
            symbol = Symbol(
                symbol=snapshot['symbol'],
                market=snapshot.get('market', 'KRX'),
                name_ko=snapshot.get('name_ko') or snapshot['symbol'],
                instrument_type='equity',
                source=snapshot.get('source', 'kis_quote2_snapshot_v1'),
                is_active=True,
                last_refreshed_at=refreshed_at,
            )
            session.add(symbol)
            session.flush()
        elif snapshot.get('name_ko') and symbol.name_ko == symbol.symbol:
            symbol.name_ko = snapshot['name_ko']
            symbol.last_refreshed_at = refreshed_at

        values = {
            'symbol_id': symbol.id,
            'eod_run_id': snapshot.get('eod_run_id'),
            'market_date': _normalize_trade_date(snapshot['market_date']),
            'source': snapshot.get('source', 'kis_quote2_snapshot_v1'),
            'market_code': snapshot.get('market_code', 'J'),
            'source_endpoint': snapshot.get('source_endpoint', 'inquire-price-2'),
            'market_warning_code': snapshot.get('market_warning_code'),
            'market_warning_name': snapshot.get('market_warning_name'),
            'is_management_item': bool(snapshot.get('is_management_item')),
            'is_investment_caution': bool(snapshot.get('is_investment_caution')),
            'is_short_overheated': bool(snapshot.get('is_short_overheated')),
            'short_overheat_class_code': snapshot.get('short_overheat_class_code'),
            'is_short_sale_overheated': bool(snapshot.get('is_short_sale_overheated')),
            'vi_class_code': snapshot.get('vi_class_code'),
            'is_vi_triggered': bool(snapshot.get('is_vi_triggered')),
            'is_dishonest_disclosure': bool(snapshot.get('is_dishonest_disclosure')),
            'is_trade_halted': bool(snapshot.get('is_trade_halted')),
            'snapshot_payload': snapshot['snapshot_payload'],
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        statement = pg_insert(DailyMarketRiskSnapshot).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_market_risk_snapshots_symbol_market_date',
                set_={
                    'eod_run_id': statement.excluded.eod_run_id,
                    'source': statement.excluded.source,
                    'market_code': statement.excluded.market_code,
                    'source_endpoint': statement.excluded.source_endpoint,
                    'market_warning_code': statement.excluded.market_warning_code,
                    'market_warning_name': statement.excluded.market_warning_name,
                    'is_management_item': statement.excluded.is_management_item,
                    'is_investment_caution': statement.excluded.is_investment_caution,
                    'is_short_overheated': statement.excluded.is_short_overheated,
                    'short_overheat_class_code': statement.excluded.short_overheat_class_code,
                    'is_short_sale_overheated': statement.excluded.is_short_sale_overheated,
                    'vi_class_code': statement.excluded.vi_class_code,
                    'is_vi_triggered': statement.excluded.is_vi_triggered,
                    'is_dishonest_disclosure': statement.excluded.is_dishonest_disclosure,
                    'is_trade_halted': statement.excluded.is_trade_halted,
                    'snapshot_payload': statement.excluded.snapshot_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )


def upsert_daily_market_risk_filter_result(result: dict) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        symbol = _get_symbol(session, result['symbol'])
        if symbol is None:
            symbol = Symbol(
                symbol=result['symbol'],
                market=result.get('market', 'KRX'),
                name_ko=result.get('name_ko') or result['symbol'],
                instrument_type='equity',
                source=result.get('source', 'kis_market_risk_v1'),
                is_active=True,
                last_refreshed_at=refreshed_at,
            )
            session.add(symbol)
            session.flush()
        elif result.get('name_ko') and symbol.name_ko == symbol.symbol:
            symbol.name_ko = result['name_ko']
            symbol.last_refreshed_at = refreshed_at

        snapshot_fields = result.get('_snapshot_fields') or {}
        values = {
            'symbol_id': symbol.id,
            'eod_run_id': result.get('eod_run_id'),
            'market_date': _normalize_trade_date(result['market_date']),
            'source': result.get('source', 'kis_market_risk_v1'),
            'risk_state': result.get('risk_state', 'pass'),
            'passed_filter': bool(result.get('passed_filter')),
            'watchlist_flagged': bool(result.get('watchlist_flagged')),
            'market_warning_code': snapshot_fields.get('market_warning_code'),
            'market_warning_name': snapshot_fields.get('market_warning_name'),
            'is_management_item': bool(snapshot_fields.get('is_management_item')),
            'is_investment_caution': bool(snapshot_fields.get('is_investment_caution')),
            'is_short_overheated': bool(snapshot_fields.get('is_short_overheated')),
            'short_overheat_class_code': snapshot_fields.get('short_overheat_class_code'),
            'is_short_sale_overheated': bool(snapshot_fields.get('is_short_sale_overheated')),
            'vi_class_code': snapshot_fields.get('vi_class_code'),
            'is_vi_triggered': bool(snapshot_fields.get('is_vi_triggered')),
            'is_dishonest_disclosure': bool(snapshot_fields.get('is_dishonest_disclosure')),
            'is_trade_halted': bool(snapshot_fields.get('is_trade_halted')),
            'filter_payload': result['filter_payload'],
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        statement = pg_insert(DailyMarketRiskFilterResult).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_market_risk_filter_results_symbol_market_date',
                set_={
                    'eod_run_id': statement.excluded.eod_run_id,
                    'source': statement.excluded.source,
                    'risk_state': statement.excluded.risk_state,
                    'passed_filter': statement.excluded.passed_filter,
                    'watchlist_flagged': statement.excluded.watchlist_flagged,
                    'market_warning_code': statement.excluded.market_warning_code,
                    'market_warning_name': statement.excluded.market_warning_name,
                    'is_management_item': statement.excluded.is_management_item,
                    'is_investment_caution': statement.excluded.is_investment_caution,
                    'is_short_overheated': statement.excluded.is_short_overheated,
                    'short_overheat_class_code': statement.excluded.short_overheat_class_code,
                    'is_short_sale_overheated': statement.excluded.is_short_sale_overheated,
                    'vi_class_code': statement.excluded.vi_class_code,
                    'is_vi_triggered': statement.excluded.is_vi_triggered,
                    'is_dishonest_disclosure': statement.excluded.is_dishonest_disclosure,
                    'is_trade_halted': statement.excluded.is_trade_halted,
                    'filter_payload': statement.excluded.filter_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )


def upsert_daily_piotroski_filter_result(result: dict) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        symbol = _get_symbol(session, result['symbol'])
        if symbol is None:
            symbol = Symbol(
                symbol=result['symbol'],
                market='KRX',
                name_ko=(result.get('filter_payload') or {}).get('name_ko') or result['symbol'],
                instrument_type='equity',
                source=result.get('source', 'strategy_piotroski_v1'),
                is_active=True,
                last_refreshed_at=refreshed_at,
            )
            session.add(symbol)
            session.flush()

        values = {
            'symbol_id': symbol.id,
            'market_date': _normalize_trade_date(result['market_date']),
            'source': result.get('source', 'strategy_piotroski_v1'),
            'pbr': result.get('pbr'),
            'valuation_available': bool(result.get('valuation_available', True)),
            'valuation_source_status': result.get('valuation_source_status'),
            'pbr_percentile_rank': result.get('pbr_percentile_rank'),
            'is_low_pbr': bool(result.get('is_low_pbr')),
            'has_profitability_issue': bool(result.get('has_profitability_issue')),
            'has_capital_impairment': bool(result.get('has_capital_impairment')),
            'has_audit_issue': bool(result.get('has_audit_issue')),
            'piotroski_score': result.get('piotroski_score'),
            'passes_piotroski_score': bool(result.get('passes_piotroski_score')),
            'momentum_percentile_rank': result.get('momentum_percentile_rank'),
            'is_bottom_momentum': bool(result.get('is_bottom_momentum')),
            'passed_filter': bool(result.get('passed_filter')),
            'filter_payload': result['filter_payload'],
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        statement = pg_insert(DailyPiotroskiFilterResult).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_piotroski_filter_results_symbol_market_date',
                set_={
                    'source': statement.excluded.source,
                    'pbr': statement.excluded.pbr,
                    'valuation_available': statement.excluded.valuation_available,
                    'valuation_source_status': statement.excluded.valuation_source_status,
                    'pbr_percentile_rank': statement.excluded.pbr_percentile_rank,
                    'is_low_pbr': statement.excluded.is_low_pbr,
                    'has_profitability_issue': statement.excluded.has_profitability_issue,
                    'has_capital_impairment': statement.excluded.has_capital_impairment,
                    'has_audit_issue': statement.excluded.has_audit_issue,
                    'piotroski_score': statement.excluded.piotroski_score,
                    'passes_piotroski_score': statement.excluded.passes_piotroski_score,
                    'momentum_percentile_rank': statement.excluded.momentum_percentile_rank,
                    'is_bottom_momentum': statement.excluded.is_bottom_momentum,
                    'passed_filter': statement.excluded.passed_filter,
                    'filter_payload': statement.excluded.filter_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )


def _resolve_derived_symbol_ids(
    session,
    results: Sequence[dict],
    *,
    refreshed_at: datetime,
) -> dict[str, int]:
    result_by_symbol = {
        str(result['symbol']): result
        for result in results
    }
    symbols = list(result_by_symbol)
    if not symbols:
        return {}

    existing = session.execute(
        select(Symbol).where(Symbol.symbol.in_(symbols))
    ).scalars().all()
    symbol_ids = {row.symbol: int(row.id) for row in existing}
    for row in existing:
        result = result_by_symbol[row.symbol]
        payload = (
            result.get('factor_payload')
            or result.get('filter_payload')
            or result.get('snapshot_payload')
            or {}
        )
        resolved_name = result.get('name_ko') or payload.get('name_ko')
        if resolved_name and row.name_ko == row.symbol:
            row.name_ko = str(resolved_name)
            row.last_refreshed_at = refreshed_at
    for symbol_code in symbols:
        if symbol_code in symbol_ids:
            continue
        result = result_by_symbol[symbol_code]
        payload = (
            result.get('factor_payload')
            or result.get('filter_payload')
            or result.get('snapshot_payload')
            or {}
        )
        symbol = Symbol(
            symbol=symbol_code,
            market=result.get('market') or 'KRX',
            name_ko=result.get('name_ko') or payload.get('name_ko') or symbol_code,
            instrument_type='equity',
            source=result.get('source') or 'daily_derived_batch',
            is_active=True,
            last_refreshed_at=refreshed_at,
        )
        session.add(symbol)
        session.flush()
        symbol_ids[symbol_code] = int(symbol.id)
    return symbol_ids


def _derived_column_default(column) -> Any:
    default = column.default
    if default is None or not default.is_scalar:
        return None
    return default.arg


def _derived_result_values(
    *,
    model,
    result: dict,
    symbol_id: int,
    refreshed_at: datetime,
) -> dict[str, Any]:
    values: dict[str, Any] = {}
    for column in model.__table__.columns:
        name = column.name
        if name in {'id', 'created_at'}:
            continue
        if name == 'symbol_id':
            value: Any = symbol_id
        elif name == 'market_date':
            value = _normalize_trade_date(result['market_date'])
        elif name in {'captured_at', 'updated_at'}:
            value = refreshed_at
        elif name == 'factor_payload':
            value = result['factor_payload']
        elif name in result:
            value = result[name]
        else:
            value = _derived_column_default(column)

        default_value = _derived_column_default(column)
        if value is None and not column.nullable and default_value is not None:
            value = default_value
        if isinstance(column.type, Boolean) and not column.nullable:
            value = bool(value)
        values[name] = value
    return values


def _upsert_daily_derived_results(
    results: Sequence[dict],
    *,
    model,
    constraint: str,
    replace_market_date: str | date | None = None,
) -> int:
    normalized_results = list(results)
    if not normalized_results and replace_market_date is None:
        return 0

    normalized_replace_market_date = (
        _normalize_trade_date(replace_market_date)
        if replace_market_date is not None
        else None
    )
    if normalized_replace_market_date is not None:
        mismatched_market_dates = sorted(
            {
                _normalize_trade_date(result['market_date']).isoformat()
                for result in normalized_results
                if _normalize_trade_date(result['market_date'])
                != normalized_replace_market_date
            }
        )
        if mismatched_market_dates:
            raise ValueError(
                'Derived result replacement requires one exact market_date; '
                f'expected={normalized_replace_market_date.isoformat()} '
                f'mismatched={mismatched_market_dates}'
            )

    with session_scope() as session:
        _upsert_daily_derived_results_in_session(
            session,
            normalized_results,
            model=model,
            constraint=constraint,
            replace_market_date=normalized_replace_market_date,
        )
    return len(normalized_results)


def _upsert_daily_derived_results_in_session(
    session,
    results: Sequence[dict],
    *,
    model,
    constraint: str,
    replace_market_date: str | date | None = None,
) -> int:
    """Upsert derived rows without owning the surrounding transaction."""

    normalized_results = list(results)
    normalized_replace_market_date = (
        _normalize_trade_date(replace_market_date)
        if replace_market_date is not None
        else None
    )
    refreshed_at = _utcnow()
    symbol_ids = (
        _resolve_derived_symbol_ids(
            session,
            normalized_results,
            refreshed_at=refreshed_at,
        )
        if normalized_results
        else {}
    )
    if normalized_replace_market_date is not None:
        authoritative_symbol_ids = sorted(set(symbol_ids.values()))
        delete_statement = delete(model).where(
            model.market_date == normalized_replace_market_date
        )
        if authoritative_symbol_ids:
            delete_statement = delete_statement.where(
                model.symbol_id.not_in(authoritative_symbol_ids)
            )
        session.execute(delete_statement)
    for start in range(
        0,
        len(normalized_results),
        FACTOR_RESULT_UPSERT_CHUNK_SIZE,
    ):
        result_chunk = normalized_results[
            start:start + FACTOR_RESULT_UPSERT_CHUNK_SIZE
        ]
        values = [
            _derived_result_values(
                model=model,
                result=result,
                symbol_id=symbol_ids[str(result['symbol'])],
                refreshed_at=refreshed_at,
            )
            for result in result_chunk
        ]
        statement = pg_insert(model).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint=constraint,
                set_={
                    column_name: getattr(statement.excluded, column_name)
                    for column_name in values[0]
                    if column_name not in {'symbol_id', 'market_date'}
                },
            )
        )
    return len(normalized_results)


def replace_daily_derived_results_exact_scope(
    *,
    market_date: str | date,
    stage_id: str,
    results: Sequence[Mapping[str, Any]],
    exact_symbols: Sequence[str],
    authoritative_market_scope: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Atomically publish one deterministic factor/filter stage attempt.

    A batch write is attempted first for normal throughput.  If one row is
    malformed, savepoints isolate that row while keeping valid symbols.  The
    successful writes, removal of failed/missing same-date rows, and exact
    membership verification are committed together under the result table's
    writer lock.
    """

    model = DAILY_EXACT_SCOPE_RESULT_MODELS.get(stage_id)
    constraint = DAILY_DERIVED_RESULT_CONSTRAINTS.get(stage_id)
    if model is None or constraint is None:
        raise ValueError(
            f'unsupported atomic exact-scope derived stage: {stage_id}'
        )
    normalized_date = _normalize_trade_date(market_date)
    normalized_exact = tuple(
        sorted(
            {
                _normalize_symbol_code(str(symbol))
                for symbol in exact_symbols
            }
        )
    )
    if not normalized_exact:
        raise ValueError('exact stage scope must not be empty')
    exact_set = set(normalized_exact)

    normalized_results: list[dict[str, Any]] = []
    seen_symbols: set[str] = set()
    for raw_result in results:
        result = dict(raw_result)
        symbol = _normalize_symbol_code(str(result.get('symbol') or ''))
        if symbol in seen_symbols:
            raise ValueError(
                'exact derived replacement contains duplicate symbol: '
                f'{symbol}'
            )
        result_date = _normalize_trade_date(result.get('market_date'))
        if result_date != normalized_date:
            raise ValueError(
                'exact derived replacement market_date mismatch: '
                f'symbol={symbol}, expected={normalized_date.isoformat()}, '
                f'observed={result_date.isoformat()}'
            )
        seen_symbols.add(symbol)
        result['symbol'] = symbol
        normalized_results.append(result)
    outside_scope = sorted(seen_symbols - exact_set)
    if outside_scope:
        raise ValueError(
            'exact derived publication contains symbols outside scope: '
            + ','.join(outside_scope[:20])
        )

    successful_symbols: list[str] = []
    failed_symbol_errors: list[dict[str, str]] = []
    batch_error: str | None = None
    with session_scope() as session:
        session.execute(
            text(
                f'LOCK TABLE {model.__tablename__} '
                'IN SHARE ROW EXCLUSIVE MODE'
            )
        )
        if normalized_results:
            try:
                with session.begin_nested():
                    _upsert_daily_derived_results_in_session(
                        session,
                        normalized_results,
                        model=model,
                        constraint=constraint,
                    )
                successful_symbols = sorted(seen_symbols)
            except EXACT_SCOPE_ROW_LOCAL_ERRORS as exc:
                batch_error = str(exc)
                for result in normalized_results:
                    symbol = str(result['symbol'])
                    try:
                        with session.begin_nested():
                            _upsert_daily_derived_results_in_session(
                                session,
                                [result],
                                model=model,
                                constraint=constraint,
                            )
                        successful_symbols.append(symbol)
                    except EXACT_SCOPE_ROW_LOCAL_ERRORS as item_exc:
                        failed_symbol_errors.append(
                            {
                                'symbol': symbol,
                                'error': str(item_exc),
                            }
                        )
                successful_symbols.sort()

        scope_finalization = (
            _finalize_daily_derived_stage_exact_scope_in_session(
                session,
                market_date=normalized_date,
                stage_id=stage_id,
                exact_symbols=normalized_exact,
                successful_symbols=successful_symbols,
                authoritative_market_scope=authoritative_market_scope,
                acquire_table_lock=False,
            )
        )

    return {
        'results_persisted': len(successful_symbols),
        'results_failed': len(failed_symbol_errors),
        'successful_symbols': successful_symbols,
        'failed_symbols': [
            item['symbol'] for item in failed_symbol_errors
        ],
        'failed_symbol_errors': failed_symbol_errors,
        'batch_error': batch_error,
        'scope_finalization': scope_finalization,
    }


def replace_daily_market_risk_filter_results_exact_scope(
    *,
    market_date: str | date,
    results: Sequence[Mapping[str, Any]],
    exact_symbols: Sequence[str],
    authoritative_market_scope: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    normalized_results = [
        {
            **{
                key: value
                for key, value in result.items()
                if key != '_snapshot_fields'
            },
            **dict(result.get('_snapshot_fields') or {}),
        }
        for result in results
    ]
    return replace_daily_derived_results_exact_scope(
        market_date=market_date,
        stage_id='market_risk_filter',
        results=normalized_results,
        exact_symbols=exact_symbols,
        authoritative_market_scope=authoritative_market_scope,
    )


def upsert_daily_momentum_factor_results(results: Sequence[dict]) -> int:
    return _upsert_daily_derived_results(
        results,
        model=DailyMomentumFactorResult,
        constraint='uq_daily_momentum_factor_results_symbol_market_date',
    )


def upsert_daily_low_risk_factor_results(results: Sequence[dict]) -> int:
    return _upsert_daily_derived_results(
        results,
        model=DailyLowRiskFactorResult,
        constraint='uq_daily_low_risk_factor_results_symbol_market_date',
    )


def upsert_daily_beta_factor_results(results: Sequence[dict]) -> int:
    return _upsert_daily_derived_results(
        results,
        model=DailyBetaFactorResult,
        constraint='uq_daily_beta_factor_results_symbol_market_date',
    )


def upsert_daily_value_factor_results(results: Sequence[dict]) -> int:
    return _upsert_daily_derived_results(
        results,
        model=DailyValueFactorResult,
        constraint='uq_daily_value_factor_results_symbol_market_date',
    )


def upsert_daily_advanced_value_factor_results(results: Sequence[dict]) -> int:
    return _upsert_daily_derived_results(
        results,
        model=DailyAdvancedValueFactorResult,
        constraint='uq_daily_advanced_value_factor_results_symbol_market_date',
    )


def upsert_daily_unified_value_factor_results(results: Sequence[dict]) -> int:
    return _upsert_daily_derived_results(
        results,
        model=DailyUnifiedValueFactorResult,
        constraint='uq_daily_unified_value_factor_results_symbol_market_date',
    )


def upsert_daily_quality_factor_results(results: Sequence[dict]) -> int:
    return _upsert_daily_derived_results(
        results,
        model=DailyQualityFactorResult,
        constraint='uq_daily_quality_factor_results_symbol_market_date',
    )


def upsert_daily_composite_factor_results(
    results: Sequence[dict],
    *,
    replace_market_date: str | date | None = None,
) -> int:
    return _upsert_daily_derived_results(
        results,
        model=DailyCompositeFactorResult,
        constraint='uq_daily_composite_factor_results_symbol_market_date',
        replace_market_date=replace_market_date,
    )


def upsert_daily_market_risk_snapshots(results: Sequence[dict]) -> int:
    return _upsert_daily_derived_results(
        results,
        model=DailyMarketRiskSnapshot,
        constraint='uq_daily_market_risk_snapshots_symbol_market_date',
    )


def upsert_daily_market_risk_filter_results(results: Sequence[dict]) -> int:
    normalized_results = [
        {
            **{
                key: value
                for key, value in result.items()
                if key != '_snapshot_fields'
            },
            **dict(result.get('_snapshot_fields') or {}),
        }
        for result in results
    ]
    return _upsert_daily_derived_results(
        normalized_results,
        model=DailyMarketRiskFilterResult,
        constraint='uq_daily_market_risk_filter_results_symbol_market_date',
    )


def upsert_daily_piotroski_filter_results(results: Sequence[dict]) -> int:
    return _upsert_daily_derived_results(
        results,
        model=DailyPiotroskiFilterResult,
        constraint='uq_daily_piotroski_filter_results_symbol_market_date',
    )


def upsert_daily_momentum_factor_result(result: dict) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        symbol = _get_symbol(session, result['symbol'])
        if symbol is None:
            payload = result.get('factor_payload') or {}
            symbol = Symbol(
                symbol=result['symbol'],
                market='KRX',
                name_ko=payload.get('name_ko') or result['symbol'],
                instrument_type='equity',
                source=result.get('source', 'daily_price_bars'),
                is_active=True,
                last_refreshed_at=refreshed_at,
            )
            session.add(symbol)
            session.flush()

        values = {
            'symbol_id': symbol.id,
            'market_date': _normalize_trade_date(result['market_date']),
            'source': result.get('source', 'daily_price_bars'),
            'close_price': int(result['close_price']),
            'ma_60': result.get('ma_60'),
            'ma_120': result.get('ma_120'),
            'momentum_12_1': result.get('momentum_12_1'),
            'return_5d': result.get('return_5d'),
            'has_sufficient_history': bool(result.get('has_sufficient_history')),
            'is_price_above_ma120': bool(result.get('is_price_above_ma120')),
            'is_ma60_above_ma120': bool(result.get('is_ma60_above_ma120')),
            'is_recent_overheated': bool(result.get('is_recent_overheated')),
            'momentum_rank': result.get('momentum_rank'),
            'momentum_percentile': result.get('momentum_percentile'),
            'momentum_percentile_threshold': result.get('momentum_percentile_threshold'),
            'passes_momentum_top_percentile': bool(result.get('passes_momentum_top_percentile')),
            'is_momentum_eligible': bool(result.get('is_momentum_eligible')),
            'factor_payload': result['factor_payload'],
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        statement = pg_insert(DailyMomentumFactorResult).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_momentum_factor_results_symbol_market_date',
                set_={
                    'source': statement.excluded.source,
                    'close_price': statement.excluded.close_price,
                    'ma_60': statement.excluded.ma_60,
                    'ma_120': statement.excluded.ma_120,
                    'momentum_12_1': statement.excluded.momentum_12_1,
                    'return_5d': statement.excluded.return_5d,
                    'has_sufficient_history': statement.excluded.has_sufficient_history,
                    'is_price_above_ma120': statement.excluded.is_price_above_ma120,
                    'is_ma60_above_ma120': statement.excluded.is_ma60_above_ma120,
                    'is_recent_overheated': statement.excluded.is_recent_overheated,
                    'momentum_rank': statement.excluded.momentum_rank,
                    'momentum_percentile': statement.excluded.momentum_percentile,
                    'momentum_percentile_threshold': statement.excluded.momentum_percentile_threshold,
                    'passes_momentum_top_percentile': statement.excluded.passes_momentum_top_percentile,
                    'is_momentum_eligible': statement.excluded.is_momentum_eligible,
                    'factor_payload': statement.excluded.factor_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )


def load_daily_momentum_factor_results(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    eligible_only: bool | None = None,
    limit: int | None = 100,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(DailyMomentumFactorResult, Symbol.symbol)
            .join(Symbol, Symbol.id == DailyMomentumFactorResult.symbol_id)
            .where(DailyMomentumFactorResult.market_date == _normalize_trade_date(market_date))
            .order_by(
                DailyMomentumFactorResult.is_momentum_eligible.desc(),
                DailyMomentumFactorResult.passes_momentum_top_percentile.desc(),
                DailyMomentumFactorResult.momentum_rank.asc().nullslast(),
                Symbol.symbol.asc(),
            )
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))
        if eligible_only is not None:
            stmt = stmt.where(DailyMomentumFactorResult.is_momentum_eligible == eligible_only)

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'market_date': item.market_date.isoformat(),
                'source': item.source,
                'close_price': int(item.close_price),
                'ma_60': _round_float(item.ma_60, 6),
                'ma_120': _round_float(item.ma_120, 6),
                'momentum_12_1': _round_float(item.momentum_12_1, 6),
                'return_5d': _round_float(item.return_5d, 6),
                'has_sufficient_history': item.has_sufficient_history,
                'is_price_above_ma120': item.is_price_above_ma120,
                'is_ma60_above_ma120': item.is_ma60_above_ma120,
                'is_recent_overheated': item.is_recent_overheated,
                'momentum_rank': item.momentum_rank,
                'momentum_percentile': _round_float(item.momentum_percentile, 6),
                'momentum_percentile_threshold': _round_float(item.momentum_percentile_threshold, 6),
                'passes_momentum_top_percentile': item.passes_momentum_top_percentile,
                'is_momentum_eligible': item.is_momentum_eligible,
                'factor_payload': item.factor_payload,
                'captured_at': item.captured_at.isoformat() if item.captured_at else None,
            }
            for item, symbol in rows
        ]


def load_daily_market_risk_snapshots(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    limit: int | None = 100,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(DailyMarketRiskSnapshot, Symbol.symbol, Symbol.name_ko, Symbol.market)
            .join(Symbol, Symbol.id == DailyMarketRiskSnapshot.symbol_id)
            .where(DailyMarketRiskSnapshot.market_date == _normalize_trade_date(market_date))
            .order_by(
                DailyMarketRiskSnapshot.is_trade_halted.desc(),
                DailyMarketRiskSnapshot.is_management_item.desc(),
                DailyMarketRiskSnapshot.market_warning_code.asc().nullslast(),
                Symbol.symbol.asc(),
            )
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'name_ko': name_ko,
                'market': market,
                'eod_run_id': item.eod_run_id,
                'market_date': item.market_date.isoformat(),
                'source': item.source,
                'feature_version': item.source,
                'market_code': item.market_code,
                'source_endpoint': item.source_endpoint,
                'market_warning_code': item.market_warning_code,
                'market_warning_name': item.market_warning_name,
                'is_management_item': item.is_management_item,
                'is_investment_caution': item.is_investment_caution,
                'is_short_overheated': item.is_short_overheated,
                'short_overheat_class_code': item.short_overheat_class_code,
                'is_short_sale_overheated': item.is_short_sale_overheated,
                'vi_class_code': item.vi_class_code,
                'is_vi_triggered': item.is_vi_triggered,
                'is_dishonest_disclosure': item.is_dishonest_disclosure,
                'is_trade_halted': item.is_trade_halted,
                'snapshot_payload': item.snapshot_payload,
                'captured_at': item.captured_at.isoformat() if item.captured_at else None,
            }
            for item, symbol, name_ko, market in rows
        ]


def load_latest_available_daily_market_risk_snapshot_date(
    *,
    market_date: str | date | None = None,
    symbols: list[str] | None = None,
) -> str | None:
    with session_scope() as session:
        stmt = select(func.max(DailyMarketRiskSnapshot.market_date)).select_from(DailyMarketRiskSnapshot)
        if symbols:
            stmt = (
                stmt.join(Symbol, Symbol.id == DailyMarketRiskSnapshot.symbol_id)
                .where(Symbol.symbol.in_(symbols))
            )
        if market_date is not None:
            stmt = stmt.where(DailyMarketRiskSnapshot.market_date <= _normalize_trade_date(market_date))

        value = session.execute(stmt).scalar_one()
        return value.isoformat() if value else None


def load_symbols_without_recent_trading(
    *,
    market_date: str | date,
    symbols: Sequence[str],
    lookback_trading_days: int,
) -> list[str]:
    """Return symbols whose last ``lookback_trading_days`` sessions all had zero volume.

    The window is the last N distinct trade dates stored on or before
    ``market_date``.  A symbol only counts when it has a stored bar for every one
    of those sessions and none of them traded: a symbol with missing bars is a
    data gap, not evidence of a halt, and a new listing without a full window is
    never excluded.  Zero-volume bars keep arriving for halted symbols, so the
    first session with volume ends the exclusion without any manual step.
    """

    if lookback_trading_days <= 0:
        raise ValueError('lookback_trading_days must be positive')
    normalized_date = _normalize_trade_date(market_date)
    normalized_symbols = sorted({str(symbol).strip().upper() for symbol in symbols if str(symbol).strip()})
    if not normalized_symbols:
        return []
    with session_scope() as session:
        window_dates = list(
            session.scalars(
                select(DailyPriceBar.trade_date)
                .where(DailyPriceBar.trade_date <= normalized_date)
                .distinct()
                .order_by(DailyPriceBar.trade_date.desc())
                .limit(lookback_trading_days)
            ).all()
        )
        if len(window_dates) < lookback_trading_days:
            return []
        rows = session.execute(
            select(Symbol.symbol)
            .join(DailyPriceBar, DailyPriceBar.symbol_id == Symbol.id)
            .where(
                Symbol.symbol.in_(normalized_symbols),
                DailyPriceBar.trade_date.in_(window_dates),
            )
            .group_by(Symbol.symbol)
            .having(
                func.count(func.distinct(DailyPriceBar.trade_date))
                == lookback_trading_days,
                func.max(DailyPriceBar.volume) <= 0,
            )
            .order_by(Symbol.symbol)
        ).all()
        return [str(row[0]) for row in rows]


def load_daily_market_risk_filter_results(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    passed_filter: bool | None = None,
    limit: int | None = 100,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(DailyMarketRiskFilterResult, Symbol.symbol, Symbol.name_ko, Symbol.market)
            .join(Symbol, Symbol.id == DailyMarketRiskFilterResult.symbol_id)
            .join(
                DailyPriceBar,
                and_(
                    DailyPriceBar.symbol_id == DailyMarketRiskFilterResult.symbol_id,
                    DailyPriceBar.trade_date == DailyMarketRiskFilterResult.market_date,
                ),
            )
            .where(DailyMarketRiskFilterResult.market_date == _normalize_trade_date(market_date))
        )
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))
        if passed_filter is not None:
            stmt = stmt.where(DailyMarketRiskFilterResult.passed_filter == passed_filter)
        stmt = stmt.order_by(
            DailyMarketRiskFilterResult.passed_filter.asc(),
            DailyMarketRiskFilterResult.watchlist_flagged.desc(),
            Symbol.symbol.asc(),
        )
        if limit is not None:
            stmt = stmt.limit(limit)

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'name_ko': name_ko,
                'market': market,
                'eod_run_id': item.eod_run_id,
                'market_date': item.market_date.isoformat(),
                'source': item.source,
                'feature_version': item.source,
                'risk_state': item.risk_state,
                'passed_filter': item.passed_filter,
                'watchlist_flagged': item.watchlist_flagged,
                'filter_payload': item.filter_payload,
                'captured_at': item.captured_at.isoformat() if item.captured_at else None,
            }
            for item, symbol, name_ko, market in rows
        ]


def load_latest_available_daily_market_risk_filter_result_date(
    *,
    market_date: str | date | None = None,
    symbols: list[str] | None = None,
) -> str | None:
    with session_scope() as session:
        stmt = (
            select(func.max(DailyMarketRiskFilterResult.market_date))
            .select_from(DailyMarketRiskFilterResult)
            .join(
                DailyPriceBar,
                and_(
                    DailyPriceBar.symbol_id == DailyMarketRiskFilterResult.symbol_id,
                    DailyPriceBar.trade_date == DailyMarketRiskFilterResult.market_date,
                ),
            )
        )
        if symbols:
            stmt = (
                stmt.join(Symbol, Symbol.id == DailyMarketRiskFilterResult.symbol_id)
                .where(Symbol.symbol.in_(symbols))
            )
        if market_date is not None:
            stmt = stmt.where(DailyMarketRiskFilterResult.market_date <= _normalize_trade_date(market_date))

        value = session.execute(stmt).scalar_one()
        return value.isoformat() if value else None


def load_daily_piotroski_filter_results(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    passed_filter: bool | None = None,
    limit: int | None = 100,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(DailyPiotroskiFilterResult, Symbol.symbol)
            .join(Symbol, Symbol.id == DailyPiotroskiFilterResult.symbol_id)
            .join(
                DailyPriceBar,
                and_(
                    DailyPriceBar.symbol_id == DailyPiotroskiFilterResult.symbol_id,
                    DailyPriceBar.trade_date == DailyPiotroskiFilterResult.market_date,
                ),
            )
            .where(DailyPiotroskiFilterResult.market_date == _normalize_trade_date(market_date))
        )
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))
        if passed_filter is not None:
            stmt = stmt.where(DailyPiotroskiFilterResult.passed_filter == passed_filter)
        stmt = stmt.order_by(
            DailyPiotroskiFilterResult.passed_filter.desc(),
            DailyPiotroskiFilterResult.pbr_percentile_rank.asc().nullslast(),
            Symbol.symbol.asc(),
        )
        if limit is not None:
            stmt = stmt.limit(limit)

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'market_date': item.market_date.isoformat(),
                'source': item.source,
                'pbr': _decimal_to_float(item.pbr),
                'pbr_percentile_rank': _round_float(item.pbr_percentile_rank, 6),
                'is_low_pbr': item.is_low_pbr,
                'has_profitability_issue': item.has_profitability_issue,
                'has_capital_impairment': item.has_capital_impairment,
                'has_audit_issue': item.has_audit_issue,
                'piotroski_score': item.piotroski_score,
                'passes_piotroski_score': item.passes_piotroski_score,
                'momentum_percentile_rank': _round_float(item.momentum_percentile_rank, 6),
                'is_bottom_momentum': item.is_bottom_momentum,
                'passed_filter': item.passed_filter,
                'filter_payload': item.filter_payload,
                'captured_at': item.captured_at.isoformat() if item.captured_at else None,
            }
            for item, symbol in rows
        ]


def load_latest_available_daily_piotroski_filter_result_date(
    *,
    market_date: str | date | None = None,
    symbols: list[str] | None = None,
) -> str | None:
    with session_scope() as session:
        stmt = (
            select(func.max(DailyPiotroskiFilterResult.market_date))
            .select_from(DailyPiotroskiFilterResult)
            .join(
                DailyPriceBar,
                and_(
                    DailyPriceBar.symbol_id == DailyPiotroskiFilterResult.symbol_id,
                    DailyPriceBar.trade_date == DailyPiotroskiFilterResult.market_date,
                ),
            )
        )
        if symbols:
            stmt = (
                stmt.join(Symbol, Symbol.id == DailyPiotroskiFilterResult.symbol_id)
                .where(Symbol.symbol.in_(symbols))
            )
        if market_date is not None:
            stmt = stmt.where(DailyPiotroskiFilterResult.market_date <= _normalize_trade_date(market_date))

        value = session.execute(stmt).scalar_one()
        return value.isoformat() if value else None


def load_agent_feedback_candidate_score_rows(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
) -> list[dict]:
    normalized_market_date = _normalize_trade_date(market_date)
    with session_scope() as session:
        stmt = (
            select(
                Symbol.symbol,
                DailyActionSummary.signal_score,
                DailyActionSummary.action_label,
                DailyActionSummary.confidence_tier,
                DailyActionSummary.risk_tier,
                DailyActionSummary.captured_at,
                DailyActionSummary.trigger_price,
                DailyActionSummary.invalidation_price,
                DailyActionSummary.support_price,
                DailyActionSummary.resistance_price,
                DailyPriceBar.close_price,
                DailyPriceBar.low_price,
                DailyPriceBar.high_price,
                DailyPriceBar.turnover,
                DailyPriceBar.captured_at,
                DailySignalFeature.signal_count,
                DailySignalFeature.volume_power_rank,
                DailySignalFeature.volume_power,
                DailySignalFeature.overtime_volume_rank,
                DailySignalFeature.overtime_volume,
                DailySignalFeature.overtime_fluctuation_rank,
                DailySignalFeature.captured_at,
                DailyMomentumFactorResult.momentum_percentile,
                DailyMomentumFactorResult.passes_momentum_top_percentile,
                DailyMomentumFactorResult.is_momentum_eligible,
                DailyMomentumFactorResult.captured_at,
                DailyCompositeFactorResult.composite_percentile,
                DailyCompositeFactorResult.is_composite_eligible,
                DailyCompositeFactorResult.low_risk_input,
                DailyCompositeFactorResult.low_beta_input,
                DailyCompositeFactorResult.valid_factor_count,
                DailyCompositeFactorResult.available_base_weight,
                DailyCompositeFactorResult.captured_at,
            )
            .select_from(Symbol)
            .outerjoin(
                DailyActionSummary,
                and_(
                    DailyActionSummary.symbol_id == Symbol.id,
                    DailyActionSummary.market_date == normalized_market_date,
                ),
            )
            .join(
                DailyPriceBar,
                and_(
                    DailyPriceBar.symbol_id == Symbol.id,
                    DailyPriceBar.trade_date == normalized_market_date,
                ),
            )
            .outerjoin(
                DailySignalFeature,
                and_(
                    DailySignalFeature.symbol_id == Symbol.id,
                    DailySignalFeature.market_date == normalized_market_date,
                ),
            )
            .outerjoin(
                DailyMomentumFactorResult,
                and_(
                    DailyMomentumFactorResult.symbol_id == Symbol.id,
                    DailyMomentumFactorResult.market_date == normalized_market_date,
                ),
            )
            .outerjoin(
                DailyCompositeFactorResult,
                and_(
                    DailyCompositeFactorResult.symbol_id == Symbol.id,
                    DailyCompositeFactorResult.market_date == normalized_market_date,
                ),
            )
        )
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))
        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'signal_score': signal_score,
                'action_label': action_label,
                'confidence_tier': confidence_tier,
                'risk_tier': risk_tier,
                'action_captured_at': (
                    action_captured_at.isoformat()
                    if action_captured_at
                    else None
                ),
                'trigger_price': trigger_price,
                'invalidation_price': invalidation_price,
                'support_price': support_price,
                'resistance_price': resistance_price,
                'close_price': close_price,
                'session_low_price': session_low_price,
                'session_high_price': session_high_price,
                'raw_trading_value_krw': raw_trading_value_krw,
                'price_captured_at': price_captured_at.isoformat(),
                **sanitize_daily_signal_feature_metrics(
                    signal_count=signal_count,
                    volume_power_rank=volume_power_rank,
                    volume_power=volume_power,
                    overtime_volume_rank=overtime_volume_rank,
                    overtime_volume=overtime_volume,
                    overtime_fluctuation_rank=overtime_fluctuation_rank,
                ),
                'signal_captured_at': (
                    signal_captured_at.isoformat()
                    if signal_captured_at
                    else None
                ),
                'momentum_percentile': _round_float(momentum_percentile, 6),
                'passes_momentum_top_percentile': passes_momentum_top_percentile,
                'is_momentum_eligible': is_momentum_eligible,
                'momentum_captured_at': (
                    momentum_captured_at.isoformat()
                    if momentum_captured_at
                    else None
                ),
                'composite_percentile': _round_float(composite_percentile, 6),
                'is_composite_eligible': is_composite_eligible,
                'composite_low_risk_input': _round_float(
                    composite_low_risk_input,
                    6,
                ),
                'composite_low_beta_input': _round_float(
                    composite_low_beta_input,
                    6,
                ),
                'composite_valid_factor_count': composite_valid_factor_count,
                'composite_available_base_weight': _round_float(
                    composite_available_base_weight,
                    6,
                ),
                'composite_captured_at': (
                    composite_captured_at.isoformat()
                    if composite_captured_at
                    else None
                ),
            }
            for (
                symbol,
                signal_score,
                action_label,
                confidence_tier,
                risk_tier,
                action_captured_at,
                trigger_price,
                invalidation_price,
                support_price,
                resistance_price,
                close_price,
                session_low_price,
                session_high_price,
                raw_trading_value_krw,
                price_captured_at,
                signal_count,
                volume_power_rank,
                volume_power,
                overtime_volume_rank,
                overtime_volume,
                overtime_fluctuation_rank,
                signal_captured_at,
                momentum_percentile,
                passes_momentum_top_percentile,
                is_momentum_eligible,
                momentum_captured_at,
                composite_percentile,
                is_composite_eligible,
                composite_low_risk_input,
                composite_low_beta_input,
                composite_valid_factor_count,
                composite_available_base_weight,
                composite_captured_at,
            ) in rows
        ]


def upsert_daily_low_risk_factor_result(result: dict) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        symbol = _get_symbol(session, result['symbol'])
        if symbol is None:
            symbol = Symbol(
                symbol=result['symbol'],
                market=result.get('market', 'KRX'),
                name_ko=result.get('name_ko') or result['symbol'],
                instrument_type='equity',
                source=result.get('source', 'low_risk_v1'),
                is_active=True,
                last_refreshed_at=refreshed_at,
            )
            session.add(symbol)
            session.flush()

        values = {
            'symbol_id': symbol.id,
            'market_date': _normalize_trade_date(result['market_date']),
            'source': result.get('source', 'low_risk_v1'),
            'volatility_60d': result.get('volatility_60d'),
            'volatility_120d': result.get('volatility_120d'),
            'max_drawdown_120d': result.get('max_drawdown_120d'),
            'avg_trading_value_20d': result.get('avg_trading_value_20d'),
            'volatility_60d_rank': result.get('volatility_60d_rank'),
            'volatility_120d_rank': result.get('volatility_120d_rank'),
            'max_drawdown_120d_rank': result.get('max_drawdown_120d_rank'),
            'liquidity_rank': result.get('liquidity_rank'),
            'volatility_60d_percentile': result.get('volatility_60d_percentile'),
            'volatility_120d_percentile': result.get('volatility_120d_percentile'),
            'max_drawdown_120d_percentile': result.get('max_drawdown_120d_percentile'),
            'liquidity_percentile': result.get('liquidity_percentile'),
            'passes_liquidity_floor': result.get('passes_liquidity_floor'),
            'low_risk_score': result.get('low_risk_score'),
            'low_risk_classification': result.get('low_risk_classification', 'insufficient_history'),
            'is_low_risk_eligible': bool(result.get('is_low_risk_eligible')),
            'history_days_available': int(result.get('history_days_available') or 0),
            'factor_payload': result['factor_payload'],
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        statement = pg_insert(DailyLowRiskFactorResult).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_low_risk_factor_results_symbol_market_date',
                set_={
                    'source': statement.excluded.source,
                    'volatility_60d': statement.excluded.volatility_60d,
                    'volatility_120d': statement.excluded.volatility_120d,
                    'max_drawdown_120d': statement.excluded.max_drawdown_120d,
                    'avg_trading_value_20d': statement.excluded.avg_trading_value_20d,
                    'volatility_60d_rank': statement.excluded.volatility_60d_rank,
                    'volatility_120d_rank': statement.excluded.volatility_120d_rank,
                    'max_drawdown_120d_rank': statement.excluded.max_drawdown_120d_rank,
                    'liquidity_rank': statement.excluded.liquidity_rank,
                    'volatility_60d_percentile': statement.excluded.volatility_60d_percentile,
                    'volatility_120d_percentile': statement.excluded.volatility_120d_percentile,
                    'max_drawdown_120d_percentile': statement.excluded.max_drawdown_120d_percentile,
                    'liquidity_percentile': statement.excluded.liquidity_percentile,
                    'passes_liquidity_floor': statement.excluded.passes_liquidity_floor,
                    'low_risk_score': statement.excluded.low_risk_score,
                    'low_risk_classification': statement.excluded.low_risk_classification,
                    'is_low_risk_eligible': statement.excluded.is_low_risk_eligible,
                    'history_days_available': statement.excluded.history_days_available,
                    'factor_payload': statement.excluded.factor_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )


def upsert_daily_beta_factor_result(result: dict) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        symbol = _get_symbol(session, result['symbol'])
        if symbol is None:
            symbol = Symbol(
                symbol=result['symbol'],
                market=result.get('market', 'KRX'),
                name_ko=result.get('name_ko') or result['symbol'],
                instrument_type='equity',
                source=result.get('source', 'beta_v1'),
                is_active=True,
                last_refreshed_at=refreshed_at,
            )
            session.add(symbol)
            session.flush()

        values = {
            'symbol_id': symbol.id,
            'market_date': _normalize_trade_date(result['market_date']),
            'source': result.get('source', 'beta_v1'),
            'benchmark_id': result.get('benchmark_id', 'KRX_EQW'),
            'benchmark_market': result.get('benchmark_market', 'KRX'),
            'beta_60d': result.get('beta_60d'),
            'beta_120d': result.get('beta_120d'),
            'beta_60d_rank': result.get('beta_60d_rank'),
            'beta_120d_rank': result.get('beta_120d_rank'),
            'beta_60d_percentile': result.get('beta_60d_percentile'),
            'beta_120d_percentile': result.get('beta_120d_percentile'),
            'low_beta_score': result.get('low_beta_score'),
            'low_beta_classification': result.get('low_beta_classification', 'insufficient_history'),
            'is_low_beta_eligible': bool(result.get('is_low_beta_eligible')),
            'history_days_available': int(result.get('history_days_available') or 0),
            'factor_payload': result['factor_payload'],
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        statement = pg_insert(DailyBetaFactorResult).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_beta_factor_results_symbol_market_date',
                set_={
                    'source': statement.excluded.source,
                    'benchmark_id': statement.excluded.benchmark_id,
                    'benchmark_market': statement.excluded.benchmark_market,
                    'beta_60d': statement.excluded.beta_60d,
                    'beta_120d': statement.excluded.beta_120d,
                    'beta_60d_rank': statement.excluded.beta_60d_rank,
                    'beta_120d_rank': statement.excluded.beta_120d_rank,
                    'beta_60d_percentile': statement.excluded.beta_60d_percentile,
                    'beta_120d_percentile': statement.excluded.beta_120d_percentile,
                    'low_beta_score': statement.excluded.low_beta_score,
                    'low_beta_classification': statement.excluded.low_beta_classification,
                    'is_low_beta_eligible': statement.excluded.is_low_beta_eligible,
                    'history_days_available': statement.excluded.history_days_available,
                    'factor_payload': statement.excluded.factor_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )


def load_daily_beta_factor_results(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    is_low_beta_eligible: bool | None = None,
    limit: int | None = None,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(DailyBetaFactorResult, Symbol.symbol, Symbol.name_ko, Symbol.market)
            .join(Symbol, Symbol.id == DailyBetaFactorResult.symbol_id)
            .where(DailyBetaFactorResult.market_date == _normalize_trade_date(market_date))
            .order_by(
                DailyBetaFactorResult.is_low_beta_eligible.desc(),
                DailyBetaFactorResult.low_beta_score.desc().nullslast(),
                DailyBetaFactorResult.beta_120d.asc().nullslast(),
                Symbol.symbol.asc(),
            )
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))
        if is_low_beta_eligible is not None:
            stmt = stmt.where(DailyBetaFactorResult.is_low_beta_eligible == is_low_beta_eligible)

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'name_ko': name_ko,
                'market': market,
                'market_date': item.market_date.isoformat(),
                'source': item.source,
                'feature_version': item.source,
                'benchmark_id': item.benchmark_id,
                'benchmark_market': item.benchmark_market,
                'beta_60d': _round_float(item.beta_60d, 6),
                'beta_120d': _round_float(item.beta_120d, 6),
                'beta_60d_rank': item.beta_60d_rank,
                'beta_120d_rank': item.beta_120d_rank,
                'beta_60d_percentile': _round_float(item.beta_60d_percentile, 6),
                'beta_120d_percentile': _round_float(item.beta_120d_percentile, 6),
                'low_beta_score': _round_float(item.low_beta_score, 6),
                'low_beta_classification': item.low_beta_classification,
                'is_low_beta_eligible': item.is_low_beta_eligible,
                'history_days_available': item.history_days_available,
                'factor_payload': item.factor_payload,
                'captured_at': item.captured_at.isoformat() if item.captured_at else None,
            }
            for item, symbol, name_ko, market in rows
        ]


def load_daily_low_risk_factor_results(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    is_low_risk_eligible: bool | None = None,
    limit: int | None = None,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(DailyLowRiskFactorResult, Symbol.symbol, Symbol.name_ko, Symbol.market)
            .join(Symbol, Symbol.id == DailyLowRiskFactorResult.symbol_id)
            .where(DailyLowRiskFactorResult.market_date == _normalize_trade_date(market_date))
            .order_by(
                DailyLowRiskFactorResult.is_low_risk_eligible.desc(),
                DailyLowRiskFactorResult.low_risk_score.desc().nullslast(),
                DailyLowRiskFactorResult.liquidity_percentile.desc().nullslast(),
                Symbol.symbol.asc(),
            )
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))
        if is_low_risk_eligible is not None:
            stmt = stmt.where(DailyLowRiskFactorResult.is_low_risk_eligible == is_low_risk_eligible)

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'name_ko': name_ko,
                'market': market,
                'market_date': item.market_date.isoformat(),
                'source': item.source,
                'feature_version': item.source,
                'volatility_60d': _round_float(item.volatility_60d, 6),
                'volatility_120d': _round_float(item.volatility_120d, 6),
                'max_drawdown_120d': _round_float(item.max_drawdown_120d, 6),
                'avg_trading_value_20d': _round_float(item.avg_trading_value_20d, 4),
                'volatility_60d_rank': item.volatility_60d_rank,
                'volatility_120d_rank': item.volatility_120d_rank,
                'max_drawdown_120d_rank': item.max_drawdown_120d_rank,
                'liquidity_rank': item.liquidity_rank,
                'volatility_60d_percentile': _round_float(item.volatility_60d_percentile, 6),
                'volatility_120d_percentile': _round_float(item.volatility_120d_percentile, 6),
                'max_drawdown_120d_percentile': _round_float(item.max_drawdown_120d_percentile, 6),
                'liquidity_percentile': _round_float(item.liquidity_percentile, 6),
                'passes_liquidity_floor': item.passes_liquidity_floor,
                'low_risk_score': _round_float(item.low_risk_score, 6),
                'low_risk_classification': item.low_risk_classification,
                'is_low_risk_eligible': item.is_low_risk_eligible,
                'history_days_available': item.history_days_available,
                'factor_payload': item.factor_payload,
                'captured_at': item.captured_at.isoformat() if item.captured_at else None,
            }
            for item, symbol, name_ko, market in rows
        ]


def upsert_daily_value_factor_result(result: dict) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        symbol = _get_symbol(session, result['symbol'])
        if symbol is None:
            symbol = Symbol(
                symbol=result['symbol'],
                market=result.get('market', 'KRX'),
                name_ko=result.get('name_ko') or result['symbol'],
                instrument_type='equity',
                source=result.get('source', 'value_factor_v1'),
                is_active=True,
                last_refreshed_at=refreshed_at,
            )
            session.add(symbol)
            session.flush()

        values = {
            'symbol_id': symbol.id,
            'market_date': _normalize_trade_date(result['market_date']),
            'source': result.get('source', 'value_factor_v1'),
            'per': result.get('per'),
            'pbr': result.get('pbr'),
            'dividend_yield': result.get('dividend_yield'),
            'per_status': result.get('per_status', 'missing'),
            'per_rank': result.get('per_rank'),
            'pbr_rank': result.get('pbr_rank'),
            'dividend_yield_rank': result.get('dividend_yield_rank'),
            'per_percentile': result.get('per_percentile'),
            'pbr_percentile': result.get('pbr_percentile'),
            'dividend_yield_percentile': result.get('dividend_yield_percentile'),
            'value_score': result.get('value_score'),
            'value_rank': result.get('value_rank'),
            'value_percentile': result.get('value_percentile'),
            'value_status': result.get('value_status', 'missing_metric'),
            'factor_payload': result['factor_payload'],
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        statement = pg_insert(DailyValueFactorResult).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_value_factor_results_symbol_market_date',
                set_={
                    'source': statement.excluded.source,
                    'per': statement.excluded.per,
                    'pbr': statement.excluded.pbr,
                    'dividend_yield': statement.excluded.dividend_yield,
                    'per_status': statement.excluded.per_status,
                    'per_rank': statement.excluded.per_rank,
                    'pbr_rank': statement.excluded.pbr_rank,
                    'dividend_yield_rank': statement.excluded.dividend_yield_rank,
                    'per_percentile': statement.excluded.per_percentile,
                    'pbr_percentile': statement.excluded.pbr_percentile,
                    'dividend_yield_percentile': statement.excluded.dividend_yield_percentile,
                    'value_score': statement.excluded.value_score,
                    'value_rank': statement.excluded.value_rank,
                    'value_percentile': statement.excluded.value_percentile,
                    'value_status': statement.excluded.value_status,
                    'factor_payload': statement.excluded.factor_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )


def load_daily_value_factor_results(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    value_status: str | None = None,
    limit: int | None = None,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(DailyValueFactorResult, Symbol.symbol, Symbol.name_ko, Symbol.market)
            .join(Symbol, Symbol.id == DailyValueFactorResult.symbol_id)
            .where(DailyValueFactorResult.market_date == _normalize_trade_date(market_date))
            .order_by(
                DailyValueFactorResult.value_rank.asc().nullslast(),
                DailyValueFactorResult.value_score.desc().nullslast(),
                Symbol.symbol.asc(),
            )
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))
        if value_status is not None:
            stmt = stmt.where(DailyValueFactorResult.value_status == value_status)

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'name_ko': name_ko,
                'market': market,
                'market_date': item.market_date.isoformat(),
                'source': item.source,
                'feature_version': item.source,
                'per': _round_float(item.per, 6),
                'pbr': _round_float(item.pbr, 6),
                'dividend_yield': _round_float(item.dividend_yield, 6),
                'per_status': item.per_status,
                'per_rank': item.per_rank,
                'pbr_rank': item.pbr_rank,
                'dividend_yield_rank': item.dividend_yield_rank,
                'per_percentile': _round_float(item.per_percentile, 6),
                'pbr_percentile': _round_float(item.pbr_percentile, 6),
                'dividend_yield_percentile': _round_float(item.dividend_yield_percentile, 6),
                'value_score': _round_float(item.value_score, 6),
                'value_rank': item.value_rank,
                'value_percentile': _round_float(item.value_percentile, 6),
                'value_status': item.value_status,
                'factor_payload': item.factor_payload,
                'captured_at': item.captured_at.isoformat() if item.captured_at else None,
            }
            for item, symbol, name_ko, market in rows
        ]


def upsert_daily_advanced_value_factor_result(result: dict) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        symbol = _get_symbol(session, result['symbol'])
        if symbol is None:
            symbol = Symbol(
                symbol=result['symbol'],
                market=result.get('market', 'KRX'),
                name_ko=result.get('name_ko') or result['symbol'],
                instrument_type='equity',
                source=result.get('source', 'advanced_value_v1'),
                is_active=True,
                last_refreshed_at=refreshed_at,
            )
            session.add(symbol)
            session.flush()

        values = {
            'symbol_id': symbol.id,
            'market_date': _normalize_trade_date(result['market_date']),
            'source': result.get('source', 'advanced_value_v1'),
            'market_cap_proxy': result.get('market_cap_proxy'),
            'enterprise_value': result.get('enterprise_value'),
            'ebitda': result.get('ebitda'),
            'free_cash_flow': result.get('free_cash_flow'),
            'fcf_yield': result.get('fcf_yield'),
            'ev_to_ebitda': result.get('ev_to_ebitda'),
            'fcf_yield_status': result.get('fcf_yield_status', 'missing_metric'),
            'ev_to_ebitda_status': result.get('ev_to_ebitda_status', 'missing_metric'),
            'fcf_yield_valid_for_scoring': bool(result.get('fcf_yield_valid_for_scoring')),
            'ev_to_ebitda_valid_for_scoring': bool(result.get('ev_to_ebitda_valid_for_scoring')),
            'fcf_yield_rank': result.get('fcf_yield_rank'),
            'ev_to_ebitda_rank': result.get('ev_to_ebitda_rank'),
            'fcf_yield_percentile': result.get('fcf_yield_percentile'),
            'ev_to_ebitda_percentile': result.get('ev_to_ebitda_percentile'),
            'advanced_value_score': result.get('advanced_value_score'),
            'advanced_value_rank': result.get('advanced_value_rank'),
            'advanced_value_percentile': result.get('advanced_value_percentile'),
            'advanced_value_components_used': int(result.get('advanced_value_components_used') or 0),
            'advanced_value_classification': result.get(
                'advanced_value_classification',
                'insufficient_components',
            ),
            'is_advanced_value_eligible': bool(result.get('is_advanced_value_eligible')),
            'factor_payload': result['factor_payload'],
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        statement = pg_insert(DailyAdvancedValueFactorResult).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_advanced_value_factor_results_symbol_market_date',
                set_={
                    'source': statement.excluded.source,
                    'market_cap_proxy': statement.excluded.market_cap_proxy,
                    'enterprise_value': statement.excluded.enterprise_value,
                    'ebitda': statement.excluded.ebitda,
                    'free_cash_flow': statement.excluded.free_cash_flow,
                    'fcf_yield': statement.excluded.fcf_yield,
                    'ev_to_ebitda': statement.excluded.ev_to_ebitda,
                    'fcf_yield_status': statement.excluded.fcf_yield_status,
                    'ev_to_ebitda_status': statement.excluded.ev_to_ebitda_status,
                    'fcf_yield_valid_for_scoring': statement.excluded.fcf_yield_valid_for_scoring,
                    'ev_to_ebitda_valid_for_scoring': statement.excluded.ev_to_ebitda_valid_for_scoring,
                    'fcf_yield_rank': statement.excluded.fcf_yield_rank,
                    'ev_to_ebitda_rank': statement.excluded.ev_to_ebitda_rank,
                    'fcf_yield_percentile': statement.excluded.fcf_yield_percentile,
                    'ev_to_ebitda_percentile': statement.excluded.ev_to_ebitda_percentile,
                    'advanced_value_score': statement.excluded.advanced_value_score,
                    'advanced_value_rank': statement.excluded.advanced_value_rank,
                    'advanced_value_percentile': statement.excluded.advanced_value_percentile,
                    'advanced_value_components_used': statement.excluded.advanced_value_components_used,
                    'advanced_value_classification': statement.excluded.advanced_value_classification,
                    'is_advanced_value_eligible': statement.excluded.is_advanced_value_eligible,
                    'factor_payload': statement.excluded.factor_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )


def load_daily_advanced_value_factor_results(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    classification: str | None = None,
    is_eligible: bool | None = None,
    limit: int | None = None,
) -> list[dict]:
    with session_scope() as session:
        resolved_symbol_ids: tuple[int, ...] | None = None
        if symbols:
            resolved_symbol_ids = tuple(
                session.execute(
                    select(Symbol.id).where(Symbol.symbol.in_(symbols))
                ).scalars()
            )
            if not resolved_symbol_ids:
                return []

        stmt = (
            select(DailyAdvancedValueFactorResult, Symbol.symbol, Symbol.name_ko, Symbol.market)
            .join(Symbol, Symbol.id == DailyAdvancedValueFactorResult.symbol_id)
            .where(DailyAdvancedValueFactorResult.market_date == _normalize_trade_date(market_date))
            .order_by(
                DailyAdvancedValueFactorResult.advanced_value_rank.asc().nullslast(),
                DailyAdvancedValueFactorResult.advanced_value_score.desc().nullslast(),
                Symbol.symbol.asc(),
            )
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        if resolved_symbol_ids is not None:
            stmt = stmt.where(
                DailyAdvancedValueFactorResult.symbol_id.in_(resolved_symbol_ids)
            )
        if classification is not None:
            stmt = stmt.where(DailyAdvancedValueFactorResult.advanced_value_classification == classification)
        if is_eligible is not None:
            stmt = stmt.where(DailyAdvancedValueFactorResult.is_advanced_value_eligible == is_eligible)

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'name_ko': name_ko,
                'market': market,
                'market_date': item.market_date.isoformat(),
                'source': item.source,
                'feature_version': item.source,
                'market_cap_proxy': _round_float(item.market_cap_proxy, 4),
                'enterprise_value': _round_float(item.enterprise_value, 4),
                'ebitda': _round_float(item.ebitda, 4),
                'free_cash_flow': _round_float(item.free_cash_flow, 4),
                'fcf_yield': _round_float(item.fcf_yield, 6),
                'ev_to_ebitda': _round_float(item.ev_to_ebitda, 6),
                'fcf_yield_status': item.fcf_yield_status,
                'ev_to_ebitda_status': item.ev_to_ebitda_status,
                'fcf_yield_valid_for_scoring': item.fcf_yield_valid_for_scoring,
                'ev_to_ebitda_valid_for_scoring': item.ev_to_ebitda_valid_for_scoring,
                'fcf_yield_rank': item.fcf_yield_rank,
                'ev_to_ebitda_rank': item.ev_to_ebitda_rank,
                'fcf_yield_percentile': _round_float(item.fcf_yield_percentile, 6),
                'ev_to_ebitda_percentile': _round_float(item.ev_to_ebitda_percentile, 6),
                'advanced_value_score': _round_float(item.advanced_value_score, 6),
                'advanced_value_rank': item.advanced_value_rank,
                'advanced_value_percentile': _round_float(item.advanced_value_percentile, 6),
                'advanced_value_components_used': item.advanced_value_components_used,
                'advanced_value_classification': item.advanced_value_classification,
                'is_advanced_value_eligible': item.is_advanced_value_eligible,
                'factor_payload': item.factor_payload,
                'captured_at': item.captured_at.isoformat() if item.captured_at else None,
            }
            for item, symbol, name_ko, market in rows
        ]


def upsert_daily_unified_value_factor_result(result: dict) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        symbol = _get_symbol(session, result['symbol'])
        if symbol is None:
            symbol = Symbol(
                symbol=result['symbol'],
                market=result.get('market', 'KRX'),
                name_ko=result.get('name_ko') or result['symbol'],
                instrument_type='equity',
                source=result.get('source', 'unified_value_v1'),
                is_active=True,
                last_refreshed_at=refreshed_at,
            )
            session.add(symbol)
            session.flush()

        values = {
            'symbol_id': symbol.id,
            'market_date': _normalize_trade_date(result['market_date']),
            'source': result.get('source', 'unified_value_v1'),
            'per': result.get('per'),
            'pbr': result.get('pbr'),
            'dividend_yield': result.get('dividend_yield'),
            'fcf_yield': result.get('fcf_yield'),
            'ev_to_ebitda': result.get('ev_to_ebitda'),
            'per_status': result.get('per_status', 'missing'),
            'pbr_status': result.get('pbr_status', 'missing'),
            'dividend_yield_status': result.get('dividend_yield_status', 'missing'),
            'fcf_yield_status': result.get('fcf_yield_status', 'missing_metric'),
            'ev_to_ebitda_status': result.get('ev_to_ebitda_status', 'missing_metric'),
            'per_rank': result.get('per_rank'),
            'pbr_rank': result.get('pbr_rank'),
            'dividend_yield_rank': result.get('dividend_yield_rank'),
            'fcf_yield_rank': result.get('fcf_yield_rank'),
            'ev_to_ebitda_rank': result.get('ev_to_ebitda_rank'),
            'per_percentile': result.get('per_percentile'),
            'pbr_percentile': result.get('pbr_percentile'),
            'dividend_yield_percentile': result.get('dividend_yield_percentile'),
            'fcf_yield_percentile': result.get('fcf_yield_percentile'),
            'ev_to_ebitda_percentile': result.get('ev_to_ebitda_percentile'),
            'unified_value_score': result.get('unified_value_score'),
            'unified_value_rank': result.get('unified_value_rank'),
            'unified_value_percentile': result.get('unified_value_percentile'),
            'components_used': int(result.get('components_used') or 0),
            'unified_value_status': result.get('unified_value_status', 'insufficient_components'),
            'factor_payload': result['factor_payload'],
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        statement = pg_insert(DailyUnifiedValueFactorResult).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_unified_value_factor_results_symbol_market_date',
                set_={
                    'source': statement.excluded.source,
                    'per': statement.excluded.per,
                    'pbr': statement.excluded.pbr,
                    'dividend_yield': statement.excluded.dividend_yield,
                    'fcf_yield': statement.excluded.fcf_yield,
                    'ev_to_ebitda': statement.excluded.ev_to_ebitda,
                    'per_status': statement.excluded.per_status,
                    'pbr_status': statement.excluded.pbr_status,
                    'dividend_yield_status': statement.excluded.dividend_yield_status,
                    'fcf_yield_status': statement.excluded.fcf_yield_status,
                    'ev_to_ebitda_status': statement.excluded.ev_to_ebitda_status,
                    'per_rank': statement.excluded.per_rank,
                    'pbr_rank': statement.excluded.pbr_rank,
                    'dividend_yield_rank': statement.excluded.dividend_yield_rank,
                    'fcf_yield_rank': statement.excluded.fcf_yield_rank,
                    'ev_to_ebitda_rank': statement.excluded.ev_to_ebitda_rank,
                    'per_percentile': statement.excluded.per_percentile,
                    'pbr_percentile': statement.excluded.pbr_percentile,
                    'dividend_yield_percentile': statement.excluded.dividend_yield_percentile,
                    'fcf_yield_percentile': statement.excluded.fcf_yield_percentile,
                    'ev_to_ebitda_percentile': statement.excluded.ev_to_ebitda_percentile,
                    'unified_value_score': statement.excluded.unified_value_score,
                    'unified_value_rank': statement.excluded.unified_value_rank,
                    'unified_value_percentile': statement.excluded.unified_value_percentile,
                    'components_used': statement.excluded.components_used,
                    'unified_value_status': statement.excluded.unified_value_status,
                    'factor_payload': statement.excluded.factor_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )


def load_daily_unified_value_factor_results(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    status: str | None = None,
    limit: int | None = None,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(DailyUnifiedValueFactorResult, Symbol.symbol, Symbol.name_ko, Symbol.market)
            .join(Symbol, Symbol.id == DailyUnifiedValueFactorResult.symbol_id)
            .where(DailyUnifiedValueFactorResult.market_date == _normalize_trade_date(market_date))
            .order_by(
                DailyUnifiedValueFactorResult.unified_value_rank.asc().nullslast(),
                DailyUnifiedValueFactorResult.unified_value_score.desc().nullslast(),
                Symbol.symbol.asc(),
            )
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))
        if status is not None:
            stmt = stmt.where(DailyUnifiedValueFactorResult.unified_value_status == status)

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'name_ko': name_ko,
                'market': market,
                'market_date': item.market_date.isoformat(),
                'source': item.source,
                'feature_version': item.source,
                'per': _round_float(item.per, 6),
                'pbr': _round_float(item.pbr, 6),
                'dividend_yield': _round_float(item.dividend_yield, 6),
                'fcf_yield': _round_float(item.fcf_yield, 6),
                'ev_to_ebitda': _round_float(item.ev_to_ebitda, 6),
                'per_status': item.per_status,
                'pbr_status': item.pbr_status,
                'dividend_yield_status': item.dividend_yield_status,
                'fcf_yield_status': item.fcf_yield_status,
                'ev_to_ebitda_status': item.ev_to_ebitda_status,
                'per_rank': item.per_rank,
                'pbr_rank': item.pbr_rank,
                'dividend_yield_rank': item.dividend_yield_rank,
                'fcf_yield_rank': item.fcf_yield_rank,
                'ev_to_ebitda_rank': item.ev_to_ebitda_rank,
                'per_percentile': _round_float(item.per_percentile, 6),
                'pbr_percentile': _round_float(item.pbr_percentile, 6),
                'dividend_yield_percentile': _round_float(item.dividend_yield_percentile, 6),
                'fcf_yield_percentile': _round_float(item.fcf_yield_percentile, 6),
                'ev_to_ebitda_percentile': _round_float(item.ev_to_ebitda_percentile, 6),
                'unified_value_score': _round_float(item.unified_value_score, 6),
                'unified_value_rank': item.unified_value_rank,
                'unified_value_percentile': _round_float(item.unified_value_percentile, 6),
                'components_used': item.components_used,
                'unified_value_status': item.unified_value_status,
                'factor_payload': item.factor_payload,
                'captured_at': item.captured_at.isoformat() if item.captured_at else None,
            }
            for item, symbol, name_ko, market in rows
        ]


def upsert_daily_quality_factor_result(result: dict) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        symbol = _get_symbol(session, result['symbol'])
        if symbol is None:
            symbol = Symbol(
                symbol=result['symbol'],
                market=result.get('market', 'KRX'),
                name_ko=result.get('name_ko') or result['symbol'],
                instrument_type='equity',
                source=result.get('source', 'quality_v1'),
                is_active=True,
                last_refreshed_at=refreshed_at,
            )
            session.add(symbol)
            session.flush()

        values = {
            'symbol_id': symbol.id,
            'market_date': _normalize_trade_date(result['market_date']),
            'source': result.get('source', 'quality_v1'),
            'roe': result.get('roe'),
            'roa': result.get('roa'),
            'gross_profit_to_assets': result.get('gross_profit_to_assets'),
            'operating_cash_flow_to_net_income': result.get('operating_cash_flow_to_net_income'),
            'debt_ratio': result.get('debt_ratio'),
            'accruals_ratio': result.get('accruals_ratio'),
            'roe_status': result.get('roe_status', 'missing_metric'),
            'roa_status': result.get('roa_status', 'missing_metric'),
            'gross_profit_to_assets_status': result.get('gross_profit_to_assets_status', 'missing_metric'),
            'operating_cash_flow_to_net_income_status': result.get(
                'operating_cash_flow_to_net_income_status',
                'missing_metric',
            ),
            'debt_ratio_status': result.get('debt_ratio_status', 'missing_metric'),
            'accruals_ratio_status': result.get('accruals_ratio_status', 'missing_metric'),
            'roe_rank': result.get('roe_rank'),
            'roa_rank': result.get('roa_rank'),
            'gross_profit_to_assets_rank': result.get('gross_profit_to_assets_rank'),
            'operating_cash_flow_to_net_income_rank': result.get('operating_cash_flow_to_net_income_rank'),
            'debt_ratio_rank': result.get('debt_ratio_rank'),
            'accruals_ratio_rank': result.get('accruals_ratio_rank'),
            'roe_percentile': result.get('roe_percentile'),
            'roa_percentile': result.get('roa_percentile'),
            'gross_profit_to_assets_percentile': result.get('gross_profit_to_assets_percentile'),
            'operating_cash_flow_to_net_income_percentile': result.get(
                'operating_cash_flow_to_net_income_percentile'
            ),
            'debt_ratio_percentile': result.get('debt_ratio_percentile'),
            'accruals_ratio_percentile': result.get('accruals_ratio_percentile'),
            'quality_score': result.get('quality_score'),
            'quality_rank': result.get('quality_rank'),
            'quality_percentile': result.get('quality_percentile'),
            'components_possible': int(result.get('components_possible') or 0),
            'components_used': int(result.get('components_used') or 0),
            'is_quality_score_complete': bool(result.get('is_quality_score_complete')),
            'quality_status': result.get('quality_status', 'insufficient_components'),
            'factor_payload': result['factor_payload'],
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        statement = pg_insert(DailyQualityFactorResult).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_quality_factor_results_symbol_market_date',
                set_={
                    'source': statement.excluded.source,
                    'roe': statement.excluded.roe,
                    'roa': statement.excluded.roa,
                    'gross_profit_to_assets': statement.excluded.gross_profit_to_assets,
                    'operating_cash_flow_to_net_income': statement.excluded.operating_cash_flow_to_net_income,
                    'debt_ratio': statement.excluded.debt_ratio,
                    'accruals_ratio': statement.excluded.accruals_ratio,
                    'roe_status': statement.excluded.roe_status,
                    'roa_status': statement.excluded.roa_status,
                    'gross_profit_to_assets_status': statement.excluded.gross_profit_to_assets_status,
                    'operating_cash_flow_to_net_income_status': statement.excluded.operating_cash_flow_to_net_income_status,
                    'debt_ratio_status': statement.excluded.debt_ratio_status,
                    'accruals_ratio_status': statement.excluded.accruals_ratio_status,
                    'roe_rank': statement.excluded.roe_rank,
                    'roa_rank': statement.excluded.roa_rank,
                    'gross_profit_to_assets_rank': statement.excluded.gross_profit_to_assets_rank,
                    'operating_cash_flow_to_net_income_rank': statement.excluded.operating_cash_flow_to_net_income_rank,
                    'debt_ratio_rank': statement.excluded.debt_ratio_rank,
                    'accruals_ratio_rank': statement.excluded.accruals_ratio_rank,
                    'roe_percentile': statement.excluded.roe_percentile,
                    'roa_percentile': statement.excluded.roa_percentile,
                    'gross_profit_to_assets_percentile': statement.excluded.gross_profit_to_assets_percentile,
                    'operating_cash_flow_to_net_income_percentile': statement.excluded.operating_cash_flow_to_net_income_percentile,
                    'debt_ratio_percentile': statement.excluded.debt_ratio_percentile,
                    'accruals_ratio_percentile': statement.excluded.accruals_ratio_percentile,
                    'quality_score': statement.excluded.quality_score,
                    'quality_rank': statement.excluded.quality_rank,
                    'quality_percentile': statement.excluded.quality_percentile,
                    'components_possible': statement.excluded.components_possible,
                    'components_used': statement.excluded.components_used,
                    'is_quality_score_complete': statement.excluded.is_quality_score_complete,
                    'quality_status': statement.excluded.quality_status,
                    'factor_payload': statement.excluded.factor_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )


def load_daily_quality_factor_results(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    status: str | None = None,
    limit: int | None = None,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(DailyQualityFactorResult, Symbol.symbol, Symbol.name_ko, Symbol.market)
            .join(Symbol, Symbol.id == DailyQualityFactorResult.symbol_id)
            .where(DailyQualityFactorResult.market_date == _normalize_trade_date(market_date))
            .order_by(
                DailyQualityFactorResult.quality_rank.asc().nullslast(),
                DailyQualityFactorResult.quality_score.desc().nullslast(),
                DailyQualityFactorResult.is_quality_score_complete.desc(),
                DailyQualityFactorResult.components_used.desc(),
                Symbol.symbol.asc(),
            )
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))
        if status is not None:
            stmt = stmt.where(DailyQualityFactorResult.quality_status == status)

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'name_ko': name_ko,
                'market': market,
                'market_date': item.market_date.isoformat(),
                'source': item.source,
                'feature_version': item.source,
                'roe': _round_float(item.roe, 6),
                'roa': _round_float(item.roa, 6),
                'gross_profit_to_assets': _round_float(item.gross_profit_to_assets, 6),
                'operating_cash_flow_to_net_income': _round_float(item.operating_cash_flow_to_net_income, 6),
                'debt_ratio': _round_float(item.debt_ratio, 6),
                'accruals_ratio': _round_float(item.accruals_ratio, 6),
                'roe_status': item.roe_status,
                'roa_status': item.roa_status,
                'gross_profit_to_assets_status': item.gross_profit_to_assets_status,
                'operating_cash_flow_to_net_income_status': item.operating_cash_flow_to_net_income_status,
                'debt_ratio_status': item.debt_ratio_status,
                'accruals_ratio_status': item.accruals_ratio_status,
                'roe_rank': item.roe_rank,
                'roa_rank': item.roa_rank,
                'gross_profit_to_assets_rank': item.gross_profit_to_assets_rank,
                'operating_cash_flow_to_net_income_rank': item.operating_cash_flow_to_net_income_rank,
                'debt_ratio_rank': item.debt_ratio_rank,
                'accruals_ratio_rank': item.accruals_ratio_rank,
                'roe_percentile': _round_float(item.roe_percentile, 6),
                'roa_percentile': _round_float(item.roa_percentile, 6),
                'gross_profit_to_assets_percentile': _round_float(item.gross_profit_to_assets_percentile, 6),
                'operating_cash_flow_to_net_income_percentile': _round_float(
                    item.operating_cash_flow_to_net_income_percentile,
                    6,
                ),
                'debt_ratio_percentile': _round_float(item.debt_ratio_percentile, 6),
                'accruals_ratio_percentile': _round_float(item.accruals_ratio_percentile, 6),
                'quality_score': _round_float(item.quality_score, 6),
                'quality_rank': item.quality_rank,
                'quality_percentile': _round_float(item.quality_percentile, 6),
                'components_possible': item.components_possible,
                'components_used': item.components_used,
                'is_quality_score_complete': item.is_quality_score_complete,
                'quality_status': item.quality_status,
                'factor_payload': item.factor_payload,
                'captured_at': item.captured_at.isoformat() if item.captured_at else None,
            }
            for item, symbol, name_ko, market in rows
        ]


def upsert_daily_composite_factor_result(result: dict) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        symbol = _get_symbol(session, result['symbol'])
        if symbol is None:
            symbol = Symbol(
                symbol=result['symbol'],
                market=result.get('market', 'KRX'),
                name_ko=result.get('name_ko') or result['symbol'],
                instrument_type='equity',
                source=result.get('source', 'composite_v1'),
                is_active=True,
                last_refreshed_at=refreshed_at,
            )
            session.add(symbol)
            session.flush()

        values = {
            'symbol_id': symbol.id,
            'market_date': _normalize_trade_date(result['market_date']),
            'source': result.get('source', 'composite_v1'),
            'momentum_input': result.get('momentum_input'),
            'value_input': result.get('value_input'),
            'advanced_value_input': result.get('advanced_value_input'),
            'low_risk_input': result.get('low_risk_input'),
            'low_beta_input': result.get('low_beta_input'),
            'momentum_contribution': result.get('momentum_contribution'),
            'value_contribution': result.get('value_contribution'),
            'advanced_value_contribution': result.get('advanced_value_contribution'),
            'low_risk_contribution': result.get('low_risk_contribution'),
            'low_beta_contribution': result.get('low_beta_contribution'),
            'valid_factor_count': int(result.get('valid_factor_count') or 0),
            'available_base_weight': result.get('available_base_weight') or 0.0,
            'has_required_inputs': bool(result.get('has_required_inputs')),
            'is_hard_excluded': bool(result.get('is_hard_excluded')),
            'composite_score': result.get('composite_score'),
            'composite_rank': result.get('composite_rank'),
            'composite_percentile': result.get('composite_percentile'),
            'composite_classification': result.get('composite_classification', 'insufficient_inputs'),
            'is_composite_eligible': bool(result.get('is_composite_eligible')),
            'factor_payload': result['factor_payload'],
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        statement = pg_insert(DailyCompositeFactorResult).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_composite_factor_results_symbol_market_date',
                set_={
                    'source': statement.excluded.source,
                    'momentum_input': statement.excluded.momentum_input,
                    'value_input': statement.excluded.value_input,
                    'advanced_value_input': statement.excluded.advanced_value_input,
                    'low_risk_input': statement.excluded.low_risk_input,
                    'low_beta_input': statement.excluded.low_beta_input,
                    'momentum_contribution': statement.excluded.momentum_contribution,
                    'value_contribution': statement.excluded.value_contribution,
                    'advanced_value_contribution': statement.excluded.advanced_value_contribution,
                    'low_risk_contribution': statement.excluded.low_risk_contribution,
                    'low_beta_contribution': statement.excluded.low_beta_contribution,
                    'valid_factor_count': statement.excluded.valid_factor_count,
                    'available_base_weight': statement.excluded.available_base_weight,
                    'has_required_inputs': statement.excluded.has_required_inputs,
                    'is_hard_excluded': statement.excluded.is_hard_excluded,
                    'composite_score': statement.excluded.composite_score,
                    'composite_rank': statement.excluded.composite_rank,
                    'composite_percentile': statement.excluded.composite_percentile,
                    'composite_classification': statement.excluded.composite_classification,
                    'is_composite_eligible': statement.excluded.is_composite_eligible,
                    'factor_payload': statement.excluded.factor_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )


def load_daily_composite_factor_results(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    limit: int | None = None,
) -> list[dict]:
    classification_order = case(
        (DailyCompositeFactorResult.composite_classification == 'eligible', 0),
        (DailyCompositeFactorResult.composite_classification == 'watchlist', 1),
        (DailyCompositeFactorResult.composite_classification == 'ineligible', 2),
        (DailyCompositeFactorResult.composite_classification == 'hard_excluded', 3),
        else_=4,
    )
    with session_scope() as session:
        stmt = (
            select(DailyCompositeFactorResult, Symbol.symbol, Symbol.name_ko, Symbol.market)
            .join(Symbol, Symbol.id == DailyCompositeFactorResult.symbol_id)
            .where(DailyCompositeFactorResult.market_date == _normalize_trade_date(market_date))
            .order_by(
                classification_order.asc(),
                DailyCompositeFactorResult.composite_rank.asc().nullslast(),
                Symbol.symbol.asc(),
            )
        )
        if limit is not None:
            stmt = stmt.limit(limit)
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))

        rows = session.execute(stmt).all()
        items: list[dict] = []
        for item, symbol, name_ko, market in rows:
            payload = item.factor_payload or {}
            weights = payload.get('weights') if isinstance(payload, dict) else None
            gates = payload.get('gates') if isinstance(payload, dict) else None
            inputs = {
                'momentum_percentile': _round_float(item.momentum_input, 6),
                'value_score_v1': _round_float(item.value_input, 6),
                'advanced_value_score': _round_float(item.advanced_value_input, 6),
                'low_risk_score': _round_float(item.low_risk_input, 6),
                'low_beta_score': _round_float(item.low_beta_input, 6),
            }
            contributions = {
                'momentum': _round_float(item.momentum_contribution, 6),
                'value_v1': _round_float(item.value_contribution, 6),
                'advanced_value': _round_float(item.advanced_value_contribution, 6),
                'low_risk': _round_float(item.low_risk_contribution, 6),
                'beta': _round_float(item.low_beta_contribution, 6),
            }
            items.append(
                {
                    'symbol': symbol,
                    'name_ko': name_ko,
                    'market': market,
                    'market_date': item.market_date.isoformat(),
                    'source': item.source,
                    'feature_version': item.source,
                    'momentum_input': inputs['momentum_percentile'],
                    'value_input': inputs['value_score_v1'],
                    'advanced_value_input': inputs['advanced_value_score'],
                    'low_risk_input': inputs['low_risk_score'],
                    'low_beta_input': inputs['low_beta_score'],
                    'momentum_contribution': contributions['momentum'],
                    'value_contribution': contributions['value_v1'],
                    'advanced_value_contribution': contributions['advanced_value'],
                    'low_risk_contribution': contributions['low_risk'],
                    'low_beta_contribution': contributions['beta'],
                    'inputs': inputs,
                    'weights': weights,
                    'contributions': contributions,
                    'gates': gates,
                    'valid_factor_count': item.valid_factor_count,
                    'available_base_weight': _round_float(item.available_base_weight, 6),
                    'has_required_inputs': item.has_required_inputs,
                    'is_hard_excluded': item.is_hard_excluded,
                    'composite_score': _round_float(item.composite_score, 6),
                    'composite_rank': item.composite_rank,
                    'composite_percentile': _round_float(item.composite_percentile, 6),
                    'composite_classification': item.composite_classification,
                    'is_composite_eligible': item.is_composite_eligible,
                    'factor_payload': item.factor_payload,
                    'captured_at': item.captured_at.isoformat() if item.captured_at else None,
                }
            )
        return items


def load_daily_signal_feature_context_rows(
    *,
    market_date: str | date,
    symbols: Sequence[str] | None = None,
) -> list[dict]:
    normalized_market_date = _normalize_trade_date(market_date)
    with session_scope() as session:
        statement = (
            select(DailySignalFeature, Symbol)
            .join(Symbol, Symbol.id == DailySignalFeature.symbol_id)
            .join(
                DailyPriceBar,
                and_(
                    DailyPriceBar.symbol_id == DailySignalFeature.symbol_id,
                    DailyPriceBar.trade_date == DailySignalFeature.market_date,
                ),
            )
            .where(DailySignalFeature.market_date == normalized_market_date)
            .order_by(
                *daily_signal_feature_order_by(),
                Symbol.symbol.asc(),
            )
        )
        if symbols is not None:
            normalized_symbols = sorted(
                {
                    _normalize_symbol_code(str(symbol))
                    for symbol in symbols
                }
            )
            if not normalized_symbols:
                return []
            statement = statement.where(
                Symbol.symbol.in_(normalized_symbols)
            )
        rows = session.execute(statement).all()

        return [
            {
                'symbol': symbol.symbol,
                'name_ko': symbol.name_ko,
                'market': symbol.market,
                **sanitize_daily_signal_feature_metrics(
                    signal_count=feature.signal_count,
                    volume_power_rank=feature.volume_power_rank,
                    volume_power=feature.volume_power,
                    overtime_volume_rank=feature.overtime_volume_rank,
                    overtime_volume=feature.overtime_volume,
                    overtime_fluctuation_rank=feature.overtime_fluctuation_rank,
                ),
                'overtime_fluctuation_rate': _decimal_to_float(feature.overtime_fluctuation_rate),
                'feature_payload': payload,
                'row_kind': (payload.get('row_provenance') or {}).get('row_kind'),
                'provenance': payload.get('row_provenance'),
            }
            for feature, symbol in rows
            for payload in [
                sanitize_daily_signal_feature_payload(
                    feature.feature_payload
                )
            ]
        ]


def load_daily_signal_features(
    *,
    market_date: str | date,
    symbols: list[str] | None = None,
    limit: int | None = 100,
) -> list[dict]:
    with session_scope() as session:
        stmt = (
            select(DailySignalFeature, Symbol.symbol, Symbol.name_ko, Symbol.market)
            .join(Symbol, Symbol.id == DailySignalFeature.symbol_id)
            .join(
                DailyPriceBar,
                and_(
                    DailyPriceBar.symbol_id == DailySignalFeature.symbol_id,
                    DailyPriceBar.trade_date == DailySignalFeature.market_date,
                ),
            )
            .where(DailySignalFeature.market_date == _normalize_trade_date(market_date))
            .order_by(*daily_signal_feature_order_by(), Symbol.symbol.asc())
            .limit(limit)
        )
        if symbols:
            stmt = stmt.where(Symbol.symbol.in_(symbols))

        rows = session.execute(stmt).all()
        return [
            {
                'symbol': symbol,
                'name_ko': name_ko,
                'market': market,
                'market_date': feature.market_date.isoformat(),
                'source': feature.source,
                **sanitize_daily_signal_feature_metrics(
                    signal_count=feature.signal_count,
                    volume_power_rank=feature.volume_power_rank,
                    volume_power=feature.volume_power,
                    overtime_volume_rank=feature.overtime_volume_rank,
                    overtime_volume=feature.overtime_volume,
                    overtime_fluctuation_rank=feature.overtime_fluctuation_rank,
                ),
                'overtime_fluctuation_rate': _decimal_to_float(feature.overtime_fluctuation_rate),
                'feature_payload': payload,
                'row_kind': (payload.get('row_provenance') or {}).get('row_kind'),
                'provenance': payload.get('row_provenance'),
                'freshness': payload.get('freshness'),
                'fallback_features': payload.get('fallback_features'),
                'captured_at': feature.captured_at.isoformat() if feature.captured_at else None,
            }
            for feature, symbol, name_ko, market in rows
            for payload in [
                sanitize_daily_signal_feature_payload(
                    feature.feature_payload
                )
            ]
        ]


def load_raw_daily_signal_features_for_repair(
    *,
    market_date: str | date,
    symbols: Sequence[str],
) -> list[dict]:
    """Load stored signal rows without consumer-facing sanitization.

    Historical exact repair must preserve the original provider columns and
    payload even when current readers reject that evidence for strategy use.
    The caller must provide the exact authority scope.  That keeps this raw
    path aligned with repair proof queries without broadening ordinary reads.
    """

    normalized_market_date = _normalize_trade_date(market_date)
    normalized_symbols = sorted(
        {_normalize_symbol_code(str(symbol)) for symbol in symbols}
    )
    if not normalized_symbols:
        return []
    with session_scope() as session:
        statement = (
            select(
                DailySignalFeature,
                Symbol.symbol,
                Symbol.name_ko,
                Symbol.market,
            )
            .join(Symbol, Symbol.id == DailySignalFeature.symbol_id)
            .where(
                DailySignalFeature.market_date == normalized_market_date,
                Symbol.symbol.in_(normalized_symbols),
            )
            .order_by(Symbol.symbol.asc())
        )
        rows = session.execute(statement).all()
        return [
            {
                'symbol': symbol,
                'name_ko': name_ko,
                'market': market,
                'market_date': feature.market_date.isoformat(),
                'source': feature.source,
                'signal_count': feature.signal_count,
                'volume_power_rank': feature.volume_power_rank,
                'volume_power': feature.volume_power,
                'overtime_volume_rank': feature.overtime_volume_rank,
                'overtime_volume': feature.overtime_volume,
                'overtime_fluctuation_rank': (
                    feature.overtime_fluctuation_rank
                ),
                'overtime_fluctuation_rate': (
                    feature.overtime_fluctuation_rate
                ),
                'feature_payload': deepcopy(feature.feature_payload or {}),
            }
            for feature, symbol, name_ko, market in rows
        ]


def upsert_daily_market_participation_context(
    *,
    market_date: str | date,
    context_payload: dict,
    market: str = 'KRX',
    source: str = 'kis_ranking',
) -> None:
    refreshed_at = _utcnow()
    with session_scope() as session:
        values = {
            'market': market,
            'market_date': _normalize_trade_date(market_date),
            'source': source,
            'context_payload': context_payload,
            'captured_at': refreshed_at,
            'updated_at': refreshed_at,
        }
        statement = pg_insert(DailyMarketParticipationContext).values(values)
        session.execute(
            statement.on_conflict_do_update(
                constraint='uq_daily_market_participation_contexts_market_market_date',
                set_={
                    'source': statement.excluded.source,
                    'context_payload': statement.excluded.context_payload,
                    'captured_at': statement.excluded.captured_at,
                    'updated_at': refreshed_at,
                },
            )
        )


def load_daily_market_participation_context(
    *,
    market_date: str | date,
    market: str = 'KRX',
) -> dict | None:
    normalized_market_date = _normalize_trade_date(market_date)
    with session_scope() as session:
        row = session.execute(
            select(DailyMarketParticipationContext)
            .where(DailyMarketParticipationContext.market == market)
            .where(DailyMarketParticipationContext.market_date == normalized_market_date)
        ).scalar_one_or_none()
        if row is None:
            return None
        return {
            'market': row.market,
            'market_date': row.market_date.isoformat(),
            'source': row.source,
            'context_payload': row.context_payload,
            'captured_at': row.captured_at.isoformat() if row.captured_at else None,
        }


def load_daily_market_participation_context_history(
    *,
    market_date: str | date,
    market: str = 'KRX',
    history_days: int,
) -> list[dict]:
    if history_days <= 0:
        return []

    normalized_market_date = _normalize_trade_date(market_date)
    with session_scope() as session:
        rows = session.execute(
            select(DailyMarketParticipationContext)
            .where(DailyMarketParticipationContext.market == market)
            .where(DailyMarketParticipationContext.market_date <= normalized_market_date)
            .order_by(DailyMarketParticipationContext.market_date.desc())
            .limit(history_days)
        ).scalars().all()

    return [
        {
            'market': row.market,
            'market_date': row.market_date.isoformat(),
            'source': row.source,
            'context_payload': row.context_payload,
            'captured_at': row.captured_at.isoformat() if row.captured_at else None,
        }
        for row in reversed(rows)
    ]


def upsert_daily_pykrx_enrichment_rows(
    *,
    rows: list[dict[str, Any]],
    replace_scopes: Sequence[dict[str, Any]] | None = None,
    daily_price_bar_lock_owned: bool = False,
) -> int:
    valuation_price_bar_dates = tuple(
        sorted(
            {
                _normalize_trade_date(raw['market_date'])
                for raw in (*rows, *(replace_scopes or ()))
                if str(raw.get('category') or '').strip().lower()
                == 'valuation_snapshot'
            }
        )
    )
    for valuation_date in valuation_price_bar_dates:
        validate_finalized_krx_write_date(
            valuation_date,
            operation='PyKRX valuation price-bar mirror',
        )
    if valuation_price_bar_dates and not daily_price_bar_lock_owned:
        with advisory_eod_collection_locks(
            market='KRX',
            trade_dates=valuation_price_bar_dates,
            source='daily_price_bars',
        ) as (locks_acquired, blocked_trade_date):
            if not locks_acquired:
                raise RuntimeError(
                    'daily price-bar writer lock is already held for '
                    f'{blocked_trade_date}'
                )
            return upsert_daily_pykrx_enrichment_rows(
                rows=rows,
                replace_scopes=replace_scopes,
                daily_price_bar_lock_owned=True,
            )

    normalized_replace_scopes: list[dict[str, Any]] = []
    for raw_scope in replace_scopes or []:
        market = str(raw_scope.get('market') or '').strip().upper()
        category = str(raw_scope.get('category') or '').strip()
        source = str(raw_scope.get('source') or '').strip()
        if not market or not category or not source or not raw_scope.get('market_date'):
            raise ValueError(
                'market_date, market, category, and source are required for replacement scopes'
            )
        normalized_replace_scopes.append(
            {
                'market_date': _normalize_trade_date(raw_scope['market_date']),
                'market': market,
                'category': category,
                'source': source,
            }
        )

    if not rows and not normalized_replace_scopes:
        return 0

    def _chunks(items: list[dict[str, Any]], size: int = 25) -> list[list[dict[str, Any]]]:
        return [items[index:index + size] for index in range(0, len(items), size)]

    refreshed_at = _utcnow()
    symbol_inputs: dict[str, dict[str, Any]] = {}
    row_symbols: set[str] = set()
    for raw in rows:
        symbol = raw.get('symbol')
        if symbol is None:
            continue
        normalized_symbol = str(symbol).strip().upper().zfill(6) if str(symbol).strip().isdigit() else str(symbol).strip().upper()
        if not normalized_symbol:
            continue
        row_symbols.add(normalized_symbol)
        if raw.get('skip_symbol_upsert'):
            continue
        symbol_inputs[normalized_symbol] = {
            'symbol': normalized_symbol,
            'market': str(raw.get('market') or 'KRX').strip().upper(),
            'name_ko': str(raw.get('name_ko') or normalized_symbol).strip() or normalized_symbol,
            'standard_code': raw.get('standard_code'),
            'instrument_type': str(raw.get('instrument_type') or 'equity').strip() or 'equity',
            'source': str(raw.get('symbol_source') or raw.get('source') or 'pykrx').strip() or 'pykrx',
            'is_active': True,
            'last_refreshed_at': refreshed_at,
        }

    with session_scope() as session:
        session.execute(text("SET LOCAL statement_timeout = '10min'"))
        symbol_id_by_symbol: dict[str, int] = {}
        if symbol_inputs:
            symbol_rows = list(symbol_inputs.values())
            for symbol_chunk in _chunks(symbol_rows):
                statement = pg_insert(Symbol).values(symbol_chunk)
                session.execute(
                    statement.on_conflict_do_update(
                        index_elements=[Symbol.symbol],
                        set_={
                            'standard_code': statement.excluded.standard_code,
                            'name_ko': statement.excluded.name_ko,
                            'market': statement.excluded.market,
                            'instrument_type': statement.excluded.instrument_type,
                            'source': statement.excluded.source,
                            'is_active': statement.excluded.is_active,
                            'last_refreshed_at': statement.excluded.last_refreshed_at,
                            'updated_at': refreshed_at,
                        },
                    )
                )
            symbol_id_by_symbol = {
                symbol: symbol_id
                for symbol, symbol_id in session.execute(
                    select(Symbol.symbol, Symbol.id).where(Symbol.symbol.in_(sorted(row_symbols)))
                ).all()
            }
        elif row_symbols:
            symbol_id_by_symbol = {
                symbol: symbol_id
                for symbol, symbol_id in session.execute(
                    select(Symbol.symbol, Symbol.id).where(Symbol.symbol.in_(sorted(row_symbols)))
                ).all()
            }

        for replace_scope in normalized_replace_scopes:
            session.execute(
                delete(DailyPykrxEnrichmentRow).where(
                    DailyPykrxEnrichmentRow.market_date == replace_scope['market_date'],
                    DailyPykrxEnrichmentRow.market == replace_scope['market'],
                    DailyPykrxEnrichmentRow.category == replace_scope['category'],
                    DailyPykrxEnrichmentRow.source == replace_scope['source'],
                )
            )

        values: list[dict[str, Any]] = []
        for raw in rows:
            normalized_scope_type = str(raw.get('scope_type') or '').strip().lower()
            normalized_scope_key = str(raw.get('scope_key') or '').strip()
            if not normalized_scope_type or not normalized_scope_key:
                raise ValueError('scope_type and scope_key are required for pykrx enrichment rows')
            symbol = raw.get('symbol')
            normalized_symbol = None
            if symbol is not None:
                symbol_text = str(symbol).strip().upper()
                normalized_symbol = symbol_text.zfill(6) if symbol_text.isdigit() else symbol_text
            values.append(
                {
                    'symbol_id': symbol_id_by_symbol.get(normalized_symbol) if normalized_symbol else None,
                    'market_date': _normalize_trade_date(raw['market_date']),
                    'market': str(raw.get('market') or 'KRX').strip().upper(),
                    'category': str(raw['category']).strip(),
                    'scope_type': normalized_scope_type,
                    'scope_key': normalized_scope_key,
                    'source': str(raw.get('source') or 'pykrx').strip() or 'pykrx',
                    'payload': dict(raw.get('payload') or {}),
                    'captured_at': refreshed_at,
                    'updated_at': refreshed_at,
                }
            )

        for value_chunk in _chunks(values):
            statement = pg_insert(DailyPykrxEnrichmentRow).values(value_chunk)
            session.execute(
                statement.on_conflict_do_update(
                    constraint='uq_daily_pykrx_enrichment_rows_scope',
                    set_={
                        'symbol_id': statement.excluded.symbol_id,
                        'market': statement.excluded.market,
                        'payload': statement.excluded.payload,
                        'captured_at': statement.excluded.captured_at,
                        'updated_at': refreshed_at,
                    },
                )
            )
        valuation_updates = [
            value
            for value in values
            if value['category'] == 'valuation_snapshot'
            and value['scope_type'] == 'symbol'
            and value.get('symbol_id') is not None
            and any(
                (value.get('payload') or {}).get(key) is not None
                for key in ('per', 'pbr', 'bps', 'eps', 'dividend_yield', 'dps')
            )
        ]
        valuation_metric_fields = ('per', 'pbr', 'bps', 'eps', 'dividend_yield', 'dps')
        for value in valuation_updates:
            payload = dict(value.get('payload') or {})
            update_values = {
                field: _as_decimal(payload[field])
                for field in valuation_metric_fields
                if payload.get(field) is not None
            }
            if not update_values:
                continue
            session.execute(
                update(DailyPriceBar)
                .where(
                    DailyPriceBar.symbol_id == value['symbol_id'],
                    DailyPriceBar.trade_date == value['market_date'],
                )
                .values(**update_values)
            )
    return len(values)


def load_daily_pykrx_enrichment_rows(
    *,
    market_date: str | date,
    categories: Sequence[str] | None = None,
    scope_types: Sequence[str] | None = None,
    markets: Sequence[str] | None = None,
    symbols: Sequence[str] | None = None,
    source: str | None = None,
    limit: int | None = 5000,
    statement_timeout_ms: int | None = None,
    order_results: bool = True,
    include_symbol_metadata: bool = True,
) -> list[dict[str, Any]]:
    normalized_market_date = _normalize_trade_date(market_date)
    normalized_symbols = [
        item.strip().upper().zfill(6) if item.strip().isdigit() else item.strip().upper()
        for item in (symbols or [])
        if str(item).strip()
    ]
    normalized_categories = [str(item).strip() for item in (categories or []) if str(item).strip()]
    normalized_scope_types = [str(item).strip().lower() for item in (scope_types or []) if str(item).strip()]
    normalized_markets = [str(item).strip().upper() for item in (markets or []) if str(item).strip()]

    session_options = (
        {'statement_timeout_ms': statement_timeout_ms}
        if statement_timeout_ms is not None
        else {}
    )
    with session_scope(**session_options) as session:
        if include_symbol_metadata:
            stmt = (
                select(
                    DailyPykrxEnrichmentRow,
                    Symbol.symbol,
                    Symbol.name_ko,
                    Symbol.standard_code,
                )
                .select_from(DailyPykrxEnrichmentRow)
                .outerjoin(Symbol, Symbol.id == DailyPykrxEnrichmentRow.symbol_id)
            )
        else:
            stmt = select(DailyPykrxEnrichmentRow).select_from(
                DailyPykrxEnrichmentRow
            )
        stmt = stmt.where(
            DailyPykrxEnrichmentRow.market_date == normalized_market_date
        )
        if order_results:
            stmt = stmt.order_by(
                DailyPykrxEnrichmentRow.category.asc(),
                DailyPykrxEnrichmentRow.market.asc(),
                DailyPykrxEnrichmentRow.scope_type.asc(),
                DailyPykrxEnrichmentRow.scope_key.asc(),
            )
        if normalized_categories:
            stmt = stmt.where(DailyPykrxEnrichmentRow.category.in_(normalized_categories))
        if normalized_scope_types:
            stmt = stmt.where(DailyPykrxEnrichmentRow.scope_type.in_(normalized_scope_types))
        if normalized_markets:
            stmt = stmt.where(DailyPykrxEnrichmentRow.market.in_(normalized_markets))
        if normalized_symbols:
            if include_symbol_metadata:
                stmt = stmt.where(Symbol.symbol.in_(normalized_symbols))
            else:
                stmt = stmt.where(
                    DailyPykrxEnrichmentRow.scope_type == 'symbol',
                    DailyPykrxEnrichmentRow.scope_key.in_(normalized_symbols),
                )
        if source:
            stmt = stmt.where(DailyPykrxEnrichmentRow.source == source)
        if limit:
            stmt = stmt.limit(limit)
        raw_rows = session.execute(stmt).all()
        rows = (
            raw_rows
            if include_symbol_metadata
            else [
                (
                    raw_row[0],
                    raw_row[0].scope_key
                    if raw_row[0].scope_type == 'symbol'
                    else None,
                    None,
                    None,
                )
                for raw_row in raw_rows
            ]
        )
        items: list[dict[str, Any]] = []
        for row, symbol, name_ko, standard_code in rows:
            items.append(
                {
                    'id': row.id,
                    'market_date': row.market_date.isoformat(),
                    'market': row.market,
                    'category': row.category,
                    'scope_type': row.scope_type,
                    'scope_key': row.scope_key,
                    'source': row.source,
                    'payload': row.payload,
                    'captured_at': row.captured_at.isoformat() if row.captured_at else None,
                    'symbol': symbol,
                    'name_ko': name_ko,
                    'standard_code': standard_code,
                }
            )
        return items
