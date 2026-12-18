"""Keep price comparisons on a consistent basis across changes in reference price."""

import logging
from datetime import date, datetime, timezone

from sqlalchemy import Date, String, select, text
from sqlalchemy.exc import DBAPIError

from app.core.numbers import finite_float
from app.market.clock import KST
from app.market.session import KRX_EXCHANGE_CALENDAR


logger = logging.getLogger(__name__)

RESET_SOURCE = 'kis_resume_reference_v1'
SECTOR_RESET_SOURCE = 'pykrx_reference_break_v1'
# PyKRX reports percent changes to two decimals. Allow half a unit plus float rounding.
SECTOR_PERCENT_TOLERANCE = 0.00501


def _verified_quote(risk, symbol: str, close_price: int, *, halted: bool) -> dict | None:
    if risk is None or risk.is_trade_halted is not halted:
        return None
    snapshot = risk.snapshot_payload
    raw = snapshot.get('raw') if isinstance(snapshot, dict) else None
    day = risk.market_date.strftime('%Y%m%d')
    if (not isinstance(raw, dict) or snapshot.get('feature_version') != risk.source
            or snapshot.get('source_endpoint') != risk.source_endpoint or snapshot.get('market_code') != 'J'
            or raw.get('stck_shrn_iscd', symbol) != symbol or raw.get('stck_bsop_date', day) != day
            or raw.get('trht_yn') != ('Y' if halted else 'N') or raw.get('stck_prpr') != str(close_price)
            or risk.captured_at.astimezone(KST).date() < risk.market_date):
        return None
    close = KRX_EXCHANGE_CALENDAR.session_close(risk.market_date.isoformat())
    next_open = KRX_EXCHANGE_CALENDAR.next_open(close)
    # A late update cannot certify an intraday halt at the close.
    if halted and not close <= risk.captured_at < next_open:
        return None
    # Preserve the recorded-time rule for legacy resumption evidence.
    recorded = max(risk.captured_at, risk.created_at, risk.updated_at)
    return raw if close <= recorded < next_open else None


def trim_reference_resets(
    histories: dict, symbols: list[str], cutoff: datetime, *, guard_pending_resumptions: bool = False,
) -> None:
    """Keep the newest comparable segment. The input is newest first."""
    from app.db import SessionLocal
    from app.db_models import DailyMarketRiskSnapshot as Risk, Symbol

    candidates = {}
    for symbol in symbols:
        bars = histories.get(symbol) or []
        for i in range(1, len(bars)):
            prior = bars[i]
            if prior.get('volume') != 0 or prior.get('open_price') != 0:
                continue
            resumed = bars[i - 1]
            if (resumed.get('volume') or 0) > 0 and prior.get('close_price'):
                candidates[symbol, date.fromisoformat(resumed['trade_date'])] = i
    if not candidates:
        return

    # A tuple IN across two tables expands to an OR per pair. Join the pairs
    # as rows so PostgreSQL can use the (symbol_id, market_date) index.
    lookups = set(candidates)
    if guard_pending_resumptions:
        lookups.update(
            (symbol, date.fromisoformat(histories[symbol][i]['trade_date']))
            for (symbol, _), i in candidates.items()
        )
    codes, days = zip(*lookups)
    pairs = text(
        'SELECT * FROM unnest(CAST(:codes AS text[]), CAST(:days AS date[])) AS pair(symbol, market_date)'
    ).bindparams(codes=list(codes), days=list(days)).columns(symbol=String, market_date=Date).subquery()
    with SessionLocal() as db:
        db.execute(text('SET TRANSACTION READ ONLY'))
        db.execute(text("SET LOCAL statement_timeout = '5s'"))
        db.execute(text("SET LOCAL lock_timeout = '1s'"))
        rows = db.execute(select(Symbol.symbol, Risk).select_from(pairs).join(
            Symbol, Symbol.symbol == pairs.c.symbol,
        ).join(Risk, (Risk.symbol_id == Symbol.id) & (Risk.market_date == pairs.c.market_date)).where(
            Risk.source == 'kis_quote2_snapshot_v1', Risk.source_endpoint == 'inquire-price-2',
            Risk.market_code == 'J',
            Risk.captured_at < cutoff, Risk.updated_at < cutoff, Risk.created_at < cutoff,
        )).all()

    by_session = {(symbol, risk.market_date): risk for symbol, risk in rows}
    for (symbol, session), i in candidates.items():
        bars = histories[symbol]
        if i >= len(bars):
            continue
        prior, resumed = bars[i], bars[i - 1]
        risk = by_session.get((symbol, session))
        halt_risk = (
            by_session.get((symbol, date.fromisoformat(prior['trade_date'])))
            if guard_pending_resumptions else None
        )
        if risk is None and halt_risk is None:
            continue
        day = session.isoformat()
        if not KRX_EXCHANGE_CALENDAR.is_session(day):
            continue
        previous = KRX_EXCHANGE_CALENDAR.previous_session(day).date()
        if previous.isoformat() != prior['trade_date']:
            continue
        raw = _verified_quote(risk, symbol, resumed['close_price'], halted=False)
        base = raw.get('stck_sdpr') if raw and raw.get('stck_prdy_clpr') == str(prior['close_price']) else None
        if (risk is None or not isinstance(base, str) or not base.isdecimal()
                or len(base) > 16 or not int(base)):
            # Technical snapshots precede the KIS risk stage. A confirmed halt
            # needs a new reference before we compare across it. Do not invent
            # a reset proof or change the raw candle while the basis is unknown.
            if halt_risk is not None and prior.get('high_price') == prior.get('low_price') == 0:
                halt = _verified_quote(halt_risk, symbol, prior['close_price'], halted=True)
                if halt and halt.get('stck_oprc') == '0' and halt.get('acml_vol') == '0':
                    del bars[i:]
            continue
        if int(base) == prior['close_price']:
            continue
        known = max(
            risk.captured_at, risk.created_at, risk.updated_at, datetime.fromisoformat(resumed['captured_at']),
        )
        proof = dict(source=resumed['source'], captured_at=resumed['captured_at'], risk_id=risk.id,
                     prior_close=prior['close_price'], reference=int(base), updated_at=risk.updated_at.isoformat())
        bars[i - 1] = dict(resumed, source=RESET_SOURCE, close_proof=proof,
                           captured_at=known.astimezone(timezone.utc).isoformat())
        del bars[i:]


def _sector_close_in_session(day: date, captured: datetime, observed: datetime) -> bool:
    # Historical recomputation must not certify an edit made after the following open.
    close = KRX_EXCHANGE_CALENDAR.session_close(day.isoformat())
    return close <= captured and observed < KRX_EXCHANGE_CALENDAR.next_open(close)


def sector_reference_breaks(symbols: list[str], start: date, end: date, cutoff: datetime) -> dict:
    """Detect incomparable sessions before KIS risk collection, without repricing a candle."""
    from app.db import session_scope

    if not symbols or start >= end:
        return {}
    # Compare both sides within the same PyKRX series. Its close may differ
    # from the regular-session bar even when no corporate action occurred.
    query = text("""
        WITH observations AS (
            SELECT e.scope_key AS symbol, e.market_date, e.market, e.id, e.captured_at,
                   greatest(e.captured_at, e.created_at, e.updated_at) AS observed,
                   CASE WHEN json_typeof(e.payload->'close_price') = 'number'
                        THEN (e.payload->>'close_price')::numeric END AS price,
                   CASE WHEN json_typeof(e.payload->'change') = 'number'
                        THEN (e.payload->>'change')::numeric END AS delta,
                   e.payload->>'change_pct' AS pct
            FROM symbols s
            JOIN LATERAL (
                SELECT * FROM daily_pykrx_enrichment_rows e
                WHERE e.symbol_id = s.id AND e.category = 'sector_classification'
                  AND e.scope_type = 'symbol' AND e.source = 'pykrx' AND e.market IN ('KOSPI', 'KOSDAQ')
                  AND e.market_date BETWEEN :start AND :end
                  AND e.payload->>'market' = e.market
                  AND e.captured_at < :cutoff AND e.updated_at < :cutoff AND e.created_at < :cutoff
                -- Keep the symbol/date/category index scan separate from the redundant
                -- scope check. Flattening can scan two entire per-symbol histories.
                OFFSET 0
            ) e ON s.symbol = e.scope_key
            WHERE s.symbol = ANY(:symbols)
        ), pairs AS (
            SELECT *, price - delta AS reference, lag(price) OVER series AS prior,
                   lag(market_date) OVER series AS previous, lag(id) OVER series AS prior_id,
                   lag(observed) OVER series AS prior_observed, lag(captured_at) OVER series AS prior_capture
            FROM observations
            WINDOW series AS (PARTITION BY symbol, market ORDER BY market_date)
        )
        SELECT * FROM pairs WHERE prior > 0 AND price > 0 AND reference > 0 AND reference <> prior
    """)

    def fetch(batch):
        with session_scope(statement_timeout_ms=15000, lock_timeout_ms=750) as db:
            return db.execute(query, dict(symbols=batch, start=start, end=end, cutoff=cutoff)).all()

    try:
        rows = fetch(symbols)
    except DBAPIError as exc:
        # PostgreSQL uses 57014 for both timeout and explicit cancellation.
        # Only retry the known English server diagnostic. Other locales fail closed.
        diag = getattr(exc.orig, 'diag', None)
        if (len(symbols) < 2 or getattr(exc.orig, 'sqlstate', None) != '57014'
                or getattr(diag, 'message_primary', '') != 'canceling statement due to statement timeout'):
            raise
        # Window partitions never span symbols. Retry once in fresh transactions,
        # retaining the original observation cutoff and requiring every batch.
        size = (len(symbols) + 3) // 4
        logger.warning('Sector reference query timed out for %d symbols, retrying in batches of %d', len(symbols), size)
        rows = []
        for i in range(0, len(symbols), size):
            rows.extend(fetch(symbols[i:i + size]))
    breaks = {}
    invalid_percentages = 0
    for row in rows:
        if (not KRX_EXCHANGE_CALENDAR.is_session(row.market_date.isoformat())
                or KRX_EXCHANGE_CALENDAR.previous_session(row.market_date.isoformat()).date() != row.previous
                or not _sector_close_in_session(row.market_date, row.captured_at, row.observed)
                or not _sector_close_in_session(row.previous, row.prior_capture, row.prior_observed)
                or any(price != int(price) for price in (row.price, row.prior, row.reference))):
            continue
        pct = finite_float(row.pct)
        if pct is None or abs(pct - float(100 * row.delta / row.reference)) > SECTOR_PERCENT_TOLERANCE:
            invalid_percentages += 1
            continue
        breaks[row.symbol, row.market_date] = row
    if invalid_percentages:
        logger.warning('Ignored %d PyKRX sector reference candidates with invalid change_pct', invalid_percentages)
    return breaks


def trim_sector_breaks(histories: dict, symbols: list[str], cutoff: datetime) -> None:
    paired = {symbol: histories[symbol] for symbol in symbols if len(histories.get(symbol, [])) > 1}
    if not paired:
        return
    start = date.fromisoformat(min(bars[-1]['trade_date'] for bars in paired.values()))
    end = date.fromisoformat(max(bars[0]['trade_date'] for bars in paired.values()))
    for (symbol, day), row in sector_reference_breaks(list(paired), start, end, cutoff).items():
        bars = paired[symbol]
        for i, bar in enumerate(bars[:-1]):
            if bar['trade_date'] != day.isoformat() or bars[i + 1]['trade_date'] != row.previous.isoformat():
                continue
            if (bar.get('volume') or 0) <= 0 or (bars[i + 1].get('volume') or 0) <= 0:
                continue
            known = max(row.observed, row.prior_observed, datetime.fromisoformat(bar['captured_at']))
            proof = dict(source=bar['source'], captured_at=bar['captured_at'], sector_id=row.id,
                         prior_id=row.prior_id, prior_close=int(row.prior), reference=int(row.reference))
            bars[i] = dict(bar, source=SECTOR_RESET_SOURCE, close_proof=proof,
                           captured_at=known.astimezone(timezone.utc).isoformat())
            del bars[i + 1:]
            break
