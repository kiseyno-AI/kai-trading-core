"""Recover missing liquidity inputs from two stored observations, never from an estimate."""

import logging
from datetime import UTC, date, datetime

from sqlalchemy import Date, String, select, text
from sqlalchemy.exc import SQLAlchemyError

from app.market.daily_bar import daily_bar_integer, verified_daily_turnover
from app.market.price_basis import _verified_quote
from app.market.session import KRX_EXCHANGE_CALENDAR as CALENDAR

WINDOW = 20
BASIS = 'pykrx_valuation_kis_j_v1'


def _load_pairs(keys):
    from app.db import SessionLocal
    from app.db_models import DailyMarketRiskSnapshot as Risk
    from app.db_models import DailyPykrxEnrichmentRow as Value
    from app.db_models import Symbol

    # Sparse, paired keys avoid loading every historical quote for each symbol.
    codes, days = zip(*keys)
    pairs = (
        text(
            'SELECT * FROM unnest(CAST(:codes AS text[]), CAST(:days AS date[])) AS pair(symbol, market_date)'
        )
        .bindparams(codes=list(codes), days=list(days))
        .columns(symbol=String, market_date=Date)
        .subquery()
    )
    stmt = (
        select(Symbol.symbol, Symbol.market, Risk, Value)
        .select_from(pairs)
        .join(Symbol, Symbol.symbol == pairs.c.symbol)
        .join(
            Risk,
            (Risk.symbol_id == Symbol.id) & (Risk.market_date == pairs.c.market_date),
        )
        .join(
            Value,
            (Value.symbol_id == Symbol.id) & (Value.market_date == pairs.c.market_date),
        )
        .where(
            Symbol.market.in_(('KOSPI', 'KOSDAQ')),
            Symbol.instrument_type == 'equity',
            Risk.market_code == 'J',
            Risk.source == 'kis_quote2_snapshot_v1',
            Risk.source_endpoint == 'inquire-price-2',
            Value.category == 'valuation_snapshot',
            Value.source == 'pykrx',
            Value.scope_type == 'symbol',
            Value.scope_key == Symbol.symbol,
            Value.market == Symbol.market,
        )
    )
    with SessionLocal() as db:
        db.execute(text('SET TRANSACTION READ ONLY'))
        db.execute(text("SET LOCAL statement_timeout = '5s'"))
        db.execute(text("SET LOCAL lock_timeout = '1s'"))
        return db.execute(stmt).all()


def _amount(symbol, market, bar, risk, valuation, cutoff):
    # KIS J may omit the trading date. Require the independently dated valuation
    # quantity and amount, plus an exact match to the price bar on all five fields.
    day = valuation.market_date
    if (
        day != risk.market_date
        or bar['trade_date'] != day.isoformat()
        or not CALENDAR.is_session(day.isoformat())
        or not isinstance(valuation.payload, dict)
        or valuation.payload.get('market') != market
    ):
        return None
    close = CALENDAR.session_close(day.isoformat())
    deadline = min(CALENDAR.next_open(close), cutoff)
    timestamps = [datetime.fromisoformat(bar['captured_at'])]
    for row in (risk, valuation):
        timestamps.extend((row.captured_at, row.created_at, row.updated_at))
    if not all(close <= stamp < deadline for stamp in timestamps):
        return None
    raw = _verified_quote(risk, symbol, bar['close_price'], halted=False)
    if not raw or any(
        daily_bar_integer(raw.get(field)) != bar[key]
        for field, key in (
            ('stck_oprc', 'open_price'),
            ('stck_hgpr', 'high_price'),
            ('stck_lwpr', 'low_price'),
            ('acml_vol', 'volume'),
        )
    ):
        return None
    amount = verified_daily_turnover(
        low=bar['low_price'],
        high=bar['high_price'],
        volume=bar['volume'],
        source_volume=valuation.payload.get('volume'),
        amount=valuation.payload.get('trading_value'),
    )
    return amount if amount and amount == daily_bar_integer(raw.get('acml_tr_pbmn')) else None


def supplement_liquidity(histories: dict) -> None:
    """Replace only unavailable observations in the low-risk factor's local window."""
    cutoff = datetime.now(UTC)
    pending = {}
    for symbol, bars in histories.items():
        for i, bar in enumerate(bars[:WINDOW]):
            if (
                bar.get('source') == 'pykrx'
                and bar.get('turnover') in (None, 0)
                and (bar.get('volume') or 0) > 0
                and bar.get('captured_at')
            ):
                pending[symbol, date.fromisoformat(bar['trade_date'])] = i
    if not pending:
        return
    try:
        rows = _load_pairs(pending)
    except SQLAlchemyError:
        logging.getLogger(__name__).warning('Paired turnover unavailable for %d observations', len(pending))
        return
    for symbol, market, risk, valuation in rows:
        i = pending[symbol, risk.market_date]
        bar = histories[symbol][i]
        try:
            amount = _amount(symbol, market, bar, risk, valuation, cutoff)
        except (KeyError, TypeError, ValueError, OverflowError):
            continue
        if amount is not None:
            histories[symbol][i] = dict(bar, turnover=amount, turnover_basis=BASIS)
