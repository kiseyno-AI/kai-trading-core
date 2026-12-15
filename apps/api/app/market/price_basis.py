"""Prevent unadjusted returns across a confirmed post-halt reference reset."""

from datetime import date, datetime, timezone

from sqlalchemy import Date, String, select, text

from app.market.clock import KST
from app.market.session import KRX_EXCHANGE_CALENDAR


RESET_SOURCE = 'kis_resume_reference_v1'


def trim_reference_resets(histories: dict, symbols: list[str], cutoff: datetime) -> None:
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
    codes, days = zip(*candidates)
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
            Risk.market_code == 'J', Risk.is_trade_halted.is_(False),
            Risk.captured_at < cutoff, Risk.updated_at < cutoff, Risk.created_at < cutoff,
        )).all()

    for symbol, risk in rows:
        bars = histories[symbol]
        i = candidates[symbol, risk.market_date]
        if i >= len(bars):  # A newer reset already excluded this interval.
            continue
        prior, resumed = bars[i], bars[i - 1]
        day = risk.market_date.isoformat()
        snapshot = risk.snapshot_payload
        raw = snapshot.get('raw') if isinstance(snapshot, dict) else None
        if (not isinstance(raw, dict) or snapshot.get('feature_version') != risk.source
                or snapshot.get('source_endpoint') != risk.source_endpoint or snapshot.get('market_code') != 'J'
                or raw.get('stck_shrn_iscd', symbol) != symbol
                or raw.get('stck_bsop_date', risk.market_date.strftime('%Y%m%d')) != risk.market_date.strftime('%Y%m%d')
                or raw.get('trht_yn') != 'N' or raw.get('stck_prpr') != str(resumed['close_price'])
                or raw.get('stck_prdy_clpr') != str(prior['close_price'])
                or not KRX_EXCHANGE_CALENDAR.is_session(day)
                or KRX_EXCHANGE_CALENDAR.previous_session(day).date().isoformat() != prior['trade_date']
                or risk.captured_at.astimezone(KST).date() < risk.market_date):
            continue
        # Some legacy captures have a wall-clock offset or weekend refresh.
        # Only use a conflict to break the series when it was on record
        # after this close and before the next session. Never synthesize a price.
        close = KRX_EXCHANGE_CALENDAR.session_close(day)
        recorded = max(risk.captured_at, risk.created_at, risk.updated_at)
        if not close <= recorded < KRX_EXCHANGE_CALENDAR.next_open(close):
            continue
        base = raw.get('stck_sdpr')
        if not isinstance(base, str) or not base.isdecimal() or len(base) > 16 or int(base) in (0, prior['close_price']):
            continue
        known = max(recorded, datetime.fromisoformat(resumed['captured_at']))
        proof = dict(source=resumed['source'], captured_at=resumed['captured_at'], risk_id=risk.id,
                     prior_close=prior['close_price'], reference=int(base), updated_at=risk.updated_at.isoformat())
        bars[i - 1] = dict(resumed, source=RESET_SOURCE, close_proof=proof,
                           captured_at=known.astimezone(timezone.utc).isoformat())
        del bars[i:]
