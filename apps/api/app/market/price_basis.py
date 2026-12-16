"""Keep price comparisons on a consistent basis when trading resumes."""

from datetime import date, datetime, timezone

from sqlalchemy import Date, String, select, text

from app.market.clock import KST
from app.market.session import KRX_EXCHANGE_CALENDAR


RESET_SOURCE = 'kis_resume_reference_v1'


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
