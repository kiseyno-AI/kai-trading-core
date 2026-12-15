"""Prove the 2026-07-23 manual recovery rotation without restating stored evidence."""

from datetime import date, datetime, timezone
import logging
import re

from sqlalchemy import and_, select, text
from sqlalchemy.orm import aliased

from app.market.clock import KST
from app.market.daily_bar import valid_daily_ohlcv
from app.market.session import KRX_EXCHANGE_CALENDAR

SESSION = date(2026, 7, 23)
SOURCE = 'pykrx_20260723_ohlc_kis_verified_v1'
_FIELDS = ('open_price', 'high_price', 'low_price', 'close_price', 'volume', 'turnover')


def _evidence(symbols: list[str]):
    from app.db import SessionLocal
    from app.db_models import DailyMarketRiskSnapshot as Risk, DailyPriceBar as Bar, Symbol

    prior = aliased(Bar)
    previous = KRX_EXCHANGE_CALENDAR.previous_session(SESSION.isoformat()).date()
    query = select(Symbol.symbol, Bar, Risk, prior).select_from(Symbol).join(
        Bar, and_(Bar.symbol_id == Symbol.id, Bar.trade_date == SESSION),
    ).outerjoin(
        Risk, and_(Risk.symbol_id == Symbol.id, Risk.market_date == SESSION),
    ).outerjoin(
        prior, and_(prior.symbol_id == Symbol.id, prior.trade_date == previous),
    ).where(Symbol.symbol.in_(symbols), Bar.source == 'pykrx').limit(len(symbols) + 1)
    with SessionLocal() as db:
        db.execute(text('SET TRANSACTION READ ONLY'))
        db.execute(text("SET LOCAL statement_timeout = '5s'"))
        db.execute(text("SET LOCAL lock_timeout = '1s'"))
        rows = db.execute(query).all()
    by_symbol = {symbol: (bar, risk, prev) for symbol, bar, risk, prev in rows}
    return by_symbol if len(rows) == len(by_symbol) else {}


def _project(symbol: str, row: dict, bar, risk, prior, cutoff: datetime) -> dict | None:
    if (datetime.fromisoformat(row['captured_at']) != bar.captured_at
            or any(type(row.get(k)) is not int or row[k] != getattr(bar, k) for k in _FIELDS)):
        return None
    if bar.eod_run_id != 394:
        # ON DELETE SET NULL can remove the run identity, never the price defect.
        return row if valid_daily_ohlcv(row) else None
    closed = KRX_EXCHANGE_CALENDAR.session_close(SESSION.isoformat())
    if (risk is None or not closed <= bar.captured_at < cutoff
            or not closed <= risk.captured_at < cutoff or risk.captured_at.astimezone(KST).date() != SESSION
            or not risk.created_at < cutoff or not risk.updated_at < cutoff):
        return None
    payload = risk.snapshot_payload
    if not (risk.source == payload['feature_version'] == 'kis_quote2_snapshot_v1'
            and risk.source_endpoint == payload['source_endpoint'] == 'inquire-price-2'
            and risk.market_code == payload['market_code'] == 'J'):
        return None
    raw = payload['raw']
    if (raw.get('stck_shrn_iscd', symbol) != symbol
            or raw.get('stck_bsop_date', '20260723') != '20260723'):
        return None
    # In this run the stored open, high, low, close are the observed high, low, close, open.
    high, low, close, opening, volume, turnover = (row[k] for k in _FIELDS)
    if (close <= 0 or raw['stck_hgpr'] != str(high) or raw['stck_lwpr'] != str(low)
            or raw['stck_prpr'] != str(close) or raw['stck_oprc'] != str(opening)):
        return None
    proof = {
        'bar_id': bar.id, 'ohlcv': [high, low, close, opening, volume, turnover],
        'bar_at': bar.captured_at.astimezone(timezone.utc).isoformat(), 'risk_id': risk.id,
        'risk_at': risk.captured_at.astimezone(timezone.utc).isoformat(),
        'risk_created_at': risk.created_at.astimezone(timezone.utc).isoformat(),
        'risk_updated_at': risk.updated_at.astimezone(timezone.utc).isoformat(),
        'halted': risk.is_trade_halted,
    }
    known = max(bar.captured_at, risk.captured_at, risk.created_at, risk.updated_at)
    if risk.is_trade_halted is True:
        if (raw['trht_yn'] != 'Y' or raw['stck_prdy_clpr'] != str(close)
                or raw['acml_vol'] != '0' or raw['acml_tr_pbmn'] != '0'
                or (high, low, opening, volume, turnover) != (0, 0, 0, 0, 0)
                or prior is None or prior.close_price != close or prior.captured_at >= cutoff):
            return None
        proof.update(previous_id=prior.id, previous_source=prior.source,
                     previous_at=prior.captured_at.astimezone(timezone.utc).isoformat())
        known = max(known, prior.captured_at)
    elif (risk.is_trade_halted is not False or raw['trht_yn'] != 'N' or volume <= 0 or turnover <= 0
          or not all(re.fullmatch('[1-9][0-9]*', raw[k]) for k in ('acml_vol', 'acml_tr_pbmn'))
          or not 0 < low <= min(close, opening) <= max(close, opening) <= high):
        return None
    # Recovery estimated cash turnover from the displaced close. A post-close
    # total with a different volume can contain trades outside this bar.
    amount = int(raw['acml_tr_pbmn'])
    verified_amount = (amount if raw['acml_vol'] == str(volume)
                       and low * volume <= amount <= high * volume else None)
    return dict(row, open_price=opening, high_price=high, low_price=low,
                close_price=close, turnover=verified_amount, source=SOURCE, close_proof=proof,
                captured_at=known.astimezone(timezone.utc).isoformat())


def project_closes(histories: dict, market_date: date, cutoff: datetime, symbols: list[str]) -> None:
    """Replace only the local loader's rows. A proof failure invalidates the affected symbol."""
    if market_date > SESSION:
        _project_windows(histories, cutoff, symbols, forecast=True)


def project_derived_history(histories: dict, market_date: date) -> None:
    """Adjust newest-first indicator inputs only with evidence known by the next open."""
    if market_date < SESSION:
        return
    cutoff = KRX_EXCHANGE_CALENDAR.next_open(KRX_EXCHANGE_CALENDAR.session_close(SESSION.isoformat()))
    _project_windows(histories, min(datetime.now(timezone.utc), cutoff.to_pydatetime()),
                     list(histories), forecast=False)


def _project_windows(histories: dict, cutoff: datetime, symbols: list[str], *, forecast: bool) -> None:
    matches = [(symbol, i, row) for symbol in symbols for i, row in enumerate(histories.get(symbol, []))
               if isinstance(row, dict) and row.get('trade_date') == SESSION.isoformat()
               and row.get('source') == 'pykrx']
    if not matches:
        return
    try:
        evidence = _evidence(sorted({symbol for symbol, _, _ in matches}))
    except Exception:
        if not forecast:
            # Do not publish a new ranking from an outage-induced shortened universe.
            raise
        logging.getLogger(__name__).warning('Historical TimesFM close proof unavailable')
        evidence = {}
    for symbol, index, row in matches:
        try:
            bar, risk, prior = evidence[symbol]
            projected = _project(symbol, row, bar, risk, prior, cutoff)
        except (KeyError, TypeError, ValueError, AttributeError):
            projected = None
        if projected is not None:
            histories[symbol][index] = projected
        elif forecast:
            histories[symbol][index] = dict(row, close_price=None)
        else:
            # Retain shorter windows but never bridge a missing observation.
            del histories[symbol][index:]
