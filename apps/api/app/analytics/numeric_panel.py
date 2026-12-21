"""Point-in-time KRX panel for the offline numeric screen."""

from datetime import date

import pandas as pd
from sqlalchemy import and_, select
from sqlalchemy.orm import Session

from app.db_models import DailyCompositeFactorResult as Factor
from app.db_models import DailyPriceBar as Bar
from app.db_models import DailyTechnicalSnapshot as Tech
from app.db_models import Symbol
from app.market.daily_bar import valid_daily_ohlcv, verified_daily_turnover
from app.market.session import KRX_EXCHANGE_CALENDAR as CALENDAR
from app.market.symbol_codes import is_canonical_krx_short_code

_TECH = ('r5', 'r20', 'volume_ratio', 'atr_pct')
_FACTORS = ('momentum', 'value', 'advanced_value', 'low_risk', 'low_beta', 'composite')
_COLUMNS = (
    'day',
    'symbol',
    'market',
    'open',
    'high',
    'low',
    'close',
    'volume',
    'turnover',
    'available',
    'bar_known_open',
    *_TECH,
    *_FACTORS,
)


def _daily_query(day, close, opening, cutoff):
    def known(model):
        return and_(
            model.symbol_id == Bar.symbol_id,
            model.market_date == day,
            model.captured_at >= Bar.captured_at,
            model.captured_at < opening,
            model.created_at < opening,
            model.updated_at >= Bar.captured_at,
            model.updated_at < opening,
        )

    return (
        select(
            Symbol.symbol,
            Symbol.market,
            Bar.open_price,
            Bar.high_price,
            Bar.low_price,
            Bar.close_price,
            Bar.volume,
            Bar.turnover,
            Bar.captured_at,
            Tech.return_5d,
            Tech.return_20d,
            Tech.volume_ratio_20d,
            Tech.atr_pct_14,
            Factor.momentum_input,
            Factor.value_input,
            Factor.advanced_value_input,
            Factor.low_risk_input,
            Factor.low_beta_input,
            Factor.composite_score,
        )
        .select_from(Bar)
        .join(Symbol, Symbol.id == Bar.symbol_id)
        .outerjoin(
            Tech,
            and_(
                known(Tech),
                # Both EOD paths use the same snapshot builder. The bar source stays PyKRX.
                Tech.source.in_(('pykrx', 'stage_orchestrator')),
                Tech.close_price == Bar.close_price,
                Tech.volume == Bar.volume,
            ),
        )
        .outerjoin(
            Factor,
            and_(
                known(Factor),
                Factor.source == 'composite_v1',
                Factor.has_required_inputs.is_(True),
                Factor.is_hard_excluded.is_(False),
            ),
        )
        .where(
            Bar.trade_date == day,
            Bar.source == 'pykrx',
            Bar.volume > 0,
            Bar.captured_at >= close,
            Bar.captured_at < cutoff,
            Symbol.instrument_type == 'equity',
            Symbol.market.in_(('KOSPI', 'KOSDAQ')),
        )
        .order_by(Symbol.symbol)
    )


def load_numeric_panel(db: Session, *, through: date, sessions: int = 75) -> pd.DataFrame:
    """Read completed sessions through the last open day on or before the requested date.

    Use the current symbol master, including inactive listings. Each feature must
    have been available before the next session opened. Repaired bars may serve
    as outcomes only from their first known open, never as retroactive inputs.
    """
    if type(sessions) is not int or sessions < 1:
        raise ValueError('sessions must be a positive integer')
    last = CALENDAR.date_to_session(through.isoformat(), direction='previous')
    cutoff = CALENDAR.next_open(CALENDAR.session_close(last)).to_pydatetime()
    rows = []
    with db.no_autoflush:
        for session in CALENDAR.sessions_window(last, -sessions):
            day = session.date()
            close = CALENDAR.session_close(session).to_pydatetime()
            opening = CALENDAR.next_open(close).to_pydatetime()
            for row in db.execute(_daily_query(day, close, opening, cutoff)):
                if not is_canonical_krx_short_code(row.symbol) or not valid_daily_ohlcv(row._mapping):
                    continue
                turnover = verified_daily_turnover(
                    low=row.low_price,
                    high=row.high_price,
                    volume=row.volume,
                    source_volume=row.volume,
                    amount=row.turnover,
                )
                captured = pd.Timestamp(row.captured_at)
                if captured.tzinfo is None:  # SQLite strips UTC offsets.
                    captured = captured.tz_localize('UTC')
                available = captured < opening
                known = opening.date() if available else CALENDAR.next_open(captured).date()
                rows.append((day, *row[:7], turnover, available, known, *row[9:]))
    panel = pd.DataFrame.from_records(rows, columns=_COLUMNS, coerce_float=True)
    fields = [*_TECH, *_FACTORS]
    panel[fields] = panel[fields].astype(float)
    panel.loc[~panel.available, fields] = float('nan')
    for column in _FACTORS:
        panel[column] = panel[column].where(panel[column].between(0, 1))
    for column in ('r5', 'r20'):
        panel[column] = panel[column].where((panel[column] > -100) & (panel[column] < float('inf')))
    panel['volume_ratio'] = panel.volume_ratio.where(panel.volume_ratio.between(0, 20))
    panel['atr_pct'] = panel.atr_pct.where((panel.atr_pct >= 0) & (panel.atr_pct < float('inf')))
    return panel
