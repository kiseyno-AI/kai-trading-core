"""Point-in-time KRX cross sections and session-exact gross return labels."""

from datetime import date, timedelta

import numpy as np
import pandas as pd

from app.market.session import (
    DEFAULT_KRX_CALENDAR_SCAN_DAYS,
    get_krx_exchange_calendar_day,
)
from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN

FEATURES = ('r5', 'r20', 'volume_ratio', 'atr_pct', 'momentum', 'value', 'advanced_value', 'low_risk', 'low_beta')
HORIZONS = (1, 3, 5)
_KEYS = ['day', 'symbol', 'market']
_INPUTS = ['composite', *FEATURES]
_COLUMNS = [*_KEYS, *_INPUTS, 'entry_day', *(f'{field}_{n}' for n in HORIZONS for field in ('exit', 'y', 'known'))]


def _calendar(start: date, through: date) -> list[date]:
    sessions = []
    future = 0
    for offset in range((through - start).days + DEFAULT_KRX_CALENDAR_SCAN_DAYS + 1):
        day = start + timedelta(days=offset)
        if get_krx_exchange_calendar_day(day).is_open:
            sessions.append(day)
            future += int(day > through)
            if future == max(HORIZONS):
                return sessions
    raise ValueError('Insufficient KRX calendar coverage')


def _verified_prices(bars: pd.DataFrame, session_index: dict[date, int]) -> pd.DataFrame:
    bars = bars.loc[
        bars.day.isin(session_index)
        & bars.market.isin(['KOSPI', 'KOSDAQ'])
        & bars.symbol.str.fullmatch(KRX_SHORT_CODE_PATTERN, na=False)
    ].copy()
    if bars.duplicated(['day', 'symbol']).any():
        raise ValueError('Ambiguous KRX symbol day')
    prices = ['open', 'high', 'low', 'close', 'volume']
    bars[prices] = bars[prices].astype(float)
    valid = (
        np.isfinite(bars[prices]).all(axis=1)
        & bars[prices].gt(0).all(axis=1)
        & (bars.low <= bars[['open', 'close']].min(axis=1))
        & (bars.high >= bars[['open', 'close']].max(axis=1))
    )
    bars = bars.loc[valid].sort_values(_KEYS)
    bars['known'] = bars.bar_known_open.map(session_index)
    scheduled_open = bars.day.map(session_index) + 1
    return bars.loc[bars.known.between(scheduled_open, len(session_index) - max(HORIZONS))].copy()


def realized_returns(panel: pd.DataFrame, *, market: str, sessions: list[date], through: date) -> pd.Series:
    """Revalue frozen selections independently of today's feature availability."""
    if not sessions or panel.empty or sessions[-1] > through:
        return pd.Series(dtype=float, index=pd.Index([], name='symbol'))
    calendar = _calendar(sessions[0], through)
    if calendar[: len(sessions)] != list(sessions):
        raise ValueError('Expected consecutive KRX sessions')
    rows = panel.loc[panel.market.eq(market) & panel.day.isin(sessions)]
    bars = _verified_prices(rows, {day: i for i, day in enumerate(calendar)})
    paths = bars.groupby('symbol').agg(entry=('open', 'first'), exit=('close', 'last'), days=('day', 'size'))
    complete = paths.loc[paths.days == len(sessions)]
    return 100 * (complete['exit'] / complete.entry - 1)


def numeric_outcomes(panel: pd.DataFrame, *, through: date) -> pd.DataFrame:
    """Retain forecasts without outcomes. A label is usable only on or after known_N."""
    if panel.empty:
        return pd.DataFrame(columns=_COLUMNS)
    bars = panel.loc[panel.day <= through]
    if bars.empty:
        return pd.DataFrame(columns=_COLUMNS)
    sessions = _calendar(bars.day.min(), through)
    session_index = {day: i for i, day in enumerate(sessions)}
    bars = _verified_prices(bars, session_index)
    scheduled_open = bars.day.map(session_index) + 1
    bars[_INPUTS] = bars[_INPUTS].astype(float)
    eligible = bars.available.eq(True) & bars.known.eq(scheduled_open) & np.isfinite(bars[_INPUTS]).all(axis=1)
    frame = bars.loc[eligible, [*_KEYS, *_INPUTS]].reset_index(drop=True)
    if frame.empty:
        return pd.DataFrame(columns=_COLUMNS)

    # Fit the cross section before joining any forward prices.
    ranks = frame.groupby(['day', 'market'])[list(FEATURES)].rank(pct=True)
    groups = ranks.groupby([frame.day, frame.market])
    std = groups.transform('std', ddof=0)
    frame[list(FEATURES)] = ((ranks - groups.transform('mean')) / std).where(std > 0, 0.0)

    # Walk scheduled sessions, never the next available quote. A gap invalidates
    # every longer horizon, including when its terminal price happens to exist.
    quotes = bars.set_index(_KEYS)[['open', 'close', 'known']]
    cal = np.array(sessions, dtype=object)
    indices = frame.day.map(session_index).to_numpy()
    frame['entry_day'] = cal[indices + 1]
    day_by_index = dict(enumerate(sessions))
    for n in range(1, max(HORIZONS) + 1):
        day = cal[indices + n]
        path = quotes.reindex(pd.MultiIndex.from_arrays([day, frame.symbol, frame.market]))
        seen = path.known.to_numpy()
        if n == 1:
            entry = path.open.to_numpy()
            known = seen
        else:
            known = np.maximum(known, seen)
        if n in HORIZONS:
            frame[f'exit_{n}'] = day
            frame[f'y_{n}'] = np.where(np.isnan(known), np.nan, 100 * (path.close.to_numpy() / entry - 1))
            frame[f'known_{n}'] = pd.Series(known).map(day_by_index)
    return frame[_COLUMNS]
