"""Offline valuation snapshot plus a bounded, credential-free ETF/index read."""
from __future__ import annotations

import csv
import io
import json
import math
from collections import Counter
from datetime import date, datetime, time

import httpx
from sqlalchemy import select, text

from app.market.daily_bar import (
    KRX_AFTER_MARKET_START,
    daily_bar_integer,
    valid_daily_ohlcv,
    verified_cap_close,
)

from .access import KST, now
from .sessions import xkrx


def _one(rows):
    if len(rows) != 1:
        raise ValueError('expected a single matching quote')
    return rows[0]


def _quote(values):
    numbers = [float(str(v).replace(',', '')) for v in values]
    if not all(math.isfinite(v) for v in numbers):
        raise ValueError('invalid quote number')
    op, high, low, close, change, volume = numbers
    if not (0 < low <= min(op, close) <= max(op, close) <= high and volume > 0 and close > change):
        raise ValueError('invalid ETF quote')
    return op, close, change / (close - change)


def _public_quote(day, rows):
    row = _one([r for r in rows if r['localTradedAt'] == day.isoformat()])
    values = _quote(row[k] for k in (
        'openPrice', 'highPrice', 'lowPrice', 'closePrice',
        'compareToPreviousClosePrice', 'accumulatedTradingVolume',
    ))
    direction = row.get('compareToPreviousPrice')
    codes = ('1', '2') if values[2] > 0 else ('4', '5') if values[2] < 0 else ('3',)
    if not isinstance(direction, dict) or direction.get('code') not in codes:
        raise ValueError('conflicting quote direction')
    return values


def _index_close(day, index):
    source = csv.DictReader(io.StringIO(index.lstrip('\ufeff')))
    row = _one([r for r in source if r['Date'] == day.isoformat()])
    close = float(row['Close'])
    if not (math.isfinite(close) and 0 < float(row['Low']) <= close <= float(row['High'])):
        raise ValueError('invalid KOSPI 200 price')
    return close


def parse_prices(day, index, fund, sector):
    close = _index_close(day, index)
    op, mark, _ = _public_quote(day, fund)
    return close, op, mark, _public_quote(day, sector)[2]


def archived_etfs(directory, day):
    # The archive folder is named after the collection session, not the ETF session.
    following = xkrx().next_session(day.isoformat()).date()
    folder = directory / following.isoformat() / 'fsc-etf'
    if not (folder / 'receipt.json').is_file():
        return None
    receipt = json.loads((folder / 'receipt.json').read_bytes())
    if receipt['source_day'] != day.isoformat():
        raise ValueError('wrong FSC receipt')
    return receipt, json.loads((folder / 'rows.json').read_bytes())


def archived_prices(directory, day, *, benchmarks_only=False):
    archive = archived_etfs(directory, day)
    if archive is None:
        return None
    _, rows = archive

    def find(code):
        return _one([r for r in rows if r['basDt'] == day.strftime('%Y%m%d') and r['srtnCd'] == code])

    def quote(row):
        return _quote(row[k] for k in ('mkp', 'hipr', 'lopr', 'clpr', 'vs', 'trqu'))

    fund = find('069500')
    price = float(fund['bssIdxClpr'])
    name = fund['bssIdxIdxNm']
    if not isinstance(name, str) or name.replace(' ', '') != '코스피200' or not (0 < price < math.inf):
        raise ValueError('unexpected underlying')
    op, mark, _ = quote(fund)
    return price, op, mark, None if benchmarks_only else quote(find('091160'))[2]


def _read(client, url):
    with client.stream('GET', url) as response:
        response.raise_for_status()
        data = bytearray()
        for chunk in response.iter_bytes():
            if len(data) + len(chunk) > 512_000:
                raise ValueError('oversize public quote')
            data.extend(chunk)
        return data.decode('utf-8-sig')


def _fund(client, code):
    return json.loads(_read(client, f'https://m.stock.naver.com/api/stock/{code}/price?pageSize=60&page=1'))


def cd_prices(day: date):
    with httpx.Client(timeout=8, trust_env=False, follow_redirects=False) as client:
        return _public_quote(day, _fund(client, '357870'))[:2]


class BenchmarkPriceError(ValueError):
    """Journal only the failed instrument and exception type."""

    def __init__(self, instrument, cause):
        self.status = f'waiting_{instrument}_{type(cause).__name__}'
        super().__init__(self.status)


def public_prices(day: date, *, benchmarks_only=False):
    with httpx.Client(timeout=8, trust_env=False, follow_redirects=False) as client:
        stage = 'ks200'
        try:
            index = _read(client, 'https://raw.githubusercontent.com/FinanceData/fdr_krx_data_cache/master/'
                                  f'data/index/year_ks200/{day.year}.csv')
            if benchmarks_only:
                close = _index_close(day, index)
                stage = '069500'
                op, mark, _ = _public_quote(day, _fund(client, stage))
                return close, op, mark, None
        except (httpx.HTTPError, csv.Error, ValueError, TypeError, KeyError, ArithmeticError, RecursionError) as exc:
            if benchmarks_only:
                raise BenchmarkPriceError(stage, exc) from None
            raise
        quotes = [_fund(client, code) for code in ('069500', '091160')]
    return parse_prices(day, index, *quotes)


def valuation_query(days, markets):
    from app.db_models import DailyPriceBar as Bar
    from app.db_models import DailyPykrxEnrichmentRow as Value
    from app.db_models import Symbol

    # A missing bar must not remove a valuation from the board's quality denominator.
    return (
        select(Value, Bar)
        .select_from(Value)
        .outerjoin(
            Symbol,
            (Symbol.id == Value.symbol_id)
            & (Symbol.symbol == Value.scope_key)
            & (Symbol.market == Value.market)
            & (Symbol.instrument_type == "equity"),
        )
        .outerjoin(Bar, (Bar.symbol_id == Symbol.id) & (Bar.trade_date == Value.market_date))
        .where(
            Value.market_date.in_(days),
            Value.category == "valuation_snapshot",
            Value.scope_type == "symbol",
            Value.source == "pykrx",
            Value.market.in_(markets),
        )
    )


def valuation_fields(value, bar, as_of: datetime) -> tuple[int, int] | None:
    """Return the verified close and capitalization without mixing session volumes."""
    data = value.payload
    if not isinstance(data, dict):
        return None
    try:
        mark, volume, shares, cap = (
            daily_bar_integer(data.get(k)) for k in ('close_price', 'volume', 'listed_shares', 'market_cap')
        )
    except ValueError:
        return None
    if not all((mark, volume, shares, cap)):
        return None
    if mark * shares == cap:
        return mark, cap
    day = value.market_date
    if (
        day < KRX_AFTER_MARKET_START or bar is None or bar.source != 'pykrx'
        or bar.trade_date != day or not value.symbol_id or bar.symbol_id != value.symbol_id
        or data.get('market') != value.market or bar.repair_origin_eod_run_id is not None
        or not valid_daily_ohlcv(vars(bar)) or not 0 < bar.volume <= volume
        or not verified_cap_close(bar.close_price, shares, cap)
    ):
        return None
    close = xkrx().session_close(day.isoformat())
    cutoff = min(as_of, datetime.combine(xkrx().next_session(day.isoformat()).date(), time(8), KST))
    stamps = (bar.captured_at, value.captured_at, value.created_at, value.updated_at)
    if not all(isinstance(t, datetime) and t.tzinfo and close <= t < cutoff for t in stamps):
        return None
    return bar.close_price, cap


def stock_closes(day: date):
    from app.db import IsolatedSessionLocal

    with IsolatedSessionLocal() as db:
        db.execute(text("SET TRANSACTION READ ONLY"))
        db.execute(text("SET LOCAL statement_timeout='4s'"))
        db.execute(text("SET LOCAL lock_timeout='300ms'"))
        if db.scalar(text("SHOW transaction_read_only")) != "on":
            raise ValueError('read-only access required')
        rows = db.execute(valuation_query([day], ['KOSPI', 'KOSDAQ'])).all()
    return validated_closes(rows)


def validated_closes(rows):
    as_of = now()
    prices: dict[str, int] = {}
    totals: Counter[str] = Counter()
    excluded: Counter[str] = Counter()
    seen = set()
    for value, bar in rows:
        market, code = value.market, value.scope_key
        key = f'{market}-{code}'
        if key in seen:
            raise ValueError('duplicate valuation')
        seen.add(key)
        volume = value.payload.get('volume') if isinstance(value.payload, dict) else None
        if not isinstance(volume, bool) and volume in ('0', 0):
            continue
        totals[market] += 1
        fields = valuation_fields(value, bar, as_of)
        if fields is not None and len(code) == 6:
            prices[key] = fields[0]
        else:
            excluded[market] += 1
    if any(n * 100 > totals[market] for market, n in excluded.items()):
        raise ValueError('excessive invalid valuations')
    return prices, dict(excluded)
