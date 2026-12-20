"""Offline valuation snapshot plus a bounded, credential-free ETF/index read."""
from __future__ import annotations

import csv
import io
import json
import math
from collections import Counter
from datetime import date

import httpx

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


def parse_prices(day, index, fund, sector):
    source = csv.DictReader(io.StringIO(index.lstrip('\ufeff')))
    row = _one([r for r in source if r['Date'] == day.isoformat()])
    close = float(row['Close'])
    if not (math.isfinite(close) and 0 < float(row['Low']) <= close <= float(row['High'])):
        raise ValueError('invalid KOSPI 200 price')
    op, mark, _ = _public_quote(day, fund)
    return close, op, mark, _public_quote(day, sector)[2]


def archived_prices(directory, day):
    # The archive folder is named after the collection session, not the ETF session.
    following = xkrx().next_session(day.isoformat()).date()
    folder = directory / following.isoformat() / 'fsc-etf'
    if not (folder / 'receipt.json').is_file():
        return None
    receipt = json.loads((folder / 'receipt.json').read_bytes())
    if receipt['source_day'] != day.isoformat():
        raise ValueError('wrong FSC receipt')
    rows = json.loads((folder / 'rows.json').read_bytes())

    def find(code):
        return _one([r for r in rows if r['basDt'] == day.strftime('%Y%m%d') and r['srtnCd'] == code])

    def quote(row):
        return _quote(row[k] for k in ('mkp', 'hipr', 'lopr', 'clpr', 'vs', 'trqu'))

    fund = find('069500')
    price = float(fund['bssIdxClpr'])
    if fund['bssIdxIdxNm'].replace(' ', '') != '코스피200' or not (0 < price < math.inf):
        raise ValueError('unexpected underlying')
    op, mark, _ = quote(fund)
    return price, op, mark, quote(find('091160'))[2]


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


def public_prices(day: date):
    with httpx.Client(timeout=8, trust_env=False, follow_redirects=False) as client:
        index = _read(client, 'https://raw.githubusercontent.com/FinanceData/fdr_krx_data_cache/master/'
                              f'data/index/year_ks200/{day.year}.csv')
        quotes = [_fund(client, code) for code in ('069500', '091160')]
    return parse_prices(day, index, *quotes)


def stock_closes(day: date):
    from app.db import isolated_engine

    with isolated_engine.connect() as conn, conn.begin():
        conn.exec_driver_sql('SET TRANSACTION READ ONLY')
        conn.exec_driver_sql("SET LOCAL statement_timeout='4s'")
        conn.exec_driver_sql("SET LOCAL lock_timeout='300ms'")
        if conn.exec_driver_sql('SHOW transaction_read_only').scalar_one() != 'on':
            raise ValueError('read-only access required')
        rows = conn.exec_driver_sql("""
            SELECT market, scope_key, payload->>'close_price', payload->>'volume',
                   payload->>'listed_shares', payload->>'market_cap'
            FROM daily_pykrx_enrichment_rows
            WHERE market_date=%s AND category='valuation_snapshot' AND source='pykrx'
              AND scope_type='symbol' AND market IN ('KOSPI','KOSDAQ')
        """, (day,)).all()
    return validated_closes(rows)


def validated_closes(rows):
    prices: dict[str, int] = {}
    totals: Counter[str] = Counter()
    excluded: Counter[str] = Counter()
    seen = set()
    for market, code, close, volume, shares, cap in rows:
        key = f'{market}-{code}'
        if key in seen:
            raise ValueError('duplicate valuation')
        seen.add(key)
        if volume in ('0', 0):
            continue
        totals[market] += 1
        try:
            price = int(close)
            valid = (price > 0 and int(volume) > 0 and int(shares) > 0
                     and price * int(shares) == int(cap) and len(code) == 6)
        except (ValueError, TypeError):
            valid = False
        if valid:
            prices[key] = price
        else:
            excluded[market] += 1
    if any(n * 100 > totals[market] for market, n in excluded.items()):
        raise ValueError('excessive invalid valuations')
    return prices, dict(excluded)
