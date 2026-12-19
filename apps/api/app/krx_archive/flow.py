"""Read only numeric market observations from a Core COPY backup into a local archive."""

from __future__ import annotations

import json
import math
import re
import sqlite3
from collections.abc import Callable, Iterable
from datetime import date, timedelta
from typing import Any

from .times import source_time

_METRICS = {
    'investors': 'sell_volume buy_volume net_volume sell_value buy_value net_value',
    'foreign': 'listed_shares foreign_holding_qty foreign_ownership_ratio_pct '
               'foreign_limit_qty foreign_limit_exhaustion_rate_pct',
    'shorts': 'short_volume total_volume short_volume_ratio_pct short_value total_value short_value_ratio_pct',
    'balances': 'short_balance_qty listed_shares short_balance_amount market_cap short_balance_ratio_pct',
    'sectors': 'market_cap',
    'valuations': 'close_price market_cap volume trading_value listed_shares bps per pbr eps dividend_yield dps',
    'breadth': 'market_symbol_count up_count down_count flat_count missing_previous_close_count '
               'advance_decline_ratio up_ratio',
}
_TEXT = {
    'investors': 'investor', 'sectors': 'sector_name',
    'balances': 'as_of_date', 'valuations': 'valuation_availability_status',
}
_GROUPS = {
    '개인', '외국인', '기관합계', '연기금 등', '연기금등', '연기금', '금융투자', '보험', '투신', '은행', '기타금융',
    '사모', '사모펀드', '기타법인', '기타외국인', '전체', '외국인합계',
}
_SOURCES = {'pykrx', 'kis_open_api', 'pykrx_derived', 'daily_price_bars_reconstructed'}
_TABLE = {
    'foreign_ownership': 'foreign', 'sector_classification': 'sectors',
    'valuation_snapshot': 'valuations', 'market_breadth': 'breadth',
}


def _schema(db: sqlite3.Connection) -> dict[str, str]:
    statements = {}
    for name, metrics in _METRICS.items():
        fields = [f'{metric} NUMERIC' for metric in metrics.split()]
        key = 'market_date,market,scope_key,source,captured_at'
        if name in _TEXT:
            fields.insert(0, f'{_TEXT[name]} TEXT')
        if name == 'investors':
            key += ',investor'
        db.execute(f"""CREATE TABLE IF NOT EXISTS flow_{name}(
            market_date TEXT NOT NULL, market TEXT NOT NULL, scope_key TEXT NOT NULL, symbol TEXT,
            source TEXT NOT NULL, captured_at TEXT NOT NULL, available_date TEXT NOT NULL,
            {','.join(fields)}, PRIMARY KEY ({key})) WITHOUT ROWID""")
        params = ','.join('?' for _ in range(len(fields) + 7))
        statements[name] = f'INSERT INTO flow_{name} VALUES ({params}) ON CONFLICT DO NOTHING'
    return statements


def _values(group: str, data: dict[str, Any], label: str | None = None) -> tuple:
    result: list[Any] = []
    if group in _TEXT:
        label = label if label is not None else data.get(_TEXT[group])
        if label is not None and (not isinstance(label, str) or len(label) > 120):
            raise ValueError('invalid label')
        result.append(label)
    fields_start = len(result)
    for key in _METRICS[group].split():
        value = data.get(key)
        if value is not None and (
            type(value) not in (int, float) or not -(2**63) <= value < 2**63 or not math.isfinite(value)
            or (value < 0 and key not in ('net_value', 'net_volume', 'bps', 'eps', 'per', 'pbr'))
        ):
            raise ValueError('invalid metric')
        result.append(value)
    if group == 'sectors' and not (label and label.strip()):
        raise ValueError('missing sector')
    if group not in ('sectors', 'valuations') and not any(v is not None for v in result[fields_start:]):
        raise ValueError('empty metrics')
    if not any(value is not None for value in result):
        raise ValueError('empty group')
    return tuple(result)


def _project(category: str, data: dict, day: date, counts: dict[str, int]) -> list[tuple[str, tuple]]:
    if category in _TABLE:
        name = _TABLE[category]
        return [(name, _values(name, data))]
    if category == 'short_selling':
        result = []
        if data.get('short_volume'):
            result.append(('shorts', _values('shorts', data['short_volume'])))
        balance = data.get('short_balance') or {}
        # Legacy balances have no reference date. Never date them by the observation or by calendar subtraction.
        if (any(balance.get(k) is not None for k in ('short_balance_qty', 'short_balance_amount'))
                and 'short_balance' not in (data.get('missing_fields') or [])
                and balance.get('availability_status') != 'not_applicable_new_listing'):
            try:
                reference = date.fromisoformat(balance['as_of_date'])
                if reference >= day:
                    raise ValueError('invalid reference date')
            except (TypeError, KeyError, ValueError):
                counts['undated_balances'] += 1
            else:
                result.append(('balances', _values('balances', balance, reference.isoformat())))
        return result
    if category not in ('investor_flow_market', 'investor_flow_symbol'):
        raise ValueError('unsupported category')
    for key in ('window_start_date', 'window_end_date'):
        if key in data and date.fromisoformat(data[key]) != day:
            raise ValueError('not a single session')
    groups = data['investor_groups']
    if category == 'investor_flow_market':
        items = ((item['investor_type'], item) for item in groups)
    else:
        items = groups.items()
    return [('investors', _values('investors', item, label)) for label, item in items if label in _GROUPS]


def import_flow(
    db: sqlite3.Connection, rows: Callable[[str], Iterable[dict[str, str | None]]],
) -> dict[str, int]:
    """Keep provider units and dates distinct. Query available_date before using observations."""
    instruments = {str(key): code for key, code in db.execute('SELECT symbol_id,symbol FROM instruments')}
    statements = _schema(db)
    counts = dict.fromkeys(statements, 0)
    counts['skipped'] = counts['undated_balances'] = 0
    for row in rows('daily_pykrx_enrichment_rows'):
        try:
            category, source = row['category'], row['source']
            market, key = row['market'], row['scope_key']
            if category is None or row['market_date'] is None or row['payload'] is None:
                raise ValueError('missing source identity or payload')
            if source not in _SOURCES or market not in ('KOSPI', 'KOSDAQ', 'KONEX'):
                raise ValueError('unsupported provider or market')
            symbol = None
            if category in ('investor_flow_market', 'market_breadth'):
                if key != market or row['scope_type'] != 'market':
                    raise ValueError('wrong market scope')
            else:
                if row['scope_type'] != 'symbol' or not re.fullmatch('[0-9A-Z]{6}', key or ''):
                    raise ValueError('wrong symbol scope')
                if (instrument := row.get('symbol_id')) and instruments.get(instrument) != key:
                    raise ValueError('inconsistent symbol')
                symbol = key
            day = date.fromisoformat(row['market_date'])
            captured = source_time(row['captured_at'])
            # Early backups have shifted capture clocks. Require all stored timestamps to have passed.
            latest = max([day, captured.date()] + [
                source_time(row[k]).date() for k in ('created_at', 'updated_at') if row.get(k)
            ])
            available = (latest + timedelta(days=1)).isoformat()
            data = json.loads(row['payload'])
            if data.get('market', market) != market:
                raise ValueError('inconsistent market')
            projected = _project(category, data, day, counts)
            if not projected:
                raise ValueError('no supported observations')
        except (ValueError, TypeError, AttributeError, KeyError, OverflowError):
            counts['skipped'] += 1
            continue
        identity = (day.isoformat(), market, key, symbol, source, captured.isoformat(), available)
        for group, values in projected:
            counts[group] += db.execute(statements[group], identity + values).rowcount
    return counts
