"""Read-only morning evidence for a change in a held KRX stock's price basis.

Pass current held entry plan IDs from the authoritative position view. Core
outcomes alone can be stale. No inferred conversion, entitlement or trade action.
"""

import re
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta
from typing import TypeGuard
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Connection

from app.market.session import KRX_EXCHANGE_CALENDAR, krx_regular_window
from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN

_KST = ZoneInfo('Asia/Seoul')
_MAX_HELD = 64
# Use the actual previous trading day's candle. Never substitute an adjusted
# quote, a VI reference or the issue announcement as an effective price.
_READ = text("""
    SELECT DISTINCT ON (p.id) p.id AS plan_id, count(*) OVER (PARTITION BY p.id) AS match_count,
           o.id AS outcome_id, p.symbol, s.standard_code AS isin,
           o.entry_filled_at AS acquired, k.fetched_at AS calendar_at, b.close_price,
           r.id AS risk_id, r.captured_at AS risk_at, r.snapshot_payload AS snapshot,
           (SELECT jsonb_agg(n) FROM (
               SELECT d.rcept_no AS receipt, d.corp_code AS corp, d.receipt_date AS day,
                      d.report_nm AS title, d.remark
               FROM dart_disclosure_events d
               WHERE d.stock_code = p.symbol AND d.receipt_date BETWEEN :previous AND :day
                 AND d.created_at <= :now AND d.updated_at <= :now
               ORDER BY d.receipt_date DESC, d.id DESC LIMIT 33
           ) n) AS notices
    FROM signal_decider_execution_plan_items p
    JOIN signal_decider_actual_execution_outcomes o
      ON o.entry_plan_item_id = p.id AND o.decision_snapshot_id = p.decision_snapshot_id
      AND o.symbol = p.symbol AND o.account_reference = p.account_reference AND o.broker_name = p.broker_name
    JOIN symbols s ON s.symbol = p.symbol AND s.is_active AND s.market IN ('KOSPI', 'KOSDAQ')
    LEFT JOIN krx_calendar_days k ON k.calendar_date = :day AND k.source = 'kis_chk_holiday'
      AND k.is_open AND k.fetched_at <= :now
    LEFT JOIN daily_price_bars b ON b.symbol_id = s.id AND b.trade_date = :previous AND b.source = 'pykrx'
      AND b.captured_at <= :now AND b.volume > 0 AND b.close_price > 0
    LEFT JOIN daily_market_risk_snapshots r ON r.symbol_id = s.id AND r.market_date = :day
      AND r.source = 'kis_quote2_snapshot_v1' AND r.market_code = 'J'
      AND r.source_endpoint = 'inquire-price-2' AND r.captured_at <= :now AND r.created_at <= :now AND r.updated_at <= :now
    WHERE p.id = ANY(CAST(:ids AS bigint[])) AND p.planned_side = 'buy' AND p.broker_name = 'kis'
      AND o.entry_side = 'buy' AND o.open_quantity > 0
      AND o.lifecycle_status IN ('open', 'partially_open', 'exit_submitted', 'partially_closed')
      AND o.entry_filled_at <= :now AND o.computed_at <= :now AND o.updated_at <= :now
      AND p.created_at <= :now AND o.created_at <= :now
    ORDER BY p.id LIMIT 64
""")


def _notices(rows: list, previous: date) -> list[str]:
    """An announcement of a later issue is not an ex-date."""
    if len(rows) > 32:
        return []
    receipts = []
    issuers = set()
    for row in rows:
        name = ''.join((row.get('title') or '').split())
        if not any(token in name for token in ('권리락', '배당락', '주식분할', '액면분할', '주식병합', '액면병합')):
            continue
        if any(word in name for word in ('정정', '취소', '철회')) or any(x in (row.get('remark') or '') for x in '정철'):
            return []
        if ('결정' in name or row['day'] != str(previous)
                or not re.fullmatch(previous.strftime('%Y%m%d') + r'[0-9]{6}', row.get('receipt') or '')
                or not re.fullmatch('[0-9]{8}', row.get('corp') or '')):
            continue
        issuers.add(row['corp'])
        receipts.append(row['receipt'])
    return sorted(set(receipts)) if len(issuers) == 1 else []


def _same_day(stamp: datetime | None, now: datetime) -> TypeGuard[datetime]:
    return (isinstance(stamp, datetime) and stamp.utcoffset() is not None
            and stamp <= now and stamp.astimezone(_KST).date() == now.date())


def _kis_price(value: object) -> int | None:
    if isinstance(value, str) and re.fullmatch('[0-9]{1,12}', value) and int(value):
        return int(value)
    return None


def _reference(row: Mapping, now: datetime) -> int | None:
    snapshot = row['snapshot']
    if not isinstance(snapshot, dict) or not _same_day(row['risk_at'], now):
        return None
    raw = snapshot.get('raw')
    if (not isinstance(raw, dict) or snapshot.get('feature_version') != 'kis_quote2_snapshot_v1'
            or snapshot.get('market_code') != 'J' or snapshot.get('source_endpoint') != 'inquire-price-2'
            or raw.get('stck_shrn_iscd') != row['symbol']
            or raw.get('stck_bsop_date') != now.strftime('%Y%m%d')
            or _kis_price(raw.get('stck_prdy_clpr')) != row['close_price']):
        return None
    return _kis_price(raw.get('stck_sdpr'))


def _print_price(tick: Mapping, now: datetime) -> int | None:
    observed, received = tick.get('observed_at'), tick.get('received_at')
    price = tick.get('price')
    opening, close = krx_regular_window(now.date())
    if (tick.get('source') == 'H0STCNT0' and tick.get('halted') is False
            and type(price) is int and price > 0 and _same_day(observed, now) and _same_day(received, now)
            and opening <= observed <= received <= close and now - observed <= timedelta(seconds=30)):
        return price
    return None


def inspect_held_price_basis(
    db: Connection, *, as_of: datetime, held_plan_ids: Sequence[int], trades: Sequence[Mapping] = (),
) -> dict:
    """One bounded SELECT on a caller-owned read-only Core connection.

    Optional H0STCNT0 observations are the latest single verified trade per
    symbol, with timezone-aware exchange and receipt timestamps. A large
    move alone never certifies a reference change or a share conversion.
    Only an original notice from the previous trading session can corroborate
    the change. Older announcements do not establish today's ex-date.
    A verified reference difference without that notice remains unexplained.
    """
    if (as_of.utcoffset() is None or len(held_plan_ids) > _MAX_HELD or len(trades) > _MAX_HELD
            or any(type(key) is not int or not 0 < key < 2**63 for key in held_plan_ids)
            or len(set(held_plan_ids)) != len(held_plan_ids)):
        raise ValueError('invalid held basis request')
    ticks = {t['symbol']: t for t in trades}
    if len(ticks) != len(trades) or not all(isinstance(s, str) and KRX_SHORT_CODE_PATTERN.fullmatch(s) for s in ticks):
        raise ValueError('expected one verified observation per symbol')
    now = as_of.astimezone(_KST)
    day = now.date()
    items: list[dict] = []
    result = {'advisory_only': True, 'session': str(day), 'items': items}
    if not held_plan_ids or not KRX_EXCHANGE_CALENDAR.is_session(str(day)):
        return result
    previous = KRX_EXCHANGE_CALENDAR.previous_session(str(day)).date()
    rows = db.execute(_READ, {'ids': list(held_plan_ids), 'day': day, 'previous': previous, 'now': now}).mappings().all()
    # Duplicate source rows consume one result slot and only invalidate their own holding.
    by_id: dict[int, Mapping | None] = {}
    for record in rows:
        plan = record['plan_id']
        by_id[plan] = record if plan not in by_id and record.get('match_count', 1) == 1 else None
    for key in held_plan_ids:
        item = {'plan_id': key, 'status': 'unverified_holding'}
        items.append(item)
        row = by_id.get(key)
        if not row or row['acquired'].astimezone(_KST).date() > previous:
            continue
        item.update(symbol=row['symbol'], isin=row['isin'], outcome_id=row['outcome_id'])
        if not _same_day(row['calendar_at'], now):
            item['status'] = 'calendar_unverified'
            continue
        prior = row['close_price']
        notices = _notices(row['notices'] or [], previous)
        reference = _reference(row, now) if prior else None
        price = _print_price(ticks.get(row['symbol'], {}), now)
        item.update(previous_session=str(previous), prior_close=prior, receipt_ids=notices,
                    official_reference=reference, risk_id=row['risk_id'] if reference else None, trade_price=price)
        if reference is not None and reference != prior:
            item['status'] = 'reference_changed' if notices else 'reference_changed_unexplained'
        elif reference is not None:
            item['status'] = 'reference_unchanged'
        # Outside a conservative 30% band, ask for independent verification.
        # This is never a price adjustment, even on an apparent 3-for-1 move.
        elif notices and prior and price and abs(price - prior) * 10 > 3 * prior:
            item['status'] = 'possible_reference_break'
        else:
            item['status'] = 'awaiting_reference' if notices else 'no_verified_change'
    return result
