"""Correct historical Core price projections from a reviewed Exec single-fill manifest."""

import argparse
import json
import os
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from hashlib import sha256
from itertools import groupby
from pathlib import Path
from zoneinfo import ZoneInfo

from sqlalchemy import text
from sqlalchemy.engine import Connection

SEOUL = ZoneInfo('Asia/Seoul')
ITEMS = ['exec_dispatch', 'readback', 'executions', 'items']
SELECT_PLANS = """
    SELECT p.id, p.submission_payload #> '{exec_dispatch,readback,executions,items}',
           (p.submission_payload::jsonb -> 'exec_dispatch') ? 'last_request_payload'
           OR EXISTS (SELECT FROM signal_decider_actual_execution_outcomes o
                   WHERE p.id IN (o.entry_plan_item_id, o.exit_plan_item_id))
    FROM signal_decider_execution_plan_items p
    WHERE p.target_trade_date BETWEEN DATE '2026-05-15' AND DATE '2026-06-08'
      AND p.broker_name='kis'
      AND EXISTS (
        SELECT FROM json_array_elements(p.submission_payload #> '{exec_dispatch,readback,executions,items}') x
        WHERE x->>'broker_order_pk' = ANY(:orders)
      )
    ORDER BY p.id
"""


def _seoul(value: str) -> datetime:
    # Legacy readbacks kept local timestamps without an offset.
    at = datetime.fromisoformat(value)
    return at.replace(tzinfo=SEOUL) if at.tzinfo is None else at.astimezone(SEOUL)


def _manifest(plan: Path, digest: str) -> dict:
    data = plan.read_bytes()
    if sha256(data).hexdigest() != digest:
        raise ValueError('Unverified Exec manifest')
    rows = json.loads(data)['rows']
    orders = {r['broker_order_pk']: r for r in rows}
    if not orders or len(orders) != len(rows) or len({r['fill_id'] for r in rows}) != len(rows):
        raise ValueError('Expected one proven fill per order')
    for row in rows:
        day = row['trade_day']
        amount = Decimal(row['amount'])
        old = Decimal(row['old_price'])
        new = Decimal(row['price'])
        if not (
            row['fill_id'] and row['broker_order_pk'] and row['side'] in ('buy', 'sell')
            and '2026-05-15' <= day <= '2026-06-08' and _seoul(row['filled_at']).date().isoformat() == day
            and type(row['quantity']) is int and row['quantity'] > 0
            and amount.is_finite() and amount == amount.to_integral_value() > 0
            and new == (amount / row['quantity']).quantize(Decimal('0.0001'), rounding=ROUND_HALF_UP) > 0
            and row['price'] == format(new, '.4f')
            and old.is_finite() and old == Decimal(row['old_payload']['price']) > 0
            and all(row['old_payload'][key] == row[key] for key in ('symbol', 'side', 'quantity'))
            and (new < old if row['side'] == 'buy' else new > old)
        ):
            raise ValueError('Unproven Exec economics')
    return orders


def _changes(db: Connection, orders: dict, lock: bool) -> list[dict]:
    query = text(SELECT_PLANS + (' FOR UPDATE OF p' if lock else ''))
    changes = []
    for plan_id, items, unsafe in db.execute(query, {'orders': list(orders)}):
        for index, item in enumerate(items):
            row = orders.get(item.get('broker_order_pk'))
            if not row:
                continue
            # Compacted copies retained the Exec UUID and last update instant,
            # but not necessarily the fill ID, fill time or nested payload.
            if not (
                all(item[key] == row[key] for key in ('symbol', 'side', 'quantity'))
                and _seoul(item['updated_at']) == _seoul(row['old_updated_at'])
                and item.get('execution_fill_id', row['fill_id']) == row['fill_id']
                and _seoul(item.get('filled_at', row['filled_at'])) == _seoul(row['filled_at'])
            ):
                raise ValueError('Conflicting fill identity')
            if item['price'] == row['price'] and (
                'payload' not in item or item['payload'] == dict(row['old_payload'], price=row['price'])
            ):
                continue
            if unsafe or item['price'] != row['old_price'] or (
                'payload' in item and item['payload'] != row['old_payload']
            ):
                raise ValueError('Projection has a write guard, linked outcome or inconsistent economics')
            changes.append({
                'plan_id': plan_id, 'index': index, 'fill_id': row['fill_id'],
                'old': item['price'], 'new': row['price'],
                'old_nested': item['payload']['price'] if 'payload' in item else None,
            })
    return changes


def repair(db: Connection, plan: Path, digest: str, *, apply: str | None = None, backup: Path | None = None) -> dict:
    """Preview by default. The caller owns the transaction and must roll back on error."""
    orders = _manifest(plan, digest)
    changes = _changes(db, orders, lock=apply is not None)
    patch = json.dumps({'source_sha256': digest, 'changes': changes}, sort_keys=True).encode()
    fingerprint = sha256(patch).hexdigest()
    if apply is not None:
        if apply != fingerprint or not changes or not backup:
            raise ValueError('Stale or empty repair preview, or missing backup')
        with os.fdopen(os.open(backup, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'wb') as out:
            out.write(patch)
            out.flush()
            os.fsync(out.fileno())
        # SELECT_PLANS orders by plan id. Keep changes contiguous for one update per plan.
        for plan_id, group in groupby(changes, key=lambda c: c['plan_id']):
            expr = 'submission_payload::jsonb'
            params = {'id': plan_id}
            for i, change in enumerate(group):
                path = ITEMS + [str(change['index'])]
                params[f'p{i}'] = change['new']
                params[f'path{i}'] = path + ['price']
                expr = f'jsonb_set({expr}, :path{i}, to_jsonb(CAST(:p{i} AS text)), false)'
                if change['old_nested'] is not None:
                    params[f'nested{i}'] = path + ['payload', 'price']
                    expr = f'jsonb_set({expr}, :nested{i}, to_jsonb(CAST(:p{i} AS text)), false)'
            # Verify the whole document after any BEFORE UPDATE trigger. Preserve
            # every value outside the changed paths, including high-precision numbers.
            verified = db.scalar(text(f"""
                WITH expected AS MATERIALIZED (
                    SELECT id, {expr} AS payload FROM signal_decider_execution_plan_items WHERE id=:id
                )
                UPDATE signal_decider_execution_plan_items p SET submission_payload=e.payload::json
                FROM expected e WHERE p.id=e.id
                RETURNING p.submission_payload::jsonb=e.payload
            """), params)
            if verified is not True:
                raise ValueError('Unexpected change outside price fields')
        if _changes(db, orders, lock=False):
            raise ValueError('Repair verification failed')
    return {'fills': len({c['fill_id'] for c in changes}), 'plans': len({c['plan_id'] for c in changes}),
            'copies': len(changes), 'sha256': fingerprint, 'applied': apply is not None}


if __name__ == '__main__':
    from app.db import engine

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan', type=Path, required=True)
    parser.add_argument('--sha256', required=True)
    parser.add_argument('--apply', metavar='PREVIEW_SHA256')
    parser.add_argument('--backup', type=Path)
    args = parser.parse_args()
    try:
        with engine.begin() as connection:
            connection.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ' + (
                ', READ ONLY' if args.apply is None else ''
            )))
            connection.execute(text("SET LOCAL lock_timeout='500ms'"))
            summary = repair(connection, args.plan, args.sha256, apply=args.apply, backup=args.backup)
    except Exception as exc:  # noqa: BLE001 - suppress private DB parameters and fill records
        parser.exit(1, f'Readback repair stopped ({type(exc).__name__}). Check the manifest and preview privately.\n')
    print(json.dumps(summary, sort_keys=True))
