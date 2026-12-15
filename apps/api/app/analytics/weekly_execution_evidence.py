"""Read the stored Exec export without importing Exec or reaching a live service."""

from datetime import date, datetime, time, timedelta
from decimal import Decimal, DecimalException
import hashlib
import json

from app.agent_context.roles import DECISION_SUPPORT_AGENT_NAMES
from app.analytics.monitor_learning import _number
from app.market.clock import KST
from app.market.symbol_codes import is_canonical_krx_short_code
from app.orders.execution_handoff_contract import EXECUTION_HANDOFF_SOURCE


_SCHEMA = 'weekly-trade-review-v2'


def _instant(value: str) -> datetime:
    stamp = datetime.fromisoformat(value)
    if stamp.tzinfo is None:
        raise ValueError('Exec evidence requires aware timestamps')
    return stamp


def _validate(doc: dict, start: datetime, end: datetime) -> str:
    body = dict(doc)
    integrity = body.pop('integrity')
    raw = json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)
    digest = hashlib.sha256(raw.encode()).hexdigest()
    if integrity != {'algorithm': 'sha256', 'canonicalization': 'json-sort-keys-compact-utf8-v1',
                     'payload_sha256': digest}:
        raise ValueError('Exec export integrity mismatch')
    provenance, period = doc['provenance'], doc['range']
    if not (
        doc['schema_version'] == provenance['query_contract'] == _SCHEMA
        and doc['learning_evidence']['schema_version'] == 'weekly-learning-evidence-v1'
        and doc['runtime_mode'] == provenance['runtime_mode'] == 'live'
        and provenance['producer'] == 'kai-trading-exec'
        and provenance['artifact_type'] == 'weekly_trade_review'
        and provenance['generated_at'] == doc['generated_at']
        and _instant(doc['generated_at']) >= end
        and start.weekday() == 0 and _instant(period['start_at']) == start
        and _instant(period['end_at']) == end and period['end_exclusive'] is True
    ):
        raise ValueError('Expected a completed live Exec review for this KRX week')
    # Global stale inventory samples describe the account, outside this weekly cohort.
    for key in ('fills', 'weekly_orders', 'execution_failures', 'closed_trades', 'linked_broker_order_events'):
        if doc['truncated'][key] is not False:
            raise ValueError('Exec review is truncated')
    for name in ('weekly_order_sample', 'fill', 'linked_broker_order', 'strategy_closed_trade', 'execution_failure'):
        rows, count = doc[name + 's'], doc['counts'][name + '_count']
        if not isinstance(rows, list) or type(count) is not int or count != len(rows):
            raise ValueError('Exec row count mismatch')
    return digest


def _indexed(rows: list[dict]) -> dict:
    index = {row['id']: row for row in rows}
    if len(index) != len(rows) or not all(isinstance(key, str) and key for key in index):
        raise ValueError('Exec row identity missing or duplicated')
    return index


def _complete(row: dict, *, closed: bool = False) -> bool:
    # Exec v2 uses distinct projections for frozen fill and entry-family identities.
    keys = ('source_execution_plan_item_id', 'decision_plan_source', 'decision_strategy_run_id') if closed else (
        'execution_plan_item_id', 'execution_plan_source', 'strategy_run_id')
    fields = (*keys, 'decision_execution_plan_id', 'decision_external_plan_id', 'source_plan_item_id',
              'decision_agent_name', 'decision_snapshot_id', 'decision_run_id', 'symbol')
    if not all(isinstance(row.get(k), str) and row[k] and row[k] == row[k].strip() for k in fields):
        return False
    prefix = 'decision_' if closed else ''
    try:
        for key in ('source_market_date', 'target_market_date'):
            value = row.get(prefix + key)
            if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
                return False
    except (TypeError, ValueError):
        return False
    return (
        row.get('decision_lineage_status') == 'complete'
        and row.get('decision_lineage_source') in ('order_snapshot', 'fill_snapshot', 'order_and_fill_snapshot')
        and row[keys[1]] == EXECUTION_HANDOFF_SOURCE
        and row[prefix + 'source_market_date'] < row[prefix + 'target_market_date']
        and row[prefix + 'target_market_date'] <= _instant(
            row['sell_filled_at' if closed else 'filled_at']).astimezone(KST).date().isoformat()
        and row['decision_run_id'] == row[keys[2]]
        and row['decision_agent_name'] in DECISION_SUPPORT_AGENT_NAMES
        and is_canonical_krx_short_code(row['symbol'])
        and not row['decision_snapshot_id'].startswith('0')
        and row['decision_snapshot_id'].isascii() and row['decision_snapshot_id'].isdecimal()
    )


def _decision(index: dict, row: dict, *, closed: bool = False) -> dict:
    prefix = 'decision_' if closed else ''
    identity = {
        'decision_agent_name': row['decision_agent_name'], 'symbol': row['symbol'],
        'source_market_date': row[prefix + 'source_market_date'],
        'target_market_date': row[prefix + 'target_market_date'],
    }
    result = index.setdefault(row['decision_snapshot_id'], {
        **identity, 'orders': 0, 'buy_fills': 0, 'sell_fills': 0, 'closed_net_outcome': None,
    })
    if any(result[k] != v for k, v in identity.items()):
        raise ValueError('Conflicting Exec decision identities')
    return result


def _closed_outcomes(doc: dict, fills: dict, by_decision: dict) -> None:
    # Account FIFO can charge another strategy for this sale. Use only fully
    # attributed entry-family lots, including sales of positions from older weeks.
    rows = doc['strategy_closed_trades']
    proof = doc['learning_evidence'].get('strategy_performance_feedback') or {}
    basis = 'strategy_virtual_entry_family'
    if not (
        rows and proof.get('status') == 'ready' and proof.get('consumer_eligible') is True
        and proof.get('blocked_reasons') == [] and proof.get('pnl_attribution_basis') == basis
        and proof.get('closed_trade_count') == len(rows)
        and all(proof.get(k + '_coverage') == 'complete' for k in (
            'transaction_cost', 'cost_basis', 'settlement_currency', 'fill_decision_lineage'))
        and {r['sell_fill_id'] for r in rows} == {k for k, f in fills.items() if f['side'] == 'sell'}
    ):
        return
    totals: dict[str, Decimal] = {}
    remaining = {k: _number(f['quantity']) for k, f in fills.items() if f['side'] == 'sell'}
    for row in rows:
        fill = fills[row['sell_fill_id']]
        quantity = _number(row.get('quantity'))
        if (quantity is None or quantity <= 0 or quantity != quantity.to_integral_value()
                or _number(row.get('strategy_family_unmatched_quantity')) != 0
                or _number(row.get('strategy_family_requested_quantity')) != _number(fill['quantity'])):
            return
        remaining[row['sell_fill_id']] -= quantity
        scope = row.get('execution_scope') or {}
        if not (
            _complete(row, closed=True) and row.get('strategy_family_learning_eligible') is True
            and row.get('pnl_attribution_basis') == basis and row.get('settlement_currency') == 'KRW'
            and row.get('transaction_cost_coverage') == 'complete'
            and scope.get('venue') in ('KIS', 'KRX') and scope.get('exchange') == 'KRX'
            and scope.get('asset_class') == 'stock'
            and scope.get('provider') == fill['broker_name'] == 'kis'
            and row['symbol'] == fill['symbol'] and row['sell_broker_order_pk'] == fill['broker_order_pk']
            and _instant(row['sell_filled_at']) == _instant(fill['filled_at'])
        ):
            return
        try:
            net, gross, buy_cost, sell_cost = (Decimal(str(row.get(k))) for k in (
                'net_realized_pnl', 'gross_realized_pnl', 'buy_transaction_cost', 'sell_transaction_cost'))
            if not all(v.is_finite() for v in (net, gross, buy_cost, sell_cost)):
                return
            if min(buy_cost, sell_cost) < 0 or gross - buy_cost - sell_cost != net:
                return
            key = row['decision_snapshot_id']
            totals[key] = totals.get(key, Decimal(0)) + net
        except DecimalException:
            return
    if any(remaining.values()):
        return
    for row in rows:
        pnl = totals[row['decision_snapshot_id']]
        _decision(by_decision, row, closed=True)['closed_net_outcome'] = 'win' if pnl > 0 else 'loss' if pnl < 0 else 'flat'


def _attribute(doc: dict, start: datetime, end: datetime) -> dict:
    orders, fills = _indexed(doc['weekly_order_samples']), _indexed(doc['fills'])
    linked = _indexed(doc['linked_broker_orders'])
    for rows, key in ((orders, 'submitted_at'), (fills, 'filled_at')):
        if any(not start <= _instant(row[key]) < end for row in rows.values()):
            raise ValueError('Exec row outside the requested week')
    by_decision: dict[str, dict] = {}
    decisions_by_order: dict[str, dict] = {}
    missing_fills = False
    for fill in fills.values():
        key = fill['broker_order_pk']
        order = linked.get(key, {})
        quantity, price = _number(fill.get('quantity')), _number(fill.get('price'))
        fields = ('symbol', 'side', 'broker_name', 'execution_plan_item_id')
        if not (
            fill.get('mode') == order.get('mode') == 'live'
            and fill.get('broker_name') == 'kis' and fill.get('side') in ('buy', 'sell')
            and _complete(fill)
            and quantity is not None and quantity > 0 and quantity == quantity.to_integral_value()
            and price is not None and price > 0
            and order.get('submitted_at') and fill.get('broker_order_submitted_at')
            and _instant(order['submitted_at']) == _instant(fill['broker_order_submitted_at'])
            <= _instant(fill['filled_at'])
            and all(fill[k] == order.get(k) == orders.get(key, order).get(k) for k in fields)
        ):
            missing_fills = True
            continue
        decision = _decision(by_decision, fill)
        if decisions_by_order.setdefault(key, decision) is not decision:
            raise ValueError('Exec order linked to multiple decisions')
        decision[fill['side'] + '_fills'] += 1
    if not missing_fills:
        _closed_outcomes(doc, fills, by_decision)
    # Order samples have no frozen decision identity. Never join on a symbol alone.
    missing_orders = False
    for key in orders:
        if key in decisions_by_order:
            decisions_by_order[key]['orders'] += 1
        else:
            missing_orders = True
    return {'orders': len(orders), 'fills': len(fills), 'by_decision': by_decision,
            'unattributed': missing_orders or missing_fills, 'unattributed_fills': missing_fills}


def execution_evidence(document: dict, *, week_start: date) -> dict:
    """Return all live totals and only the subset linked to immutable Core decisions."""
    start = datetime.combine(week_start, time.min, KST)
    end = start + timedelta(days=5)
    try:
        digest = _validate(document, start, end)
        return {'sha256': digest, **_attribute(document, start, end)}
    except (KeyError, TypeError, AttributeError) as exc:
        raise ValueError('Malformed Exec weekly evidence') from exc
