"""Readback evidence only. A broker rejection never grants retry authority."""

from collections.abc import Sequence
from datetime import datetime
import re
from zoneinfo import ZoneInfo

from app.orders.next_open_execution import _parse_aware_datetime


_SEOUL = ZoneInfo('Asia/Seoul')


def verified_newer_watch_quantity(
    *, sizing: dict, link: dict, current: dict, orders: Sequence[dict], symbol: str, now: datetime,
) -> bool:
    """Classify prior rejections after the caller verifies ACK, binding and zero exposure."""
    policy = sizing.get('policy')
    state = current.get('core_quantity_state')
    if not orders or not isinstance(policy, dict) or not isinstance(state, dict):
        return False
    calculated = _parse_aware_datetime(policy.get('calculated_at'))
    updated = _parse_aware_datetime(current.get('updated_at'))
    revision = policy.get('revision')
    remaining = state.get('remaining_quantity')
    if not (
        current.get('status') in ('watch_monitoring_pending', 'watch_monitoring_active')
        and current.get('terminal') is False
        and current.get('side') == 'buy' and current.get('intent') == 'intraday_watch_buy'
        and type(remaining) is int and remaining > 0 and remaining == state.get('target_quantity')
        and type(revision) is int and revision > 1
        and calculated is not None and updated is not None and now.tzinfo is not None
        and calculated <= updated <= now
        and calculated.astimezone(_SEOUL).date() == now.astimezone(_SEOUL).date()
    ):
        return False

    seen: set[str] = set()
    for order in orders:
        if not isinstance(order, dict):
            return False
        order_id = order.get('broker_order_pk')
        source = order.get('source_identity')
        request = order.get('request_metadata')
        metadata = request.get('metadata') if isinstance(request, dict) else None
        prior = metadata.get('core_quantity_revision') if isinstance(metadata, dict) else None
        # The order summary has no rejection timestamp. Require even the last
        # broker sync to predate the new revision, including any later resync.
        last_sync = _parse_aware_datetime(order.get('last_broker_sync_at'))
        if not (
            isinstance(order_id, str) and order_id.strip() and order_id not in seen
            and order.get('execution_plan_item_id') == link.get('exec_plan_item_id')
            and isinstance(source, dict) and source.get('source_plan_item_id') == link.get('core_item_key')
            and order.get('symbol') == symbol and order.get('side') == 'buy'
            and order.get('broker_name') == order.get('venue') == 'kis' and order.get('asset_class') == 'stock'
            and order.get('status') == 'rejected' and order.get('last_error_classification') == 'broker_rejected'
            and re.fullmatch(r'APBK[0-9]{4}', str(order.get('last_error_code')))
            and order.get('last_error_retryable') is False
            and 'submitted_at' in order and order['submitted_at'] is None
            and 'broker_order_id' in order and order['broker_order_id'] is None
            and type(prior) is int and 0 < prior < revision
            and last_sync is not None and last_sync < calculated
            and last_sync.astimezone(_SEOUL).date() == calculated.astimezone(_SEOUL).date()
        ):
            return False
        seen.add(order_id)
    return True
