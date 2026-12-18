from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
import copy
import json
import math
from typing import Any, Sequence

from sqlalchemy import String, cast, func, select

from app.db import session_scope
from app.db_models import SignalDeciderExecutionPlanItem

SIGNAL_DECIDER_EXEC_SUBMISSION_MAX_BYTES = 24 * 1024
# Initial, current and pending quantity revisions can coexist with one retired watch.
_QUANTITY_REPLAY_MAX_BYTES = 36 * 1024
SIGNAL_DECIDER_EXEC_CLEANUP_MIN_BYTES = 64 * 1024
DEFAULT_CLEANUP_BATCH_SIZE = 100
_MAX_SUMMARY_ITEMS = 8
_MAX_TEXT_CHARS = 512
_MAX_LIST_ITEMS = 10
_MAX_DICT_KEYS = 40

_BULKY_STORAGE_KEYS = {
    'candidate_arrays',
    'candidate_payload',
    'candidates',
    'context',
    'decider_handoff_context',
    'decider_input_context',
    'input_feature_snapshot_payload',
    'items',
    'last_request_payload',
    'last_response_payload',
    'raw_context',
    'raw_decider_input_context',
    'raw_request_payload',
    'request_payload',
    'risk_context',
    'symbol_day_context',
}


@dataclass(frozen=True)
class SubmissionPayloadSlimmingResult:
    payload: dict[str, Any] | None
    changed: bool
    original_size_bytes: int
    slimmed_size_bytes: int
    truncated: bool


def _json_safe(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value, 'f') if value.is_finite() else None
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_json_safe(item) for item in value]
    if isinstance(value, tuple):
        return [_json_safe(item) for item in value]
    return value


def json_size_bytes(value: Any) -> int:
    return len(json.dumps(_json_safe(value), ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode('utf-8'))


def _normalize_text(value: Any, *, lowercase: bool = False) -> str | None:
    if value is None:
        return None
    normalized = str(value).strip()
    if not normalized:
        return None
    return normalized.lower() if lowercase else normalized


def _truncate_text(value: Any, *, max_chars: int = _MAX_TEXT_CHARS) -> Any:
    value = _json_safe(value)
    if not isinstance(value, str) or len(value) <= max_chars:
        return value
    return {
        'preview': value[:max_chars],
        'truncated': True,
        'original_length': len(value),
    }


def summarize_error(error: Any) -> dict[str, Any] | None:
    if not isinstance(error, dict):
        text = _normalize_text(error)
        return {'message': _truncate_text(text)} if text else None
    summary: dict[str, Any] = {}
    for key in ('code', 'status', 'status_code', 'retryable', 'message', 'detail', 'reason'):
        if key in error and error.get(key) is not None:
            summary[key] = _truncate_text(error.get(key))
    for key in ('exec_trace_id', 'request_id', 'trace_id'):
        if key in error and error.get(key) is not None:
            summary[key] = _truncate_text(error.get(key), max_chars=128)
    return summary or None


def _compact_quantity_policy(policy: Any) -> dict[str, Any] | None:
    if not isinstance(policy, dict):
        return None
    compact: dict[str, Any] = {}
    for key in (
        'type',
        'quantity',
        'budget_krw',
        'allocation_mode',
        'estimated_reference_price',
        'estimated_notional_krw',
        'limit_price',
        'trigger_price',
        'max_safe_notional_krw',
        'liquidity_tier',
        'pricing_note',
        'linked_entry_item_key',
    ):
        if key in policy and policy.get(key) is not None:
            compact[key] = _truncate_text(policy.get(key), max_chars=256)
    sizing_hints = policy.get('sizing_hints')
    if isinstance(sizing_hints, list) and sizing_hints:
        compact['sizing_hints'] = [_truncate_text(item, max_chars=160) for item in sizing_hints[:3]]
        if len(sizing_hints) > 3:
            compact['sizing_hints_omitted_count'] = len(sizing_hints) - 3
    return compact or None


def _compact_risk_context_summary(risk_context: Any) -> dict[str, Any] | None:
    if not isinstance(risk_context, dict):
        return None
    compact: dict[str, Any] = {}
    for key in (
        'classification',
        'agent_name',
        'decision_agent_name',
        'core_plan_item_id',
        'core_client_order_id',
        'account_reference',
        'account_label',
        'target_trade_date',
        'source_market_date',
        'policy_version',
        'decision_snapshot_id',
        'source_feedback_id',
        'decision_run_id',
        'target_price',
        'stop_loss_price',
        'allocation_budget_krw',
        'expected_return_pct',
        'confidence_score_10',
        'conviction_score_10',
        'entry_execution_mode',
        'tactical_action',
        'original_watch_trigger_price',
        'original_watch_chase_limit_price',
        'delegated_gate_confirmation_required',
    ):
        if key in risk_context and risk_context.get(key) is not None:
            compact[key] = _truncate_text(risk_context.get(key), max_chars=256)
    for list_key in ('data_quality_warnings', 'decision_risks', 'risk_flags'):
        values = risk_context.get(list_key)
        if isinstance(values, list) and values:
            compact[list_key] = [_truncate_text(value, max_chars=160) for value in values[:3]]
            if len(values) > 3:
                compact[f'{list_key}_omitted_count'] = len(values) - 3
    delegated_gate_codes = risk_context.get('delegated_gate_codes')
    if isinstance(delegated_gate_codes, list):
        compact['delegated_gate_codes'] = [
            _truncate_text(code, max_chars=160)
            for code in delegated_gate_codes[:10]
        ]
    delegated_gates = risk_context.get('delegated_gates')
    if isinstance(delegated_gates, list):
        compact['delegated_gates'] = [
            {
                key: _json_safe(gate.get(key))
                for key in (
                    'code',
                    'observed_value',
                    'field_path',
                    'comparator',
                    'threshold',
                    'policy_version',
                    'observed_at',
                    'recheck_source',
                    'expires_at',
                )
                if key in gate
            }
            for gate in delegated_gates
            if isinstance(gate, dict)
        ]
    execution_feasibility = risk_context.get('execution_feasibility_context')
    if isinstance(execution_feasibility, dict):
        compact['execution_feasibility_context'] = {
            key: _truncate_text(execution_feasibility.get(key), max_chars=160)
            for key in (
                'expected_slippage_bps',
                'expected_slippage_basis',
                'expected_slippage_status',
                'expected_slippage_reason',
                'liquidity_tier',
                'max_safe_notional_krw',
            )
            if key in execution_feasibility
        }
    decision_quality = risk_context.get('decision_input_quality_context')
    if isinstance(decision_quality, dict):
        compact['decision_input_quality_summary'] = _compact_decision_quality_summary(decision_quality)
    market_regime = risk_context.get('market_regime_context')
    if isinstance(market_regime, dict):
        compact['market_regime_context'] = {
            key: _truncate_text(market_regime.get(key), max_chars=160)
            for key in (
                'schema_version',
                'posture',
                'reason_code',
                'recommended_exec_action',
                'recommended_sizing_multiplier',
            )
            if market_regime.get(key) is not None
        }
    return compact or None


def _compact_decision_quality_summary(payload: dict[str, Any]) -> dict[str, Any]:
    summary: dict[str, Any] = {}
    for key in ('schema_version', 'overall_status', 'final_judgment', 'confidence_adjustment', 'paid_api_dependency'):
        if key in payload and payload.get(key) is not None:
            summary[key] = _truncate_text(payload.get(key), max_chars=160)
    execution_feasibility = payload.get('execution_feasibility')
    if isinstance(execution_feasibility, dict):
        summary['execution_feasibility'] = {
            key: _truncate_text(execution_feasibility.get(key), max_chars=160)
            for key in (
                'status',
                'score',
                'liquidity_tier',
                'max_safe_notional_krw',
                'expected_slippage_bps',
                'expected_slippage_basis',
                'expected_slippage_status',
                'expected_slippage_reason',
            )
            if key in execution_feasibility
        }
    return summary


def compact_exec_plan_item(item: Any) -> dict[str, Any] | None:
    if not isinstance(item, dict):
        return None
    compact: dict[str, Any] = {}
    for key in (
        'core_item_key',
        'agent_name',
        'decision_agent_name',
        'symbol',
        'side',
        'intent',
        'limit_price',
        'trigger_price',
        'time_in_force',
        'decision_snapshot_id',
    ):
        if key in item and item.get(key) is not None:
            compact[key] = _truncate_text(item.get(key), max_chars=256)
    quantity_policy = _compact_quantity_policy(item.get('quantity_policy'))
    if quantity_policy:
        compact['quantity_policy'] = quantity_policy
    risk_summary = _compact_risk_context_summary(item.get('risk_context'))
    if risk_summary:
        compact['risk_context_summary'] = risk_summary
    return compact or None


def compact_exec_response_item(item: Any) -> dict[str, Any] | None:
    if not isinstance(item, dict):
        return None
    compact: dict[str, Any] = {}
    for key in (
        'core_item_key',
        'client_key',
        'external_item_key',
        'execution_plan_id',
        'execution_plan_item_id',
        'plan_item_id',
        'id',
        'status',
        'plan_item_status',
        'decision_status',
        'symbol',
        'side',
        'intent',
        'quantity',
        'filled_quantity',
        'remaining_quantity',
        'limit_price',
        'trigger_price',
        'price',
        'avg_price',
        'broker_order_id',
        'order_id',
        'client_order_id',
        'exec_trace_id',
        'trace_id',
        'request_id',
        'updated_at',
        'observed_at',
        'terminal',
        'reason',
        'reason_code',
        'reason_family',
        'rejection_disposition',
        'retry_after',
        'message',
        'exec_agent_action',
        'agent_action',
        'approval_action',
        'decision_action',
        'risk_decision',
        'monitoring_status',
        'monitoring_state',
        'watch_status',
        'target_profile',
        'target_tag',
        'special_tactical_scalp',
    ):
        if key in item and item.get(key) is not None:
            compact[key] = _truncate_text(item.get(key), max_chars=256)
    error = summarize_error(item.get('error'))
    if error:
        compact['error'] = error
    agent_sizing = item.get('agent_sizing')
    if isinstance(agent_sizing, dict):
        compact['agent_sizing'] = {
            key: _truncate_text(agent_sizing.get(key), max_chars=256)
            for key in (
                'approved',
                'quantity',
                'price',
                'limit_price',
                'notional_krw',
                'approved_notional',
                'approved_notional_krw',
                'action',
                'reason_code',
                'reason',
                'rejection_reason',
                'risk_decision',
                'target_profile',
                'target_tag',
                'special_tactical_scalp',
                'exec_trace_id',
            )
            if agent_sizing.get(key) is not None
        }
    decision = item.get('decision')
    if isinstance(decision, dict):
        compact['decision'] = {
            key: _truncate_text(decision.get(key), max_chars=256)
            for key in (
                'action',
                'decision',
                'reason_code',
                'reason_family',
                'rejection_disposition',
                'reason',
                'retry_after',
                'source',
                'event',
                'recorded_at',
            )
            if decision.get(key) is not None
        }
    return compact or None


def compact_exec_item_link(link: Any) -> dict[str, Any] | None:
    if not isinstance(link, dict):
        return None
    compact: dict[str, Any] = {}
    identity_keys = {
        'core_item_key',
        'exec_plan_id',
        'exec_plan_item_id',
    }
    for key in (
        'core_item_key',
        'intent',
        'side',
        'symbol',
        'trigger_price',
        'limit_price',
        'exec_plan_id',
        'exec_plan_item_id',
        'ack_status',
        'remote_status',
        'remote_status_source',
    ):
        if key in link and link.get(key) is not None:
            compact[key] = (
                _json_safe(link.get(key))
                if key in identity_keys
                else _truncate_text(link.get(key), max_chars=256)
            )
    response_item = compact_exec_response_item(link.get('response_item'))
    if response_item:
        compact['response_item'] = response_item
    current_state = compact_exec_response_item(link.get('current_state'))
    if current_state:
        compact['current_state'] = current_state
    prior_rejection = compact_exec_response_item(link.get('prior_retryable_rejection'))
    if prior_rejection:
        compact['prior_retryable_rejection'] = prior_rejection
    return compact or None


def _items_by_core_key(payload: dict[str, Any]) -> dict[str, dict[str, Any]]:
    items = payload.get('items') if isinstance(payload.get('items'), list) else []
    keyed: dict[str, dict[str, Any]] = {}
    for item in items:
        if not isinstance(item, dict):
            continue
        key = _normalize_text(item.get('core_item_key'))
        if key:
            keyed[key] = item
    return keyed


def compact_exec_request_summary(
    payload: Any,
    *,
    item_links: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    if not isinstance(payload, dict):
        return None
    items = payload.get('items') if isinstance(payload.get('items'), list) else []
    keyed_items = _items_by_core_key(payload)
    requested_keys = [
        _normalize_text(link.get('core_item_key'))
        for link in (item_links or [])
        if isinstance(link, dict) and _normalize_text(link.get('core_item_key'))
    ]
    selected_items = [keyed_items[key] for key in requested_keys if key in keyed_items]
    if not selected_items and len(items) == 1 and isinstance(items[0], dict):
        selected_items = [items[0]]

    summary: dict[str, Any] = {
        'schema_version': 'exec_dispatch_request_summary_v1',
        'plan_id': payload.get('plan_id'),
        'source': payload.get('source'),
        'mode': payload.get('mode'),
        'market_date': payload.get('market_date'),
        'strategy_run_id': payload.get('strategy_run_id'),
        'requested_at': payload.get('requested_at'),
        'total_item_count': len(items),
        'row_item_count': len(selected_items),
        'intent_counts': dict(
            sorted(
                Counter(
                    _normalize_text(item.get('intent'), lowercase=True) or 'unknown'
                    for item in items
                    if isinstance(item, dict)
                ).items()
            )
        ),
        'symbols': sorted({str(item.get('symbol')) for item in selected_items if isinstance(item, dict) and item.get('symbol')}),
        'row_items': [compact for item in selected_items[:_MAX_SUMMARY_ITEMS] if (compact := compact_exec_plan_item(item))],
        'omitted_payloads': {
            'full_items_array': True,
            'request_bodies': True,
            'raw_decider_inputs': True,
            'nested_handoff_contexts': True,
        },
    }
    metadata = payload.get('metadata')
    if isinstance(metadata, dict):
        summary['metadata'] = {
            key: _truncate_text(metadata.get(key), max_chars=256)
            for key in (
                'schema_version',
                'agent_name',
                'decision_agent_name',
                'trigger',
                'requested_at',
                'account_reference',
                'account_label',
                'source_market_date',
                'target_trade_date',
                'dispatch_material_fingerprint',
            )
            if metadata.get(key) is not None
        }
    if len(selected_items) > _MAX_SUMMARY_ITEMS:
        summary['row_items_omitted_count'] = len(selected_items) - _MAX_SUMMARY_ITEMS
    return enforce_json_size(summary, max_bytes=SIGNAL_DECIDER_EXEC_SUBMISSION_MAX_BYTES // 2, label='exec_request_summary')


def compact_exec_response_summary(
    payload: Any,
    *,
    item_links: Sequence[dict[str, Any]] | None = None,
) -> dict[str, Any] | None:
    if not isinstance(payload, dict):
        return None
    if isinstance(payload.get('item_acks'), list):
        response_items = payload['item_acks']
    elif isinstance(payload.get('items'), list):
        response_items = payload['items']
    else:
        response_items = []
    response_by_key: dict[str, dict[str, Any]] = {}
    for item in response_items:
        if not isinstance(item, dict):
            continue
        key = _normalize_text(item.get('core_item_key') or item.get('client_key') or item.get('external_item_key'))
        if key:
            response_by_key[key] = item
    requested_keys = [
        _normalize_text(link.get('core_item_key'))
        for link in (item_links or [])
        if isinstance(link, dict) and _normalize_text(link.get('core_item_key'))
    ]
    selected_items = [response_by_key[key] for key in requested_keys if key in response_by_key]
    validation_failures = payload.get('validation_failures') if isinstance(payload.get('validation_failures'), list) else []
    summary = {
        'schema_version': 'exec_dispatch_response_summary_v1',
        'execution_plan_id': _normalize_text(payload.get('execution_plan_id')),
        'accepted_item_count': payload.get('accepted_item_count'),
        'rejected_item_count': payload.get('rejected_item_count'),
        'total_item_count': len(response_items),
        'row_item_count': len(selected_items),
        'validation_failures': [_shallow_slim(value) for value in validation_failures[:3]],
        'row_items': [compact for item in selected_items[:_MAX_SUMMARY_ITEMS] if (compact := compact_exec_response_item(item))],
        'omitted_payloads': {
            'full_response_items_array': True,
            'bulky_nested_contexts': True,
        },
    }
    contract_ack = payload.get('contract_ack')
    if isinstance(contract_ack, dict):
        summary['contract_ack'] = {
            key: _json_safe(contract_ack.get(key))
            for key in (
                'schema_version',
                'contract_version',
                'capability',
                'plan_id',
                'status',
                'dispatch_material_fingerprint',
            )
            if contract_ack.get(key) is not None
        }
    if len(validation_failures) > 3:
        summary['validation_failures_omitted_count'] = len(validation_failures) - 3
    if len(selected_items) > _MAX_SUMMARY_ITEMS:
        summary['row_items_omitted_count'] = len(selected_items) - _MAX_SUMMARY_ITEMS
    return enforce_json_size(summary, max_bytes=SIGNAL_DECIDER_EXEC_SUBMISSION_MAX_BYTES // 2, label='exec_response_summary')


def _compact_remote_item(item: Any, *, kind: str) -> dict[str, Any] | None:
    if not isinstance(item, dict):
        return None
    fields_by_kind = {
        'order': (
            'id',
            'broker_order_pk',
            'broker_order_id',
            'order_id',
            'client_order_id',
            'execution_plan_item_id',
            'plan_item_id',
            'symbol',
            'side',
            'status',
            'current_status',
            'broker_status',
            'quantity',
            'filled_quantity',
            'remaining_quantity',
            'price',
            'limit_price',
            'avg_price',
            'average_fill_price',
            'avg_fill_price',
            'fill_price',
            'executed_quantity',
            'cumulative_filled_quantity',
            'filled_at',
            'last_filled_at',
            'submitted_at',
            'created_at',
            'updated_at',
            'reason',
            'message',
        ),
        'execution': (
            'id',
            'execution_fill_id',
            'execution_id',
            'broker_execution_id',
            'broker_order_id',
            'order_id',
            'broker_order_pk',
            'execution_plan_item_id',
            'plan_item_id',
            'exec_plan_item_id',
            'symbol',
            'side',
            'quantity',
            'filled_quantity',
            'price',
            'avg_price',
            'average_fill_price',
            'avg_fill_price',
            'fill_price',
            'executed_at',
            'filled_at',
            'last_filled_at',
            'created_at',
            'updated_at',
        ),
        'position': (
            'id',
            'account_reference',
            'provider',
            'account_scope',
            'exchange',
            'position_scope_proof',
            'symbol',
            'quantity',
            'available_quantity',
            'average_price',
            'avg_price',
            'market_value',
            'updated_at',
        ),
        'runtime': (
            'status',
            'ready',
            'mode',
            'paused',
            'kill_switch_enabled',
            'monitoring_alive',
            'last_heartbeat_at',
            'open_order_count',
            'active_execution_job_count',
        ),
    }
    compact = {
        key: _truncate_text(item.get(key), max_chars=256)
        for key in fields_by_kind.get(kind, ())
        if item.get(key) is not None
    }
    error = summarize_error(item.get('error'))
    if error:
        compact['error'] = error
    return compact or None


def compact_exec_readback(readback: Any) -> dict[str, Any] | None:
    if not isinstance(readback, dict):
        return None
    orders = readback.get('orders') if isinstance(readback.get('orders'), dict) else {}
    executions = readback.get('executions') if isinstance(readback.get('executions'), dict) else {}
    positions = readback.get('positions') if isinstance(readback.get('positions'), dict) else {}
    runtime_payload = readback.get('runtime') if isinstance(readback.get('runtime'), dict) else {}
    compact = {
        'schema_version': 'exec_dispatch_readback_summary_v1',
        'last_synced_at': readback.get('last_synced_at'),
        'trigger': readback.get('trigger'),
        'runtime': {
            'status': runtime_payload.get('status'),
            'payload': _compact_remote_item(runtime_payload.get('payload'), kind='runtime')
            if isinstance(runtime_payload.get('payload'), dict)
            else None,
            'error': summarize_error(runtime_payload.get('error')),
        },
        'execution_plans': {
            'status': (readback.get('execution_plans') or {}).get('status')
            if isinstance(readback.get('execution_plans'), dict)
            else None,
            'error': summarize_error((readback.get('execution_plans') or {}).get('error'))
            if isinstance(readback.get('execution_plans'), dict)
            else None,
        },
        'orders': {
            'status': orders.get('status'),
            'count': orders.get('count'),
            'items': [
                compact_item
                for item in (orders.get('items') or [])[:_MAX_LIST_ITEMS]
                if (compact_item := _compact_remote_item(item, kind='order'))
            ],
            'error': summarize_error(orders.get('error')),
        },
        'executions': {
            'status': executions.get('status'),
            'count': executions.get('count'),
            'items': [
                compact_item
                for item in (executions.get('items') or [])[:_MAX_LIST_ITEMS]
                if (compact_item := _compact_remote_item(item, kind='execution'))
            ],
            'error': summarize_error(executions.get('error')),
        },
        'positions': {
            'status': positions.get('status'),
            'count': positions.get('count'),
            'items': [
                compact_item
                for item in (positions.get('items') or [])[:_MAX_LIST_ITEMS]
                if (compact_item := _compact_remote_item(item, kind='position'))
            ],
            'error': summarize_error(positions.get('error')),
        },
        'derived_state': _shallow_slim(readback.get('derived_state')),
        'omitted_payloads': {
            'full_endpoint_payloads': True,
            'bulky_nested_contexts': True,
        },
    }
    for key in ('orders', 'executions', 'positions'):
        source_items = ((readback.get(key) or {}).get('items') or []) if isinstance(readback.get(key), dict) else []
        if len(source_items) > _MAX_LIST_ITEMS:
            compact[key]['items_omitted_count'] = len(source_items) - _MAX_LIST_ITEMS
    return enforce_json_size(compact, max_bytes=SIGNAL_DECIDER_EXEC_SUBMISSION_MAX_BYTES // 2, label='exec_readback')


def _shallow_slim(value: Any) -> Any:
    value = _json_safe(value)
    if isinstance(value, dict):
        compact: dict[str, Any] = {}
        for index, (key, item) in enumerate(value.items()):
            if index >= _MAX_DICT_KEYS:
                compact['omitted_key_count'] = len(value) - _MAX_DICT_KEYS
                break
            if key in _BULKY_STORAGE_KEYS:
                compact['omitted_bulky_context_count'] = int(compact.get('omitted_bulky_context_count') or 0) + 1
            elif isinstance(item, (dict, list)):
                compact[key] = _truncate_recursive(item, path=str(key), metadata={'truncated_paths': []}, depth=0)
            else:
                compact[key] = _truncate_text(item)
        return compact
    if isinstance(value, list):
        compact_list = [_shallow_slim(item) for item in value[:_MAX_LIST_ITEMS]]
        if len(value) > _MAX_LIST_ITEMS:
            compact_list.append({'omitted_item_count': len(value) - _MAX_LIST_ITEMS})
        return compact_list
    return _truncate_text(value)


def _truncate_recursive(value: Any, *, path: str, metadata: dict[str, Any], depth: int) -> Any:
    value = _json_safe(value)
    if isinstance(value, str):
        if len(value) > _MAX_TEXT_CHARS:
            metadata['truncated_paths'].append(path)
        return _truncate_text(value)
    if isinstance(value, list):
        if len(value) > _MAX_LIST_ITEMS:
            metadata['truncated_paths'].append(path)
        return [
            _truncate_recursive(item, path=f'{path}[{index}]', metadata=metadata, depth=depth + 1)
            for index, item in enumerate(value[:_MAX_LIST_ITEMS])
        ]
    if isinstance(value, dict):
        if depth >= 3:
            metadata['truncated_paths'].append(path)
            return {'omitted': True, 'reason': 'max_depth_exceeded'}
        compact: dict[str, Any] = {}
        for index, (key, item) in enumerate(value.items()):
            child_path = f'{path}.{key}' if path else str(key)
            if index >= _MAX_DICT_KEYS:
                compact['omitted_key_count'] = len(value) - _MAX_DICT_KEYS
                metadata['truncated_paths'].append(path)
                break
            if key in _BULKY_STORAGE_KEYS:
                compact['omitted_bulky_context_count'] = int(compact.get('omitted_bulky_context_count') or 0) + 1
                metadata['truncated_paths'].append(f'{path}.<bulky_context>' if path else '<bulky_context>')
                continue
            compact[key] = _truncate_recursive(item, path=child_path, metadata=metadata, depth=depth + 1)
        return compact
    return value


def enforce_json_size(payload: dict[str, Any], *, max_bytes: int, label: str) -> dict[str, Any]:
    safe_payload = _json_safe(payload)
    original_size = json_size_bytes(safe_payload)
    if original_size <= max_bytes:
        return safe_payload

    metadata: dict[str, Any] = {
        'truncated': True,
        'label': label,
        'max_size_bytes': max_bytes,
        'original_size_bytes': original_size,
        'truncated_paths': [],
    }
    slimmed = _truncate_recursive(safe_payload, path='', metadata=metadata, depth=0)
    if not isinstance(slimmed, dict):
        slimmed = {'payload': slimmed}
    metadata['final_size_bytes'] = json_size_bytes(slimmed)
    slimmed['storage_slimming'] = metadata
    if json_size_bytes(slimmed) <= max_bytes:
        return slimmed
    fallback = {
        'storage_slimming': {
            **metadata,
            'fallback_applied': True,
            'final_size_bytes': None,
        },
        'summary': 'Payload exceeded per-item storage limit and was reduced to metadata only.',
    }
    fallback['storage_slimming']['final_size_bytes'] = json_size_bytes(fallback)
    return fallback


def _selected_json_fields(value: Any, keys: Sequence[str]) -> dict[str, Any]:
    if not isinstance(value, dict):
        return {}
    return {
        key: copy.deepcopy(_json_safe(value.get(key)))
        for key in keys
        if key in value and value.get(key) is not None
    }


def _compact_revision_record(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    compact = _selected_json_fields(
        value,
        (
            'decision_snapshot_id',
            'decision_agent_name',
            'symbol',
            'execution_status',
            'eligibility_status',
            'archived_at',
            'row_authority_fingerprint',
            'reconstructed_at',
            'evidence_basis',
            'frozen_prior_row_authority_fingerprint',
            'frozen_revoked_row_authority_fingerprint',
            'reason_code',
        ),
    )
    dispatch = value.get('dispatch_evidence')
    if isinstance(dispatch, dict):
        compact_dispatch = _selected_json_fields(
            dispatch,
            (
                'plan_id',
                'plan_fingerprint',
                'dispatch_revision_fingerprint',
                'dispatch_material_fingerprint',
                'dispatch_status',
                'destination_binding',
                'contract_proof',
                'retired_at',
                'retirement_reason',
                'recovery_generation',
            ),
        )
        if isinstance(dispatch.get('item_links'), list):
            compact_dispatch['item_links'] = copy.deepcopy(
                _json_safe(dispatch.get('item_links'))
            )
        compact['dispatch_evidence'] = compact_dispatch
        if compact_dispatch.get('retirement_reason') in (
            'exec_contract_quarantine_recovered',
            'transient_buy_authority_recovered',
            'preopen_monitor_authority_revalidated',
        ):
            compact.update(_selected_json_fields(value, ('retired_core_quantity_policy',)))
    return compact or None


def _bound_recovery_revisions(
    revocation: dict[str, Any] | None, revisions: list[Any], active: dict[str, Any],
) -> list[dict[str, Any]]:
    if not revocation or revocation.get('reason_code') not in (
        'current_live_market_evidence_unavailable', 'agent_context_authority_changed',
    ):
        return []
    if not revocation.get('plan_id'):
        return []
    # Preserve contradictions as well as matches. A mismatched archive must never look missing.
    bound = []
    for record in revisions:
        if not isinstance(record, dict) or not isinstance(record.get('dispatch_evidence'), dict):
            continue
        if record['dispatch_evidence'].get('plan_id') != revocation['plan_id']:
            continue
        compact = _compact_revision_record(record)
        if compact:
            dispatch = compact['dispatch_evidence']
            # The active plan already retains this exact acceptance proof.
            if (
                dispatch['plan_id'] == active['plan_id']
                and dispatch.get('contract_proof') == active.get('contract_proof')
            ):
                dispatch.pop('contract_proof', None)
            bound.append(compact)
    return bound


def _compact_revocation_record(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    compact = _selected_json_fields(
        value,
        (
            'schema_version',
            'status',
            'ack_status',
            'reason_code',
            'requested_at',
            'acknowledged_at',
            'prior_decision_snapshot_id',
            'replacement_decision_snapshot_id',
            'replacement_observation_id',
            'replacement_action',
            'replacement_actionable',
            'plan_id',
            'failure_source',
            'destination_binding',
            'prior_dispatch_revision_fingerprint',
            'replacement_dispatch_revision_fingerprint',
            'prior_authority_generation_fingerprint',
            'replacement_authority_generation_fingerprint',
            'prior_row_authority_fingerprint',
            'revoked_row_authority_fingerprint',
            'quarantine_observed_at',
            'quarantine_trigger',
            'recovery',
        ),
    )
    if isinstance(value.get('item_links'), list):
        compact['item_links'] = copy.deepcopy(_json_safe(value.get('item_links')))
    request = value.get('request')
    if isinstance(request, dict):
        compact_request = _selected_json_fields(
            request,
            (
                'schema_version',
                'contract_version',
                'required_capability',
                'plan_id',
                'reason_code',
                'replacement_decision_snapshot_id',
                'replacement_observation_id',
                'replacement_action',
                'requested_at',
            ),
        )
        if isinstance(request.get('items'), list):
            compact_request['items'] = copy.deepcopy(_json_safe(request.get('items')))
        compact['request'] = compact_request
    response = value.get('response')
    if isinstance(response, dict):
        compact_response = _selected_json_fields(
            response,
            (
                'schema_version',
                'plan_id',
                'execution_plan_id',
                'status',
                'contract_ack',
                'reason_code',
                'accepted_count',
                'rejected_count',
                'revoked_count',
                'revoked_item_count',
                'manual_review_item_count',
                'preserved_item_count',
                'idempotent_replay',
            ),
        )
        if isinstance(response.get('item_acks'), list):
            compact_response['item_acks'] = copy.deepcopy(
                _json_safe(response.get('item_acks'))
            )
        compact['response'] = compact_response
    return compact or None


def _compact_dispatch_reconciliation(value: Any) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    compact = _selected_json_fields(
        value,
        (
            'schema_version',
            'status',
            'reason_code',
            'requested_at',
            'reconciled_at',
            'observed_at',
            'trigger',
            'plan_id',
            'plan_fingerprint',
            'submitted_dispatch_revision_fingerprint',
            'current_dispatch_revision_fingerprint',
            'dispatch_material_fingerprint',
            'raw_dispatch_status',
            'destination_binding',
            'expected_destination',
            'active_destination',
            'remote_authority_created',
            'requeued_at',
            'requeue_trigger',
        ),
    )
    error = summarize_error(value.get('error'))
    if error:
        compact['error'] = error
    return compact or None


def _compact_pending_activation_request_summary(
    value: Any,
) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    compact = _selected_json_fields(
        value,
        (
            'schema_version',
            'plan_id',
            'requested_at',
            'total_item_count',
            'row_item_count',
        ),
    )
    row_items = value.get('row_items')
    if isinstance(row_items, list):
        compact['row_items'] = [
            item
            for raw_item in row_items
            if (
                item := _selected_json_fields(
                    raw_item,
                    ('core_item_key', 'decision_snapshot_id'),
                )
            )
        ]
    metadata = value.get('metadata')
    if isinstance(metadata, dict):
        compact['metadata'] = copy.deepcopy(_json_safe(metadata))
    return compact or None


def _compact_pending_activation_response_summary(
    value: Any,
) -> dict[str, Any] | None:
    if not isinstance(value, dict):
        return None
    compact = _selected_json_fields(
        value,
        (
            'schema_version',
            'execution_plan_id',
            'accepted_item_count',
            'rejected_item_count',
            'total_item_count',
            'row_item_count',
        ),
    )
    row_items = value.get('row_items')
    if isinstance(row_items, list):
        compact['row_items'] = [
            item
            for raw_item in row_items
            if (
                item := _selected_json_fields(
                    raw_item,
                    (
                        'core_item_key',
                        'execution_plan_id',
                        'execution_plan_item_id',
                    ),
                )
            )
        ]
    contract_ack = value.get('contract_ack')
    if isinstance(contract_ack, dict):
        compact['contract_ack'] = copy.deepcopy(_json_safe(contract_ack))
    return compact or None


def _with_field_if_fits(
    target: dict[str, Any],
    key: str,
    value: Any,
    *,
    max_bytes: int,
) -> bool:
    candidate = copy.deepcopy(target)
    candidate[key] = value
    if json_size_bytes(candidate) > max_bytes:
        return False
    target[key] = value
    return True


def slim_signal_decider_exec_submission_payload(
    payload: Any,
    *,
    max_bytes: int | None = None,
) -> SubmissionPayloadSlimmingResult:
    original_size = json_size_bytes(payload)
    if not isinstance(payload, dict):
        return SubmissionPayloadSlimmingResult(
            payload=None,
            changed=payload is not None,
            original_size_bytes=original_size,
            slimmed_size_bytes=0,
            truncated=False,
        )

    exec_dispatch = payload.get('exec_dispatch') if isinstance(payload.get('exec_dispatch'), dict) else None
    if exec_dispatch is None:
        return SubmissionPayloadSlimmingResult(
            payload=payload,
            changed=False,
            original_size_bytes=original_size,
            slimmed_size_bytes=original_size,
            truncated=False,
        )

    item_links = [
        compact
        for item in (exec_dispatch.get('item_links') or [])
        if (compact := compact_exec_item_link(item))
    ]
    critical_exec: dict[str, Any] = {
        'plan_id': exec_dispatch.get('plan_id'),
        'plan_fingerprint': exec_dispatch.get('plan_fingerprint'),
        'dispatch_revision_fingerprint': exec_dispatch.get(
            'dispatch_revision_fingerprint'
        ),
        'dispatch_material_fingerprint': exec_dispatch.get(
            'dispatch_material_fingerprint'
        ),
        'dispatch_batch_key': exec_dispatch.get('dispatch_batch_key'),
        'dispatch_status': exec_dispatch.get('dispatch_status'),
        'prior_execution_status': exec_dispatch.get('prior_execution_status'),
        'prior_eligibility_status': exec_dispatch.get('prior_eligibility_status'),
        'last_error': summarize_error(exec_dispatch.get('last_error')),
        'item_links': item_links,
    }
    contract_proof = exec_dispatch.get('contract_proof')
    if isinstance(contract_proof, dict):
        critical_exec['contract_proof'] = copy.deepcopy(_json_safe(contract_proof))
    destination_binding = exec_dispatch.get('destination_binding')
    if isinstance(destination_binding, dict):
        critical_exec['destination_binding'] = copy.deepcopy(
            _json_safe(destination_binding)
        )
    authority_generation_before = exec_dispatch.get('authority_generation_before')
    if isinstance(authority_generation_before, dict):
        critical_exec['authority_generation_before'] = copy.deepcopy(
            _json_safe(authority_generation_before)
        )

    request_summary = exec_dispatch.get('last_request_summary')
    if not isinstance(request_summary, dict):
        request_summary = compact_exec_request_summary(
            exec_dispatch.get('last_request_payload'),
            item_links=item_links,
        )
    response_summary = exec_dispatch.get('last_response_summary')
    if not isinstance(response_summary, dict):
        response_summary = compact_exec_response_summary(
            exec_dispatch.get('last_response_payload'),
            item_links=item_links,
        )
    core_activation = (
        contract_proof.get('core_activation')
        if isinstance(contract_proof, dict)
        and isinstance(contract_proof.get('core_activation'), dict)
        else {}
    )
    pending_activation = (
        _normalize_text(core_activation.get('status'), lowercase=True)
        == 'pending'
    )
    dispatch_status = _normalize_text(exec_dispatch.get('dispatch_status'), lowercase=True)
    preserve_acceptance_evidence = pending_activation or dispatch_status == 'accepted'
    if preserve_acceptance_evidence or dispatch_status == 'pending_remote_ack':
        compact_request_summary = _compact_pending_activation_request_summary(
            request_summary
        )
        if compact_request_summary is not None:
            critical_exec['last_request_summary'] = compact_request_summary
    if preserve_acceptance_evidence:
        compact_response_summary = _compact_pending_activation_response_summary(
            response_summary
        )
        if compact_response_summary is not None:
            critical_exec['last_response_summary'] = compact_response_summary

    optional_exec: dict[str, Any] = {
        'readback': compact_exec_readback(exec_dispatch.get('readback')),
        'last_attempt_at': exec_dispatch.get('last_attempt_at'),
        'last_success_at': exec_dispatch.get('last_success_at'),
        'attempts': [
            _shallow_slim(item)
            for item in (exec_dispatch.get('attempts') or [])[-5:]
        ],
    }
    if isinstance(request_summary, dict) and not pending_activation:
        optional_exec['last_request_summary'] = request_summary
    if isinstance(response_summary, dict) and not pending_activation:
        optional_exec['last_response_summary'] = response_summary
    core_state_sync = exec_dispatch.get('core_state_sync')
    if isinstance(core_state_sync, dict):
        optional_exec['core_state_sync'] = _shallow_slim(core_state_sync)
    terminal_state_sync = exec_dispatch.get('terminal_state_sync')
    if isinstance(terminal_state_sync, dict):
        optional_exec['terminal_state_sync'] = _shallow_slim(
            terminal_state_sync
        )

    raw_lifecycle_payload: dict[str, Any] = {}
    for lifecycle_key, expected_type in (
        ('revision_history', list),
        ('revocation', dict),
        ('revocation_history', list),
        ('dispatch_reconciliation', dict),
    ):
        raw_lifecycle_evidence = payload.get(lifecycle_key)
        if isinstance(raw_lifecycle_evidence, expected_type):
            raw_lifecycle_payload[lifecycle_key] = copy.deepcopy(
                _json_safe(
                    raw_lifecycle_evidence[-5:]
                    if isinstance(raw_lifecycle_evidence, list)
                    else raw_lifecycle_evidence
                )
            )
    critical_revocation = None
    critical_revocation_history = None
    raw_revocation = raw_lifecycle_payload.get('revocation')
    if isinstance(raw_revocation, dict):
        revocation_status = _normalize_text(
            raw_revocation.get('status'), lowercase=True
        )
        revocation_ack_status = _normalize_text(
            raw_revocation.get('ack_status'), lowercase=True
        )
        if revocation_status == 'pending' or (
            revocation_status == 'acknowledged'
            and revocation_ack_status == 'revoked'
        ):
            critical_revocation = _compact_revocation_record(raw_revocation)
        if (
            revocation_status == 'acknowledged'
            and revocation_ack_status == 'revoked'
        ):
            raw_revocation_history = raw_lifecycle_payload.get(
                'revocation_history'
            )
            if isinstance(raw_revocation_history, list) and raw_revocation_history:
                latest_revocation_ack = _compact_revocation_record(
                    raw_revocation_history[-1]
                )
                if latest_revocation_ack is not None:
                    critical_revocation_history = [latest_revocation_ack]
    reconciliation = _compact_dispatch_reconciliation(
        raw_lifecycle_payload.get('dispatch_reconciliation')
    )

    slimmed_payload: dict[str, Any] = {
        'mode': payload.get('mode') or 'exec_dispatch',
        'exec_dispatch': critical_exec,
    }
    if critical_revocation is not None:
        slimmed_payload['revocation'] = critical_revocation
    if critical_revocation_history is not None:
        slimmed_payload['revocation_history'] = critical_revocation_history
    if reconciliation is not None:
        slimmed_payload['dispatch_reconciliation'] = reconciliation
    revisions = raw_lifecycle_payload.get('revision_history') or []
    bound_revisions = _bound_recovery_revisions(critical_revocation, revisions, critical_exec)
    if bound_revisions:
        # Only the retired quantity policy belongs to the separate replay budget.
        slimmed_payload['revision_history'] = [
            {k: v for k, v in revision.items() if k != 'retired_core_quantity_policy'}
            for revision in bound_revisions
        ]
    base_size = json_size_bytes(slimmed_payload)
    if isinstance(payload.get('core_quantity_sizing'), dict):
        slimmed_payload['core_quantity_sizing'] = copy.deepcopy(_json_safe(payload['core_quantity_sizing']))
        if revisions and not bound_revisions:
            retired = _compact_revision_record(revisions[-1])
            if retired and 'retired_core_quantity_policy' in retired:
                slimmed_payload['revision_history'] = [retired]
    if any('retired_core_quantity_policy' in revision for revision in bound_revisions):
        # A retired policy is optional audit data. Never crowd out active replay or current fills.
        if max_bytes is not None and optional_exec['readback']:
            _with_field_if_fits(
                slimmed_payload, 'exec_dispatch', {**critical_exec, 'readback': optional_exec['readback']},
                max_bytes=max_bytes,
            )
        _with_field_if_fits(
            slimmed_payload, 'revision_history', bound_revisions,
            max_bytes=base_size + _QUANTITY_REPLAY_MAX_BYTES if max_bytes is None else max_bytes,
        )
    proof_size = json_size_bytes(slimmed_payload)
    if max_bytes is None:
        max_bytes = SIGNAL_DECIDER_EXEC_SUBMISSION_MAX_BYTES
        # Reserve only the exact replay bytes. Diagnostics cannot consume the reserve.
        replay_size = proof_size - base_size
        if base_size <= max_bytes and 0 < replay_size <= _QUANTITY_REPLAY_MAX_BYTES:
            # Fill reconciliation and event-driven sizing use the current readback.
            # It must fit the ordinary budget independently of quantity evidence.
            readback = optional_exec.get('readback')
            if readback:
                _with_field_if_fits(
                    slimmed_payload, 'exec_dispatch', {**critical_exec, 'readback': readback},
                    max_bytes=max_bytes + replay_size,
                )
            max_bytes = max(max_bytes, json_size_bytes(slimmed_payload))
    latest = _shallow_slim(payload.get('latest'))
    if proof_size > max_bytes:
        raise ValueError(
            'active exec dispatch, activation replay, or lifecycle terminal proof '
            f'exceeds the submission payload budget ({max_bytes} bytes)'
        )

    full_candidate = copy.deepcopy(slimmed_payload)
    full_candidate['exec_dispatch'].update(
        {key: value for key, value in optional_exec.items() if value is not None}
    )
    if latest is not None:
        full_candidate['latest'] = latest
    full_candidate.update(raw_lifecycle_payload)
    if json_size_bytes(full_candidate) <= max_bytes:
        slimmed_payload = full_candidate
    else:
        if latest is not None:
            _with_field_if_fits(
                slimmed_payload,
                'latest',
                latest,
                max_bytes=max_bytes,
            )
        for key, value in optional_exec.items():
            if value is None:
                continue
            candidate_exec = copy.deepcopy(slimmed_payload['exec_dispatch'])
            candidate_exec[key] = value
            _with_field_if_fits(
                slimmed_payload,
                'exec_dispatch',
                candidate_exec,
                max_bytes=max_bytes,
            )
        revocation = _compact_revocation_record(raw_lifecycle_payload.get('revocation'))
        if revocation and critical_revocation is None:
            _with_field_if_fits(
                slimmed_payload,
                'revocation',
                revocation,
                max_bytes=max_bytes,
            )
        for history_key, compact_record in (
            ('revision_history', _compact_revision_record),
            ('revocation_history', _compact_revocation_record),
        ):
            if history_key == 'revision_history' and bound_revisions:
                continue
            raw_history = raw_lifecycle_payload.get(history_key)
            if not isinstance(raw_history, list):
                continue
            compact_history = [
                record
                for item in raw_history[-2:]
                if (record := compact_record(item))
            ]
            while compact_history and not _with_field_if_fits(
                slimmed_payload,
                history_key,
                compact_history,
                max_bytes=max_bytes,
            ):
                compact_history = compact_history[1:]

    slimmed_size = json_size_bytes(slimmed_payload)
    if slimmed_size > max_bytes:
        raise ValueError(
            f'slimmed exec submission payload exceeds {max_bytes} bytes: '
            f'{slimmed_size}'
        )
    return SubmissionPayloadSlimmingResult(
        payload=slimmed_payload,
        changed=slimmed_payload != payload,
        original_size_bytes=original_size,
        slimmed_size_bytes=slimmed_size,
        truncated=slimmed_payload != payload,
    )


def cleanup_signal_decider_exec_submission_payloads(
    *,
    dry_run: bool,
    target_trade_date: str | date | None = None,
    min_payload_bytes: int = SIGNAL_DECIDER_EXEC_CLEANUP_MIN_BYTES,
    max_payload_bytes: int | None = None,
    batch_size: int = DEFAULT_CLEANUP_BATCH_SIZE,
    limit: int | None = None,
) -> dict[str, Any]:
    scanned_count = 0
    would_update_count = 0
    updated_count = 0
    bytes_before = 0
    bytes_after = 0
    sampled_rows: list[dict[str, Any]] = []
    last_seen_id = 0
    parsed_target_date = date.fromisoformat(str(target_trade_date)) if target_trade_date else None

    while True:
        remaining = None if limit is None else max(limit - scanned_count, 0)
        if remaining == 0:
            break
        current_batch_size = min(batch_size, remaining) if remaining is not None else batch_size
        with session_scope() as session:
            size_expr = func.length(cast(SignalDeciderExecutionPlanItem.submission_payload, String))
            stmt = (
                select(
                    SignalDeciderExecutionPlanItem.id,
                    SignalDeciderExecutionPlanItem.target_trade_date,
                    SignalDeciderExecutionPlanItem.account_reference,
                    SignalDeciderExecutionPlanItem.symbol,
                    SignalDeciderExecutionPlanItem.execution_status,
                    SignalDeciderExecutionPlanItem.submission_payload,
                )
                .where(
                    SignalDeciderExecutionPlanItem.id > last_seen_id,
                    SignalDeciderExecutionPlanItem.submission_payload.is_not(None),
                    size_expr >= min_payload_bytes,
                )
                .order_by(SignalDeciderExecutionPlanItem.id.asc())
                .limit(current_batch_size)
            )
            if parsed_target_date is not None:
                stmt = stmt.where(SignalDeciderExecutionPlanItem.target_trade_date == parsed_target_date)
            if not dry_run:
                stmt = stmt.with_for_update()
            rows = session.execute(stmt).all()
            if not rows:
                break
            for row in rows:
                last_seen_id = max(last_seen_id, int(row.id))
                scanned_count += 1
                result = slim_signal_decider_exec_submission_payload(
                    copy.deepcopy(row.submission_payload),
                    max_bytes=max_payload_bytes,
                )
                bytes_before += result.original_size_bytes
                bytes_after += result.slimmed_size_bytes
                if not result.changed:
                    continue
                would_update_count += 1
                sample = {
                    'plan_item_id': row.id,
                    'target_trade_date': row.target_trade_date.isoformat() if row.target_trade_date else None,
                    'account_reference': row.account_reference,
                    'symbol': row.symbol,
                    'execution_status': row.execution_status,
                    'original_size_bytes': result.original_size_bytes,
                    'slimmed_size_bytes': result.slimmed_size_bytes,
                    'truncated': result.truncated,
                }
                if len(sampled_rows) < 20:
                    sampled_rows.append(sample)
                if dry_run:
                    continue
                persisted = session.get(SignalDeciderExecutionPlanItem, row.id)
                if persisted is not None:
                    persisted.submission_payload = result.payload
                    updated_count += 1
            if dry_run:
                session.rollback()

    return {
        'dry_run': dry_run,
        'target_trade_date': parsed_target_date.isoformat() if parsed_target_date else None,
        'min_payload_bytes': min_payload_bytes,
        'max_payload_bytes': max_payload_bytes,
        'batch_size': batch_size,
        'limit': limit,
        'scanned_count': scanned_count,
        'would_update_count': would_update_count,
        'updated_count': updated_count,
        'bytes_before': bytes_before,
        'bytes_after': bytes_after,
        'bytes_saved': max(bytes_before - bytes_after, 0),
        'sampled_rows': sampled_rows,
    }
