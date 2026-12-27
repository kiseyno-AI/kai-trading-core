"""Core-owned quantity authority, separate from immutable decider price contracts."""

import asyncio
from collections import defaultdict
import copy
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import hashlib
import json
from time import monotonic
from typing import Any

from sqlalchemy import select

from app.core.settings import settings
from app.db import session_scope
from app.db_models import SignalDeciderExecutionPlanItem
from app.market.clock import KST, async_get_market_state
from app.market.session import KRX_EXCHANGE_CALENDAR
from app.market.symbol_codes import is_canonical_krx_short_code
from app.orders.account_inquiry_service import trading_account_inquiry_service
from app.orders.core_quantity_sizing import (
    LEGACY_MIN_ENTRY_SCORE_10, _decimal, _whole, calculate_core_quantity_targets,
)
from app.orders.core_portfolio_risk import entry_risk_per_share, portfolio_risk_headroom
from app.orders.entry_pattern_entry_score import resolve_snapshot_entry_selection, uses_individual_wait_score
from app.orders.entry_expectancy import estimate_entry_expectancy
from app.orders.entry_expectancy_observations import holding_horizon_sessions, load_entry_expectancy_observations
from app.orders.execution_handoff_contract import CoreQuantityPolicy, ExecutionQuantityRefreshPayload
from app.orders.stock_strength_evidence import (
    SCHEMA_VERSION as STOCK_STRENGTH_VERSION, StockStrengthEvidence,
    WAIT_SECONDS as STOCK_STRENGTH_WAIT_SECONDS,
)
from app.orders.next_open_execution import (
    EXECUTION_STATUS_SUBMIT_FAILED, _execution_plan_row_authority_fingerprint, _trigger_entry_price_values,
    _is_krx_next_open_snapshot, _snapshot_request_payload,
    _specific_snapshot_krx_market, _short_term_tactical_action,
)


PORTFOLIO_ACCOUNTING_VERSION = 'core_quantity_accounting_v2'
LEGACY_ALLOCATION_VERSION = 'legacy_reward_risk_v1'
EXPECTANCY_ALLOCATION_VERSION = 'krx_entry_expectancy_allocation_v1'
_EXPECTANCY_LOAD_TIMEOUT_SECONDS = 2


def _allocation_version() -> str:
    return EXPECTANCY_ALLOCATION_VERSION if settings.core_quantity_expectancy_enabled else LEGACY_ALLOCATION_VERSION


def _score_floor_matches(inputs: dict) -> bool:
    minimum = _decimal(settings.signal_decider_next_open_min_confidence_score_10)
    return (
        minimum is not None and 0 <= minimum <= 10
        and _decimal(inputs.get('min_entry_score_10', LEGACY_MIN_ENTRY_SCORE_10)) == minimum
    )


def _stock_relative_baseline(row: Any, snapshot: Any) -> dict | None:
    context = _object(_snapshot_request_payload(snapshot).get('symbol_day_context'))
    price = _object(context.get('price_context'))
    close = _decimal(price.get('close_price'))
    captured = _datetime(price.get('captured_at'))
    created = _datetime(getattr(snapshot, 'created_at', None))
    market = _specific_snapshot_krx_market(snapshot)
    try:
        day = row.target_trade_date
        previous = KRX_EXCHANGE_CALENDAR.previous_session(day.isoformat()).date()
        closed_at = KRX_EXCHANGE_CALENDAR.session_close(previous.isoformat()).to_pydatetime()
        opened_at = KRX_EXCHANGE_CALENDAR.session_open(day.isoformat()).to_pydatetime()
    except (ValueError, TypeError, AttributeError):
        return None
    if (
        market not in {'KOSPI', 'KOSDAQ'} or getattr(snapshot, 'symbol', None) != row.symbol
        or row.source_market_date != previous or getattr(snapshot, 'market_date', None) != previous
        or price.get('trade_date') != previous.isoformat() or close is None or close <= 0
        or captured is None or created is None or not closed_at <= captured <= created < opened_at
    ):
        return None
    return {
        'schema_version': 'krx_stock_relative_baseline_v1', 'source': 'core_frozen_decision_snapshot',
        'symbol': row.symbol, 'market': market, 'market_date': day.isoformat(),
        'previous_market_date': previous.isoformat(), 'close': str(close),
        'snapshot_id': row.decision_snapshot_id, 'captured_at': captured.isoformat(),
    }


def _datetime(value: Any) -> datetime | None:
    try:
        parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    except ValueError:
        return None
    return parsed.astimezone(timezone.utc) if parsed.tzinfo is not None else None


def _state(row: Any) -> dict:
    return copy.deepcopy((row.submission_payload or {}).get('core_quantity_sizing') or {})


def _object(value: Any) -> dict:
    return value if isinstance(value, dict) else {}


def _dispatch_locks_initial_policy(row: Any) -> bool:
    submission = _object(row.submission_payload)
    dispatch = _object(submission.get('exec_dispatch'))
    if submission.get('dispatch_reconciliation'):
        return True
    # A failed response alone can still mean ambiguous acceptance. Core marks
    # those rows pending or manual-review, never a clean submit_failed.
    if not dispatch:
        return False
    return not (
        dispatch.get('dispatch_status') in {'failed', 'not_configured'}
        and getattr(row, 'execution_status', None) == EXECUTION_STATUS_SUBMIT_FAILED
        and not dispatch.get('contract_proof') and not dispatch.get('readback')
    )


def _selection_matches_plan(row: Any, selection: dict) -> bool:
    planned = _object(_object(row.validation_payload).get('entry_selection'))
    return planned == selection or not (
        uses_individual_wait_score(planned) or uses_individual_wait_score(selection)
    )


def _error_code(exc: Exception) -> str:
    return str(exc) if isinstance(exc, ValueError) and str(exc).startswith('quantity_') else type(exc).__name__


def _elapsed_now(now: datetime, started: float) -> datetime:
    return now + timedelta(seconds=max(0, monotonic() - started))


def _authority(row: Any) -> str:
    return _execution_plan_row_authority_fingerprint(row)


def _execution_event_fingerprint(rows: list) -> str:
    events = []
    for row in sorted(rows, key=lambda item: item.id):
        readback = _object(_object(_object(row.submission_payload).get('exec_dispatch')).get('readback'))
        derived = _object(readback.get('derived_state'))
        event = {key: derived.get(key) for key in (
            'entry_filled_quantity', 'exit_filled_quantity', 'open_quantity', 'order_status_counts',
        )}
        if (
            (derived.get('historical_prebroker_rejection_count') or derived.get('historical_broker_rejection_count'))
            and isinstance(derived.get('current_order_status_counts'), dict)
        ):
            event['order_status_counts'] = derived['current_order_status_counts']
        events.append([row.id, event])
    # Own quantity revisions and readback timestamps must not trigger a refresh loop.
    return hashlib.sha256(json.dumps(events, sort_keys=True).encode()).hexdigest()


def _portfolio_execution_events(runtime: dict, current_entries: set[tuple[str, str]]) -> str | None:
    evidence = _object(_object(runtime.get('core_quantity_account')).get('portfolio_risk'))
    if evidence.get('status') != 'complete':
        return None
    positions = evidence.get('positions')
    commitments = evidence.get('commitments')
    if not isinstance(positions, list) or not isinstance(commitments, list):
        return None
    events = []
    for item in commitments:
        if not isinstance(item, dict):
            return None
        if (item.get('execution_plan_id'), item.get('core_item_key')) in current_entries:
            continue
        if any(_whole(item.get(key)) for key in ('filled_quantity', 'open_quantity', 'unsubmitted_quantity')):
            events.append({key: item.get(key) for key in (
                'commitment_key', 'symbol', 'filled_quantity', 'open_quantity', 'unsubmitted_quantity',
                'sizing_price', 'stop_loss_price', 'risk_distance',
            )})
    # Outside authority also reserves risk; own revisions and volatile timestamps remain excluded.
    material = [sorted(positions, key=lambda item: item.get('symbol', '')),
                sorted(events, key=lambda item: item.get('commitment_key', ''))]
    return hashlib.sha256(json.dumps(material, sort_keys=True).encode()).hexdigest()


def _session_window(day: date, now: datetime) -> tuple[str, datetime]:
    opened = KRX_EXCHANGE_CALENDAR.session_open(day.isoformat()).to_pydatetime()
    closed = KRX_EXCHANGE_CALENDAR.session_close(day.isoformat()).to_pydatetime()
    if now < opened:
        phase = 'preopen' if now.astimezone(KST).date() == day else 'provisional'
        return phase, min(now + timedelta(seconds=settings.core_quantity_refresh_seconds), closed) if phase == 'preopen' else opened
    if now >= closed:
        raise ValueError('quantity_session_closed')
    return 'open', min(now + timedelta(seconds=settings.core_quantity_refresh_seconds), closed)


class CoreQuantityRefreshService:
    def __init__(self, integration: Any, account_service: Any = None, *, expectancy_loader: Any = None,
                 stock_strength_evidence: StockStrengthEvidence | None = None) -> None:
        self.integration = integration
        self.account_service = account_service or trading_account_inquiry_service
        self._lock = asyncio.Lock()
        self._last_account_event_probe: dict[str, datetime] = {}
        self.expectancy_loader = expectancy_loader or load_entry_expectancy_observations
        self._expectancy_cache: tuple[datetime, dict] | None = None
        self._expectancy_load: tuple[datetime, asyncio.Task] | None = None
        self.stock_strength_evidence = stock_strength_evidence

    async def _load_expectancy(self, now: datetime) -> dict:
        data = await asyncio.to_thread(self.expectancy_loader, as_of=now)
        if (not isinstance(data, dict) or not isinstance(data.get('observations'), list)
                or _object(data.get('audit')).get('reason') == 'stored_evidence_unavailable'):
            raise ValueError('invalid_expectancy_evidence')
        self._expectancy_cache = now, data
        return data

    async def _stock_strength(self, rows: list, snapshots: dict, now: datetime, deadline: float) -> dict:
        if not settings.core_quantity_stock_strength_enabled or not rows:
            return {}
        try:
            if self.stock_strength_evidence is None:
                self.stock_strength_evidence = StockStrengthEvidence()
            return await self.stock_strength_evidence.collect(rows, snapshots, as_of=now,
                                                               wait_seconds=max(0, deadline - monotonic()))
        except Exception:
            return {}  # Optional provider evidence cannot block quantity or handoff.

    @staticmethod
    def _candidate(row: Any, snapshot: Any, execution: dict | None = None) -> dict:
        values = _trigger_entry_price_values(snapshot)
        original_wait = bool(
            str(getattr(snapshot, 'next_day_open_action', None) or getattr(snapshot, 'decision_action', '')).lower() == 'wait'
            and str(getattr(snapshot, 'entry_price_basis', '')).lower() in {'trigger_limit', 'trigger'}
            and _is_krx_next_open_snapshot(snapshot)
            and all(value is not None and value > 0 for value in values.values())
            and (getattr(snapshot, 'agent_name', None) != 'short-term-decider'
                 or _short_term_tactical_action(snapshot) in {'wait', 'watch_for_trigger'})
        )
        reference = _decimal(row.estimated_reference_price)
        entry_ceiling = values['chase_limit_price'] or values['trigger_price'] or reference
        frozen = {
            'decision_snapshot_id': row.decision_snapshot_id,
            'decision_agent_name': row.decision_agent_name, 'symbol': row.symbol,
            **{key: str(value) if value is not None else None for key, value in values.items()},
            'entry_ceiling_price': str(entry_ceiling) if entry_ceiling is not None else None,
        }
        digest = hashlib.sha256(json.dumps(frozen, sort_keys=True).encode()).hexdigest()
        # An immediate next-open BUY has no trigger contract; its stored reference is only a sizing basis.
        values['trigger_price'] = values['trigger_price'] or reference
        values['chase_limit_price'] = values['chase_limit_price'] or values['trigger_price']
        validation = _object(row.validation_payload)
        quality = _object(validation.get('decision_input_quality_context'))
        feasibility = _object(quality.get('execution_feasibility'))
        request = _object(getattr(snapshot, 'request_payload', None))
        technical = _object(_object(request.get('symbol_day_context')).get('technical_snapshot'))
        execution = execution or {}
        rebound = {}
        if 'signal_rebound' in validation:
            from app.orders.signal_entry_policy import admission_inputs, rebuild_policy

            admitted = admission_inputs(row)
            entry_selection = resolve_snapshot_entry_selection(
                snapshot, frozen_cost_bps=(admitted or {}).get('round_trip_cost_bps'),
            )
            rebound['signal_rebound'] = rebuild_policy(row, snapshot, entry_selection)
        else:
            entry_selection = resolve_snapshot_entry_selection(snapshot)
        return {
            'core_plan_item_id': row.id, 'symbol': row.symbol, 'decision_agent_name': row.decision_agent_name,
            'decision_snapshot_id': row.decision_snapshot_id, **rebound,
            **values, 'price_contract_digest': digest,
            'entry_score_10': entry_selection.get('entry_score_10'),
            'entry_selection': entry_selection,
            'holding_horizon_sessions': holding_horizon_sessions(snapshot),
            'entry_expectancy_eligible': original_wait,
            'stock_relative_baseline': None if settings.core_quantity_stock_strength_enabled else _stock_relative_baseline(row, snapshot),
            'expected_return_pct': getattr(snapshot, 'expected_return_pct', None),
            'atr_pct_14': technical.get('atr_pct_14'),
            'max_safe_notional_krw': feasibility.get('max_safe_notional_krw'),
            'filled_quantity': execution.get('filled_quantity', 0),
            'pending_buy_quantity': execution.get('open_quantity', 0),
            'entry_closed': execution.get('entry_closed') is True,
        }

    @staticmethod
    def _reusable_expectancy(cutoff: datetime, now: datetime) -> bool:
        ttl = timedelta(seconds=max(900, settings.core_quantity_event_refresh_seconds + 300))
        return timedelta(0) <= now - cutoff < ttl

    def _start_expectancy(self, candidates: list[dict], now: datetime) -> tuple[datetime, asyncio.Task | dict] | None:
        if not settings.core_quantity_expectancy_enabled:
            return None
        for candidate in candidates:
            if candidate.get('entry_expectancy_eligible') is not True:
                candidate['entry_expectancy'] = {
                    'schema_version': 'entry_expectancy_v1', 'status': 'unsupported_contract',
                    'allocation_multiplier': 1, 'expected_net_return_pct': None,
                    'reasons': ['not_original_trigger_wait'],
                }
        if not any(candidate.get('entry_expectancy_eligible') is True for candidate in candidates):
            return None
        cached = self._expectancy_cache
        if cached is not None and self._reusable_expectancy(cached[0], now):
            return cached
        pending = self._expectancy_load
        if pending is None or pending[1].done():
            task = asyncio.create_task(self._load_expectancy(now))
            task.add_done_callback(lambda done: done.exception() if not done.cancelled() else None)
            pending = self._expectancy_load = (now, task)
        return pending

    async def _attach_expectancy(self, candidates: list[dict], now: datetime, cost_bps: Decimal,
                                 replay: tuple[datetime, asyncio.Task | dict] | None) -> None:
        if replay is None:
            return
        eligible = [candidate for candidate in candidates if candidate.get('entry_expectancy_eligible') is True]
        cutoff, data = replay
        try:
            if not self._reusable_expectancy(cutoff, now):
                raise ValueError('expectancy_evidence_cutoff_mismatch')
            if isinstance(data, asyncio.Task):
                data = await asyncio.wait_for(asyncio.shield(data), _EXPECTANCY_LOAD_TIMEOUT_SECONDS)
            if _object(data.get('audit')).get('reason') == 'stored_evidence_unavailable':
                raise ValueError('stored_expectancy_evidence_unavailable')
            for candidate in eligible:
                forecast = estimate_entry_expectancy(
                    candidate, data['observations'], as_of=now, round_trip_cost_bps=cost_bps,
                    population_complete=data.get('population_complete') is True,
                )
                forecast.update(
                    decision_agent_name=candidate['decision_agent_name'],
                    holding_horizon_sessions=candidate['holding_horizon_sessions'],
                    price_contract_digest=candidate['price_contract_digest'],
                    round_trip_cost_bps=str(cost_bps), as_of=now.isoformat(),
                    observation_model=_object(data.get('audit')).get('execution_model'),
                    evidence_cutoff=_object(data.get('audit')).get('as_of'),
                )
                candidate['entry_expectancy'] = forecast
        except Exception as exc:
            # Optional learning cannot revoke an otherwise valid quantity or delay delivery.
            for candidate in eligible:
                candidate['entry_expectancy'] = {
                    'schema_version': 'entry_expectancy_v1', 'status': 'load_error',
                    'allocation_multiplier': 1, 'expected_net_return_pct': None,
                    'reasons': ['stored_expectancy_evidence_unavailable'], 'error_type': type(exc).__name__,
                }

    @staticmethod
    def policy_matches_source(row: Any, snapshot: Any) -> bool:
        state = _state(row)
        initial = _object(state.get('initial_policy'))
        if initial.get('type') != 'core_sized' or snapshot is None:
            return False
        inputs = _object(initial.get('sizing_inputs'))
        candidate = CoreQuantityRefreshService._candidate(row, snapshot)
        if (state.get('source_binding') != _authority(row)
                or inputs.get('price_contract_digest') != candidate['price_contract_digest']):
            return False
        # Every acknowledged or in-flight revision must retain the same frozen entry rule.
        if 'signal_rebound' in candidate and candidate['signal_rebound'] is None:
            return False
        for key in ('initial_policy', 'policy', 'pending_request'):
            if state.get(key) is not None:
                evidence = _object(_object(state[key]).get('sizing_inputs'))
                if evidence.get('signal_rebound') != candidate.get('signal_rebound'):
                    return False
        dispatch = _object((row.submission_payload or {}).get('exec_dispatch')).get('dispatch_status')
        # Preserve the exact request while remote acceptance or a revision ACK is unresolved.
        if dispatch == 'pending_remote_ack' or (dispatch == 'accepted' and state.get('pending_request')):
            return True
        selection = candidate['entry_selection']
        if not _selection_matches_plan(row, selection):
            return False
        if ('entry_selection' in inputs or uses_individual_wait_score(selection)) and inputs.get('entry_selection') != selection:
            return False
        # Accepted plans retain their initial intake policy. Floor changes use a revision.
        return dispatch == 'accepted' or _score_floor_matches(inputs)

    @staticmethod
    def _outside_overlap_quantity(row: Any, snapshot: Any, evidence: dict) -> int:
        if evidence.get('account_reference') != row.account_reference or not CoreQuantityRefreshService.policy_matches_source(row, snapshot):
            return 0
        dispatch = _object(_object(row.submission_payload).get('exec_dispatch'))
        external_id = dispatch.get('plan_id')
        links = [item for item in dispatch.get('item_links', []) if isinstance(item, dict) and item.get('side') == 'buy']
        if (
            not isinstance(external_id, str) or not external_id or len(links) != 1
            or links[0].get('core_item_key') not in {
                f'core-plan-{row.id}:intraday_watch_buy', f'core-plan-{row.id}:next_open_buy',
            }
        ):
            return 0
        matches = [item for item in evidence.get('commitments', []) if isinstance(item, dict)
                   and item.get('external_plan_id') == external_id and item.get('core_item_key') == links[0]['core_item_key']]
        if len(matches) != 1:
            return 0
        remote = matches[0]
        inputs = _object(_object(_state(row).get('initial_policy')).get('sizing_inputs'))
        ceiling = _decimal(inputs.get('sizing_price'))
        stop = _decimal(CoreQuantityRefreshService._candidate(row, snapshot)['stop_loss_price'])
        distance = _decimal(inputs.get('risk_distance'))
        quantities = [_whole(remote.get(key)) for key in ('filled_quantity', 'open_quantity', 'unsubmitted_quantity')]
        if (
            remote.get('symbol') != row.symbol or not isinstance(remote.get('execution_plan_id'), str)
            or not remote['execution_plan_id'] or ceiling is None or stop is None or not 0 < stop < ceiling
            or distance is None or distance <= 0 or any(value is None for value in quantities)
            or _decimal(remote.get('sizing_price')) != ceiling or _decimal(remote.get('stop_loss_price')) != stop
            or _decimal(remote.get('risk_distance')) != max(distance, ceiling - stop)
        ):
            return 0
        # Accounting overlap never supplies acceptance or quantity-delivery authority.
        return sum(quantities)

    async def _remote(self, rows: list) -> tuple[dict[int, dict], bool]:
        states, plans = {}, {}
        uncertain = False
        for row in rows:
            dispatch = (row.submission_payload or {}).get('exec_dispatch') or {}
            external_id = dispatch.get('plan_id')
            remote_id = self.integration._accepted_execution_plan_id_for_rows([row])
            if not remote_id:
                continue
            if external_id not in plans:
                response = await self.integration.client.list_execution_plans(external_plan_id=external_id)
                found = [plan for plan in response.get('items', []) if (
                    plan.get('external_plan_id') == external_id and plan.get('execution_plan_id') == remote_id
                )]
                if len(found) != 1:
                    raise ValueError('quantity_plan_readback_unproven')
                plan = plans[external_id] = found[0]
                uncertain |= plan.get('account_submission_uncertain') is True
                uncertain |= any((item.get('core_quantity_state') or {}).get('submission_uncertain') is True
                                 for item in plan.get('item_states', []))
            links = [link for link in dispatch.get('item_links', []) if link.get('side') == 'buy']
            if len(links) != 1:
                raise ValueError('quantity_entry_binding_unproven')
            matches = [item for item in plans[external_id].get('item_states', [])
                       if item.get('core_item_key') == links[0].get('core_item_key')]
            if _state(row).get('initial_policy', {}).get('type') != 'core_sized':
                states[row.id] = {'legacy_quantity_reservations_unproven': True}
                continue
            if len(matches) != 1 or not isinstance(matches[0].get('core_quantity_state'), dict):
                raise ValueError('quantity_execution_state_unproven')
            state = matches[0]['core_quantity_state']
            if any(_whole(state.get(key)) is None for key in ('target_quantity', 'revision', 'filled_quantity', 'open_quantity')):
                raise ValueError('quantity_execution_state_invalid')
            states[row.id] = {**state, 'core_item_key': links[0]['core_item_key'],
                              'external_plan_id': external_id, 'execution_plan_id': remote_id}
        return states, uncertain

    async def _calculate(self, rows: list, snapshots: dict, now: datetime, context_rows: list | None = None,
                         runtime_payload: dict | None = None,
                         stock_strength_deadline: float | None = None,
                         stock_strength_packets: dict | None = None) -> tuple[list, dict[int, dict], bool]:
        started = monotonic()
        context_rows = context_rows or rows
        executions, per_plan_uncertain = await self._remote(context_rows)
        uncertain = True
        candidates = [self._candidate(row, snapshots[row.decision_snapshot_id], executions.get(row.id))
                      for row in rows if row.decision_snapshot_id in snapshots]
        equity, cash, exposure, account_error = None, None, {}, None
        operational_limits = {}
        runtime_at, local_reserved = None, None
        outside_virtual = defaultdict(Decimal)
        outside_target_notional = Decimal(0)
        outside_local_risk = Decimal(0)
        extra_pending = {}
        outside_pending_notional = Decimal(0)
        portfolio_risk, portfolio_audit = Decimal(0), {}
        cost_bps = Decimal(str(settings.signal_decider_next_open_non_spread_round_trip_cost_bps))
        cost_rate = cost_bps / 10000
        # Overlap the optional stored replay with mandatory I/O. Keep its original
        # cutoff and join before checking account freshness, including on renewal.
        replay = self._start_expectancy(candidates, now)
        stock_strength = stock_strength_packets if stock_strength_packets is not None else await self._stock_strength(
            rows, snapshots, _elapsed_now(now, started), stock_strength_deadline or started + STOCK_STRENGTH_WAIT_SECONDS,
        )
        try:
            runtime = runtime_payload if runtime_payload is not None else await self.integration.client.get_runtime_status()
            quantity_account = _object(runtime.get('core_quantity_account'))
            runtime_at = _datetime(quantity_account.get('as_of'))
            local_reserved = _decimal(quantity_account.get('account_local_unacknowledged_buy_notional_krw'))
            if (
                runtime_at is None or not isinstance(quantity_account.get('account_submission_uncertain'), bool)
                or local_reserved is None or local_reserved < 0
            ):
                raise ValueError('quantity_exec_account_state_unproven')
            limits = _object(quantity_account.get('limits'))
            parsed_limits = {key: _decimal(limits.get(key)) for key in (
                'max_symbol_budget_krw', 'max_total_budget_krw', 'risk_fraction', 'max_symbol_fraction',
            )}
            if (
                any(value is None or value <= 0 for value in parsed_limits.values())
                or parsed_limits['risk_fraction'] > 1 or parsed_limits['max_symbol_fraction'] > 1
            ):
                raise ValueError('quantity_exec_limits_unproven')
            operational_limits = parsed_limits
            uncertain = per_plan_uncertain or quantity_account['account_submission_uncertain']
            risk_evidence = _object(quantity_account.get('portfolio_risk'))
            evidence_entries = {(item.get('execution_plan_id'), item.get('core_item_key'))
                                for item in risk_evidence.get('commitments', []) if isinstance(item, dict)}
            requested_ids = {row.id for row in rows}
            for context in context_rows:
                if context.id in requested_ids:
                    continue
                execution = executions.get(context.id) or {}
                initial = _state(context).get('initial_policy') or {}
                accepted = self.integration._accepted_execution_plan_id_for_rows([context])
                dispatch_status = (context.submission_payload or {}).get('exec_dispatch', {}).get('dispatch_status')
                if initial.get('type') != 'core_sized':
                    if accepted or dispatch_status == 'pending_remote_ack':
                        raise ValueError('quantity_legacy_quantity_reservations_unproven')
                    continue
                target = _whole(execution.get('target_quantity', initial.get('target_quantity')))
                filled = _whole(execution.get('filled_quantity', 0))
                opened = _whole(execution.get('open_quantity', 0))
                if target is None or filled is None or opened is None:
                    raise ValueError('quantity_existing_target_unproven')
                expires = _datetime(_object(_state(context).get('policy')).get('valid_until'))
                if execution.get('entry_closed') or accepted and expires is not None and expires <= now:
                    target = filled + opened
                committed = max(target, filled + opened)
                if not committed:
                    continue
                ceiling = _decimal(_object(initial.get('sizing_inputs')).get('sizing_price'))
                if ceiling is None or ceiling <= 0:
                    raise ValueError('quantity_existing_target_price_unproven')
                source = snapshots.get(context.decision_snapshot_id)
                overlap = self._outside_overlap_quantity(context, source, risk_evidence) if not accepted and not execution else 0
                outside_target_notional += max(committed - overlap, 0) * ceiling
                outside_virtual[context.symbol] += max(target - filled - opened - overlap, 0) * ceiling
                outside_pending_notional += opened * ceiling
                identity = (execution.get('execution_plan_id'), execution.get('core_item_key'))
                if not accepted or identity not in evidence_entries:
                    if source is None:
                        raise ValueError('quantity_portfolio_local_source_unproven')
                    candidate = self._candidate(context, source)
                    stop = _decimal(candidate['stop_loss_price'])
                    distance = _decimal(_object(initial.get('sizing_inputs')).get('risk_distance'))
                    outside_local_risk += max(max(target - filled, opened) - overlap, 0) * entry_risk_per_share(
                        ceiling, stop, distance if distance is not None else ceiling - (stop or 0), cost_rate,
                    )
            usable = next(item for item in candidates if _decimal(item['chase_limit_price']) is not None
                          and _decimal(item['chase_limit_price']) > 0)
            account = rows[0].account_reference
            flat_since = None
            if (not uncertain and local_reserved == 0 and executions and requested_ids <= executions.keys()
                    and risk_evidence.get('status') == 'complete' and risk_evidence.get('account_reference') == account
                    and risk_evidence.get('positions') == [] and isinstance(risk_evidence.get('commitments'), list)
                    and all(isinstance(item, dict) and _whole(item.get('open_quantity')) == 0
                            and _whole(item.get('filled_quantity')) == 0
                            for item in [*executions.values(), *risk_evidence['commitments']])):
                flat_since = KRX_EXCHANGE_CALENDAR.session_open(rows[0].target_trade_date.isoformat()).to_pydatetime()
            (summary, positions), buying_power = await asyncio.gather(
                self.account_service.get_sizing_snapshot(account_reference=account, flat_since=flat_since),
                self.account_service.get_buying_power(account_reference=account, symbol=usable['symbol'],
                                                     price=usable['chase_limit_price'], order_type='limit'),
            )
            await self._attach_expectancy(candidates, now, cost_bps, replay)
            replay = None
            if summary.get('balance_source') in ('recent_flat', 'recent_flat_after_read_error'):
                # Buying power can queue behind other ledger reads. Check the local
                # Exec ledger again before using the earlier flat observation.
                latest = _object((await self.integration.client.get_runtime_status()).get('core_quantity_account'))
                latest_risk = _object(latest.get('portfolio_risk'))
                latest_at = _datetime(latest.get('as_of'))
                if (latest_at is None or latest_at < runtime_at
                        or latest.get('account_submission_uncertain') is not False
                        or _decimal(latest.get('account_local_unacknowledged_buy_notional_krw')) != 0
                        or latest.get('limits') != limits
                        or any(latest_risk.get(key) != risk_evidence.get(key) for key in
                               ('account_reference', 'schema_version', 'status', 'positions', 'commitments'))):
                    raise ValueError('quantity_flat_evidence_changed')
                runtime_at = latest_at
            checked_at = _elapsed_now(now, started)
            if not timedelta(0) <= checked_at - runtime_at <= timedelta(seconds=300):
                raise ValueError('quantity_exec_account_state_stale')
            for payload in (summary, positions, buying_power):
                at = _datetime(payload.get('as_of'))
                if payload.get('account_reference') != account or at is None or not timedelta(0) <= checked_at - at <= timedelta(seconds=300):
                    raise ValueError('quantity_account_snapshot_stale_or_unbound')
            if positions.get('completeness', {}).get('status') != 'complete':
                raise ValueError('quantity_positions_incomplete')
            for position in positions.get('items', []):
                amount = _decimal(position.get('market_value'))
                symbol = position.get('symbol')
                if (
                    not is_canonical_krx_short_code(symbol) or not isinstance(symbol, str) or symbol != symbol.strip().upper()
                    or amount is None or amount < 0
                ):
                    raise ValueError('quantity_position_exposure_unproven')
                exposure[position['symbol']] = exposure.get(position['symbol'], Decimal(0)) + amount
            equity = summary.get('valuation', {}).get('total_asset_value')
            orderable = _decimal(buying_power.get('buying_power', {}).get('orderable_cash'))
            current_entries = {(value['execution_plan_id'], value['core_item_key']): value
                               for key, value in executions.items() if key in requested_ids and 'execution_plan_id' in value}
            known_entries = {(value['execution_plan_id'], value['core_item_key']): value
                             for value in executions.values() if 'execution_plan_id' in value}
            for context in context_rows:
                state = executions.get(context.id) or {}
                identity = (state.get('execution_plan_id'), state.get('core_item_key'))
                if identity not in known_entries:
                    continue
                expires = _datetime(_object(_state(context).get('policy')).get('valid_until'))
                known_entries[identity]['expected_unsubmitted_quantity'] = (
                    max(state['target_quantity'] - state['filled_quantity'] - state['open_quantity'], 0)
                    if not state.get('entry_closed') and expires is not None and expires > checked_at else 0
                )
            portfolio = portfolio_risk_headroom(
                quantity_account.get('portfolio_risk'), account_reference=account,
                positions=positions.get('items', []), current_entries=current_entries, known_entries=known_entries,
                equity=equity, risk_fraction=min(Decimal(str(settings.core_quantity_risk_fraction)), parsed_limits['risk_fraction']),
                cost_rate=cost_rate, now=checked_at,
            )
            portfolio_risk = max(portfolio['available_risk_krw'] - outside_local_risk, Decimal(0))
            portfolio_audit = portfolio['audit']
            portfolio_audit['balance_source'] = summary.get('balance_source', 'account_summary')
            portfolio_audit['balance_as_of'] = summary['as_of']
            portfolio_audit['portfolio_local_commitment_risk_krw'] = str(outside_local_risk)
            portfolio_audit['portfolio_committed_risk_over_budget'] |= outside_local_risk > portfolio['available_risk_krw']
            for symbol, amount in portfolio['extra_virtual_by_symbol'].items():
                outside_virtual[symbol] += amount
            outside_target_notional += portfolio['extra_target_notional_krw']
            extra_pending = portfolio['extra_pending_by_symbol']
            outside_pending_notional += sum(extra_pending.values(), Decimal(0))
            cash = max(orderable - (local_reserved + sum(outside_virtual.values(), Decimal(0))) * (1 + cost_rate)
                       - outside_pending_notional * cost_rate, Decimal(0)) if orderable is not None else None
            portfolio_audit['outside_cohort_pending_cost_reserve_krw'] = str(outside_pending_notional * cost_rate)
            portfolio_audit['portfolio_execution_event_fingerprint'] = _portfolio_execution_events(runtime, set(current_entries))
        except Exception as exc:
            account_error = _error_code(exc)
            # Incomplete portfolio evidence cannot fall through as a zero-risk account.
            cash, portfolio_risk = None, Decimal(0)
            if replay is not None:
                await self._attach_expectancy(candidates, now, cost_bps, replay)
        reserved_by_symbol = defaultdict(Decimal)
        for context in context_rows:
            execution = executions.get(context.id)
            snap = snapshots.get(context.decision_snapshot_id)
            if execution is None or execution.get('legacy_quantity_reservations_unproven'):
                continue
            price = (_decimal(self._candidate(context, snap, execution)['chase_limit_price']) if snap is not None
                     else _decimal(_object(_object(_state(context).get('initial_policy')).get('sizing_inputs')).get('sizing_price')))
            if price is not None:
                reserved_by_symbol[context.symbol] += price * execution['open_quantity']
        for symbol, amount in outside_virtual.items():
            reserved_by_symbol[symbol] += amount
        for symbol, amount in extra_pending.items():
            reserved_by_symbol[symbol] += amount
        remaining_total_cap = operational_limits.get('max_total_budget_krw')
        if remaining_total_cap is not None:
            remaining_total_cap = max(remaining_total_cap - outside_target_notional, Decimal(0))
        sized = calculate_core_quantity_targets(
            candidates, account_equity_krw=equity, available_cash_krw=cash,
            symbol_exposure_krw=exposure, reserved_buy_notional_by_symbol=reserved_by_symbol,
            risk_fraction=min(Decimal(str(settings.core_quantity_risk_fraction)),
                              operational_limits.get('risk_fraction', Decimal(str(settings.core_quantity_risk_fraction)))),
            max_symbol_fraction=min(Decimal(str(settings.core_quantity_max_symbol_fraction)),
                                    operational_limits.get('max_symbol_fraction', Decimal(str(settings.core_quantity_max_symbol_fraction)))),
            round_trip_cost_bps=cost_bps,
            min_entry_score_10=settings.signal_decider_next_open_min_confidence_score_10,
            max_symbol_notional_krw=operational_limits.get('max_symbol_budget_krw'),
            max_total_buy_notional_krw=remaining_total_cap,
            available_portfolio_risk_krw=portfolio_risk,
        )
        by_id = {item['core_plan_item_id']: item for item in candidates}
        for item in sized:
            source = by_id[item['core_plan_item_id']]
            item['audit']['price_contract_digest'] = source['price_contract_digest']
            item['audit']['entry_selection'] = source['entry_selection']
            item['audit']['allocation_policy_version'] = _allocation_version()
            if settings.core_quantity_stock_strength_enabled:
                item['audit']['stock_strength_evidence_version'] = STOCK_STRENGTH_VERSION
            if item['core_plan_item_id'] in stock_strength:
                item['audit']['krx_stock_strength'] = stock_strength[item['core_plan_item_id']]
            if source.get('stock_relative_baseline') is not None:
                item['audit']['stock_relative_baseline'] = source['stock_relative_baseline']
            if source.get('entry_expectancy') is not None:
                item['audit']['entry_expectancy'] = source['entry_expectancy']
            item['audit']['operational_limits'] = {key: str(value) for key, value in operational_limits.items()}
            item['audit']['account_submission_uncertain'] = uncertain
            item['audit']['runtime_account_as_of'] = runtime_at.isoformat() if runtime_at is not None else None
            item['audit']['account_local_unacknowledged_buy_notional_krw'] = str(local_reserved) if local_reserved is not None else None
            item['audit']['outside_cohort_target_notional_krw'] = str(outside_target_notional)
            item['audit']['outside_cohort_unsubmitted_notional_krw'] = str(sum(outside_virtual.values(), Decimal(0)))
            item['audit']['portfolio_accounting_version'] = PORTFOLIO_ACCOUNTING_VERSION
            item['audit'].update(portfolio_audit)
            if portfolio_audit.get('balance_source') == 'recent_flat_after_read_error':
                previous = executions[item['core_plan_item_id']]['target_quantity']
                item['audit']['balance_fallback_increase_blocked'] = item['target_quantity'] > previous
                if item['target_quantity'] > previous:
                    # This path requires zero fills and open orders. Keep the
                    # allocator's pre-cap estimate identifiable in the audit.
                    item['audit']['balance_fallback_uncapped_target'] = item['target_quantity']
                    item.update(target_quantity=previous, remaining_buy_quantity=previous,
                                additional_buy_quantity=previous, status='ready' if previous else 'observation_only')
            item['audit']['execution_event_fingerprint'] = _execution_event_fingerprint(rows)
            ceiling = _decimal(source['chase_limit_price'])
            if ceiling is not None and ceiling > 0:
                item['audit']['sizing_price'] = str(ceiling)
            if account_error:
                item['audit']['account_error'] = account_error
        return sized, executions, uncertain

    def _persist(self, row: Any, previous: dict, state: dict) -> None:
        with session_scope() as session:
            current = session.execute(select(SignalDeciderExecutionPlanItem).where(
                SignalDeciderExecutionPlanItem.id == row.id,
            ).with_for_update()).scalar_one()
            if _authority(current) != _authority(row) or _state(current) != previous:
                raise ValueError('quantity_source_authority_changed')
            if (state.get('initial_policy') != previous.get('initial_policy')
                    and _dispatch_locks_initial_policy(current)):
                raise ValueError('quantity_source_binding_changed_after_dispatch')
            if not self.integration._row_is_dispatchable(current):
                raise ValueError('quantity_source_not_dispatchable')
            current.submission_payload = {**(current.submission_payload or {}), 'core_quantity_sizing': state}
        row.submission_payload = {**(row.submission_payload or {}), 'core_quantity_sizing': copy.deepcopy(state)}

    async def prepare_initial(self, rows: list, snapshots: dict, now: datetime | None = None, dry_run: bool = False) -> dict:
        started = monotonic()
        now = now or datetime.now(timezone.utc)
        summary: dict[str, Any] = {'prepared_count': 0, 'failed_count': 0, 'items': []}
        if not settings.core_quantity_sizing_enabled:
            return {**summary, 'status': 'disabled'}
        async with self._lock:
            groups = defaultdict(list)
            for row in rows:
                previous = _state(row)
                if previous.get('initial_policy', {}).get('type') == 'core_sized':
                    if self.policy_matches_source(row, snapshots.get(row.decision_snapshot_id)):
                        continue
                    if (_dispatch_locks_initial_policy(row) or previous.get('pending_request')
                            or self.integration._accepted_execution_plan_id_for_rows([row])):
                        summary['failed_count'] += 1
                        summary['items'].append({'core_plan_item_id': row.id, 'status': 'blocked',
                                                 'reason_code': 'quantity_source_binding_changed_after_dispatch'})
                        continue
                if (
                    row.decision_snapshot_id in snapshots and is_canonical_krx_short_code(row.symbol)
                    and row.broker_name == 'kis' and self.integration._row_is_dispatchable(row)
                    and not self.integration._accepted_execution_plan_id_for_rows([row])
                    and (row.submission_payload or {}).get('exec_dispatch', {}).get('dispatch_status') != 'pending_remote_ack'
                ):
                    candidate = self._candidate(row, snapshots[row.decision_snapshot_id])
                    if 'signal_rebound' in candidate and candidate['signal_rebound'] is None:
                        summary['failed_count'] += 1
                        summary['items'].append({'core_plan_item_id': row.id, 'status': 'blocked',
                                                 'reason_code': 'quantity_signal_rebound_changed'})
                        continue
                    if not _selection_matches_plan(row, candidate['entry_selection']):
                        summary['failed_count'] += 1
                        summary['items'].append({'core_plan_item_id': row.id, 'status': 'blocked',
                                                 'reason_code': 'quantity_entry_selection_changed'})
                        continue
                    groups[row.account_reference].append(row)
            for account_rows in groups.values():
                try:
                    context_rows = [row for row in rows if row.account_reference == account_rows[0].account_reference]
                    sized, _, uncertain = await self._calculate(account_rows, snapshots, _elapsed_now(now, started), context_rows,
                                                              stock_strength_deadline=started + STOCK_STRENGTH_WAIT_SECONDS)
                except Exception as exc:
                    summary['failed_count'] += len(account_rows)
                    summary['items'].append({'status': 'blocked', 'reason_code': _error_code(exc)})
                    continue
                by_id = {row.id: row for row in account_rows}
                for item in sized:
                    row = by_id[item['core_plan_item_id']]
                    try:
                        phase, valid_until = _session_window(row.target_trade_date, now)
                        previous = _state(row)
                        state = copy.deepcopy(previous)
                        if previous.get('initial_policy'):
                            retired = list(previous.get('retired_initial_policies') or [])[-2:]
                            retired.append({
                                'source_binding': previous.get('source_binding'),
                                'revision': previous['initial_policy'].get('revision'),
                                'target_quantity': previous['initial_policy'].get('target_quantity'),
                                'price_contract_digest': _object(previous['initial_policy'].get('sizing_inputs')).get('price_contract_digest'),
                                'retired_at': now.isoformat(), 'reason': 'source_changed_before_dispatch',
                            })
                            state['retired_initial_policies'] = retired
                        policy = CoreQuantityPolicy.model_validate({
                            'type': 'core_sized', 'target_quantity': 0 if uncertain else item['target_quantity'], 'revision': 1,
                            'calculated_at': now.isoformat(), 'valid_until': valid_until.isoformat(),
                            'sizing_inputs': item['audit'],
                        }).model_dump(mode='json')
                        state.update(initial_policy=policy, policy=policy, pending_request=None,
                                     source_binding=_authority(row), last_ack_at=None,
                                     status=item['status'], last_error=None, calculated_phase=phase)
                        if dry_run:
                            row.submission_payload = {**(row.submission_payload or {}), 'core_quantity_sizing': state}
                        else:
                            await asyncio.to_thread(self._persist, row, previous, state)
                        summary['prepared_count'] += 1
                        summary['items'].append({'core_plan_item_id': row.id, 'status': item['status']})
                    except Exception as exc:
                        summary['failed_count'] += 1
                        summary['items'].append({'core_plan_item_id': row.id, 'status': 'blocked', 'reason_code': _error_code(exc)})
        return summary

    async def _deliver_pending(self, row: Any, now: datetime) -> dict:
        previous = _state(row)
        request = previous['pending_request']
        try:
            payload = ExecutionQuantityRefreshPayload.model_validate({'items': [request]}).model_dump(mode='json')
            response = await self.integration.client.post_execution_plan_quantities(payload)
            matches = [item for item in response.get('items', []) if (
                item.get('core_item_key') == request['core_item_key']
                and item.get('execution_plan_id') == request['execution_plan_id']
            )]
            if len(matches) != 1:
                raise ValueError('quantity_ack_binding_unproven')
            ack = matches[0]
            if ack.get('status') not in {'updated', 'unchanged', 'blocked', 'conflict'}:
                raise ValueError('quantity_ack_status_unproven')
            state = copy.deepcopy(previous)
            if ack['status'] in {'updated', 'unchanged'}:
                if (
                    type(ack.get('revision')) is not int or type(ack.get('target_quantity')) is not int
                    or ack['revision'] != request['revision'] or ack['target_quantity'] != request['target_quantity']
                ):
                    raise ValueError('quantity_ack_material_mismatch')
                state['policy'] = CoreQuantityPolicy.model_validate({
                    'type': 'core_sized', **{key: request[key] for key in (
                        'target_quantity', 'revision', 'calculated_at', 'valid_until', 'sizing_inputs',
                    )},
                }).model_dump(mode='json')
                state.update(last_ack_at=now.isoformat(), status='acknowledged', last_error=None, pending_request=None)
            else:
                state.update(status='blocked', last_error=ack.get('reason_code') or ack['status'], pending_request=None)
            await asyncio.to_thread(self._persist, row, previous, state)
            return {'core_plan_item_id': row.id, 'status': state['status'], 'reason_code': state['last_error']}
        except Exception as exc:
            state = {**previous, 'status': 'pending_ack', 'last_error': _error_code(exc)}
            await asyncio.to_thread(self._persist, row, previous, state)
            return {'core_plan_item_id': row.id, 'status': 'pending_ack', 'reason_code': _error_code(exc)}

    async def _queue_revision(self, row: Any, item: dict, execution: dict, *, uncertain: bool,
                              phase: str, now: datetime, valid_until: datetime) -> dict:
        previous = _state(row)
        old_policy = previous['policy']
        if item['audit']['price_contract_digest'] != previous['initial_policy']['sizing_inputs']['price_contract_digest']:
            raise ValueError('quantity_price_contract_changed')
        if item['audit'].get('signal_rebound') != previous['initial_policy']['sizing_inputs'].get('signal_rebound'):
            raise ValueError('quantity_signal_rebound_changed')
        if execution['revision'] != old_policy['revision']:
            raise ValueError('quantity_revision_drift')
        target = item['target_quantity']
        if uncertain:
            target = min(target, max(execution['filled_quantity'], execution['target_quantity']))
            item['audit']['increases_frozen_submission_uncertain'] = True
        request = {
            **{key: execution[key] for key in ('external_plan_id', 'execution_plan_id', 'core_item_key')},
            'decision_snapshot_id': str(row.decision_snapshot_id),
            'expected_revision': old_policy['revision'], 'revision': old_policy['revision'] + 1,
            'target_quantity': target, 'calculated_at': now.isoformat(),
            'valid_until': valid_until.isoformat(), 'sizing_inputs': item['audit'],
        }
        request = ExecutionQuantityRefreshPayload.model_validate({'items': [request]}).model_dump(mode='json')['items'][0]
        state = {**previous, 'pending_request': request, 'status': 'pending_ack',
                 'calculated_phase': phase, 'last_error': None}
        await asyncio.to_thread(self._persist, row, previous, state)
        return await self._deliver_pending(row, now)

    async def refresh_if_due(self, target_trade_date: str | date, now: datetime | None = None) -> dict:
        started = monotonic()
        now = now or datetime.now(timezone.utc)
        day = date.fromisoformat(target_trade_date) if isinstance(target_trade_date, str) else target_trade_date
        result = {'updated_count': 0, 'failed_count': 0, 'skipped_count': 0, 'items': []}
        if not settings.core_quantity_sizing_enabled:
            return {**result, 'status': 'disabled'}
        market = await async_get_market_state(now)
        local = now.astimezone(KST)
        if (
            local.date() != day or not market.is_trading_day
            or market.state not in {'PREOPEN', 'OPEN'}
            or market.calendar_source != 'kis_chk_holiday' or market.calendar_source_status != 'ok'
            or market.state == 'PREOPEN' and local.time() < time(8)
        ):
            return {**result, 'status': 'outside_refresh_session'}
        async with self._lock:
            rows = await asyncio.to_thread(self.integration._load_next_open_rows, target_trade_date=day)
            snapshots = await asyncio.to_thread(self.integration._load_snapshots, rows)
            groups = defaultdict(list)
            for row in rows:
                state = _state(row)
                if state.get('initial_policy', {}).get('type') == 'core_sized' and not self.policy_matches_source(row, snapshots.get(row.decision_snapshot_id)):
                    result['failed_count'] += 1
                    result['items'].append({'core_plan_item_id': row.id, 'status': 'blocked',
                                            'reason_code': 'quantity_source_binding_changed_after_dispatch'})
                    continue
                if (
                    state.get('initial_policy', {}).get('type') == 'core_sized'
                    and self.integration._accepted_execution_plan_id_for_rows([row])
                    and self.integration._row_is_dispatchable(row)
                ):
                    groups[row.account_reference].append(row)
            # Replay every account's exact pending ACK before any optional wait.
            for account, account_rows in list(groups.items()):
                pending_rows = [row for row in account_rows if _state(row).get('pending_request')]
                if not pending_rows:
                    continue
                for row in pending_rows:
                    try:
                        outcome = await self._deliver_pending(row, now)
                    except Exception as exc:
                        outcome = {'core_plan_item_id': row.id, 'status': 'blocked', 'reason_code': _error_code(exc)}
                    result['items'].append(outcome)
                    result['updated_count' if outcome['status'] == 'acknowledged' else 'failed_count'] += 1
                result['skipped_count'] += len(account_rows) - len(pending_rows)
                del groups[account]
            strength_rows = [row for group in groups.values() for row in group]
            ready_strength = await self._stock_strength(
                strength_rows, snapshots, _elapsed_now(now, started),
                started + STOCK_STRENGTH_WAIT_SECONDS,
            )
            for account_rows in groups.values():
                due = []
                settled_rows = []
                account = account_rows[0].account_reference
                last_account_probe = self._last_account_event_probe.get(account)
                accounting_retry_due = last_account_probe is None or now - last_account_probe >= timedelta(
                    seconds=settings.core_quantity_event_refresh_seconds,
                )
                has_outdated_accounting = False
                runtime_payload = None
                account_event_due = False
                event_fingerprint = _execution_event_fingerprint(account_rows)
                phase, valid_until = _session_window(day, now)
                for row in account_rows:
                    state = _state(row)
                    settled_rows.append(row)
                    policy = state.get('policy') or {}
                    last_ack = _datetime(state.get('last_ack_at')) or _datetime(policy.get('calculated_at'))
                    expires = _datetime(policy.get('valid_until'))
                    inputs = _object(policy.get('sizing_inputs'))
                    outdated_accounting = (
                        inputs.get('portfolio_accounting_version') != PORTFOLIO_ACCOUNTING_VERSION
                        or inputs.get('allocation_policy_version', LEGACY_ALLOCATION_VERSION) != _allocation_version()
                        or not _score_floor_matches(inputs)
                        or ('signal_rebound' in inputs and _decimal(inputs.get('round_trip_cost_bps'))
                            != _decimal(settings.signal_decider_next_open_non_spread_round_trip_cost_bps))
                        or settings.core_quantity_stock_strength_enabled
                        and inputs.get('stock_strength_evidence_version') != STOCK_STRENGTH_VERSION
                    )
                    has_outdated_accounting |= outdated_accounting
                    event_due = bool(
                        last_ack is not None
                        and now - last_ack >= timedelta(seconds=settings.core_quantity_event_refresh_seconds)
                        and (inputs.get('account_error')
                             or inputs.get('balance_source') == 'recent_flat_after_read_error'
                             or _object(inputs.get('entry_expectancy')).get('status') == 'load_error'
                             or row.id in ready_strength and inputs.get('krx_stock_strength') != ready_strength[row.id]
                             or inputs.get('execution_event_fingerprint')
                             != event_fingerprint)
                    )
                    if (
                        state.get('calculated_phase') != phase or last_ack is None or expires is None
                        or expires <= now or now - last_ack >= timedelta(seconds=settings.core_quantity_refresh_seconds)
                        or outdated_accounting and accounting_retry_due
                        or event_due
                    ):
                        due.append(row)
                if not due:
                    last_ack = max((_datetime(_state(row).get('last_ack_at'))
                                    or _datetime(_object(_state(row).get('policy')).get('calculated_at')))
                                   for row in account_rows)
                    last_probe = max(self._last_account_event_probe.get(account, last_ack), last_ack)
                    if last_probe is not None and now - last_probe >= timedelta(seconds=settings.core_quantity_event_refresh_seconds):
                        self._last_account_event_probe[account] = now
                        # Failed probes are also debounced; periodic renewal remains independent.
                        try:
                            runtime_payload = await self.integration.client.get_runtime_status()
                            identities = set()
                            for row in account_rows:
                                dispatch = _object(_object(row.submission_payload).get('exec_dispatch'))
                                remote = self.integration._accepted_execution_plan_id_for_rows([row])
                                identities.update((remote, link.get('core_item_key'))
                                                  for link in dispatch.get('item_links', []) if link.get('side') == 'buy')
                            signature = _portfolio_execution_events(runtime_payload, identities)
                            account_event_due = signature is not None and any(
                                _object(_object(_state(row).get('policy')).get('sizing_inputs')).get('portfolio_execution_event_fingerprint') != signature
                                for row in account_rows
                            )
                            if account_event_due:
                                due = settled_rows
                        except Exception as exc:
                            # This cheap DB-only event probe cannot gate the regular renewal.
                            runtime_payload = None
                            result['event_probe_error'] = _error_code(exc)
                if not due:
                    result['skipped_count'] += len(settled_rows)
                    continue
                due = settled_rows
                if has_outdated_accounting:
                    self._last_account_event_probe[account] = now
                try:
                    context_rows = [row for row in rows if row.account_reference == account_rows[0].account_reference]
                    sized, executions, uncertain = await self._calculate(account_rows, snapshots, _elapsed_now(now, started), context_rows,
                                                                        runtime_payload=runtime_payload,
                                                                        stock_strength_deadline=started + STOCK_STRENGTH_WAIT_SECONDS,
                                                                        stock_strength_packets=ready_strength)
                    targets = {item['core_plan_item_id']: item for item in sized}
                    for item in targets.values():
                        item['audit']['refresh_reason'] = (
                            'portfolio_execution_event' if account_event_due else 'execution_event' if any(
                                _object(_object(_state(row).get('policy')).get('sizing_inputs')).get('execution_event_fingerprint')
                                != item['audit']['execution_event_fingerprint'] for row in account_rows
                            ) else 'scheduled_or_account_retry'
                        )
                except Exception as exc:
                    result['failed_count'] += len(due)
                    result['items'].append({'status': 'blocked', 'reason_code': _error_code(exc)})
                    continue
                deltas = {row.id: (
                    min(targets[row.id]['target_quantity'], max(executions[row.id]['filled_quantity'], executions[row.id]['target_quantity']))
                    if uncertain else targets[row.id]['target_quantity']
                ) - executions[row.id]['target_quantity'] for row in due}
                reductions_pending = False
                for row in sorted(due, key=lambda candidate: (deltas[candidate.id] >= 0, deltas[candidate.id] > 0, candidate.id)):
                    if deltas[row.id] > 0 and reductions_pending:
                        result['skipped_count'] += 1
                        result['items'].append({'core_plan_item_id': row.id, 'status': 'deferred',
                                                'reason_code': 'quantity_reduction_pending'})
                        continue
                    try:
                        outcome = await self._queue_revision(row, targets[row.id], executions[row.id], uncertain=uncertain,
                                                             phase=phase, now=now, valid_until=valid_until)
                    except Exception as exc:
                        outcome = {'core_plan_item_id': row.id, 'status': 'blocked', 'reason_code': _error_code(exc)}
                    result['items'].append(outcome)
                    result['updated_count' if outcome['status'] == 'acknowledged' else 'failed_count'] += 1
                    if deltas[row.id] < 0 and outcome['status'] != 'acknowledged':
                        reductions_pending = True
        return {**result, 'status': 'partial' if result['failed_count'] else 'completed'}
