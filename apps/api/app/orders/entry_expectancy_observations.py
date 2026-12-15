"""Stored original WAIT-plan OHLC simulation; never liquidity or fill evidence."""

from bisect import bisect_right
from collections import Counter
from collections.abc import Callable
from datetime import date, datetime, timedelta
import re
from typing import Any

from app.core.numbers import finite_float
from app.core.settings import settings
from app.market.clock import KST
from app.market.session import KRX_EXCHANGE_CALENDAR, KRX_EXCHANGE_CALENDAR_SOURCE


_HOLDING_SESSIONS = re.compile(
    r'(?<![\d.,])(\d{1,2})(?:\s*[-~–—]\s*(\d{1,2}))?\s*'
    r'(?:trading\s*(?:days?|sessions?)|거래\s*(?:일|세션))',
    re.IGNORECASE,
)
_EXECUTION_MODEL = 'conservative_original_plan_daily_ohlc_simulation'


def holding_horizon_sessions(snapshot: Any) -> int | None:
    """Read an explicit trading-session upper bound without treating prices as days."""
    role = getattr(snapshot, 'agent_name', None)
    if role not in {'signal-decider', 'short-term-decider'}:
        return None
    payload = getattr(snapshot, 'response_payload', None)
    payload = payload if isinstance(payload, dict) else {}
    text = (
        payload.get('expected_holding_period') if role == 'short-term-decider'
        else payload.get('suggested_holding_period')
    ) or getattr(snapshot, 'suggested_holding_period', None)
    if not isinstance(text, str):
        return None
    days = max((int(match[1] or match[0]) for match in _HOLDING_SESSIONS.findall(text)), default=0)
    return days if 1 <= days <= (3 if role == 'short-term-decider' else 60) else None


def _moment(value: Any) -> datetime | None:
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace('Z', '+00:00'))
        except ValueError:
            return None
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        return None
    return value.astimezone(KST)


def _known_at(snapshot: Any) -> datetime | None:
    created = _moment(getattr(snapshot, 'created_at', None))
    received = _moment(getattr(snapshot, 'feedback_received_at', None))
    return max(created, received or created) if created is not None else None


def _load_inputs(*, start_date: date, end_date: date, as_of: datetime) -> dict:
    from sqlalchemy import func, select, text, true

    from app.db import IsolatedSessionLocal
    from app.db_models import DailyPriceBar, SignalDeciderDecisionSnapshot, Symbol

    session = IsolatedSessionLocal()
    try:
        session.execute(text('SET TRANSACTION READ ONLY'))
        session.execute(text('SET LOCAL statement_timeout = 5000'))
        session.execute(text('SET LOCAL lock_timeout = 1000'))
        snapshot = SignalDeciderDecisionSnapshot
        # OFFSET 0 prevents PostgreSQL from inlining the projection and
        # decompressing the original request separately for each market claim.
        context = select(
            snapshot.request_payload['symbol_day_context'].label('payload')
        ).correlate(snapshot).offset(0).lateral('symbol_day')
        symbol_day = context.c.payload
        statement = select(
            snapshot.id, snapshot.agent_name, snapshot.agent_version, snapshot.policy_version,
            snapshot.market_date, snapshot.symbol, snapshot.next_day_open_action,
            snapshot.decision_action, snapshot.entry_price_basis, snapshot.target_price,
            snapshot.stop_loss_price, snapshot.suggested_holding_period,
            snapshot.created_at, snapshot.feedback_received_at,
            snapshot.response_payload, snapshot.traceability_payload,
            symbol_day['market'].as_string().label('symbol_day_market_claim'),
            symbol_day['company']['market'].as_string().label('company_market_claim'),
        ).select_from(snapshot).join(context, true()).where(
            snapshot.market_date.between(start_date, end_date),
            snapshot.agent_name.in_({'signal-decider', 'short-term-decider'}),
            snapshot.next_day_open_action == 'wait',
            snapshot.created_at <= as_of,
            func.coalesce(snapshot.feedback_received_at, snapshot.created_at) <= as_of,
        ).execution_options(yield_per=128)
        # Fetch bounded batches through one cursor. Do not publish a partial
        # population if a later fetch fails.
        snapshots = list(session.execute(statement))
        names = {row.symbol for row in snapshots}
        bar = DailyPriceBar
        bars = session.execute(select(
            Symbol.symbol, bar.trade_date, bar.open_price, bar.high_price,
            bar.low_price, bar.close_price, bar.volume, bar.source, bar.captured_at,
        ).join(bar, bar.symbol_id == Symbol.id).where(
            Symbol.symbol.in_(names), bar.trade_date.between(start_date, end_date),
            bar.captured_at <= as_of,
        )).all() if names else []
        return {'snapshots': snapshots, 'bars': bars}
    finally:
        session.rollback()
        session.close()


def _session_time(day: date, *, close: bool) -> datetime:
    calendar_time = (
        KRX_EXCHANGE_CALENDAR.session_close(day.isoformat()) if close
        else KRX_EXCHANGE_CALENDAR.session_open(day.isoformat())
    )
    return calendar_time.to_pydatetime().astimezone(KST)


def _usable_bar(bar: Any, *, as_of: datetime) -> bool:
    if bar is None:
        return False
    captured = _moment(getattr(bar, 'captured_at', None))
    values = [finite_float(getattr(bar, key, None)) for key in (
        'open_price', 'high_price', 'low_price', 'close_price', 'volume',
    )]
    if captured is None or captured > as_of or any(value is None or value <= 0 for value in values):
        return False
    opened, high, low, closed, _ = values
    return (
        _session_time(bar.trade_date, close=True) <= captured
        and 0 < low <= min(opened, closed) <= max(opened, closed) <= high
    )


def _replay(snapshot: Any, *, sessions: list[date], bars: dict, as_of: datetime) -> dict | None:
    from app.agent_context.wait_price_observations import watch_from_snapshot
    from app.orders.next_open_execution import (
        _is_krx_next_open_snapshot, _short_term_tactical_action, _trigger_entry_price_values,
    )

    role = snapshot.agent_name
    if (
        not _is_krx_next_open_snapshot(snapshot)
        or str(getattr(snapshot, 'entry_price_basis', '')).strip().lower() not in {'trigger', 'trigger_limit'}
    ) or (
        role == 'short-term-decider'
        and _short_term_tactical_action(snapshot) not in {'wait', 'watch_for_trigger'}
    ):
        return None
    index = bisect_right(sessions, snapshot.market_date)
    entry_day = sessions[index]
    entry_open = _session_time(entry_day, close=False)
    known = _known_at(snapshot)
    horizon = holding_horizon_sessions(snapshot)
    levels = _trigger_entry_price_values(snapshot)
    levels = {key: finite_float(value) for key, value in levels.items()}
    row = {
        'source_snapshot_id': snapshot.id, 'decision_agent_name': role,
        'symbol': snapshot.symbol, 'source_day': snapshot.market_date.isoformat(),
        'source_created_at': known.isoformat() if known else None,
        'agent_version': getattr(snapshot, 'agent_version', None),
        'policy_version': getattr(snapshot, 'policy_version', None),
        'holding_horizon_sessions': horizon, **levels,
        'entry_price': levels['chase_limit_price'],
        'horizon_end_at': _session_time(sessions[index + horizon - 1], close=True).isoformat() if horizon else None,
        'entry_session': entry_day.isoformat(), 'entry_session_open_at': entry_open.isoformat(),
        'publication_cutoff_verified': known is not None and known < entry_open,
        'outcome': 'censored',
        'outcome_known_at': None, 'timeout_return_pct': None, 'return_basis': 'gross',
        'execution_model': _EXECUTION_MODEL, 'liquidity_verified': False,
    }
    if snapshot.market_date not in sessions:
        return {**row, 'censored_reason': 'non_session_source_day'}
    if known is None:
        return {**row, 'censored_reason': 'unknown_source_publication_time'}
    if known >= entry_open:
        return {**row, 'admission_exclusion': 'not_published_before_original_next_open'}
    if horizon is None:
        return {**row, 'censored_reason': 'unknown_holding_horizon'}
    trigger, chase, target, stop = (levels[key] for key in (
        'trigger_price', 'chase_limit_price', 'target_price', 'stop_loss_price',
    ))
    if any(value is None or value <= 0 for value in levels.values()) or not stop < trigger <= chase < target:
        return {**row, 'censored_reason': 'invalid_original_price_geometry'}
    watch = watch_from_snapshot(snapshot, market_date=entry_day)
    if watch is None or watch.buy_direction not in {'at_or_above', 'at_or_below'}:
        return {**row, 'censored_reason': 'unknown_canonical_watch_direction'}
    row['buy_direction'] = watch.buy_direction
    window = sessions[index:index + horizon]
    if _session_time(window[-1], close=True) > as_of:
        return {**row, 'censored_reason': 'immature_horizon'}
    path = [bars.get((snapshot.symbol, day)) for day in window]
    if not _usable_bar(path[0], as_of=as_of):
        return {**row, 'censored_reason': 'missing_usable_entry_bar'}
    first = path[0]
    entry = max(first.open_price, trigger) if watch.buy_direction == 'at_or_above' else min(first.open_price, trigger)
    if watch.buy_direction == 'at_or_above' and entry > chase and first.low_price <= chase:
        entry = chase
    touched = first.high_price >= trigger if watch.buy_direction == 'at_or_above' else first.low_price <= trigger
    if not touched or entry > chase or entry <= stop:
        if not all(_usable_bar(bar, as_of=as_of) for bar in path):
            return {**row, 'censored_reason': 'missing_usable_horizon_bar'}
        return {
            **row, 'outcome': 'not_entered',
            'outcome_known_at': max(_moment(bar.captured_at) for bar in path).isoformat(),
        }
    row['entry_price'] = float(entry)
    known_at = known
    for offset, bar in enumerate(path):
        if not _usable_bar(bar, as_of=as_of):
            return {**row, 'censored_reason': 'missing_usable_horizon_bar'}
        known_at = max(known_at, _moment(bar.captured_at))
        outcome, exit_price = None, None
        if bar.low_price <= stop:
            outcome, exit_price = 'stop_first', min(bar.open_price, stop) if offset else stop
        elif bar.high_price >= target and (offset or bar.open_price <= entry or bar.close_price >= target):
            outcome, exit_price = 'target_first', target
        elif offset == horizon - 1:
            outcome, exit_price = 'timeout', bar.close_price
        if outcome is not None:
            return {
                **row, 'outcome': outcome, 'outcome_known_at': known_at.isoformat(),
                'exit_price': float(exit_price), 'exit_session': window[offset].isoformat(),
                'timeout_return_pct': round((exit_price / entry - 1) * 100, 10) if outcome == 'timeout' else None,
            }
    return row


def load_entry_expectancy_observations(
    *, as_of: datetime, lookback_days: int = 180, loader: Callable[..., dict] | None = None,
) -> dict:
    """Load every timely original WAIT cohort, retaining censored paths explicitly."""
    result = {
        'observations': [], 'population_complete': False,
        'audit': {
            'status': 'unavailable', 'execution_model': _EXECUTION_MODEL,
            'liquidity_verified': False, 'calendar_source': KRX_EXCHANGE_CALENDAR_SOURCE,
        },
    }
    cutoff = _moment(as_of)
    generation = settings.agent_generation_start_date
    if cutoff is None or isinstance(lookback_days, bool) or not isinstance(lookback_days, int) or not 1 <= lookback_days <= 365:
        result['audit']['reason'] = 'invalid_as_of_or_lookback'
        return result
    if generation is None:
        result['audit']['reason'] = 'current_agent_generation_unconfigured'
        return result
    start = max(cutoff.date() - timedelta(days=lookback_days), generation)
    result['audit'].update(
        as_of=cutoff.isoformat(), source_start=start.isoformat(),
        generation_start=generation.isoformat(),
        generation_basis='settings.agent_generation_start_date',
        publication_policy='strictly_before_original_next_session_open',
    )
    try:
        data = (loader or _load_inputs)(start_date=start, end_date=cutoff.date(), as_of=cutoff)
        snapshots = data['snapshots']
        sessions = [day.date() for day in KRX_EXCHANGE_CALENDAR.sessions_in_range(
            start.isoformat(), (cutoff.date() + timedelta(days=120)).isoformat(),
        )]
        bars = {(bar.symbol, bar.trade_date): bar for bar in data['bars']}
        selected = {}
        exclusions = Counter()
        for snapshot in sorted(snapshots, key=lambda row: (
            _known_at(row) or cutoff,
            row.id,
        )):
            if snapshot.agent_name not in {'signal-decider', 'short-term-decider'} or snapshot.next_day_open_action != 'wait':
                exclusions['not_original_supported_wait'] += 1
                continue
            if not start <= snapshot.market_date <= cutoff.date():
                exclusions['outside_current_generation_window'] += 1
                continue
            publications = [_moment(getattr(snapshot, key, None)) for key in (
                'created_at', 'feedback_received_at',
            )]
            if any(moment is not None and moment > cutoff for moment in publications):
                exclusions['published_after_cutoff'] += 1
                continue
            key = snapshot.agent_name, snapshot.symbol, snapshot.market_date
            if key in selected:
                exclusions['duplicate_source_day'] += 1
                continue
            selected[key] = snapshot
        observations = []
        for snapshot in selected.values():
            row = _replay(snapshot, sessions=sessions, bars=bars, as_of=cutoff)
            if row is None:
                exclusions['not_canonical_wait_contract'] += 1
            elif row.get('admission_exclusion'):
                exclusions[row['admission_exclusion']] += 1
            else:
                observations.append(row)
        result.update(observations=observations, population_complete=True)
        result['audit'].update(
            status='completed', raw_wait_snapshots=len(snapshots),
            unique_source_days=len(selected), observation_count=len(observations),
            source_dates=len({row['source_day'] for row in observations}),
            outcomes=dict(Counter(row['outcome'] for row in observations)),
            censored_reasons=dict(Counter(row['censored_reason'] for row in observations if row['outcome'] == 'censored')),
            source_versions=dict(Counter(
                f"{row['decision_agent_name']}|{row['agent_version']}|{row['policy_version']}"
                for row in observations
            )),
            stored_bar_sources=dict(Counter(getattr(bar, 'source', None) for bar in data['bars'])),
            late_publication_excluded_count=exclusions['not_published_before_original_next_open'],
            exclusions=dict(exclusions),
        )
    except Exception as exc:
        result['audit'].update(reason='stored_evidence_unavailable', error_type=type(exc).__name__)
    return result
