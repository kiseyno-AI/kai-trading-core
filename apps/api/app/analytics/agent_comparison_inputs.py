"""Frozen decision inputs for offline, same-candidate KRX comparisons."""

import math
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any

import pandas as pd
from sqlalchemy import JSON, case, column, func, select, true
from sqlalchemy.engine import Connection, Row

from app.agent_context.roles import (
    DECISION_SUPPORT_AGENT_NAMES,
    SHORT_TERM_DECIDER_AGENT_NAME,
)
from app.db_models import SignalDeciderDecisionSnapshot as Decision
from app.market.session import KRX_EXCHANGE_CALENDAR as CALENDAR
from app.market.symbol_codes import is_canonical_krx_short_code


@dataclass(frozen=True, slots=True)
class Signal:
    role: str
    symbol: str
    session: date
    decision_at: datetime
    numeric: float
    eod: float | None
    technical: float | None
    fundamental: float | None
    decider: float | None


def _utc(stamp: datetime) -> datetime:
    # SQLite fixtures store UTC without offsets. PostgreSQL uses timestamptz.
    return stamp.replace(tzinfo=UTC) if stamp.tzinfo is None else stamp.astimezone(UTC)


def _number(value):
    if isinstance(value, bool) or not isinstance(value, (float, int, str)):
        return None
    try:
        result = float(value)
    except (ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def _numeric(row, known):
    tech = row.tech if isinstance(row.tech, dict) else {}
    if (
        row.request_role != row.agent_name or row.request_symbol != row.symbol
        or row.request_date != str(row.market_date) or tech.get('symbol') != row.symbol
        or tech.get('market_date') != row.request_date
    ):
        return None
    try:
        captured = datetime.fromisoformat(tech['captured_at'])
    except (KeyError, TypeError, ValueError):
        return None
    if captured.tzinfo is None or captured > known:
        return None
    if row.agent_name == SHORT_TERM_DECIDER_AGENT_NAME:
        momentum = _number(tech.get('return_5d'))
        secondary = _number(tech.get('volume_ratio_20d'))
        if secondary is None or secondary < 0:
            return None
    else:
        momentum = _number(tech.get('return_20d'))
        secondary = _number(row.quality.get('score')) if isinstance(row.quality, dict) else None
        if secondary is None or not 0 <= secondary <= 1:
            return None
    if momentum is None or momentum < -100:
        return None
    return momentum, secondary


def _summary(row, name):
    summary = row.summaries.get(name) if isinstance(row.summaries, dict) else None
    if not (
        isinstance(summary, dict) and summary.get('role') == name
        and summary.get('symbol') == row.symbol and summary.get('market_date') == str(row.market_date)
        and summary.get('response_contract_valid') is True
    ):
        return {}
    details = summary.get('details')
    if not isinstance(details, dict):
        return {}
    view = details.get('house_view', details if name == 'eod-summarizer' else {})
    return view if isinstance(view, dict) else {}


def _grade(value):
    return {'A': 4.0, 'B': 3.0, 'C': 2.0, 'D': 1.0}.get(value) if isinstance(value, str) else None


def _technical(view):
    direction, extension = view.get('direction'), view.get('extension')
    if direction in ('up', 'down', 'neutral') and extension in ('none', 'mild', 'high'):
        return float(direction == 'up' and extension != 'high')
    return None


def _decision(row):
    if (
        row.valid is not True or row.response_symbol != row.symbol or row.response_role != row.agent_name
        or row.response_date != str(row.market_date)
    ):
        return None
    if row.agent_name == SHORT_TERM_DECIDER_AGENT_NAME:
        action = row.tactical if row.tactical is not None else row.preferred
    else:
        action = row.decision_action
    if action in ('avoid_chase', 'reject'):
        return -1.0
    if action in ('wait', 'watch_for_trigger', 'buy', 'scalp_buy_candidate') and row.confidence_score_10 is not None:
        score = float(row.confidence_score_10)
        return score if 0 <= score <= 10 else None
    return None


def _projection(conn):
    statement = select(
        Decision.id, Decision.agent_name, Decision.symbol, Decision.market_date, Decision.created_at,
        Decision.updated_at, Decision.feedback_received_at, Decision.decision_action, Decision.confidence_score_10,
    ).where(Decision.agent_name.in_(DECISION_SUPPORT_AGENT_NAMES))
    for prefix, payload, keys in (
        ('request', Decision.request_payload, ('symbol_day_context', 'scores', 'upstream_summaries')),
        ('response', Decision.response_payload, ('response_contract_valid', 'tactical_action', 'preferred_action')),
    ):
        fields: Any = payload
        if conn.dialect.name == 'postgresql':
            # Read each large JSON only once, following the EOD recovery projection.
            record = func.json_to_record(
                case((func.json_typeof(payload) == 'object', payload))
            ).table_valued(*(
                column(k, JSON) for k in ('agent_name', 'symbol', 'market_date', *keys)
            )).render_derived(with_types=True)
            statement = statement.join_from(Decision, record, true())
            fields = record.c
        statement = statement.add_columns(
            fields['agent_name'].label(prefix + '_role'),
            fields['symbol'].label(prefix + '_symbol'),
            fields['market_date'].label(prefix + '_date'),
        )
        if prefix == 'request':
            statement = statement.add_columns(
                fields['symbol_day_context']['technical_snapshot'].label('tech'),
                fields['scores']['quality'].label('quality'),
                fields['upstream_summaries'].label('summaries'),
            )
        else:
            valid = fields['response_contract_valid']
            statement = statement.add_columns(
                (valid.as_boolean() if conn.dialect.name == 'sqlite' else valid).label('valid'),
                fields['tactical_action'].label('tactical'),
                fields['preferred_action'].label('preferred'),
            )
    return statement


def _session_signals(rows, target, counts):
    opening = CALENDAR.session_open(target)
    close = CALENDAR.session_close(CALENDAR.previous_session(target))
    latest: dict[tuple[str, str], tuple[datetime, int, Row]] = {}
    for row in rows:
        if row.feedback_received_at is None or not is_canonical_krx_short_code(row.symbol):
            counts['invalid_identity_or_time'] += 1
            continue
        known = max(_utc(row.created_at), _utc(row.feedback_received_at))
        if not close <= known < opening or _utc(row.updated_at) >= opening:
            counts['out_of_window'] += 1
            continue
        key = (row.agent_name, row.symbol)
        if key in latest:
            counts['superseded'] += 1
            if (known, row.id) < latest[key][:2]:
                continue
        latest[key] = (known, row.id, row)
    pools = defaultdict(list)
    for (role, _), (known, _, row) in sorted(latest.items()):
        factors = _numeric(row, known)
        if factors is None:
            quality = row.quality if role != SHORT_TERM_DECIDER_AGENT_NAME and isinstance(row.quality, dict) else {}
            statuses = quality.get('component_statuses')
            if quality.get('status') == 'not_applicable':
                counts['quality_not_applicable'] += 1
            elif (isinstance(statuses, dict) and statuses
                  and all(v == 'missing_fundamentals_snapshot' for v in statuses.values())):
                counts['unavailable_fundamentals'] += 1
            else:
                counts['missing_numeric'] += 1
            continue
        pools[role].append((known, row, factors))
    for role, pool in pools.items():
        ranks = pd.DataFrame([pair for _, _, pair in pool]).rank().mean(axis=1)
        for (known, row, _), rank in zip(pool, ranks, strict=True):
            numeric = (rank - 1) / (len(pool) - 1) if len(pool) > 1 else 0.5
            arms = {
                'eod': _grade(_summary(row, 'eod-summarizer').get('data_grade')),
                'technical': _technical(_summary(row, 'technical-summarizer')),
                'fundamental': _grade(_summary(row, 'fundamental-summarizer').get('quality_grade')),
                'decider': _decision(row),
            }
            counts.update('missing_' + key for key, value in arms.items() if value is None)
            yield Signal(role, row.symbol, target.date(), known, numeric, **arms)


def load_signals(
    conn: Connection, *, first: date, last: date, diagnostics: dict[str, int] | None = None,
) -> list[Signal]:
    """Rank complete numeric pairs within each target session and role before filtering on books.

    The original candidate pool is already selected. These observations can
    compare allocation within the pool, not selection across the whole market.
    """
    if first > last:
        raise ValueError('reversed target session range')
    counts: Counter[str] = Counter()
    statement = _projection(conn)
    result = []
    for target in CALENDAR.sessions_in_range(str(first), str(last)):
        # Bound both statement time and retained JSON to one source session.
        source = CALENDAR.previous_session(target).date()
        rows = conn.execute(statement.where(Decision.market_date == source))
        result.extend(_session_signals(rows, target, counts))
    if diagnostics is not None:
        diagnostics.update(counts)
    return result
