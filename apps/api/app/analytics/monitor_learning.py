"""Stored WAIT outcomes and role-specific learning; never execution authority."""

from __future__ import annotations

import fcntl
import hashlib
import json
import logging
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from app.agent_context.model_identity import DECIDER_ROLES
from app.market.clock import KST
from app.market.session import KRX_EXCHANGE_CALENDAR, get_krx_exchange_calendar_day
from app.side_agents.store import SideAgentStore

CATEGORY = 'monitor-learning'
SCHEMA = 'monitor_learning_v1'
logger = logging.getLogger(__name__)


class _Evidence(BaseModel):
    model_config = ConfigDict(extra='forbid', allow_inf_nan=False, strict=True)


class _Closed(_Evidence):
    closed_count: int = Field(ge=0)
    closed_net_return_pct: float | None
    closed_gross_return_pct: float | None


class _Cohort(_Closed):
    tracked_count: int = Field(ge=0)
    entered_count: int = Field(ge=0)
    unresolved_entered_count: int = Field(ge=0)
    open_count: int = Field(ge=0)
    pending_count: int = Field(ge=0)
    unavailable_count: int = Field(ge=0)


class _Coverage(_Evidence):
    path_gap_count: int = Field(ge=0)
    missing_ledger_count: int = Field(ge=0)


class _ScoreBucket(_Cohort):
    score_floor: int | None = Field(ge=0, le=10)
    decision_count: int = Field(ge=0)
    missing_ledger_count: int = Field(ge=0)


class _Shadow(_Evidence):
    baseline_min_score: float
    challenger_min_score: float
    baseline_decision_count: int = Field(ge=0)
    baseline_closed_count: int = Field(ge=0)
    baseline_closed_net_return_pct: float | None
    additional_decision_count: int = Field(ge=0)
    additional_closed_count: int = Field(ge=0)
    additional_closed_net_return_pct: float | None
    unresolved_additional_count: int = Field(ge=0)
    distinct_additional_sessions: int = Field(ge=0)
    excluded_carry_decision_count: int = Field(ge=0)
    verdict: Literal['no_additional_decisions', 'insufficient_evidence', 'unsupported_net_edge', 'hypothesis_for_forward_test']
    promotion_allowed: Literal[False]


NOTES = {
    'collect_role_specific_observations': 'No role-specific observations support a policy change.',
    'repair_observation_coverage': 'Unknown paths or missing ledger inputs require evidence repair; they are not zero returns.',
    'validate_role_score_calibration': 'Compare this role\'s frozen score bands with supported net outcomes; raw scores are not calibrated probabilities.',
    'review_entry_quality_after_costs': 'The closed subset lost after frozen costs; test entry and exit assumptions without generalizing to unresolved positions.',
    'forward_test_score_band': 'Freeze one forward shadow trial for this score band before proposing any execution-policy change.',
}


class _Recommendation(_Evidence):
    rule: Literal['collect_role_specific_observations', 'repair_observation_coverage', 'validate_role_score_calibration', 'review_entry_quality_after_costs', 'forward_test_score_band']
    status: Literal['hypothesis_only']


class _Role(_Evidence):
    registrations: int = Field(ge=0)
    unique_decisions: int = Field(ge=0)
    score_below_baseline_count: int = Field(ge=0)
    unknown_score_count: int = Field(ge=0)
    new_cohort: _Cohort
    exits_during_week: _Closed
    carry_exits: _Closed
    coverage: _Coverage
    score_buckets: list[_ScoreBucket]
    shadow_comparison: _Shadow
    recommendations: list[_Recommendation]


class _Report(_Evidence):
    schema_version: Literal['monitor_learning_v1']
    week_start: str
    week_end: str
    status: Literal['completed', 'completed_no_observations']
    roles: dict[Literal['signal-decider', 'short-term-decider'], _Role]
    generated_at: str
    economic_cutoff: str
    expires_at: str
    source_sha256: str = Field(pattern='^[0-9a-f]{64}$')
    content_sha256: str = Field(pattern='^[0-9a-f]{64}$')


def _number(value: Any) -> Decimal | None:
    if isinstance(value, bool):
        return None
    try:
        number = Decimal(str(value))
        return number if number.is_finite() else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def _closed_result(rows: list[dict]) -> dict:
    capital = Decimal(0)
    pnl = Decimal(0)
    gross_pnl = Decimal(0)
    gross_known = True
    count = 0
    for row in rows:
        entry = row.get('entry') or {}
        price = _number(entry.get('price'))
        quantity = _number(row.get('filled_quantity'))
        net = _number(row.get('realized_net_pnl_krw'))
        if (row.get('status') not in {'target_exited', 'stop_exited'}
                or row.get('coverage') != 'complete'
                or price is None or price <= 0 or quantity is None or quantity <= 0
                or net is None):
            continue
        capital += price * quantity
        pnl += net
        gross = _number(row.get('realized_gross_pnl_krw'))
        if gross is None:
            gross_known = False
        else:
            gross_pnl += gross
        count += 1
    return {
        'closed_count': count,
        'closed_net_return_pct': round(float(pnl / capital * 100), 6) if capital else None,
        'closed_gross_return_pct': round(float(gross_pnl / capital * 100), 6) if capital and gross_known else None,
    }


def _event_date(event: dict | None) -> date | None:
    if not event or not event.get('price_as_of'):
        return None
    moment = datetime.fromisoformat(event['price_as_of'])
    if moment.tzinfo is None:
        raise ValueError('observation timestamps must be timezone-aware')
    return moment.astimezone(KST).date()


def _cohort_result(rows: list[dict]) -> dict:
    closed = _closed_result(rows)
    entered = sum(bool(row.get('entry')) for row in rows)
    return {
        **closed, 'tracked_count': len(rows), 'entered_count': entered,
        'unresolved_entered_count': entered - closed['closed_count'],
        'open_count': sum(row.get('status') == 'open' for row in rows),
        'pending_count': sum(row.get('status') == 'pending' for row in rows),
        'unavailable_count': sum(row.get('status') == 'unavailable' for row in rows),
    }


def _score(row: dict) -> Decimal | None:
    value = _number(row.get('confidence_score_10'))
    return value if value is not None and 0 <= value <= 10 else None


def _shadow(watches: dict[int, dict], cohort: dict[int, dict], baseline: Decimal, *, excluded_carry: int) -> dict:
    # One fixed adjacent band avoids selecting the best cutoff from this week's returns.
    challenger = max(Decimal(0), baseline-Decimal('0.5'))
    baseline_ids = {key for key, row in watches.items() if (score := _score(row)) is not None and score >= baseline}
    additional_ids = {key for key, row in watches.items() if (score := _score(row)) is not None and challenger <= score < baseline}
    base = _closed_result([cohort[key] for key in baseline_ids if key in cohort])
    extra = _closed_result([cohort[key] for key in additional_ids if key in cohort])
    unresolved = len(additional_ids)-extra['closed_count']
    distinct_days = len({cohort[key]['market_date'] for key in additional_ids if key in cohort})
    verdict = 'insufficient_evidence'
    if not additional_ids:
        verdict = 'no_additional_decisions'
    elif not unresolved and extra['closed_count'] >= 20 and distinct_days >= 5:
        verdict = 'hypothesis_for_forward_test' if extra['closed_net_return_pct'] > 0 else 'unsupported_net_edge'
    return {
        'baseline_min_score': float(baseline), 'challenger_min_score': float(challenger),
        'baseline_decision_count': len(baseline_ids),
        'baseline_closed_count': base['closed_count'],
        'baseline_closed_net_return_pct': base['closed_net_return_pct'],
        'additional_decision_count': len(additional_ids),
        'additional_closed_count': extra['closed_count'],
        'additional_closed_net_return_pct': extra['closed_net_return_pct'],
        'unresolved_additional_count': unresolved, 'distinct_additional_sessions': distinct_days,
        'excluded_carry_decision_count': excluded_carry,
        'verdict': verdict, 'promotion_allowed': False,
    }


def analyze_week(*, week_start: date, sessions: list[dict], baseline_min_score: float = 6.0) -> dict:
    """Aggregate supplied session-cutoff evidence without leaking private inputs."""
    if week_start.weekday() != 0:
        raise ValueError('week_start must be Monday')
    baseline = _number(baseline_min_score)
    if baseline is None or not 0 <= baseline <= 10:
        raise ValueError('baseline_min_score must be finite and between 0 and 10')
    week_end = week_start + timedelta(days=4)
    roles = {}
    for role in sorted(DECIDER_ROLES):
        watches = {}
        cohort = {}
        known_ledger = {}
        exits = {}
        for session in sorted(sessions, key=lambda item: item['market_date']):
            day = date.fromisoformat(session['market_date'])
            if not week_start <= day <= week_end:
                raise ValueError('session outside requested week')
            for row in session['observations']:
                if row.get('decision_agent_name') == role:
                    watches[(day, row['decision_snapshot_id'])] = row
            for row in session['paper_trades']:
                if row.get('decision_agent_name') != role:
                    continue
                key = row['decision_snapshot_id']
                known_ledger[key] = row
                if week_start.isoformat() <= row['market_date'] <= week_end.isoformat():
                    cohort[key] = row
                exit_day = _event_date(row.get('exit'))
                if exit_day is not None and week_start <= exit_day <= day:
                    exits[key] = row
        rows = list(cohort.values())
        unique_watches = {key: row for (_, key), row in watches.items()}
        buckets = {}
        for key, watch in unique_watches.items():
            score = _score(watch)
            bucket = int(score) if score is not None else None
            if bucket not in buckets:
                buckets[bucket] = []
            buckets[bucket].append(key)
        new_watches = {
            key: watch for key, watch in unique_watches.items()
            if key not in known_ledger or known_ledger[key]['market_date'] >= week_start.isoformat()
        }
        comparison = _shadow(new_watches, cohort, baseline, excluded_carry=len(unique_watches)-len(new_watches))
        below = sum((score := _score(row)) is not None and score < baseline for row in unique_watches.values())
        roles[role] = {
            'registrations': len(watches), 'unique_decisions': len(unique_watches),
            'score_below_baseline_count': below,
            'unknown_score_count': sum(_score(row) is None for row in unique_watches.values()),
            'new_cohort': _cohort_result(rows),
            'exits_during_week': _closed_result(list(exits.values())),
            'carry_exits': _closed_result([row for row in exits.values() if row['market_date'] < week_start.isoformat()]),
            'coverage': {
                'path_gap_count': sum(row.get('coverage') != 'complete' for row in rows),
                'missing_ledger_count': len({key for _, key in watches} - known_ledger.keys()),
            },
            'score_buckets': [
                {
                    'score_floor': bucket, 'decision_count': len(buckets[bucket]),
                    'missing_ledger_count': sum(key not in known_ledger for key in buckets[bucket]),
                    **_cohort_result([known_ledger[key] for key in buckets[bucket] if key in known_ledger]),
                }
                for bucket in sorted(buckets, key=lambda item: item if item is not None else 11)
            ],
            'shadow_comparison': comparison,
        }
        evidence = roles[role]
        rules = []
        if not watches:
            rules.append('collect_role_specific_observations')
        if (evidence['coverage']['path_gap_count'] or evidence['coverage']['missing_ledger_count']
                or evidence['new_cohort']['unavailable_count']):
            rules.append('repair_observation_coverage')
        if below:
            rules.append('validate_role_score_calibration')
        complete_outcomes = (
            evidence['new_cohort']['entered_count'] >= 20
            and evidence['new_cohort']['unresolved_entered_count'] == 0
            and not evidence['coverage']['path_gap_count']
            and not evidence['coverage']['missing_ledger_count']
            and not evidence['new_cohort']['unavailable_count']
            and len({row['market_date'] for row in rows if row.get('entry')}) >= 5
        )
        if complete_outcomes and (net := evidence['new_cohort']['closed_net_return_pct']) is not None and net < 0:
            rules.append('review_entry_quality_after_costs')
        if comparison['verdict'] == 'hypothesis_for_forward_test':
            rules.append('forward_test_score_band')
        evidence['recommendations'] = [{'rule': rule, 'status': 'hypothesis_only'} for rule in rules]
    return {
        'schema_version': SCHEMA, 'week_start': week_start.isoformat(),
        'week_end': week_end.isoformat(),
        'status': 'completed' if any(row['registrations'] for row in roles.values()) else 'completed_no_observations',
        'roles': roles,
    }


def _aware(value: datetime | str) -> datetime:
    moment = datetime.fromisoformat(value) if isinstance(value, str) else value
    if moment.tzinfo is None:
        raise ValueError('learning timestamps must be timezone-aware')
    return moment.astimezone(KST)


def _digest(value: Any) -> str:
    encoded = json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()
    return hashlib.sha256(encoded).hexdigest()


def _load_report(store: SideAgentStore, week_start: date) -> dict | None:
    data = store.load_result(CATEGORY, week_start.isoformat())
    if not isinstance(data, dict):
        return None
    try:
        if _digest({k: v for k, v in data.items() if k != 'content_sha256'}) != data.get('content_sha256'):
            return None
        report = _Report.model_validate(data).model_dump()
        if (report['week_start'] != week_start.isoformat() or week_start.weekday() != 0
                or report['week_end'] != (week_start + timedelta(days=4)).isoformat()
                or set(report['roles']) != set(DECIDER_ROLES)):
            return None
        generated = _aware(report['generated_at'])
        cutoff = _aware(report['economic_cutoff'])
        expires = _aware(report['expires_at'])
        if (not cutoff <= generated or not cutoff < expires
                or expires != datetime.combine(week_start+timedelta(days=18), time.max, KST)):
            return None
        return report
    except (ValueError, TypeError, KeyError, ValidationError):
        return None


def read_week_sessions(week_start: date, observations, ledger) -> tuple[list[dict], datetime]:
    """Read strict exchange-close evidence without adding later reconstructions."""
    sessions = []
    cutoff = datetime.combine(week_start+timedelta(days=4), time(23, 59, 59), KST)
    for offset in range(5):
        day = week_start + timedelta(days=offset)
        if not get_krx_exchange_calendar_day(day).is_open:
            continue
        close = KRX_EXCHANGE_CALENDAR.session_close(day.isoformat()).to_pydatetime().astimezone(KST)
        sessions.append({
            'market_date': day.isoformat(),
            'observations': observations.history(day, as_of=close),
            'paper_trades': ledger.history(day, as_of=close, include_reconstruction=False),
        })
        cutoff = close
    return sessions, cutoff


def build_weekly_report(
    *, week_start: date, now: datetime, observations=None, ledger=None,
    store: SideAgentStore | None = None,
) -> dict:
    """Read immutable session cutoffs, then atomically save a private-free artifact."""
    from app.agent_context.wait_paper_ledger import WaitPaperLedger
    from app.agent_context.wait_price_observations import WaitPriceObservations
    from app.core.settings import settings

    moment = _aware(now)
    if week_start.weekday() != 0 or moment < datetime.combine(week_start+timedelta(days=5), time(9), KST):
        raise ValueError('requested KRX week is not ready')
    store = store or SideAgentStore()
    existing = _load_report(store, week_start)
    if existing is not None:
        return existing
    observations = observations if observations is not None else WaitPriceObservations()
    ledger = ledger if ledger is not None else WaitPaperLedger()
    sessions, cutoff = read_week_sessions(week_start, observations, ledger)
    report = analyze_week(
        week_start=week_start, sessions=sessions,
        baseline_min_score=settings.signal_decider_next_open_min_confidence_score_10,
    )
    report.update(
        generated_at=moment.isoformat(), economic_cutoff=cutoff.isoformat(),
        expires_at=datetime.combine(week_start+timedelta(days=18), time.max, KST).isoformat(),
        source_sha256=_digest(sessions),
    )
    report['content_sha256'] = _digest(report)
    _Report.model_validate(report)
    store.write_result(CATEGORY, week_start.isoformat(), report)
    return report


def list_reports(*, week_start: date | None = None, limit: int = 8, store: SideAgentStore | None = None) -> dict:
    """Return only schema/hash-valid stored reports, without creating directories."""
    if not 1 <= limit <= 12:
        raise ValueError('limit must be between 1 and 12')
    store = store or SideAgentStore()
    if week_start is not None:
        weeks = [week_start]
    else:
        weeks = []
        for path in sorted((store.root/CATEGORY).glob('????-??-??.json'), reverse=True):
            try:
                weeks.append(date.fromisoformat(path.stem))
            except ValueError:
                continue
    reports = []
    for week in weeks:
        report = _load_report(store, week)
        if report is not None:
            reports.append(report)
        if len(reports) >= limit:
            break
    return {'market': 'KRX', 'reports': reports}


def get_learning_context(*, role: str, as_of: datetime, store: SideAgentStore | None = None) -> dict | None:
    """A published same-role observation context, never a gate or score override."""
    if role not in DECIDER_ROLES:
        return None
    moment = _aware(as_of)
    store = store or SideAgentStore()
    monday = moment.date()-timedelta(days=moment.weekday())
    # Fixed expiry leaves at most three candidate Mondays, even in a long archive.
    for offset in range(3):
        report = _load_report(store, monday-timedelta(weeks=offset))
        if report is None:
            continue
        if not _aware(report['generated_at']) <= moment <= _aware(report['expires_at']):
            continue
        return {
            'schema_version': 'monitor_learning_context_v1', 'authority': 'advisory_only',
            'role': role, 'week_start': report['week_start'], 'week_end': report['week_end'],
            'generated_at': report['generated_at'], 'content_sha256': report['content_sha256'],
            'evidence': report['roles'][role],
            'guidance': [NOTES[item['rule']] for item in report['roles'][role]['recommendations']],
            'limitations': [
                'Observed paper outcomes are not actual fills or a capital-constrained portfolio backtest.',
                'Closed subsets exclude unresolved outcomes; missing model-version provenance prevents probability calibration.',
                'The fixed 0.5-point adjacent-band comparison is descriptive; no live cutoff, price, size or risk gate may change.',
            ],
        }
    return None


def run_due(*, now: datetime | None = None, store: SideAgentStore | None = None,
            observations=None, ledger=None) -> dict:
    """Once per completed week, with weekday catch-up and no trading dependencies."""
    moment = _aware(now or datetime.now(KST))
    saturday = moment.date()-timedelta(days=(moment.weekday()-5) % 7)
    if moment < datetime.combine(saturday, time(9), KST):
        saturday -= timedelta(days=7)
    week = saturday-timedelta(days=5)
    store = store or SideAgentStore()
    locks = store.root/CATEGORY/'.locks'
    try:
        locks.mkdir(parents=True, exist_ok=True)
        with (locks/week.isoformat()).open('a') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return {'status': 'already_running', 'week_start': week.isoformat()}
            if _load_report(store, week) is not None:
                return {'status': 'already_completed', 'week_start': week.isoformat()}
            report = build_weekly_report(week_start=week, now=moment, store=store,
                                         observations=observations, ledger=ledger)
            return {'status': report['status'], 'week_start': week.isoformat()}
    except Exception as exc:
        logger.warning('Monitoring learning unavailable: %s', type(exc).__name__)
        return {'status': 'failed', 'week_start': week.isoformat(), 'error': type(exc).__name__}


def main() -> int:
    """Manual latest-week catch-up, using the normal service environment."""
    result = run_due()
    print(json.dumps(result))
    return 1 if result['status'] == 'failed' else 0


if __name__ == '__main__':
    raise SystemExit(main())
