"""Freeze a private weekly KRX research report from stored Core and Exec evidence."""

from __future__ import annotations

import argparse
from datetime import date, datetime, time, timedelta
import json
import os
from pathlib import Path
import tempfile

from app.analytics.monitor_learning import _aware, _digest
from app.analytics.weekly_execution_evidence import execution_evidence
from app.analytics.weekly_opportunity_review import _code, _identity, build_review
from app.market.clock import KST


def _unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError('Duplicate JSON key')
    return obj


def _read(path: Path) -> dict:
    if path.stat().st_size > 128 * 1024 * 1024:
        raise ValueError('Export size limit exceeded')
    data = json.loads(path.read_bytes(), object_pairs_hook=_unique_object)
    if not isinstance(data, dict):
        raise ValueError('Expected a weekly JSON object')
    return data


def verified_audits(doc: dict, week_start: date) -> list[dict]:
    body = dict(doc)
    digest = body.pop('content_sha256', None)
    rows = body.get('rows')
    if (digest != _digest(body) or body.get('schema_version') != 'weekly-monitor-audits-v1'
            or body.get('runtime_mode') != 'live' or body.get('week_start') != week_start.isoformat()
            or week_start.weekday() or not isinstance(rows, list)):
        raise ValueError('Invalid weekly Exec audit export')
    seen = set()
    total = 0
    for row in rows:
        day = date.fromisoformat(row['market_date'])
        first, last = _aware(row['first_at']), _aware(row['last_at'])
        event, reason = row['event_type'], row['reason_code']
        key = _identity(row), day, event, reason
        if (not week_start <= day <= week_start + timedelta(days=4)
                or first.date() != day or last.date() != day or first > last
                or type(row['count']) is not int or row['count'] < 1
                or not _code(event) or (reason is not None and not _code(reason)) or key in seen
                or (row['count'] == 1 and first != last)):
            raise ValueError('Invalid or duplicate weekly Exec audit group')
        seen.add(key)
        total += row['count']
        if total > 100_000:
            raise ValueError('Audit limit exceeded')
        if 'event_times' in row:
            stamps = row['event_times']
            if (not isinstance(stamps, list) or len(stamps) != row['count']
                    or not all(isinstance(stamp, str) for stamp in stamps)):
                raise ValueError('Invalid Exec audit timestamps')
            times = [_aware(stamp) for stamp in stamps]
            if times[0] != first or times[-1] != last or times != sorted(times):
                raise ValueError('Inconsistent Exec audit timestamps')
    return rows


def save_review(report: dict, directory: Path) -> Path:
    path = directory / (date.fromisoformat(report['week_start']).isoformat() + '.json')
    return save_artifact(report, path)


def save_artifact(report: dict, path: Path) -> Path:
    """Publish by exclusive hard link. A concurrent writer can only reuse identical evidence."""
    directory = path.parent
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    document = dict(report, content_sha256=_digest(report))
    fd, tmp = tempfile.mkstemp(dir=directory, prefix='.weekly-')
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as handle:
            json.dump(document, handle, ensure_ascii=False, sort_keys=True, indent=2, allow_nan=False)
            handle.flush()
            os.fsync(handle.fileno())
        try:
            os.link(tmp, path)
        except FileExistsError:
            if path.is_symlink() or _read(path) != document:
                raise ValueError('Different weekly report already exists. Preserve it and review the inputs.')
    finally:
        Path(tmp).unlink()
    return path


def load_sessions(week_start: date, root: Path) -> list[dict]:
    from app.agent_context.wait_paper_ledger import WaitPaperLedger
    from app.agent_context.wait_price_observations import WaitPriceObservations
    from app.analytics.monitor_learning import read_week_sessions

    if not all((root / name).is_dir() for name in ('paper-ledger', 'price-observations')):
        raise ValueError('Missing Core watch archive')
    ledger = WaitPaperLedger(root / 'paper-ledger')
    watches = WaitPriceObservations(root / 'price-observations', paper_ledger=ledger)
    sessions, _ = read_week_sessions(week_start, watches, ledger)
    return sessions


def _stored_plans(week_start: date, sessions: list[dict]) -> list[dict]:
    from sqlalchemy import and_, select, text
    from app.db import SessionLocal
    from app.db_models import SignalDeciderDecisionSnapshot as Decision, SignalDeciderExecutionPlanItem as Plan

    ids = {w['decision_snapshot_id'] for s in sessions for w in s['observations']}
    if not ids:
        return []
    if len(ids) > 5000:
        raise ValueError('Too many weekly watch identities')
    query = select(
        Plan.decision_snapshot_id, Plan.decision_agent_name, Plan.symbol, Plan.target_trade_date.label('market_date'),
        Plan.source_market_date, Plan.updated_at, Plan.eligibility_status, Plan.execution_status,
        Plan.validation_payload['entry_selection'].label('entry_selection'),
        Plan.validation_payload['blocking_reasons'].label('blocking_reasons'),
        Decision.traceability_payload['gate_checks'].label('gate_checks'),
        Decision.response_payload['wait_reason']['code'].as_string().label('wait_reason'),
        Decision.agent_version, Decision.content_fingerprint,
    ).join(Decision, and_(
        Decision.id == Plan.decision_snapshot_id, Decision.market_date == Plan.source_market_date,
        Decision.agent_name == Plan.decision_agent_name, Decision.symbol == Plan.symbol,
    )).where(
        Plan.broker_name == 'kis', Plan.planned_side == 'buy', Plan.execution_window == 'next_open',
        Plan.target_trade_date.between(week_start, week_start + timedelta(days=4)),
        Plan.decision_snapshot_id.in_(ids),
    ).order_by(Plan.id).limit(10001)
    with SessionLocal() as db:
        db.execute(text('SET TRANSACTION READ ONLY'))
        db.execute(text("SET LOCAL statement_timeout = '10s'"))
        db.execute(text("SET LOCAL lock_timeout = '1s'"))
        rows = db.execute(query).mappings().all()
    if len(rows) > 10000:
        raise ValueError('Plan evidence exceeds the bounded query')
    return [dict(row, market_date=row.market_date.isoformat(), source_market_date=row.source_market_date.isoformat(),
                 updated_at=_aware(row.updated_at).isoformat()) for row in rows]


def run_review(*, week_start: date, watch_root: Path, side_agents_root: Path, execution_export: Path,
               audit_export: Path, output_dir: Path, starting_cash_krw: int, now: datetime | None = None) -> Path:
    from app.analytics.monitor_learning import list_reports
    from app.side_agents.store import SideAgentStore

    ready = datetime.combine(week_start + timedelta(days=5), time(9), KST)
    if week_start.weekday() or _aware(now or datetime.now(KST)) < ready:
        raise ValueError('Expected Monday of a completed KRX week')
    execution = execution_evidence(_read(execution_export), week_start=week_start)
    audit_doc = _read(audit_export)
    audits = verified_audits(audit_doc, week_start)
    published = list_reports(week_start=week_start, store=SideAgentStore(side_agents_root))['reports']
    sessions = load_sessions(week_start, watch_root)
    if not published or _digest(sessions) != published[0]['source_sha256']:
        raise ValueError('Missing or mismatched published Core monitor-learning evidence')
    floors = {r['shadow_comparison']['baseline_min_score'] for r in published[0]['roles'].values()}
    if len(floors) != 1:
        raise ValueError('Inconsistent historical score floors')
    report = build_review(
        week_start=week_start, sessions=sessions, plans=_stored_plans(week_start, sessions),
        execution=execution, audits=audits, starting_cash_krw=starting_cash_krw,
        baseline_min_score=floors.pop(),
    )
    report['source_sha256'].update(monitor_learning=published[0]['content_sha256'],
                                   audit_export=audit_doc['content_sha256'])
    return save_review(report, output_dir)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--week-start', required=True, type=date.fromisoformat)
    parser.add_argument('--starting-cash-krw', required=True, type=int)
    for name in ('watch-root', 'side-agents-root', 'execution-export', 'audit-export', 'output-dir'):
        parser.add_argument('--' + name, required=True, type=Path)
    args = parser.parse_args()
    try:
        path = run_review(**vars(args))
    except Exception as exc:
        # DB errors and source parsing failures can contain private parameters.
        parser.exit(1, f'Weekly review failed ({type(exc).__name__}). Check source integrity and range.\n')
    print(path)


if __name__ == '__main__':
    main()
