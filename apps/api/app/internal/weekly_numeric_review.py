"""Freeze one completed KRX week's numeric research, with a separate advisory summary."""

import argparse
import json
import os
import re
from datetime import date, datetime, time, timedelta
from pathlib import Path

if __name__ == '__main__':
    os.environ['DB_AUTO_UPGRADE'] = 'false'

from app.analytics.monitor_learning import _aware, _digest
from app.analytics.numeric_outcomes import FEATURES, HORIZONS
from app.analytics.weekly_forward_trial import session_dates
from app.internal.exact_repair_manifest import checkpoint_file_lock
from app.internal.weekly_opportunity_review import _read, save_artifact
from app.market.clock import KST
from app.market.session import KRX_EXCHANGE_CALENDAR


def _compute(week: date, through: date, previous_review: dict | None) -> dict:
    from sqlalchemy import text

    from app.analytics.numeric_panel import load_numeric_panel
    from app.analytics.weekly_numeric import build_numeric_review
    from app.db import SessionLocal

    with SessionLocal() as db:
        db.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY'))
        db.execute(text("SET LOCAL statement_timeout = '15s'"))
        db.execute(text("SET LOCAL lock_timeout = '1s'"))
        panel = load_numeric_panel(db, through=through, sessions=200)
    body = build_numeric_review(panel, week_start=week, previous_review=previous_review)
    boards = {row['market'] for row in body['summary']['results'] if row.get('weeks', 0) > 0}
    if boards != {'KOSPI', 'KOSDAQ'}:
        body['summary'].update(status='insufficient', reviewable=0)
    return body


_METRICS = {
    'train_r2',
    'oos_r2',
    'rank_ic',
    'net_pct',
    'excess_pp',
    'stress_pct',
    'adjusted_p',
    'weeks',
    'max_drawdown_pct',
    'changed_weeks',
    'wins',
    'holdout_net_pct',
    'holdout_excess_pp',
    'holdout_stress_pct',
}


def _validate(body: dict, week: str) -> None:
    if (
        body['schema_version'] != 'krx_numeric_review_v1'
        or body['week_start'] != week
        or body['advisory_only'] is not True
        or 'content_sha256' in body
        or not re.fullmatch('[0-9a-f]{64}', body['source_sha256'])
    ):
        raise ValueError('Invalid weekly numeric report')
    # Restrict the projection before publishing the file for the reviewer.
    summary = body['summary']
    if (
        summary.keys() - {'status', 'tested', 'reviewable', 'results', 'forward'}
        or summary['status'] not in ('insufficient', 'hold', 'review')
        or any(type(summary[key]) is not int for key in ('tested', 'reviewable'))
        or not 0 <= summary['reviewable'] <= summary['tested']
    ):
        raise ValueError('Invalid numeric summary')
    forward = summary.get('forward', [])
    for records in (summary['results'], [forward] if isinstance(forward, dict) else forward):
        if not isinstance(records, list) or len(records) > 6:
            raise ValueError('Expected aggregate results only')
        for row in records:
            features = row.get('features', [])
            for name in ('coefficients', 'partial_r2_drop'):
                if name in row:
                    values = row[name]
                    if (
                        not isinstance(values, dict)
                        or set(values) != set(features)
                        or any(type(v) not in (int, float) for v in values.values())
                    ):
                        raise ValueError('Invalid numeric coefficients')
            if (
                row.keys()
                - _METRICS
                - {'market', 'horizon', 'status', 'features', 'coefficients', 'partial_r2_drop'}
                or row['market'] not in ('KOSPI', 'KOSDAQ')
                or row['horizon'] not in HORIZONS
                or row['status'] not in {'hold', 'review', 'insufficient', 'unresolved', 'measured'}
                or not isinstance(features, list)
                or len(features) > 3
                or any(key not in FEATURES for key in features)
                or any(row[k] is not None and type(row[k]) not in (int, float) for k in _METRICS & row.keys())
            ):
                raise ValueError('Invalid aggregate row')


def _verified(path: Path) -> dict:
    if path.is_symlink() or not path.is_file() or path.stat().st_mode & 0o077:
        raise ValueError('Expected private regular file')
    body = _read(path)
    if body.pop('content_sha256') != _digest(body):
        raise ValueError('Changed numeric evidence')
    return body


def _ready(week: date) -> datetime:
    return datetime.combine(week + timedelta(days=5), time(9), KST)


def _final(path: Path, week: date, now: datetime) -> dict:
    body = _verified(path)
    _validate(body, week.isoformat())
    sealed = _aware(body['sealed_at_kst'])
    if body['summary']['status'] == 'insufficient' or not _ready(week) <= sealed <= now:
        raise ValueError('Invalid completed evidence')
    return body


def run_review(*, week_start: date, output_dir: Path, now: datetime | None = None) -> dict:
    started = _aware(now or datetime.now(KST))
    if week_start.weekday() or started < _ready(week_start):
        raise ValueError('Expected Monday of a completed KRX week')
    week = week_start.isoformat()
    days = session_dates(week_start)
    if not days:
        return {'week_start': week, 'status': 'closed'}
    output_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
    if output_dir.is_symlink() or output_dir.stat().st_mode & 0o077:
        raise ValueError('Expected private output directory')
    full = output_dir / f'{week}.json'
    summary = full.with_suffix('.summary.json')
    with checkpoint_file_lock(full) as acquired:
        if not acquired:
            raise RuntimeError('Numeric review in progress')
        reused = full.exists()
        if full.is_symlink() or summary.is_symlink() or (summary.exists() and not reused):
            raise ValueError('Invalid or orphaned weekly files')
        if reused:
            body = _final(full, week_start, started)
        else:
            prior = week_start - timedelta(days=7)
            previous = output_dir / f'{prior}.json'
            previous_review = None
            prior_evidence = 'missing'
            if previous.exists():
                previous_review = _final(previous, prior, started)
                opening = KRX_EXCHANGE_CALENDAR.session_open(days[0].isoformat())
                if _aware(previous_review['sealed_at_kst']) >= opening:
                    prior_evidence = 'late'
                    previous_review = None
                else:
                    prior_evidence = 'frozen'
            body = _compute(week_start, days[-1], previous_review)
            _validate(body, week)
            if body['summary']['status'] == 'insufficient':
                # Never freeze a missing input week as final or forward it to an agent.
                digest = _digest(body)
                save_artifact(body, output_dir / f'{week}.insufficient.{digest}.json')
                return {'week_start': week, 'status': 'insufficient', 'report_sha256': digest}
            sealed = _aware(now or datetime.now(KST))
            if sealed < started:
                raise ValueError('Review clock moved backwards')
            body.update(sealed_at_kst=sealed.isoformat(), prior_evidence=prior_evidence)
            if previous_review is not None:
                body['prior_sha256'] = _digest(previous_review)
        digest = _digest(body)
        brief = {
            'schema_version': 'krx_numeric_summary_v1',
            'week_start': week,
            'advisory_only': True,
            'source_sha256': body['source_sha256'],
            'report_sha256': digest,
            'summary': body['summary'],
        }
        if not reused:
            save_artifact(body, full)
        if summary.exists():
            if _digest(_verified(summary)) != _digest(brief):
                raise ValueError('Summary does not match the weekly report')
        else:
            save_artifact(brief, summary)
        return {'week_start': week, 'status': 'reused' if reused else 'created', 'report_sha256': digest}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--week-start', required=True, type=date.fromisoformat)
    parser.add_argument('--output-dir', required=True, type=Path)
    args = parser.parse_args()
    try:
        print(json.dumps(run_review(**vars(args)), sort_keys=True))
    except Exception as exc:  # noqa: BLE001 - never leak database parameters or private report contents.
        parser.exit(1, f'Numeric review failed ({type(exc).__name__}). Check input and cache integrity.\n')


if __name__ == '__main__':
    main()
