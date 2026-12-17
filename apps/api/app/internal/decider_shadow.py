"""Freeze daily numeric evidence against a verified, already-captured WAIT roster."""

import argparse
import json
import os
from datetime import date, datetime, timedelta
from pathlib import Path

if __name__ == '__main__':
    os.environ['DB_AUTO_UPGRADE'] = 'false'

from app.analytics.decider_shadow import (
    HORIZONS,
    assert_summary_safe,
    compare_decider_shadow,
    freeze_decider_shadow,
    unavailable,
)
from app.analytics.monitor_learning import _aware, _digest
from app.analytics.weekly_forward_trial import session_dates
from app.analytics.weekly_opportunity_review import _cohort
from app.internal.exact_repair_manifest import checkpoint_file_lock
from app.internal.weekly_forward_trial import ForwardTrial
from app.internal.weekly_opportunity_review import load_sessions, save_artifact
from app.market.clock import KST
from app.market.session import KRX_EXCHANGE_CALENDAR as CALENDAR
from app.market.session import get_krx_exchange_calendar_day

FIRST_DAY = date(2026, 12, 21)


def _rows(day: date):
    from sqlalchemy import text

    from app.analytics.numeric_outcomes import numeric_outcomes
    from app.analytics.numeric_panel import load_numeric_panel
    from app.db import SessionLocal

    source = CALENDAR.previous_session(str(day)).date()
    with SessionLocal() as db:
        db.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY'))
        db.execute(text("SET LOCAL statement_timeout = '15s'"))
        db.execute(text("SET LOCAL lock_timeout = '1s'"))
        panel = load_numeric_panel(db, through=source, sessions=1)
    rows = numeric_outcomes(panel, through=source)
    return rows.loc[rows.day.eq(source) & rows.entry_day.eq(day)]


def _groups(review: dict, day: date, first: date) -> list[dict]:
    from app.analytics.weekly_numeric import MIN_NAMES, refresh_paper_group

    groups = [g for g in review['groups'] if g['horizon'] in HORIZONS.values() and g['shadow']]
    if any(g['shadow']['entry_day'] != str(first) for g in groups):
        raise ValueError('Wrong model week')
    if day == first or not groups:
        return groups
    # Reprice the fixed fits from yesterday's cross section only. Never refit at capture.
    rows = _rows(day)
    result = []
    for group in groups:
        market = rows.loc[rows.market.eq(group['market'])]
        if len(market) >= MIN_NAMES:
            result.append(refresh_paper_group(group, market))
    return result


def _verified_capture(path, day, trial, review):
    from app.internal.weekly_numeric_review import _verified

    frozen = _verified(path)
    source = trial._snapshot(day)
    captured = _aware(frozen['captured_at'])
    if (
        frozen['schema_version'] != 'krx_decider_preopen_v1'
        or frozen['day'] != str(day)
        or frozen['advisory_only'] is not True
        or frozen['promotion_allowed'] is not False
        or frozen['prior_sha256'] != _digest(review)
        or frozen['preopen_sha256'] != _digest(source)
        or _aware(frozen['preopen_at']) != _aware(source['captured_at'])
        or [item['plan'] for item in frozen['plans']] != source['plans']
        or captured.date() != day
        or not trial._in_window(captured)
        or captured < max(_aware(review['sealed_at_kst']), _aware(source['captured_at']))
    ):
        raise ValueError('Changed daily shadow inputs')
    return frozen


def capture_preopen(*, review_root: Path, trial_pin: str, clock) -> str:
    from app.internal.weekly_numeric_review import _final

    started = _aware(clock())
    day = started.date()
    if day < FIRST_DAY:
        return 'not_started'
    if not get_krx_exchange_calendar_day(day).is_open:
        return 'closed'
    if not ForwardTrial._in_window(started):
        raise ValueError('Outside preopen window')
    week = day - timedelta(days=day.weekday())
    prior = week - timedelta(days=7)
    numeric = review_root / 'numeric-v2'
    previous = numeric / f'{prior}.json'
    if not previous.exists():
        return 'missing_prior'
    review = _final(previous, prior, started, v2=True)
    first = session_dates(week)[0]
    if _aware(review['sealed_at_kst']) >= CALENDAR.session_open(str(first)):
        return 'late_prior'
    root = review_root / 'signal-entry-v1'
    if not (root / 'preopen' / f'{day}.json').exists():
        return 'missing_preopen'
    trial = ForwardTrial(root, trial_pin)
    directory = numeric / 'preopen'
    directory.mkdir(mode=0o700, exist_ok=True)
    if any(p.is_symlink() or p.stat().st_mode & 0o077 for p in (numeric, directory)):
        raise ValueError('Expected private research directories')
    path = directory / f'{day}.json'
    with checkpoint_file_lock(path) as acquired:
        if not acquired:
            raise RuntimeError('Daily shadow capture in progress')
        if path.exists():
            _verified_capture(path, day, trial, review)
            return 'reused'
        snapshot = trial._snapshot(day)
        groups = _groups(review, day, first) if snapshot['plans'] else []
        captured = _aware(clock())
        if captured < started:
            raise ValueError('Capture clock moved backwards')
        frozen = freeze_decider_shadow(
            day=day, previous_review=review, snapshot=snapshot, groups=groups, captured_at=captured
        )
        save_artifact(frozen, path)
        return 'captured'


def load_decider_shadow(
    *, week_start: date, previous_review: dict | None, review_root: Path, watch_root: Path, trial_pin: str, panel=None
) -> dict:
    """Read only. No recovery, missing-date reconstruction, agents or calls to a broker."""
    from app.internal.weekly_numeric_review import _verified

    if previous_review is None:
        return unavailable(week_start, 'missing_prior')
    try:
        directory = review_root / 'numeric-v2' / 'preopen'
        days = session_dates(week_start)
        paths = {day: directory / f'{day}.json' for day in days}
        if week_start < FIRST_DAY or not any(path.exists() for path in paths.values()):
            return dict(unavailable(week_start, 'missing_preopen'), missing_preopen_days=len(days))
        trial = ForwardTrial(review_root / 'signal-entry-v1', trial_pin)
        snapshots = {
            str(day): _verified_capture(path, day, trial, previous_review)
            for day, path in paths.items()
            if path.exists()
        }
        if not all((watch_root / name).is_dir() for name in ('paper-ledger', 'price-observations')):
            return unavailable(week_start, 'unavailable')
        sessions = load_sessions(week_start, watch_root)
        published = review_root / 'weeks' / f'{week_start}.json'
        if not published.exists():
            return unavailable(week_start, 'unavailable')
        report = _verified(published)
        if (
            report['week_start'] != str(week_start)
            or report['schema_version'] != 'weekly_opportunity_review_v1'
            or report['source_sha256']['sessions'] != _digest(sessions)
        ):
            raise ValueError('Published review has different session evidence')
        cases = {str(case['decision_snapshot_id']): case for case in report['cases']}
        watches, ledger = _cohort(sessions, week_start)
        if len(cases) != len(report["cases"]) or cases.keys() != (watches.keys() | ledger.keys()):
            raise ValueError('Missing or duplicate weekly decision')
        for day, frozen in snapshots.items():
            for item in frozen['plans']:
                plan = item['plan']
                case = cases.get(str(plan['decision_snapshot_id']))
                if not case or plan.get('ambiguous_plan_count'):
                    continue
                final = case.get('plan')
                if (
                    case['market_date'] != day
                    or case['symbol'] != plan['symbol']
                    or case['decision_agent_name'] != plan['decision_agent_name']
                    or (final and final['decision_fingerprint'] != plan['decision_fingerprint'])
                ):
                    raise ValueError('Changed decision after capture')
        result = compare_decider_shadow(
            week_start=week_start, previous_review=previous_review, snapshots=snapshots, sessions=sessions, panel=panel
        )
        assert_summary_safe(result)
        return result
    except OSError:
        return unavailable(week_start, 'unavailable')
    except (ValueError, KeyError, TypeError, AttributeError, IndexError, ArithmeticError):
        return unavailable(week_start, 'integrity_error')


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--review-root', type=Path, required=True)
    parser.add_argument('--trial-pin', required=True)
    args = parser.parse_args(argv)
    try:
        status = capture_preopen(**vars(args), clock=lambda: datetime.now(KST))
    except Exception as exc:  # noqa: BLE001 - CLI must redact database and file errors
        parser.exit(1, f'Preopen shadow failed ({type(exc).__name__}). Preserve files and check inputs.\n')
    print(json.dumps({'capture': status}))


if __name__ == '__main__':
    main()
