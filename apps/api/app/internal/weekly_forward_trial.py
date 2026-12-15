"""Register, capture and assess a private KRX shadow trial. No execution authority."""

import argparse
from datetime import date, datetime, time, timedelta
from hashlib import sha256
import json
from pathlib import Path

from app.agent_context.model_identity import DECIDER_ROLES
from app.analytics.monitor_learning import _aware, _digest
from app.analytics.weekly_forward_trial import TrialError, compare, protocol, session_dates, verdict
from app.internal.weekly_opportunity_review import _read, load_sessions, save_artifact, save_review
from app.market.session import KRX_EXCHANGE_CALENDAR, get_krx_exchange_calendar_day
from app.market.clock import KST


def _verified(doc: dict) -> dict:
    body = dict(doc)
    if body.pop('content_sha256') != _digest(body):
        raise TrialError('Changed forward evidence')
    return body


class ForwardTrial:
    @classmethod
    def register(cls, root: Path, *, now: datetime, agent_hash: str):
        contract = protocol(now, agent_hash)
        save_artifact(contract, root / 'contract.json')
        return cls(root, _digest(contract))

    def __init__(self, root: Path, pin: str):
        self.root = root
        self.pin = pin
        self.contract = _verified(_read(root / 'contract.json'))
        if pin != _digest(self.contract) or self.contract != protocol(
            datetime.fromisoformat(self.contract['registered_at']), self.contract['agent_contract_sha256']
        ):
            raise TrialError('Forward protocol mismatch')

    def _snapshot(self, day: date) -> dict:
        doc = _verified(_read(self.root / 'preopen' / f'{day}.json'))
        captured = _aware(doc['captured_at'])
        if (doc['trial'] != self.pin or captured.date() != day
                or not self._in_window(captured)):
            raise TrialError('Wrong preopen snapshot')
        return doc

    @staticmethod
    def _in_window(moment: datetime) -> bool:
        opening = KRX_EXCHANGE_CALENDAR.session_open(moment.date().isoformat())
        return opening - timedelta(hours=2) <= moment < opening

    def capture(self, *, clock, agent_hash: str, query) -> str:
        started = _aware(clock())
        day = started.date()
        if day.isoformat() < self.contract['first_week']:
            return 'not_started'
        if not get_krx_exchange_calendar_day(day).is_open:
            return 'closed'
        if not self._in_window(started):
            raise TrialError('Outside preopen window')
        if self.status()['state'] == 'rolled_back':
            return 'stopped'
        path = self.root / 'preopen' / f'{day}.json'
        if path.exists():
            self._snapshot(day)
            return 'reused'
        plans = query(day=day)
        captured = _aware(clock())
        if captured < started or captured.date() != day or not self._in_window(captured):
            raise TrialError('Missed preopen cutoff')
        save_artifact(dict(trial=self.pin, captured_at=captured.isoformat(),
                           agent_contract_sha256=agent_hash, plans=plans), path)
        return 'captured'

    def _history(self) -> list[dict]:
        history = []
        parent = self.pin
        week = date.fromisoformat(self.contract['first_week'])
        seen: set[str] = set()
        for path in sorted((self.root / 'weeks').glob('*.json')):
            item = _verified(_read(path))
            if (path.name != f'{week}.json' or item['week_start'] != week.isoformat()
                    or item['parent_sha256'] != parent or seen.intersection(item['cohort_ids'])):
                raise TrialError('Broken trial history')
            seen.update(item['cohort_ids'])
            history.append(item)
            parent = _digest(item)
            week += timedelta(weeks=1)
        return history

    def status(self) -> dict:
        history = self._history()
        stop = self.root / 'stop.json'
        if stop.exists() and (not history or _verified(_read(stop)) != history[-1]):
            raise TrialError('Lost terminal evidence')
        return dict(verdict(self.contract, history), latest=history[-1] if history else None,
                    trial=self.pin, next_week=(date.fromisoformat(self.contract['first_week'])
                                              + timedelta(weeks=len(history))).isoformat())

    def assess(self, document: dict, sessions: list[dict], *, now: datetime) -> dict:
        report = _verified(document)
        week = date.fromisoformat(report['week_start'])
        first = date.fromisoformat(self.contract['first_week'])
        history = self._history()
        index = (week - first).days // 7
        if (week.weekday() or not 0 <= index <= len(history)
                or _aware(now) < datetime.combine(week + timedelta(days=5), time(9), KST)):
            raise TrialError('Expected next completed forward week')
        if verdict(self.contract, history[:index])['state'] == 'rolled_back':
            raise TrialError('Shadow trial has stopped')
        snapshots = {day.isoformat(): self._snapshot(day) for day in session_dates(week)
                     if (self.root / 'preopen' / f'{day}.json').exists()}
        row = compare(self.contract, report, sessions, snapshots)
        if any(set(r['cohort_ids']).intersection(row['cohort_ids']) for r in history[:index]):
            raise TrialError('Reused decision')
        record = dict(row, week_start=week.isoformat(), report_sha256=_digest(report),
                      preopen_sha256=_digest(snapshots),
                      parent_sha256=_digest(history[index - 1]) if index else self.pin)
        stop = self.root / 'stop.json'
        if index == len(history) and (stop.exists() or verdict(self.contract, history + [record])['state'] == 'rolled_back'):
            save_artifact(record, stop)
        save_review(record, self.root / 'weeks')
        return self.status()


def _agent_hash(root: Path) -> str:
    return _digest({role: sha256((root / f'workspace-{role}' / 'AGENTS.md').read_bytes()).hexdigest()
                    for role in DECIDER_ROLES})


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    for name in ('register', 'capture', 'assess', 'status'):
        cmd = commands.add_parser(name)
        cmd.add_argument('--root', type=Path, required=True)
        if name != 'register':
            cmd.add_argument('--pin', required=True)
        if name in ('register', 'capture'):
            cmd.add_argument('--agent-root', type=Path, required=True)
        if name == 'assess':
            cmd.add_argument('--review', type=Path, required=True)
            cmd.add_argument('--watch-root', type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        if args.command == 'register':
            trial = ForwardTrial.register(args.root, now=datetime.now(KST), agent_hash=_agent_hash(args.agent_root))
        else:
            trial = ForwardTrial(args.root, args.pin)
        if args.command == 'capture':
            from app.internal.weekly_forward_snapshot import capture_plans
            capture = trial.capture(clock=lambda: datetime.now(KST), agent_hash=_agent_hash(args.agent_root),
                                    query=capture_plans)
            output = dict(capture=capture, trial=trial.pin)
        elif args.command == 'assess':
            document = _read(args.review)
            week = date.fromisoformat(_verified(document)['week_start'])
            output = trial.assess(document, load_sessions(week, args.watch_root), now=datetime.now(KST))
        else:
            output = trial.status()
        print(json.dumps(output, sort_keys=True, allow_nan=False))
    except TrialError as exc:
        parser.exit(1, f'Forward trial failed ({args.command}). {exc}. Keep the baseline.\n')
    except Exception as exc:
        parser.exit(1, f'Forward trial failed ({type(exc).__name__}). Keep the baseline and verify evidence.\n')


if __name__ == '__main__':
    main()
