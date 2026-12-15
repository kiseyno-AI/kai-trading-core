"""Manage role-local Codex observations without opening a trading or gateway session."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timezone
import fcntl
import json
import os
from pathlib import Path

from app.agent_cli import advisory, shadow
from app.agent_cli.comparison import summarize
from app.agent_cli.runner import AgentError, strict_json
from app.agent_context.roles import DEFAULT_AGENT_NAMES


def _parser():
    parser = argparse.ArgumentParser(prog='kai-agent', description=__doc__)
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('list')
    status = commands.add_parser('status')
    status.add_argument('role', choices=shadow.ROLES, nargs='?')
    status.add_argument('--date', type=date.fromisoformat)
    commands.add_parser('memory').add_argument('role', choices=shadow.ROLES)
    logs = commands.add_parser('logs')
    logs.add_argument('role', choices=shadow.ROLES)
    logs.add_argument('--date', type=date.fromisoformat)
    logs.add_argument('--limit', default=10, type=int)
    run = commands.add_parser('run', help='Compare stored KRX evidence without modifying Core')
    run.add_argument('role', choices=DEFAULT_AGENT_NAMES)
    selection = run.add_mutually_exclusive_group(required=True)
    selection.add_argument('--symbol')
    selection.add_argument('--all', action='store_true')
    run.add_argument('--workers', default=1, type=int, choices=(1, 2, 3))
    review = commands.add_parser('review', help='Generate an advisory note from an existing report')
    review.add_argument('role', choices=advisory.ROLES)
    review.add_argument('--report', type=Path, required=True)
    review.set_defaults(workers=1)
    for command in (run, review):
        command.add_argument('--date', required=True, type=date.fromisoformat)
        command.add_argument('--show', action='store_true', help='Print one validated result')
        mode = command.add_mutually_exclusive_group()
        mode.add_argument('--dry-run', action='store_true', help='Prepare inputs only')
        mode.add_argument('--cached-only', action='store_true', help='Compare existing results without model calls')
    return parser


def _directory(role, day):
    root = shadow.STATE / role
    if day:
        return root / day.isoformat()
    return max((d for d in root.glob('????-??-??') if d.is_dir()), default=root)


def _history(role, day):
    directory = _directory(role, day)
    profile_hash = shadow.digest(shadow.profile(role))
    model = shadow.observed_runtime(role)[0] if role in shadow.OBSERVED_ROLES else None
    records = []
    for path in directory.glob('*.json'):
        try:
            if path.is_symlink() or not path.is_file() or path.stat().st_size > 1_000_000:
                raise ValueError
            data = strict_json(path.read_bytes())
            if (data.pop('sha256') != shadow.digest(data) or data.get('role') != role
                    or data.get('market_date') != directory.name or data['status'] not in ('ok', 'error')):
                raise ValueError
            fields = ('started_at', 'symbol', 'status', 'error', 'elapsed_ms', 'usage')
            record = {key: data.get(key) for key in fields}
            record['current_profile'] = data.get('profile_sha256') == profile_hash and data.get('model') == model
        except (KeyError, ValueError, OSError, RecursionError):
            record = {'status': 'unreadable'}
        records.append(dict(record, file=path.name))
    records.sort(key=lambda x: str(x.get('started_at', '')), reverse=True)
    active = 0
    for path in directory.glob('*.lock'):
        with path.open('rb') as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                active += 1
    counts = Counter(row['status'] for row in records)
    info = dict(market_date=directory.name if directory.name != role else None, active=active,
                current_profile_ok=sum(r['status'] == 'ok' and r['current_profile'] for r in records),
                ok=counts['ok'], error=counts['error'], unreadable=counts['unreadable'], directory=str(directory))
    return info, records


def _inputs(args):
    if args.command == 'review':
        try:
            path = args.report
            if not path.is_file() or path.is_symlink() or path.stat().st_size > 128 * 1024 * 1024:
                raise ValueError
            data = strict_json(path.read_bytes())
            return {'report': dict(context=data, source_id=shadow.digest(data))}
        except (ValueError, OSError, RecursionError):
            raise AgentError('invalid_report') from None

    from sqlalchemy.exc import SQLAlchemyError
    from app.agent_cli.cohort import load_cohort

    try:
        rows = load_cohort(args.role, args.date)
    except SQLAlchemyError:
        raise AgentError('database_unavailable') from None
    except (KeyError, TypeError, ValueError):
        raise AgentError('invalid_or_incomplete_cohort') from None
    if args.symbol is not None:
        if args.symbol not in rows:
            raise AgentError('symbol_not_in_cohort')
        return {args.symbol: rows[args.symbol]}
    return rows


def _run(args):
    if args.show and (args.dry_run or getattr(args, 'all', False)):
        raise AgentError('select_one_result')
    rows = _inputs(args)
    symbols = sorted(rows)
    records = []
    errors: Counter[str] = Counter()

    def one(symbol):
        try:
            result = shadow.observe(shadow.STATE, args.role, args.date, symbol, rows[symbol],
                                    dry_run=args.dry_run, cached_only=args.cached_only)
        except (ValueError, AgentError) as exc:
            code = str(exc) if isinstance(exc, AgentError) else 'invalid_input'
            result = dict(status='error', error=code, cached=False)
        return dict(result, baseline=rows[symbol].get('baseline'))

    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for i in range(0, len(symbols), args.workers):
            group = list(pool.map(one, symbols[i:i + args.workers]))
            records.extend(group)
            errors.update(r['error'] for r in group if r['status'] == 'error')
            if not args.dry_run and not args.cached_only and (
                sum(errors.values()) >= 3 or any(k not in ('invalid_contract', 'codex_invalid_output') for k in errors)
            ):
                break
    report = dict(role=args.role, market_date=args.date.isoformat(), requested=len(rows),
                  not_attempted=len(rows) - len(records), cached=sum(r['cached'] for r in records),
                  errors=dict(errors), comparison=summarize(records), shadow_only=True,
                  directory=str(_directory(args.role, args.date)))
    if not args.dry_run and not args.cached_only:
        report['completed_at'] = datetime.now(timezone.utc).isoformat()
        path = shadow.STATE / 'reports' / args.role / args.date.isoformat() / (shadow.digest(report) + '.json')
        shadow.publish(path, report)
        report['report'] = str(path)
    if args.show and len(records) == 1 and records[0]['status'] == 'ok':
        report['feedback'] = records[0]['feedback']
    return report


def _command(args):
    if args.command == 'list':
        return dict(roles=shadow.ROLES, profiles=str(shadow.ROLE_ROOT))
    if args.command == 'memory':
        path = shadow.ROLE_ROOT / args.role / 'MEMORY.md'
        return dict(role=args.role, path=str(path), memory=path.read_text(encoding='utf-8').strip())
    if args.command == 'status':
        roles = [args.role] if args.role else shadow.ROLES
        return {'roles': {role: _history(role, args.date)[0] for role in roles}}
    if args.command == 'logs':
        if not 1 <= args.limit <= 100:
            raise AgentError('invalid_log_limit')
        info, rows = _history(args.role, args.date)
        return dict(info, records=rows[:args.limit])
    return _run(args)


def main(argv=None):
    args = _parser().parse_args(argv)
    try:
        result = _command(args)
    except AgentError as exc:
        result = {'error': str(exc)}
    except ValueError:
        result = {'error': 'invalid_local_configuration'}
    except OSError:
        result = {'error': 'local_storage_unavailable'}
    print(json.dumps(dict(result, shadow_only=True), ensure_ascii=False, allow_nan=False, indent=2))
    return int(isinstance(result.get('error'), str) or bool(result.get('errors')))


if __name__ == '__main__':
    os.umask(0o077)
    raise SystemExit(main())
