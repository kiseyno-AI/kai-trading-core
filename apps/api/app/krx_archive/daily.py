"""Collect private research snapshots after Core closes a session, outside Core's process."""
from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import os
import re
from datetime import date, datetime, time, timedelta
from functools import partial
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from time import sleep
from urllib.parse import urlsplit

import httpx
from dotenv import dotenv_values

from app.internal.exact_repair_manifest import checkpoint_file_lock, write_checkpoint

from . import access
from .analyst_evidence import annual_panel
from .daily_broker import collect_estimate, collect_mergers, collect_opinions
from .daily_distributions import distribution_rows
from .daily_fsc import OPERATIONS as FSC_OPERATIONS
from .daily_fsc import collect_fsc
from .daily_industry import collect_industry
from .daily_public import collect_dart, collect_kind
from .filing_documents import material_document, material_events
from .openapi import idle_snapshot
from .sessions import xkrx


def _session(live: Path, *, filings_only: bool = False) -> date | None:
    now = access.now()
    if now.weekday() < 5 and time(6, 30) <= now.time() < time(21):
        return None
    state = idle_snapshot(live)
    if not state:
        return None
    try:
        # Recent runs are in publication order. Numeric repairs can precede the latest plan.
        eligible = [r for r in state['runs']
                    if any(s['stage_id'] == 'next_open_execution_plan' for s in r['stages'])]
        run = max(eligible, key=lambda r: date.fromisoformat(r['market_date']))
        day = date.fromisoformat(run['market_date'])
        allowed = {'partial', 'failed', 'blocked'} if filings_only else {'completed', 'partial'}
        if (run['status'] not in allowed or not run['completed_at']
                or not timedelta() <= now.date() - day <= timedelta(days=3)
                or (now.date() == day and now.hour < 21)
                or not xkrx().is_session(day.isoformat())):
            return None
        plans = {'blocked', 'failed'} if filings_only else {'completed'}
        if not any(s['stage_id'] == 'next_open_execution_plan' and s['status'] in plans
                   for s in run['stages']):
            return None
        return day
    except (KeyError, TypeError, ValueError):
        return None


class Deferred(Exception):
    """Stop issuing requests immediately when the daily run or market reopens."""


def _publish(folder, name, collect, day, attempt):
    target = folder / name
    receipt = target / 'receipt.json'
    if target.exists():
        return json.loads(receipt.read_bytes())
    first_empty = folder / f'{name}-first-empty'
    if first_empty.exists():
        prior = json.loads((first_empty / 'receipt.json').read_bytes())
        if access.now() < datetime.fromisoformat(prior['observed_at']) + timedelta(minutes=30):
            return {'pending': True}
    with TemporaryDirectory(dir=folder) as temp:
        staging = Path(temp) / 'data'
        staging.mkdir(mode=0o700)
        result = collect(staging, day)
        pending = result.pop('confirm_empty', False) and not first_empty.exists()
        record = dict(result, session=day.isoformat(), observed_at=access.now().isoformat())
        if pending:
            record['pending'] = True
            target = first_empty
        write_checkpoint(staging / 'receipt.json', record)
        if result.get('incomplete'):
            target = folder / f'{name}-partial-{attempt}'
        staging.rename(target)
        return record


def run(live: Path, root: Path, jobs, *, filings_only: bool = False) -> dict:
    if not root.is_absolute() or root.is_symlink() or not root.is_dir() or root.stat().st_mode & 0o077:
        raise ValueError('expected existing private archive')
    with checkpoint_file_lock(root / 'daily') as acquired:
        day = _session(live, filings_only=filings_only) if acquired else None
        if day is None:
            return {'status': 'waiting'}
        folder = root / day.isoformat()
        folder.mkdir(mode=0o700, exist_ok=True)
        journal = folder / 'status.json'
        old = json.loads(journal.read_bytes()) if journal.exists() else {}
        if filings_only and old.get('session') == str(day) and old.get('status') == 'completed':
            return {'scope': 'filings_only', 'status': 'full_archive_exists', 'session': str(day)}
        failures = old.get('failures', {}).copy()
        completed = 0
        deferred = False
        pending = []
        denied = old.get('paused', {}).copy()
        scheduled = set()
        entries = jobs(folder, day) if callable(jobs) else jobs.items()
        for name, collect in entries:
            group = name.split('-')[0]
            if filings_only and group not in {'dart', 'material'}:
                continue
            scheduled.add(name)
            prior = failures.get(name, {})
            now = access.now()
            if (now.timestamp() < denied.get(group, 0)
                    or (group == 'material' and now.timestamp() < denied.get('documents', 0))
                    or prior.get('attempts', 0) >= 3 or now.timestamp() < prior.get('retry_at', 0)):
                if filings_only and not prior and not (folder / name / 'receipt.json').is_file():
                    pending.append(name)
                continue
            if _session(live, filings_only=filings_only) != day:
                deferred = True
                break
            try:
                attempt = prior.get('attempts', 0) + 1
                result = _publish(folder, name, collect, day, attempt)
                if result.get('incomplete'):
                    raise ValueError('partial provider observation')
            except Deferred:
                deferred = True
                break
            except Exception as exc:  # noqa: BLE001 - isolate each optional provider, never log raw URLs
                retry = (access.now() + timedelta(minutes=30)).timestamp()
                failures[name] = {'error': type(exc).__name__, 'attempts': attempt, 'retry_at': retry}
                if getattr(exc, 'retryable', False) or isinstance(exc, httpx.TransportError):
                    denied[group] = retry
                elif isinstance(exc, RuntimeError):
                    denied[group] = (access.now() + timedelta(hours=6)).timestamp()
                write_checkpoint(journal, {**(old if filings_only else {}), 'status': 'partial',
                                           'failures': failures, 'paused': denied})
                continue
            failures.pop(name, None)
            if result.get('pending'):
                pending.append(name)
            else:
                completed += 1
        if filings_only:
            # Share retry debt with a later full pass without declaring that pass complete.
            overall = {**old, 'status': 'partial', 'session': day.isoformat(), 'failures': failures, 'paused': denied}
            if old != overall:
                write_checkpoint(journal, overall)
        if not deferred or filings_only:
            failures = {name: issue for name, issue in failures.items() if name in scheduled}
        status = 'deferred' if deferred else 'partial' if failures else 'completed'
        summary = {'status': status, 'session': day.isoformat(), 'completed': completed, 'failures': failures,
                   'paused': denied}
        if pending:
            summary['pending'] = pending
            if status == 'completed':
                summary['status'] = 'waiting'
        if filings_only:
            summary['scope'] = 'filings_only'
        elif summary != old:
            write_checkpoint(journal, summary)
        return summary


# Local ceilings, including unsuccessful attempts. The broker additionally uses Core's shared limiter.
LIMITS = {'kind': 6, 'dart': 90, 'documents': 60, 'industry': 20, 'kis': 170, 'fsc': 24}
PUBLIC = {
    'kind.krx.co.kr': 'kind', 'dart.fss.or.kr': 'dart',
    'ec.europa.eu': 'industry', 'sdmx.oecd.org': 'industry', 'www.index.go.kr': 'industry',
    'mods.go.kr': 'industry', 'hd-hhi.com': 'industry',
}


class Requests:
    def __init__(self, live: Path, root: Path, day: date, *, filings_only: bool = False):
        self.filings_only = filings_only
        self.live, self.root, self.day = live, root, day

    def guard(self, group: str):
        if self.filings_only and group not in {'dart', 'documents'}:
            raise Deferred
        now = access.now()
        ledger = self.root / f'budget-{now.date()}.json'
        counts = json.loads(ledger.read_bytes()) if ledger.exists() else {}
        if counts.get(group, 0) >= LIMITS[group]:
            raise RuntimeError('private collection limit reached')
        interval = 3 if group == 'kis' else 10
        sleep(max(0, min(interval, interval + counts.get('last', 0) - now.timestamp())))
        if access.now().date() != now.date() or _session(self.live, filings_only=self.filings_only) != self.day:
            raise Deferred
        counts[group] = counts.get(group, 0) + 1
        write_checkpoint(ledger, dict(counts, last=access.now().timestamp()))

    def get(self, url: str) -> bytes:
        parts = urlsplit(url)
        if parts.scheme != 'https' or parts.netloc not in PUBLIC:
            raise ValueError('not an approved public source')
        return self._fetch(PUBLIC[parts.netloc], url)

    def _fetch(self, group, url, params=None) -> bytes:
        self.guard(group)
        with (
            httpx.Client(timeout=15, follow_redirects=False, trust_env=False) as client,
            client.stream('GET', url, params=params, headers={'Accept-Encoding': 'identity'}) as r,
        ):
            if r.status_code in (401, 403, 429):
                raise RuntimeError('provider refused request')
            r.raise_for_status()
            if r.status_code != 200 or r.headers.get('content-encoding', 'identity') != 'identity':
                raise ValueError('unexpected response')
            data = bytearray()
            for chunk in r.iter_bytes():
                data.extend(chunk)
                if len(data) > 16 * 1024**2:
                    raise ValueError('oversized source')
            return bytes(data)

    def _document(self, number: str) -> tuple[bytes, str]:
        key = os.environ.get('DART_API_KEY')
        if not key or not re.fullmatch('[0-9]{14}', number):
            raise RuntimeError('missing disclosure access or identifier')
        raw = self._fetch('documents', 'https://opendart.fss.or.kr/api/document.xml',
                          {'rcept_no': number, 'crtfc_key': key})
        if not raw.startswith(b'PK'):
            raise RuntimeError('unavailable disclosure')
        return raw, key

    def material(self, directory, day, event):
        raw, key = self._document(event['receipt_no'])
        document = material_document(raw, event)
        if key in json.dumps(document, ensure_ascii=False):
            raise ValueError('unsafe disclosure')
        target = directory / 'document.json'
        write_checkpoint(target, document)
        return {'sha256': document['sha256'], 'document_sha256': sha256(target.read_bytes()).hexdigest()}

    def distribution(self, directory, day, number):
        raw, key = self._document(number)
        rows = distribution_rows(raw, receipt_no=number)
        if key in json.dumps(rows, ensure_ascii=False):
            raise ValueError('unsafe disclosure')
        write_checkpoint(directory / 'distributions.json', {'receipt_no': number, 'rows': rows})
        return {'sha256': sha256(raw).hexdigest(), 'rows': len(rows)}


def _panel(directory, day, *, source):
    if source.is_symlink() or not source.is_file() or source.stat().st_size > 64 * 1024**2:
        raise ValueError('invalid reviewed report snapshot')
    data = source.read_bytes()
    rows = list(annual_panel(io.StringIO(data.decode('utf-8-sig')), access.now()))
    with (directory / 'consensus.csv').open('x', encoding='utf-8', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(['symbol', 'metric', 'period_end', 'value', 'unit', 'known_at', 'source'])
        writer.writerows(rows)
    return {'session': day.isoformat(), 'source_sha256': sha256(data).hexdigest(), 'medians': len(rows)}


def _invalid_index(_directory, _day):
    raise ValueError('invalid cached disclosure index')


def collectors(folder, day, *, live, symbols, fsc_credentials=None, filings_only=False):
    requests = Requests(live, folder.parent, day, filings_only=filings_only)
    source = folder.parent / 'incoming' / f'{day}.csv'
    if not filings_only:
        if source.exists():
            yield 'panel', partial(_panel, source=source)
        yield 'kind', partial(collect_kind, get=requests.get)
    yield 'dart', partial(collect_dart, get=requests.get)
    clock = folder / 'dart' / 'clock.json'
    clocks = []
    valid = set()
    receipt = clock.with_name('receipt.json')
    if filings_only and not receipt.is_file():
        return
    if filings_only or clock.exists():
        try:
            index = json.loads(clock.read_bytes())
            numbers = index['spac_receipts']
            if not isinstance(numbers, list):
                raise TypeError('invalid receipt list')
            clocks = index.get('clocks', [])
            if filings_only:
                meta = json.loads(receipt.read_bytes())
                if (meta['session'] != day.isoformat() or not isinstance(index['clocks'], list)
                        or meta['clocks'] != len(clocks)):
                    raise ValueError('inconsistent release clock')
        except (OSError, ValueError, TypeError, KeyError):
            numbers = []
            if filings_only:
                yield 'material-index', _invalid_index
                return
            yield 'documents-index', _invalid_index
        valid = {n for n in numbers if isinstance(n, str) and re.fullmatch('[0-9]{14}', n)}
        if len(valid) != len(numbers):
            if filings_only:
                yield 'material-index', _invalid_index
                return
            yield 'documents-index', _invalid_index
        if filings_only:
            yield from _material_jobs(requests, clocks, day, valid)
            return
        for number in sorted(valid):
            yield f'documents-{number}', partial(requests.distribution, number=number)
    # One observed vintage per ISO week, including holiday-shortened weeks.
    monday = day - timedelta(days=day.weekday())
    if not any((folder.parent / str(monday + timedelta(days=i)) / 'industry/receipt.json').is_file()
               for i in range(day.weekday())):
        previous = max(folder.glob('industry-partial-*'), default=None)
        yield 'industry', partial(collect_industry, get=requests.get, previous=previous)
    if symbols:
        guard = partial(requests.guard, 'kis')
        yield 'kis-mergers', partial(collect_mergers, guard=guard)
        for symbol in symbols:
            yield f'kis-opinion-{symbol}', partial(collect_opinions, symbol=symbol, guard=guard)
            yield f'kis-estimate-{symbol}', partial(collect_estimate, symbol=symbol, guard=guard)

    if fsc_credentials:
        for name in FSC_OPERATIONS:
            yield f'fsc-{name}', partial(collect_fsc, name=name, credentials=fsc_credentials,
                                        fetch=partial(requests._fetch, 'fsc'))

    # Optional research shares the document quota and always follows all existing jobs.
    yield from _material_jobs(requests, clocks, day, valid)


def _material_jobs(requests, clocks, day, valid):
    if os.environ.get('DART_API_KEY'):
        try:
            events = material_events(clocks, day, valid)
        except ValueError:
            yield 'material-index', _invalid_index
            return
        for event in events:
            yield f"material-{event['receipt_no']}", partial(requests.material, event=event)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    scope = parser.add_mutually_exclusive_group()
    scope.add_argument('--allow-filings-fallback', action='store_true',
                       help='Restrict a scheduled archive to disclosures when the plan is blocked or failed')
    scope.add_argument('--filings-only', action='store_true',
                        help='Collect only DART clocks and material notices after a failed or blocked plan')
    parser.add_argument('--live', type=Path, required=True)
    parser.add_argument('--archive', type=Path, required=True)
    parser.add_argument('--credentials', type=Path)
    parser.add_argument('--symbols', type=Path)
    parser.add_argument('--fsc-credentials', type=Path)
    args = parser.parse_args(argv)
    if args.filings_only and (args.symbols or args.fsc_credentials):
        parser.error('filings-only cannot use broker or FSC inputs')
    if args.allow_filings_fallback and _session(args.live, filings_only=True) is not None:
        args.filings_only = True
        args.symbols = args.fsc_credentials = None
    if _session(args.live, filings_only=args.filings_only) is None:
        return 0
    symbols = []
    if args.symbols:
        symbols = args.symbols.read_text().splitlines()
        if (not args.credentials or not 1 <= len(symbols) <= 80 or len(set(symbols)) != len(symbols)
                or not all(re.fullmatch('[0-9]{4}[0-9A-Z]{2}', code) for code in symbols)):
            raise ValueError('expected credentials and at most 80 unique reviewed symbols')
    if args.credentials:
        path = args.credentials
        if (not path.is_absolute() or path.is_symlink() or not path.is_file()
                or path.stat().st_uid != os.getuid() or path.stat().st_mode & 0o077):
            raise ValueError('expected private credentials')
        allowed = {'DART_API_KEY', 'KIS_APP_KEY', 'KIS_APP_SECRET', 'KIS_USE_MOCK', 'KIS_BASE_URL',
                   'KIS_TOKEN_CACHE_DIRECTORY', 'KIS_MIN_REQUEST_INTERVAL_SECONDS',
                   'KIS_SHARED_REST_REAL_INTERVAL_SECONDS'}
        if args.filings_only:
            allowed = {'DART_API_KEY'}
        os.environ.update({k: v for k, v in dotenv_values(path, interpolate=False).items()
                           if k in allowed and v})
    if args.filings_only and not os.environ.get('DART_API_KEY', '').strip():
        raise ValueError('filings-only requires document access')
    jobs = partial(collectors, live=args.live, symbols=symbols, fsc_credentials=args.fsc_credentials,
                   filings_only=args.filings_only)
    result = run(args.live, args.archive, jobs, filings_only=args.filings_only)
    print(json.dumps(result, sort_keys=True))
    return int(result['status'] == 'partial')


if __name__ == '__main__':
    logging.disable(logging.CRITICAL)
    try:
        raise SystemExit(main())
    except Exception as exc:  # noqa: BLE001 - keep credentials out of unattended stderr
        raise SystemExit(f'Unable to archive session ({type(exc).__name__})') from None
