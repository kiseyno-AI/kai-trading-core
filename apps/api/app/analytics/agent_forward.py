"""Small, precommitted KRX comparison panel independent of order and monitoring authority."""

from __future__ import annotations

import argparse
import json
import os
from collections.abc import Callable
from dataclasses import asdict
from datetime import date, datetime, timedelta
from hashlib import sha256
from pathlib import Path

from app.analytics.agent_comparison import HORIZONS, entry_window, mark_window
from app.analytics.agent_comparison_inputs import Signal
from app.analytics.agent_comparison_replay import (
    replay,
    session_books,
    snapshot_signals,
)
from app.internal.exact_repair_manifest import (
    canonical_json_sha256,
    checkpoint_file_lock,
    write_checkpoint,
)
from app.krx_archive import access
from app.market.session import KRX_EXCHANGE_CALENDAR as CALENDAR
from app.market.symbol_codes import is_canonical_krx_short_code


def _private(path: Path) -> None:
    if (path.absolute() != path.resolve() or path.stat().st_uid != os.getuid()
            or path.stat().st_mode & 0o077):
        raise ValueError('expected private comparison storage')


def _days(root: Path, day: date) -> list[date]:
    anchor = root / 'anchor.json'
    _private(anchor)
    first = date.fromisoformat(json.loads(anchor.read_bytes())['first'])
    if not CALENDAR.is_session(str(first)) or day < first:
        raise ValueError('invalid start of panel')
    return [d.date() for d in CALENDAR.sessions_in_range(str(first), str(day))]


def _rank(day: date, code: str) -> bytes:
    return sha256(f'{day}/{code}'.encode()).digest()


def select_sample(rows: list[Signal], offset: int) -> list[Signal]:
    """Precommit up to ten names per role before any entry prices are known."""
    chosen = []
    for role, horizons in HORIZONS.items():
        if any(offset % horizon == 0 for horizon in horizons):
            pool = (r for r in rows if r.role == role)
            chosen.extend(sorted(pool, key=lambda r: _rank(r.session, r.symbol))[:10])
    return chosen


def freeze(root: Path) -> dict:
    _private(root)
    now = access.now().astimezone(access.KST)
    day = now.date()
    if not CALENDAR.is_session(str(day)):
        return {'status': 'closed'}
    opening = CALENDAR.session_open(str(day)).to_pydatetime()
    if not opening - timedelta(minutes=10) <= now < opening:
        return {'status': 'outside_slot'}
    anchor = root / 'anchor.json'
    with checkpoint_file_lock(anchor) as acquired:
        if not acquired:
            return {'status': 'busy'}
        if not anchor.exists():
            write_checkpoint(anchor, {'first': str(day)})
        offset = len(_days(root, day)) - 1
        due = {role for role, hs in HORIZONS.items() if any(offset % h == 0 for h in hs)}
        if not due:
            return {'status': 'not_due'}
        missing = due - {r.role for r in read_plan(root, day)}
        if not missing:
            return {'status': 'unchanged'}
        diagnostics: dict[str, int] = {}
        universe = snapshot_signals(day, day, diagnostics)
        rows = select_sample(universe, offset)
        frozen = access.now()
        if not now <= frozen < opening or any(row.decision_at > frozen for row in rows):
            return {'status': 'late'}
        for role in sorted(missing):
            selected = [dict(asdict(row), decision_at=row.decision_at.isoformat(), session=str(day))
                        for row in rows if row.role == role]
            if selected:
                packet = {'session': str(day), 'frozen': frozen.isoformat(), 'offset': offset,
                          'pool': sorted(r.symbol for r in universe if r.role == role),
                          'input': diagnostics, 'rows': selected}
                write_checkpoint(root / f'{day}.{role}.json', {'panel': packet, 'digest': canonical_json_sha256(packet)})
                missing.remove(role)
        return {'status': 'partial' if missing else 'frozen', 'missing': sorted(missing)}


def _read_role(root: Path, day: date, offset: int, role: str) -> list[Signal]:
    target = root / f'{day}.{role}.json'
    if not target.exists():
        return []
    _private(target)
    saved = json.loads(target.read_bytes())
    packet = saved['panel']
    frozen = datetime.fromisoformat(packet['frozen'])
    opening = CALENDAR.session_open(str(day)).to_pydatetime()
    if (canonical_json_sha256(packet) != saved['digest'] or packet['session'] != str(day)
            or not opening - timedelta(minutes=10) <= frozen < opening or packet['offset'] != offset
            or all(offset % h for h in HORIZONS[role])):
        raise ValueError('unverified pre-open panel')
    pool = packet['pool']
    if (not pool or pool != sorted(set(pool))
            or any(not is_canonical_krx_short_code(code) for code in pool)):
        raise ValueError('invalid frozen pool')
    signals = []
    for raw in packet['rows']:
        raw['session'] = date.fromisoformat(raw['session'])
        raw['decision_at'] = datetime.fromisoformat(raw['decision_at'])
        row = Signal(**raw)
        if row.session != day or row.decision_at > frozen or row.role != role:
            raise ValueError('invalid frozen decision')
        signals.append(row)
    if [s.symbol for s in signals] != sorted(pool, key=lambda code: _rank(day, code))[:10]:
        raise ValueError('invalid sample')
    return signals


def read_plan(root: Path, day: date) -> list[Signal]:
    if not CALENDAR.is_session(str(day)):
        raise ValueError('invalid session')
    offset = len(_days(root, day)) - 1
    return [s for role in HORIZONS for s in _read_role(root, day, offset, role)]


def supplement_missing(root: Path, tape: Path, *, online: bool, capture: Callable) -> dict:
    _private(root)
    now = access.now().astimezone(access.KST)
    day = now.date()
    if not CALENDAR.is_session(str(day)) or not (root / 'anchor.json').exists():
        return {'status': 'not_due'}
    slot = next((key for key, (start, end) in (('entry', entry_window(day)), ('mark', mark_window(day)))
                 if start + timedelta(minutes=1) <= now < end), None)
    if not slot:
        return {'status': 'outside_slot'}
    days = _days(root, day)
    offset = len(days) - 1
    if slot == 'entry':
        wanted = {s.symbol for s in read_plan(root, day)}
    else:
        # Continue following a held comparison group even after live monitoring rotates.
        active = {(days[offset - offset % h], role) for role, horizons in HORIZONS.items() for h in horizons}
        wanted = set()
        for start_day in sorted({d for d, _ in active}):
            codes = {s.symbol for s in read_plan(root, start_day) if (start_day, s.role) in active}
            if codes:
                entries, _ = session_books(tape, start_day, codes, now, supplement=root)
                wanted.update(entries.keys() & codes)
    if not wanted:
        return {'status': 'no_positions'}
    entries, marks = session_books(tape, day, wanted, now, supplement=root)
    missing = wanted.difference(entries if slot == 'entry' else marks)
    if not missing:
        return {'status': 'covered'}
    return capture(root, day, slot, missing, online=online)


def evaluate(root: Path, tape: Path) -> dict:
    _private(root)
    now = access.now().astimezone(access.KST)
    days = _days(root, now.date())
    offsets = {day: i for i, day in enumerate(days)}
    missing, invalid, signals = [], [], []
    for day, offset in offsets.items():
        if CALENDAR.session_open(str(day)) > now:
            continue
        for role, hs in HORIZONS.items():
            horizons = [h for h in hs if offset % h == 0]
            if not horizons:
                continue
            try:
                rows = _read_role(root, day, offset, role)
            except (ValueError, TypeError, OSError, KeyError, OverflowError):
                invalid.append({'session': str(day), 'role': role})
                continue
            if not rows:
                missing.append({'session': str(day), 'role': role, 'horizons': horizons})
            signals.extend(rows)
    result = replay(signals, tape, now, supplement=root, offsets=offsets)
    result.update(missing_panels=missing, invalid_panels=invalid)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('freeze', 'supplement', 'evaluate'))
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--tape', type=Path)
    parser.add_argument('--online', action='store_true')
    args = parser.parse_args()
    if args.action == 'freeze':
        result = freeze(args.root)
    elif not args.tape or not args.tape.is_dir() or args.tape.is_symlink():
        parser.error('expected a local tape directory')
    elif args.action == 'evaluate':
        result = evaluate(args.root, args.tape)
    else:
        from app.analytics.agent_book_capture import capture

        result = supplement_missing(args.root, args.tape, online=args.online, capture=capture)
    print(json.dumps(result, ensure_ascii=False, allow_nan=False))


if __name__ == '__main__':
    main()
