"""Independent KRX short-event observation. No daily, account or order dependency."""

from __future__ import annotations

import argparse
import json
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

from app.agent_cli.runner import (
    ANALYST_MODEL,
    AgentError,
    execute_observed,
    strict_json,
)
from app.agent_cli.shadow import digest, publish
from app.analytics.short_disclosures import disclosure_panel
from app.analytics.short_reaction import opening_reactions
from app.analytics.short_sample import capture_sample, load_sample
from app.analytics.short_thesis import evaluate
from app.krx_archive import access
from app.krx_archive.preopen_auction import _private
from app.krx_archive.sessions import xkrx
from app.krx_archive.text_documents import _read
from app.krx_archive.times import source_time
from app.market.symbol_codes import KRX_SHORT_CODE_PATTERN


def read_disclosures(archive: Path, session: date, cutoff: datetime) -> dict:
    from sqlalchemy import text

    from app.db import isolated_engine

    previous = xkrx().previous_session(str(session)).date()
    with isolated_engine.begin() as db:
        db.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        db.exec_driver_sql("SET LOCAL statement_timeout = '4s'")
        query = text("""
            SELECT rcept_no, corp_code, stock_code, report_nm, remark, receipt_date, created_at, updated_at
            FROM dart_disclosure_events
            WHERE receipt_date BETWEEN :first AND :session AND created_at < :cutoff
              AND (receipt_date >= :day OR (updated_at < :cutoff AND stock_code IN (
                  SELECT stock_code FROM dart_disclosure_events
                  WHERE receipt_date = :day AND created_at < :cutoff
              )))
            ORDER BY rcept_no LIMIT 15001
        """)
        params = {'day': previous, 'session': session, 'cutoff': cutoff,
                  'first': xkrx().session_offset(str(previous), -20).date()}
        rows = db.execute(query, params).mappings().all()
    if len(rows) > 15000:
        raise ValueError('unexpected DART session size')
    return disclosure_panel(archive / 'daily', session, cutoff, map(dict, rows))


def _sample(panel: dict) -> list[str]:
    # Observe single original documents first, then fill the batch without using outcomes or direction.
    def priority(symbol):
        rows = panel['symbols'][symbol]
        usable = len(rows) == 1 and not rows[0]['correction']
        return (not usable, rows[0]['basis'] != 'document', digest([panel['session'], symbol]))

    return sorted(panel['symbols'], key=priority)[:30]


def _frozen(path: Path, session: date, opening: datetime) -> dict:
    data = strict_json(_read(path, 8 << 20))
    panel = data['panel']
    if (
        data['digest'] != digest(panel)
        or panel['session'] != str(session)
        or not opening - timedelta(minutes=30)
        <= source_time(panel['cutoff'])
        <= source_time(panel['frozen_at'])
        < opening
        or panel['sample'] != _sample(panel)
        or not all(KRX_SHORT_CODE_PATTERN.fullmatch(code) for code in panel['symbols'])
    ):
        raise ValueError('invalid pre-open observation')
    return panel


def _reactions(archive, root, session, panel, now):
    reactions = opening_reactions(archive / 'tape', session, set(panel['symbols']), now)
    if panel.get('sample'):
        supplemental = load_sample(root, session, set(panel['sample']), now)
        for symbol, row in supplemental.items():
            # Never override a halt, invalid timing, a volume gap or a verified book.
            if reactions[symbol].get('reason') in ('missing_tape', 'incomplete_window', 'missing_book'):
                reactions[symbol] = {**row, 'tape': reactions[symbol]}
    return reactions


def _review(root, panel, symbol, reaction, now, deadline):
    identity = {'session': panel['session'], 'symbol': symbol, 'cutoff': panel['cutoff']}
    packet = dict(**identity, events=panel['symbols'][symbol], reaction=reaction)
    name = f'{panel["session"]}-{symbol}-review'
    claim = {'input_digest': digest(packet), 'frozen_digest': digest(panel), 'started_at': now.isoformat()}
    try:
        publish(root / (name + '.reserved'), claim)
    except FileExistsError:
        return {'status': 'already_attempted'}
    calls = []

    def respond(role, prompt, schema):
        if not now <= access.now() < deadline:
            raise ValueError('expired review')
        output, usage, proof = execute_observed(
            prompt, expected_model=ANALYST_MODEL, schema=schema, effort='high', timeout=180
        )
        calls.append({'role': role, 'prompt_digest': digest(prompt), 'usage': usage, 'proof': proof})
        return output

    def retain_summary(summary: dict) -> None:
        completed = access.now()
        if not now <= completed < deadline:
            raise ValueError('expired summary')
        publish(
            root / f"{panel['session']}-{symbol}-summary.json",
            {**claim, **identity, 'completed_at': completed.isoformat(), 'summary': summary,
             'advisory_only': True, 'call': calls[0]},
        )

    try:
        result = evaluate(packet, respond, on_summary=retain_summary)
    except (ValueError, AgentError):
        result = {'status': 'unverified', 'advisory_only': True}
    finished = access.now()
    if not now <= finished < deadline:
        result = {'status': 'expired', 'advisory_only': True}
    publish(
        root / (name + '.json'),
        dict(**claim, **identity, completed_at=finished.isoformat(), calls=calls, result=result, reaction=reaction),
    )
    return {'status': result['status'], 'calls': len(calls)}


def run(action: str, root: Path, archive: Path, session: date, symbol: str | None = None) -> dict:
    _private(root)
    if root.resolve() != root or archive.resolve() != archive:
        raise ValueError('expected physical absolute paths')
    now = access.now()
    opening = xkrx().session_open(str(session)).to_pydatetime()
    path = root / f'{session}-panel.json'
    frozen = path.exists() or path.is_symlink()
    if action == 'freeze':
        if frozen:
            _frozen(path, session, opening)
            return {'status': 'already_frozen'}
        if not opening - timedelta(minutes=30) <= now < opening:
            return {'status': 'outside_slot'}
        panel = read_disclosures(archive, session, now)
        if not panel['symbols']:
            return {'status': 'no_evidence', 'source_status': panel['status'], 'skipped': panel['skipped']}
        panel['sample'] = _sample(panel)
        finished = access.now()
        if not now <= finished < opening:
            return {'status': 'missed_open'}
        panel['frozen_at'] = finished.isoformat()
        publish(path, {'digest': digest(panel), 'panel': panel})
        return {'status': 'frozen', 'sample_size': len(panel['sample']), 'symbols': len(panel['symbols'])}
    if frozen:
        panel = _frozen(path, session, opening)
    elif action == 'inspect' and now >= opening:
        panel = read_disclosures(archive, session, opening)
    else:
        return {'status': 'no_precommit'}
    if action == 'sample':
        return capture_sample(root, session, set(panel['sample']))
    if action == 'review':
        deadline = opening + timedelta(minutes=15)
        if not opening + timedelta(minutes=6) <= now < deadline:
            return {'status': 'outside_slot'}
        if not symbol or symbol not in panel['sample']:
            return {'status': 'outside_sample'}
        if (root / f'{session}-{symbol}-review.reserved').exists():
            return {'status': 'already_attempted'}
        reactions = _reactions(archive, root, session, panel, now)
        return _review(root, panel, symbol, reactions[symbol], now, deadline)
    reactions = _reactions(archive, root, session, panel, now)
    if action == 'inspect':
        events = [e for rows in panel['symbols'].values() for e in rows]
        return {
            'status': panel['status'],
            'source': 'frozen' if frozen else 'retrospective',
            'symbols': len(reactions),
            'skipped': panel['skipped'],
            'receipts': len(events),
            'corrections': sum(e['correction'] for e in events),
            'documents': sum(e['basis'] == 'document' for e in events),
            'reaction': dict(Counter(r.get('reason', r['status']) for r in reactions.values())),
        }
    raise ValueError('unknown operation')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['freeze', 'inspect', 'sample', 'review'])
    parser.add_argument('--root', type=Path, required=True, help='Owner-only experiment directory')
    parser.add_argument('--archive', type=Path, required=True, help='Root containing daily/ and tape/')
    parser.add_argument('--session', type=date.fromisoformat, required=True)
    parser.add_argument('--symbol', help='One frozen symbol for a prospective review')
    args = parser.parse_args()
    if (args.action == 'review') != bool(args.symbol):
        parser.error('Only review requires a symbol')
    print(json.dumps(run(**vars(args)), sort_keys=True))


if __name__ == '__main__':
    main()
