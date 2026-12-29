"""Independent KRX short-event observation. No daily, account or order dependency."""

from __future__ import annotations

import argparse
import asyncio
import json
import sqlite3
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

from sqlalchemy.exc import SQLAlchemyError

from app.agent_cli.runner import (
    ANALYST_MODEL,
    AgentError,
    execute_observed,
    strict_json,
)
from app.agent_cli.shadow import digest, publish
from app.analytics import preopen_news
from app.analytics.naver_evidence import read_news
from app.analytics.short_disclosures import disclosure_panel, verified_issuer
from app.analytics.short_reaction import opening_reactions
from app.analytics.short_sample import capture_sample, load_sample
from app.analytics.short_thesis import evaluate
from app.analytics.signal_fundamentals import read_fundamentals, safe_fundamentals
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
            SELECT rcept_no, corp_code, stock_code, corp_name, report_nm, remark, receipt_date, created_at, updated_at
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


def _stored_news(symbols, cutoff):
    from app.db import isolated_engine

    with isolated_engine.begin() as db:
        db.exec_driver_sql('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        db.exec_driver_sql("SET LOCAL statement_timeout = '4s'")
        return read_news(db, symbols, cutoff)


def _add_context(panel, archive, root):
    cutoff = source_time(panel['cutoff'])
    issuers = {s: code for s in panel['sample'] if (code := verified_issuer(panel['symbols'][s][0]))}
    errors = [] if len(issuers) == len(panel['sample']) else ['missing_issuer']
    try:
        news = _stored_news(set(issuers), cutoff) if issuers else {}
    except SQLAlchemyError:
        errors.append('news_unavailable')
        news = {}
    try:
        for code, rows in preopen_news.prepared(root, panel).items():
            news.setdefault(code, rows)
    except (OSError, ValueError, KeyError, TypeError, OverflowError):
        errors.append('supplement_unavailable')
    try:
        records = read_fundamentals(archive, issuers, cutoff) if issuers else {}
    except (sqlite3.Error, ValueError, OSError, KeyError, TypeError, OverflowError):
        errors.append('financial_archive_unavailable')
        records = {}
    filings = {}
    for symbol, record in records.items():
        checked = safe_fundamentals(record, issuers[symbol], cutoff, symbol=symbol)
        if checked:
            filings[symbol] = checked
    eligible = preopen_news.originals(panel).keys()
    panel.update(news=news, fundamentals=filings, coverage={
        'sample_size': len(panel['sample']), 'news_symbols': len(news), 'statements': len(filings),
        'estimate_revisions': sum('estimate_revision' not in r['missing'] for r in filings.values()),
        'original_documents': len(eligible), 'short_news_candidates': len(eligible & news.keys()),
        'signal_candidates': len(eligible & filings.keys()),
        'signal_news_candidates': len(eligible & filings.keys() & news.keys()), 'errors': errors,
    })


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


def _control(root, prefix, packet, strategy, frozen_digest, now, deadline):
    """Reconstruct the original two prompts locally. No agent execution or market refresh."""
    control = strict_json(_read(root / (prefix + '-review.json'), 256 << 10))
    stored = strict_json(_read(root / (prefix + '-summary.json'), 128 << 10))
    packet['reaction'] = control['reaction']
    result, calls = control['result'], control['calls']
    if (control['strategy'] != strategy or control['with_news'] is not False
            or control['frozen_digest'] != frozen_digest or control['input_digest'] != digest(packet)
            or len(calls) != 2 or stored['call'] != calls[0] or stored['summary'] != result['summary']
            or any(control[k] != packet[k] for k in ('session', 'symbol', 'cutoff'))
            or any(stored[k] != control[k] for k in (
                'session', 'symbol', 'cutoff', 'frozen_digest', 'input_digest', 'started_at'))
            or not deadline - timedelta(minutes=9) <= source_time(control['started_at'])
            <= source_time(stored['completed_at']) <= source_time(control['completed_at']) <= now < deadline):
        raise ValueError('inconsistent control')
    replies = iter(zip(calls, [stored['summary'], result['decision']], strict=True))

    def saved_reply(role, prompt, schema):
        saved, reply = next(replies)
        if saved['role'] != role or saved['prompt_digest'] != digest(prompt):
            raise ValueError('control prompt changed')
        return reply

    if evaluate(packet, saved_reply, strategy=strategy) != result:
        raise ValueError('control result changed')
    return control


def _review(root, archive, panel, symbol, now, deadline, strategy, with_news):
    identity = {'session': panel['session'], 'symbol': symbol, 'cutoff': panel['cutoff']}
    session = date.fromisoformat(panel['session'])
    prefix = f'{session}-{symbol}' + ('-signal' if strategy == 'signal' else '')
    packet = dict(**identity, events=panel['symbols'][symbol])
    if strategy == 'signal':
        packet['fundamentals'] = panel.get('fundamentals', {}).get(symbol)
    name = prefix + ('-news' if with_news else '') + '-review'
    if (root / (name + '.reserved')).exists():
        return {'status': 'already_attempted'}
    claim = {'frozen_digest': digest(panel), 'started_at': now.isoformat()}
    if with_news:
        # Pair only with the same completed control, including its exact observed reaction.
        path = root / (prefix + '-review.json')
        if not path.exists():
            return {'status': 'no_control'}
        try:
            control = _control(root, prefix, packet, strategy, claim['frozen_digest'], now, deadline)
        except (OSError, TypeError, KeyError, ValueError, IndexError, OverflowError, AttributeError):
            return {'status': 'unverified_control'}
        claim['control_digest'] = digest(control)
        packet['news'] = panel.get('news', {}).get(symbol, [])
    else:
        packet['reaction'] = _reactions(archive, root, session, panel, now)[symbol]
    claim['input_digest'] = digest(packet)
    try:
        publish(root / (name + '.reserved'), claim)
    except FileExistsError:
        return {'status': 'already_attempted'}
    calls = []

    def respond(role, prompt, schema):
        if not now <= access.now() < deadline:
            raise ValueError('expired review')
        if with_news and role in ('event-summarizer', 'fundamental-event-summarizer'):
            first = control['calls'][0]
            if first['role'] != role or first['prompt_digest'] != digest(prompt):
                raise ValueError('unmatched control summary')
            return control['result']['summary']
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
            root / f'{prefix}-summary.json',
            {**claim, **identity, 'completed_at': completed.isoformat(), 'summary': summary,
             'advisory_only': True, 'call': calls[0]},
        )

    try:
        result = evaluate(packet, respond, on_summary=None if with_news else retain_summary,
                          strategy=strategy, with_news=with_news)
    except (ValueError, AgentError):
        result = {'status': 'unverified', 'advisory_only': True}
    finished = access.now()
    if not now <= finished < deadline:
        result = {'status': 'expired', 'advisory_only': True}
    publish(
        root / (name + '.json'),
        dict(**claim, **identity, completed_at=finished.isoformat(), calls=calls, result=result,
             strategy=strategy, with_news=with_news, reaction=packet['reaction']),
    )
    return {'status': result['status'], 'calls': len(calls)}


def run(action: str, root: Path, archive: Path, session: date, symbol: str | None = None,
        *, context=False, strategy='short', with_news=False) -> dict:
    if ((context and action not in ('freeze', 'inspect')) or strategy not in ('short', 'signal')
            or ((with_news or strategy == 'signal') and action != 'review')):
        raise ValueError('invalid experiment options')
    _private(root)
    if root.resolve() != root or archive.resolve() != archive:
        raise ValueError('expected physical absolute paths')
    now = access.now()
    opening = xkrx().session_open(str(session)).to_pydatetime()
    path = root / f'{session}-panel.json'
    frozen = path.exists() or path.is_symlink()
    if action == 'prepare-news':
        if frozen:
            return {'status': 'already_frozen'}
        if not opening - timedelta(minutes=45) <= now < opening - timedelta(minutes=10):
            return {'status': 'outside_slot'}
        if (root / f'{session}-search.reserved').exists():
            return {'status': 'already_attempted'}
        panel = read_disclosures(archive, session, now)
        panel['sample'] = _sample(panel)
        if not preopen_news.originals(panel):
            return {'status': 'no_original_documents', 'source_status': panel['status']}
        try:
            stored = _stored_news(set(panel['sample']), now)
        except SQLAlchemyError:
            return {'status': 'news_store_unavailable'}
        return asyncio.run(preopen_news.prepare(root, panel, opening, stored))
    if action == 'freeze':
        if frozen:
            panel = _frozen(path, session, opening)
            if context and 'coverage' not in panel:
                return {'status': 'frozen_without_context'}
            return {'status': 'already_frozen'}
        if not opening - timedelta(minutes=30) <= now < opening:
            return {'status': 'outside_slot'}
        panel = read_disclosures(archive, session, now)
        if not panel['symbols']:
            return {'status': 'no_evidence', 'source_status': panel['status'], 'skipped': panel['skipped']}
        panel['sample'] = _sample(panel)
        if context:
            _add_context(panel, archive, root)
        finished = access.now()
        if not now <= finished < opening:
            return {'status': 'missed_open'}
        panel['frozen_at'] = finished.isoformat()
        publish(path, {'digest': digest(panel), 'panel': panel})
        return {'status': 'frozen', 'sample_size': len(panel['sample']), 'symbols': len(panel['symbols']),
                **({'coverage': panel['coverage']} if context else {})}
    if frozen:
        panel = _frozen(path, session, opening)
    elif action == 'inspect' and now >= opening:
        panel = read_disclosures(archive, session, opening)
        if context:
            panel['sample'] = _sample(panel)
            _add_context(panel, archive, root)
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
        if (with_news or strategy == 'signal') and 'coverage' not in panel:
            return {'status': 'frozen_without_context'}
        return _review(root, archive, panel, symbol, now, deadline, strategy, with_news)
    reactions = _reactions(archive, root, session, panel, now)
    if action == 'inspect':
        events = [e for rows in panel['symbols'].values() for e in rows]
        return {
            'status': panel['status'],
            'source': 'frozen' if frozen else 'retrospective',
            'coverage': panel.get('coverage'),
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
    parser.add_argument('action', choices=['prepare-news', 'freeze', 'inspect', 'sample', 'review'])
    parser.add_argument('--root', type=Path, required=True, help='Owner-only experiment directory')
    parser.add_argument('--archive', type=Path, required=True, help='Root containing daily/ and tape/')
    parser.add_argument('--session', type=date.fromisoformat, required=True)
    parser.add_argument('--symbol', help='One frozen symbol for a prospective review')
    parser.add_argument('--context', action='store_true', help='Freeze or inspect local news and statements')
    parser.add_argument('--strategy', choices=['short', 'signal'], default='short')
    parser.add_argument('--with-news', action='store_true', help='One comparison against a completed control')
    args = parser.parse_args()
    if (args.action == 'review') != bool(args.symbol):
        parser.error('Only review requires a symbol')
    print(json.dumps(run(**vars(args)), sort_keys=True))


if __name__ == '__main__':
    main()
