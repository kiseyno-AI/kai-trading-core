"""Audit frozen WAIT summaries, dated DART inputs and conditional scenarios. No policy changes."""

import argparse
import json
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path

from sqlalchemy import select, text
from sqlalchemy.orm import Session

from app.analytics.cash_flow_review import cash_flow_review, load_statements
from app.analytics.earnings_quality_review import (
    CALENDAR,
    Decision,
    _snapshots,
    _warning,
)
from app.analytics.filing_notes import filing_notes
from app.analytics.financing_review import financing_review, load_financing
from app.analytics.valuation_fx_review import fx_review, valuation_review


def _dict(obj):
    return obj if isinstance(obj, dict) else {}


def audit_summary(summary, context, symbol, day):
    """Count what the agent reported separately from scalar amounts in the full decision context."""
    summary = _dict(summary)
    flags = summary.get('risk_flags')
    codes = (
        {s.partition(':')[0].strip() for s in flags if isinstance(s, str)} if isinstance(flags, list) else set()
    )
    view = _dict(_dict(summary.get('details')).get('house_view'))
    quality = view.get('earnings_quality')
    snapshot = _dict(_dict(context.get('fundamentals')).get('latest_snapshot'))
    filing = _dict(snapshot.get('filing'))
    facts = _dict(snapshot.get('highlights'))
    both = all(
        any(
            type(_dict(facts.get(name)).get(basis)) is int
            for basis in ('current_amount', 'current_cumulative_amount')
        )
        for name in ('operating_cash_flow', 'net_income')
    )
    return {
        'recorded_warning': _warning(summary, symbol, day),
        'quality': quality if quality in ('good', 'mixed', 'poor', 'unverified') else 'absent',
        'cash_flow_missing': 'cash_flow_missing' in codes,
        'cash_flow_basis_unknown': 'cash_flow_basis_unknown' in codes,
        'financials_stale': 'financials_stale' in codes,
        'amounts_present': both,
        'undated_backfill': not filing.get('receipt_date') and str(filing.get('rcept_no')).startswith('db-'),
        'preferred_share': _dict(context.get('company')).get('is_preferred_share') is True,
        'period_end': _dict(snapshot.get('period')).get('period_end_date'),
    }


def decision_cutoff(request, created, day):
    try:
        cutoff = datetime.fromisoformat(request['knowledge_cutoff_at'])
    except (TypeError, KeyError, ValueError):
        return None
    if created.tzinfo is None:
        created = created.replace(tzinfo=UTC)
    if cutoff.utcoffset() is None or cutoff > created or cutoff < CALENDAR.session_close(str(day)):
        return None
    return cutoff


def _inputs(db, pools):
    candidates = {row.id: (row, line) for group in pools.values() for row, line in group}
    ids = sorted(candidates)
    data = Decision.request_payload
    query = select(
        Decision.id,
        data['symbol_day_context'],
        data['source_revalidation_request'],
        data['upstream_summaries']['fundamental-summarizer'],
        data['macro_context']['series'],
    )
    for i in range(0, len(ids), 64):
        for key, context, source, summary, series in db.execute(query.where(Decision.id.in_(ids[i : i + 64]))):
            row, industry = candidates[key]
            day, symbol = row.market_date, row.symbol
            source, context = _dict(source), _dict(context)
            if context.get('symbol', symbol) != symbol or context.get('market_date', str(day)) != str(day):
                raise ValueError('Decision context identity mismatch')
            cutoff = decision_cutoff(source, row.created_at, day)
            recorded = audit_summary(summary, context, symbol, day)
            candidate = {
                'id': key,
                'day': str(day),
                'symbol': symbol,
                'role': row.agent_name,
                'industry': industry,
                'cutoff': cutoff.isoformat() if cutoff else None,
                'version': source.get('financial_evidence_version'),
                'recorded': recorded,
            }
            if cutoff:
                candidate['fx'] = fx_review(series, day=day, cutoff=cutoff)
                if row.agent_name == 'signal-decider' and not recorded['preferred_share']:
                    candidate['valuation'] = valuation_review(
                        context.get('persisted_factor_rows'), day=day, cutoff=cutoff
                    )
            yield candidate, (symbol, day, cutoff)


def _coverage(rows):
    absent = [r for r in rows if r['recorded']['recorded_warning'] is None]
    return {
        'observations': len(rows),
        'symbols': len({r['symbol'] for r in rows}),
        'original_unknown': len(absent),
        'unknown_with_amounts': sum(r['recorded']['amounts_present'] for r in absent),
        'unknown_matched': sum(r['cash_flow']['status'] == 'matched' for r in absent),
        'quality': dict(Counter(r['recorded']['quality'] for r in rows)),
        **{
            name: dict(Counter(r.get(name, {}).get('status', 'not_assessed') for r in rows))
            for name in ('cash_flow', 'valuation', 'fx', 'financing')
        },
    }


def review(db: Session, *, start: date, through: date) -> dict:
    """Generate a private evidence panel. One observation per original role, session and symbol."""
    days = list(CALENDAR.sessions_in_range(str(start), str(through)).date)
    if not days:
        raise ValueError('Expected a KRX session')
    inputs = list(_inputs(db, _snapshots(db, days, profile_at_close=True)))
    windows = {key for r, key in inputs if key[2] and not r['recorded']['preferred_share']}
    statements = load_statements(db, windows)
    financing = load_financing(
        db,
        {(h.stock_code, h.rcept_no, h.fs_div) for h in (f['header'] for f in statements.values())},
    )
    rows = []
    for row, key in inputs:
        symbol, day, cutoff = key
        if not cutoff or row['recorded']['preferred_share']:
            status = 'missing_cutoff' if not cutoff else 'preferred_share'
            row['cash_flow'] = {'status': status, 'evidence': {}, 'metrics': {}}
        else:
            ac = cash_flow_review(statements.get(key), day=day, cutoff=cutoff, industry=row['industry'])
            row['cash_flow'] = ac
            source = ac['evidence']
            record = financing.get((symbol, source.get('rcept_no'), source.get('fs_div')))
            if ac['status'] == 'old_period':
                record = None
            elif record and ac['status'] in (
                'inconsistent_cash_statement_profit',
                'period_mismatch',
                'conflicting_cash_basis',
            ):
                # Do not use a cash-interest proxy when the cash statement fails a period cross-check.
                record = {**record, 'facts': {k: v for k, v in record['facts'].items() if k != 'cash'}}
            row['financing'] = financing_review(record, cutoff=cutoff, industry=row['industry'])
        rows.append(row)
    rows.sort(key=lambda r: (r['day'], r['role'], r['symbol']))
    return {
        'start': str(start),
        'through': str(through),
        'promotion_allowed': False,
        'coverage': _coverage(rows),
        'by_role': {
            role: _coverage([r for r in rows if r['role'] == role]) for role in sorted({r['role'] for r in rows})
        },
        'observations': rows,
    }


def supplement(panel, directory: Path) -> dict:
    """Original files fetched after the study are deliberately outside the as-of calculations."""
    receipts = sorted(
        {r['cash_flow']['evidence']['rcept_no'] for r in panel['observations'] if r['cash_flow']['evidence']}
    )
    return {receipt: filing_notes(directory / f'{receipt}.zip', receipt) for receipt in receipts}


def main():
    from app.db import SessionLocal

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start', type=date.fromisoformat, required=True)
    parser.add_argument('--through', type=date.fromisoformat, required=True)
    parser.add_argument('--filings', type=Path)
    args = parser.parse_args()
    with SessionLocal() as db:
        db.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY'))
        db.execute(text("SET LOCAL statement_timeout = '150s'"))
        db.execute(text("SET LOCAL lock_timeout = '1s'"))
        panel = review(db, start=args.start, through=args.through)
    if args.filings:
        panel['retrospective_notes'] = supplement(panel, args.filings)
    print(json.dumps(panel, allow_nan=False, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
