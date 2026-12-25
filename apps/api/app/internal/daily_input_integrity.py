"""Inspect a completed KRX cohort from stored evidence without dispatching work."""

import argparse
import json
from collections import Counter, defaultdict
from datetime import date

from app.agent_context.roles import SUMMARIZER_AGENT_NAMES as _SUMMARIZERS
from app.core.numbers import finite_float
from app.market.daily_bar import KRX_AFTER_MARKET_START, valid_daily_ohlcv, verified_cap_close, verified_daily_turnover
from app.signals.signal_feature_readiness import classify_signal_feature_readiness


_FIELDS = ('open_price', 'high_price', 'low_price', 'close_price', 'volume', 'turnover')


def _valid_bar(row: dict) -> bool:
    return valid_daily_ohlcv(row) and (
        not row['volume'] or row['turnover'] > 0 or row.get('unpaired_volume') == row['volume']
    )


def _context_issues(context, bar, symbol, day):
    def matches(block):
        return block.get('symbol') == symbol and block.get('market_date') == day

    price = context.get('price_context') or {}
    tech = context.get('technical_snapshot') or {}
    signal = context.get('signal_features') or {}
    if not all(matches(block) for block in (context, tech, signal, context.get('action_summary') or {})):
        yield 'context_identity'
    if (not bar or price.get('trade_date') != day
            or any(finite_float(price.get(k)) != bar[k] for k in _FIELDS)
            or any(finite_float(tech.get(k)) != bar[k] for k in ('close_price', 'volume'))):
        yield 'price_mismatch'
    if finite_float(signal.get('volume_power')) == 999.99:
        yield 'signal_placeholder'
    quality = classify_signal_feature_readiness(signal_count=signal.get('signal_count'),
                                               feature_payload=signal.get('feature_payload'),
                                               expected_market_date=day)
    if not quality['publication_ready']:
        yield 'signal_evidence'


def _decision_issues(row, links, day):
    symbol, role = row['symbol'], row['agent_name']
    request, response = row['request_payload'], row['response_payload']
    for label, doc in (('request', request), ('response', response)):
        if (doc.get('agent_name'), doc.get('symbol'), doc.get('market_date')) != (role, symbol, day):
            yield label + '_contract'
    if (response.get('response_contract_valid') is not True or response.get('structural_mismatch_flags')
            or response.get('response_schema_violation_flags')):
        yield 'response_contract'
    for name in _SUMMARIZERS:
        trace = (request.get('upstream_traceability') or {}).get(name) or {}
        summary = (request.get('upstream_summaries') or {}).get(name) or {}
        stored = links.get((name, symbol))
        same_run = stored and trace.get('run_id') and stored[1] == trace['run_id']
        if trace.get('source') == 'current_run_buffer':
            linked = same_run and 'feedback_id' not in trace
        else:
            linked = (same_run and trace.get('source') == 'persisted_feedback'
                      and type(trace.get('feedback_id')) is int and stored[0] == trace['feedback_id'])
        if (trace.get('agent_name') != name or trace.get('market_date') != day or not linked
                or (summary.get('role'), summary.get('symbol'), summary.get('market_date')) != (name, symbol, day)
                or summary.get('response_contract_valid') is not True or not summary.get('summary')):
            yield 'summary_link'
    blocks = (request.get('decider_data_quality_context') or {}).get('blocks') or {}
    flags = (blocks.get('factor_score_coverage') or {}).get('required_scores') or {}
    for family in ('unified_value', 'quality', 'momentum'):
        item = (request.get('scores') or {}).get(family) or {}
        flag = flags.get(family) or {}
        score = finite_float(item.get('score'))
        if (not item or item.get('as_of_market_date') not in (None, day)
                or flag.get('score_available') is not (score is not None)
                or (score is None and (item.get('score') is not None or 'available' in
                    (flag.get('status'), item.get('status'))))
                or (score is not None and str(item.get('score_scale')).startswith('0_to_1') and not 0 <= score <= 1)):
            yield family + '_score'


def inspect_inputs(day: date, *, bars: dict, summaries: list, decisions: list) -> dict:
    findings: dict[str, set[str]] = defaultdict(set)
    counts: Counter[str] = Counter()
    for symbol, row in bars.items():
        if not _valid_bar(row):
            findings['invalid_ohlcv'].add(symbol)
        elif row['turnover'] and verified_daily_turnover(
            low=row['low_price'], high=row['high_price'], volume=row['volume'],
            source_volume=row['volume'], amount=row['turnover'],
        ) is None:
            findings['turnover_outside_daily_range'].add(symbol)
        value = row.get('valuation')
        if day >= KRX_AFTER_MARKET_START and row.get('volume') and value is not None:
            data = value if isinstance(value, dict) else {}
            close = verified_cap_close(data.get('close_price'), data.get('listed_shares'), data.get('market_cap'))
            if close is None:
                findings['unverified_valuation_close'].add(symbol)
            elif close != row.get('close_price'):
                findings['regular_close_mismatch'].add(symbol)
    links = {(r['agent_name'], r['symbol']): (r['id'], r['run_id']) for r in summaries}
    for row in summaries + decisions:
        symbol, role = row['symbol'], row['agent_name']
        key = role + '/' + symbol
        counts[role] += 1
        try:
            if role in _SUMMARIZERS:
                context = row['context_payload']
            else:
                context = row['request_payload']['symbol_day_context']
                for issue in _decision_issues(row, links, day.isoformat()):
                    findings[issue].add(key)
            for issue in _context_issues(context, bars.get(symbol), symbol, day.isoformat()):
                findings[issue].add(key)
        except (TypeError, ValueError, KeyError, AttributeError):
            findings['malformed_context'].add(key)
    return {'market_date': day.isoformat(), 'bars': len(bars), 'counts': dict(counts),
            'findings': {k: sorted(v) for k, v in sorted(findings.items())}}


_STAGES = ('agent_feedback_summaries', 'signal_decider', 'next_open_execution_plan')


def check_scope(proofs: dict, summaries: list, decisions: list) -> dict:
    """Match immutable role-specific identities, including legitimately empty partitions."""
    missing = [stage for stage in _STAGES if not proofs.get(stage)]
    if missing:
        return {'missing_proof': missing}
    summary, decision, plan = (proofs[k] for k in _STAGES)
    findings = {}
    expected = {(role, symbol) for role, scope in summary['role_symbol_scopes'].items() for symbol in scope}
    actual = {(row['agent_name'], row['symbol']) for row in summaries}
    if expected - actual:
        findings['missing_summary'] = sorted(f'{r}/{s}' for r, s in expected - actual)

    def keys(items):
        return {(r['decision_agent_name'], r['symbol'], r['decision_snapshot_id'], r['decision_run_id'])
                for r in items}

    required = keys(decision['decision_identities'])
    stored = {(r['agent_name'], r['symbol'], r['id'], r['decision_run_id']) for r in decisions}
    if required - stored:
        findings['missing_decision'] = sorted(f'{r}/{s}' for r, s, _, _ in required - stored)
    if (decision['source_summary_run_id'] != summary['source_run_id']
            or decision['knowledge_cutoff_at'] != summary['knowledge_cutoff_at']
            or plan['parent_summary_run_id'] != summary['source_run_id']
            or plan['parent_run_id'] != decision['source_run_id']
            or required != keys(plan['decision_partition'])):
        findings['proof_lineage'] = list(_STAGES)
    return findings


def forecast_issues(day: date, decisions: list, *, cutoff, incident_symbols: set, validate) -> dict:
    from app.forecast_context.close_projection import SESSION, SOURCE

    problems: dict[str, list[str]] = defaultdict(list)
    items = []
    for row in decisions:
        role, symbol = row['agent_name'], row['symbol']
        key = f'{role}/{symbol}'
        try:
            request = row['request_payload']
            items.append(dict(request, role=role, symbol=symbol))
            if 'forecast_evidence' not in request:
                continue
            evidence = request['forecast_evidence']['timesfm3']
            if not isinstance(evidence, dict):
                raise ValueError
            if evidence.get('status') == 'unavailable':
                problems['forecast_unavailable'].append(key)
            elif (symbol in incident_symbols and date.fromisoformat(evidence['input_start_date']) <= SESSION <= day
                  and SOURCE not in evidence['input_sources']):
                problems['legacy_rotated_close'].append(key)
        except (KeyError, ValueError, TypeError):
            problems['malformed_forecast'].append(key)
    invalid = validate(market_date=day, source_items=items, knowledge_cutoff_at=cutoff)
    for role, symbol in invalid:
        problems['forecast_revalidation'].append(f'{role}/{symbol}')
    return dict(problems)


def publication_gaps(history: dict, stored: dict[str, set]) -> dict:
    """Audit proven subsets, retaining later repairs and legitimate N/A scopes."""
    required: dict[str, set] = defaultdict(set)
    for key in stored:
        stage = {'piotroski': 'piotroski_filter', 'signal_features': 'signal_features',
                 'bars': 'price_collection'}.get(key, key + '_factors')
        details = history.get(stage, {}).get('stage', {}).get('details') or {}
        successful = (details.get('result_summary') or {}).get('successful_stock_codes') or []
        required[key].update(successful)
        required['bars'].update(successful)
    for key in ('technical', 'price_context', 'action_summary', 'market_risk_snapshot', 'market_risk_filter'):
        if key in stored:
            required[key].update(stored['bars'])
    return {'missing_' + k: sorted(required[k] - codes) for k, codes in stored.items() if required[k] - codes}


def _pipeline(day: date) -> list:
    from sqlalchemy import text
    from app.db import session_scope

    with session_scope(statement_timeout_ms=8000, lock_timeout_ms=1000) as db:
        db.execute(text('SET TRANSACTION READ ONLY'))
        return [dict(r) for r in db.execute(text("""
            SELECT id, status, completed_at::text AS completed_at, updated_at::text AS updated_at
            FROM daily_pipeline_runs WHERE market_date = :day ORDER BY started_at DESC, id DESC
        """), {'day': day}).mappings()]


def _load(day: date, proof: dict | None):
    from sqlalchemy import select, text
    from app.db import session_scope
    from app.db_models import (
        AgentContextFeedback as Feedback, DailyPriceBar as Bar, DailyPykrxEnrichmentRow as Value,
        SignalDeciderDecisionSnapshot as Decision, Symbol,
    )
    from app.forecast_context.close_projection import SESSION
    from app.repositories.eod_run_repository import load_unpaired_turnover_volumes
    from app.internal.daily_coverage_audit import COVERAGE_TABLES
    from app.db_models import Base

    query = select(Decision.id, Decision.agent_name, Decision.symbol, Decision.decision_run_id,
                   Decision.request_payload, Decision.response_payload).where(Decision.market_date == day)
    if proof:
        query = query.where(Decision.id.in_([r['decision_snapshot_id'] for r in proof['decision_identities']]))
    with session_scope(statement_timeout_ms=15000, lock_timeout_ms=1000) as db:
        db.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY'))
        rows = db.execute(
            select(Symbol.symbol, Bar.eod_run_id, *(getattr(Bar, k) for k in _FIELDS),
                   Bar.repair_unpaired_volume, Value.payload.label('valuation'))
            .select_from(Bar).join(Symbol, Symbol.id == Bar.symbol_id)
            .outerjoin(Value, (Value.symbol_id == Bar.symbol_id) & (Value.market_date == day)
                       & (Value.scope_key == Symbol.symbol) & (Value.scope_type == 'symbol')
                       & (Value.market == Symbol.market) & (Value.market.in_(('KOSPI', 'KOSDAQ')))
                       & (Value.category == 'valuation_snapshot') & (Value.source == 'pykrx'))
            .where(Bar.trade_date == day)
        ).mappings().all()
        bars = {r['symbol']: dict(r) for r in rows}
        missing = {r['eod_run_id'] for r in rows if r['eod_run_id'] and r['volume'] and not r['turnover']}
        evidence = load_unpaired_turnover_volumes(db, day=day, run_ids=missing)
        for symbol, row in bars.items():
            row['unpaired_volume'] = (evidence.get((row['eod_run_id'], symbol))
                                      if row['eod_run_id'] is not None else row['repair_unpaired_volume'])
        if len(bars) != len(rows):
            raise ValueError('Ambiguous daily symbols')
        historical = db.execute(select(Symbol.symbol, Bar.eod_run_id, *(getattr(Bar, k) for k in _FIELDS))
                                .join(Bar, Symbol.id == Bar.symbol_id).where(
                                    Bar.trade_date == SESSION, Bar.source == 'pykrx',
                                )).mappings()
        incident = {r['symbol'] for r in historical if r['eod_run_id'] == 394 or not valid_daily_ohlcv(r)}
        summaries = db.execute(select(Feedback.id, Feedback.symbol, Feedback.agent_name,
                                      Feedback.run_id, Feedback.context_payload).where(
            Feedback.market_date == day, Feedback.agent_name.in_(_SUMMARIZERS),
        ).order_by(Feedback.id)).mappings().all()
        decisions = db.execute(query.order_by(Decision.id)).mappings().all()
        stored = {'bars': set(bars)}
        for spec in COVERAGE_TABLES:
            if spec.key == 'bars':
                continue
            table = Base.metadata.tables[spec.table]
            stored[spec.key] = set(db.scalars(select(Symbol.symbol).join(
                table, table.c.symbol_id == Symbol.id).where(table.c[spec.date_column] == day)))
    return bars, incident, summaries, decisions, stored


def audit(day: date) -> dict:
    from app.eod.daily_pipeline_stages import DailyPipelineStageService
    from app.eod.pipeline_status import _load_daily_pipeline_stage_history
    from app.agent_context.orchestrator_helpers import validate_timesfm_forecast_evidence
    from app.internal.daily_coverage_audit import evaluate_daily_coverage

    runs = _pipeline(day)
    if not runs:
        return {'market_date': day.isoformat(), 'status': 'pipeline_missing'}
    if any(r['completed_at'] is None for r in runs):
        return {'market_date': day.isoformat(), 'status': 'waiting', 'runs': runs}
    history = _load_daily_pipeline_stage_history(market_date=day.isoformat())
    proofs = {}
    for key in _STAGES:
        details = history.get(key, {}).get('stage', {}).get('details') or {}
        proofs[key] = DailyPipelineStageService.validated_stage_completion_scope_proof(
            key, details.get('completion_scope_proof'))
    decision = proofs['signal_decider']
    bars, incident, summaries, decisions, stored = _load(day, decision)
    result = inspect_inputs(day, bars=bars, summaries=summaries, decisions=decisions)
    findings = result['findings']
    findings.update(check_scope(proofs, summaries, decisions))
    findings.update(forecast_issues(day, decisions, cutoff=(decision or {}).get('knowledge_cutoff_at'),
                                    incident_symbols=incident, validate=validate_timesfm_forecast_evidence))
    findings.update(publication_gaps(history, stored))
    coverage = evaluate_daily_coverage({k: len(v) for k, v in stored.items()}, market_date=day.isoformat())
    if runs[0]['status'] not in ('completed', 'partial'):
        findings['pipeline_status'] = [runs[0]['status']]
    price_stage = history.get('price_collection', {}).get('stage') or {}
    if not price_stage or (price_stage.get('succeeded') or 0) > len(bars):
        findings['price_scope'] = ['price_collection']
    if coverage['status'] != 'ok':
        findings['table_coverage'] = coverage['problem_tables'] or ['bars']
    attention = {key: entry['stage']['status'] for key, entry in history.items()
                 if entry['stage']['status'] not in ('completed', 'skipped')}
    if _pipeline(day) != runs:
        return {'market_date': day.isoformat(), 'status': 'waiting', 'reason': 'pipeline_changed'}
    result.update(status='review' if findings or attention else 'ok', runs=runs, stage_attention=attention,
                  proof_digests={key: p['proof_digest'] for key, p in proofs.items() if p})
    return result


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--market-date', required=True, type=date.fromisoformat)
    try:
        result = audit(parser.parse_args(argv).market_date)
        print(json.dumps(result, sort_keys=True, allow_nan=False))
        return {'waiting': 4, 'ok': 0}.get(result['status'], 3)
    except Exception as exc:
        parser.exit(1, f'Input audit failed ({type(exc).__name__}). Check the date and stored evidence.\n')


if __name__ == '__main__':
    raise SystemExit(main())
