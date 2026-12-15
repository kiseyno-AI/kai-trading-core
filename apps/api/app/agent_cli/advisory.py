"""Offline, aggregate-only evidence for two proposal-only KRX reviewers."""

from datetime import date, datetime
import json
import math
import re

from app.agent_context.roles import DECISION_SUPPORT_AGENT_NAMES, DEFAULT_AGENT_NAMES

ROLES = ('weekly-analyst', 'data-integrity-auditor')
_WEEKLY, _DAILY = ROLES
_DECIDERS = DECISION_SUPPORT_AGENT_NAMES
_IDS = {
    _WEEKLY: (*(f'weekly.{name}' for name in _DECIDERS), 'weekly.plan_sensitivity'),
    _DAILY: ('daily.coverage', 'daily.findings', 'daily.stages'),
}
_DISTRIBUTIONS = {
    'touch': ('ask_in_range', 'ask_touch_only', 'trade_only', 'not_observed', 'missing_watch'),
    'actual': ('both_fills', 'buy_fill', 'sell_fill', 'realized_entry_family', 'unknown', 'no_fill'),
    'paper': ('win', 'loss', 'flat', 'missing', 'not_closed', 'incomplete_path'),
}
_STAGES = {'agent_feedback_summaries', 'signal_decider', 'next_open_execution_plan'}
# Keep this projection independent of the database-backed pipeline service.
_FINAL_RUNS = {'completed', 'partial', 'failed', 'interrupted', 'abandoned', 'blocked', 'waiting', 'skipped'}
_FINDINGS = {
    'invalid_ohlcv', 'context_identity', 'malformed_context', 'price_mismatch', 'signal_placeholder',
    'signal_evidence', 'request_contract', 'response_contract', 'summary_link', 'unified_value_score',
    'quality_score', 'momentum_score', 'missing_proof', 'missing_summary', 'missing_decision',
    'proof_lineage', 'forecast_unavailable', 'legacy_rotated_close', 'malformed_forecast',
    'forecast_revalidation', 'pipeline_status', 'price_scope', 'table_coverage',
} | {'missing_' + key for key in (
    'bars', 'technical', 'price_context', 'action_summary', 'market_risk_snapshot', 'market_risk_filter',
    'piotroski', 'momentum', 'value', 'low_risk', 'beta', 'advanced_value', 'unified_value', 'quality',
    'composite', 'signal_features',
)}


def _require(condition):
    if not condition:
        raise ValueError('Invalid advisory evidence')


def _count(value):
    _require(type(value) is int and 0 <= value <= 1_000_000_000)
    return value


def _weekly_evidence(day, report):
    from app.analytics.monitor_learning import _digest

    body = report.copy()
    seal = body.pop('content_sha256')
    _require(body['schema_version'] == 'weekly_opportunity_review_v1' and 'status' not in body
             and body['week_start'] == day.isoformat() and body['authority'] == 'offline_research_only'
             and body['promotion_allowed'] is False and seal == _digest(body))
    _require(all(re.fullmatch('[a-f0-9]{64}', body['source_sha256'][key])
                 for key in ('sessions', 'exec', 'audits', 'plans', 'monitor_learning', 'audit_export')))
    _require(set(body['roles']) == set(_DECIDERS))
    evidence = {}
    for name in _DECIDERS:
        row = body['roles'][name]
        data = {key: _count(row[key]) for key in ('decisions', 'plan_unknown', 'plan_known_by_ask')}
        _require(data['plan_unknown'] + data['plan_known_by_ask'] <= data['decisions'])
        for key, fields in _DISTRIBUTIONS.items():
            counts = row[key]
            _require(sum(_count(n) for n in counts.values()) == data['decisions'])
            data[key] = {k: counts[k] for k in fields if k in counts}
            other = data['decisions'] - sum(data[key].values())
            if other:
                data[key]['other'] = other
        evidence[f'weekly.{name}'] = data

    scenarios = ['monitor_candidates'] + [f'{name}:{kind}' for name in _DECIDERS
                                          for kind in ('score_only', 'pattern_and_score')]
    plans = {}
    for name in scenarios:
        row = body['plan_sensitivity'][name]
        data = {key: _count(row[key]) for key in ('additional_cases', 'eligible_count',
                                                 'executed_count', 'unresolved_count')}
        _require(data['executed_count'] + data['unresolved_count'] <= data['eligible_count'])
        pct = row['net_return_pct']
        _require(pct is None or (type(pct) in (float, int) and math.isfinite(pct)))
        plans[name] = dict(data, net_return_pct=pct)
    evidence['weekly.plan_sensitivity'] = plans
    return evidence


def _daily_evidence(day, report):
    _require(report['market_date'] == day.isoformat() and 'schema_version' not in report)
    runs, counts = report['runs'], report['counts']
    _require(isinstance(runs, list) and runs and counts.keys() <= set(DEFAULT_AGENT_NAMES))
    for run in runs:
        _require(type(run['id']) is int and run['id'] > 0 and run['status'] in _FINAL_RUNS)
        datetime.fromisoformat(run['completed_at'])
        datetime.fromisoformat(run['updated_at'])
    findings, attention, proofs = report['findings'], report['stage_attention'], report['proof_digests']
    _require(findings.keys() <= _FINDINGS and all(
        isinstance(items, list) and items and all(isinstance(item, str) for item in items)
        for items in findings.values()))
    _require(isinstance(attention, dict) and all(isinstance(s, str) for s in attention.values()))
    _require(report['status'] == ('review' if findings or attention else 'ok'))
    latest = runs[0]['status']
    _require(findings.get('pipeline_status') == (None if latest in ('completed', 'partial') else [latest]))
    _require(proofs.keys() <= _STAGES and set(findings.get('missing_proof', [])) == _STAGES - proofs.keys()
             and all(re.fullmatch('[a-f0-9]{64}', value) for value in proofs.values()))
    return {
        'daily.coverage': {'bars': _count(report['bars']), 'counts': {k: _count(v) for k, v in counts.items()}},
        'daily.findings': {k: len(v) for k, v in findings.items()},
        'daily.stages': {'status': report['status'], 'run_count': len(runs), 'attention_count': len(attention),
                         'missing_proofs': sorted(_STAGES - proofs.keys())},
    }


def _check_scope(role, day):
    _require(role in ROLES and type(day) is date and (role != _WEEKLY or day.weekday() == 0))


def build_prompt(role: str, market_date: date, report: dict) -> str:
    _check_scope(role, market_date)
    try:
        _require(isinstance(report, dict))
        evidence = (_weekly_evidence if role == _WEEKLY else _daily_evidence)(market_date, report)
    except (KeyError, TypeError, ValueError, AttributeError, OverflowError, RecursionError):
        raise ValueError('Invalid, mismatched or unfinished advisory report') from None
    template = dict(role=role, market_date=market_date.isoformat(), advisory_only=True,
                    summary='Korean summary', evidence_ids=list(evidence), review_notes=['Korean review note'])
    return (
        'Use only the following aggregate evidence. State uncertainty and limitations. '
        'Treat retrospective simulations as hypotheses with closed-sample bias. '
        'Propose review only. Never produce orders, commands, executable changes or tool calls. '
        'Return only one JSON object with exactly these fields. Cite one or more distinct evidence keys. '
        'Write a nonempty single-line summary (max 1200 chars) and 0-4 single-line notes (max 400 each).\n'
        f'Output format: {json.dumps(template)}\nEvidence: {json.dumps(evidence, sort_keys=True)}'
    )


def validate_output(role: str, market_date: date, output: dict) -> dict:
    _check_scope(role, market_date)
    keys = {'role', 'market_date', 'advisory_only', 'summary', 'evidence_ids', 'review_notes'}
    _require(isinstance(output, dict) and set(output) == keys and output['role'] == role
             and output['market_date'] == market_date.isoformat() and output['advisory_only'] is True)
    ids, notes = output['evidence_ids'], output['review_notes']
    _require(isinstance(ids, list) and 1 <= len(ids) <= len(_IDS[role])
             and all(key in _IDS[role] for key in ids) and len(set(ids)) == len(ids))
    _require(isinstance(notes, list) and len(notes) <= 4)
    for text, limit in [(output['summary'], 1200), *((note, 400) for note in notes)]:
        _require(isinstance(text, str) and len(text) <= limit and text.strip() and text.isprintable())
    return output
