"""Read the stored inputs and separate baselines of one proven KRX agent cohort."""

from datetime import date, datetime

from sqlalchemy import and_, select, text

from app.agent_context.reuse_service import _authoritative_summary_reuse_evidence, _request_payload_knowledge_cutoff_at
from app.agent_context.roles import DEFAULT_AGENT_NAMES, SUMMARIZER_AGENT_NAMES
from app.agent_context.run_modes import DAILY_RETRY_CYCLE_MODE
from app.db import session_scope
from app.db_models import (
    AgentContextFeedback as Feedback,
    AgentContextFeedbackRun as Run,
    DailyPipelineRun as Pipeline,
    DailyPipelineStageRun as Stage,
    SignalDeciderDecisionSnapshot as Decision,
)
from app.eod.daily_pipeline_stages import DailyPipelineStageService
from app.internal.daily_input_integrity import _pipeline


def _proof(db, day, stage):
    row = db.execute(select(Stage.status, Stage.details['completion_scope_proof'].label('proof'))
                     .join(Pipeline, Pipeline.id == Stage.pipeline_run_id)
                     .where(Pipeline.market_date == day, Stage.market_date == day, Stage.stage_id == stage)
                     .order_by(Stage.updated_at.desc().nullslast(), Pipeline.started_at.desc().nullslast(),
                               Stage.id.desc()).limit(1)).first()
    proof = DailyPipelineStageService.validated_stage_completion_scope_proof(
        stage, row.proof if row and row.status == 'completed' else None)
    if not proof:
        raise ValueError('Missing or invalid latest completion evidence')
    return proof


def _metrics(row, role, day):
    """Only a single-symbol dispatch can be attributed to one stored baseline."""
    result = dict.fromkeys(('elapsed_ms', 'input_tokens', 'output_tokens', 'total_tokens'))
    meta = row.meta
    if (not isinstance(meta, dict) or meta.get('batch_symbols') != [row.symbol]
            or meta.get('request_run_id') != row.run_id or meta.get('role') != role
            or meta.get('market_date') != day.isoformat()):
        return result
    raw = meta.get('raw_response')
    usage = raw.get('usage') if isinstance(raw, dict) else None
    if isinstance(usage, dict):
        for key in ('input_tokens', 'output_tokens', 'total_tokens'):
            value = usage.get(key)
            if type(value) is int and value >= 0:
                result[key] = value
    try:
        start = datetime.fromisoformat(meta.get('started_at', ''))
        end = datetime.fromisoformat(meta.get('completed_at', ''))
        if start.tzinfo and end.tzinfo and end >= start:
            result['elapsed_ms'] = round((end - start).total_seconds() * 1000)
    except (TypeError, ValueError):
        pass
    return result


def _reuse_evidence(db, day, role, symbols, proof, cutoff):
    """Bind prior children only through the published retry parent's exact role scope."""
    parent = db.scalar(select(Run).where(Run.run_id == proof['source_run_id'], Run.market_date == day,
                                         Run.status == 'completed', Run.completed_at.is_not(None)))
    if parent is None:
        return {}
    request = parent.request_payload or {}
    scopes = proof.get('role_symbol_scopes') or {r: proof['admitted_symbols'] for r in proof['roles']}
    ranked = request.get('role_symbol_scopes')
    # The parent preserves dispatch rank. The proof sorts each role's symbols.
    if not isinstance(ranked, dict) or ranked.keys() != scopes.keys():
        return {}
    for name, values in ranked.items():
        if (not isinstance(values, list) or not all(isinstance(s, str) for s in values)
                or sorted(values) != scopes[name]):
            return {}
    if (request.get('mode') != DAILY_RETRY_CYCLE_MODE or request.get('market_date') != day.isoformat()
            or sorted(request.get('roles') or []) != sorted(proof['roles'])
            or parent.symbols_total != sum(map(len, scopes.values()))
            or request.get('source_summary_run_id') != proof.get('source_summary_run_id')):
        return {}
    return _authoritative_summary_reuse_evidence(
        run=parent, market_date=day, roles=[role], symbols=symbols, knowledge_cutoff_at=cutoff,
        fs_div=request.get('fs_div') or 'CFS')


def _matches_reuse(row, evidence, summary):
    if not evidence or evidence['feedback_id'] != row.feedback_id or evidence['feedback_run_id'] != row.run_id:
        return False
    try:
        if datetime.fromisoformat(evidence['feedback_received_at']) != row.received_at:
            return False
        if not summary:
            observed = evidence.get('decision_snapshot_observed_at')
            if (evidence.get('decision_snapshot_id') not in (None, row.id)
                    or evidence.get('decision_snapshot_fingerprint') not in (None, row.content_fingerprint)
                    or observed is not None and datetime.fromisoformat(observed) != row.feedback_received_at):
                return False
    except (TypeError, ValueError):
        return False
    return True


def _rows(db, role, day):
    proof = _proof(db, day, 'agent_feedback_summaries')
    summary = role in SUMMARIZER_AGENT_NAMES
    model: type[Feedback | Decision]
    if summary:
        symbols = proof['role_symbol_scopes'][role]
        model, run_id = Feedback, Feedback.run_id
        context, baseline, meta = Feedback.context_payload, Feedback.feedback_payload, Feedback.summary_payload
    else:
        decisions = _proof(db, day, 'signal_decider')
        if (decisions['source_summary_run_id'] != proof['source_run_id']
                or decisions['knowledge_cutoff_at'] != proof['knowledge_cutoff_at']):
            raise ValueError('Decision and summary evidence disagree')
        proof = decisions
        symbols = proof['completed_symbols_by_role'][role]
        identities = {r['decision_snapshot_id']: (r['symbol'], r['decision_run_id'])
                      for r in proof['decision_identities'] if r['decision_agent_name'] == role}
        model, run_id = Decision, Decision.decision_run_id
        context, baseline = Decision.request_payload, Decision.response_payload
        meta = Decision.response_summary_payload
    cutoff = datetime.fromisoformat(proof['knowledge_cutoff_at'])
    query = (select(model.id, model.symbol, run_id.label('run_id'), context.label('context'),
                    baseline.label('baseline'), meta.label('meta'), Run.request_payload.label('request'),
                    Feedback.id.label('feedback_id'), Feedback.received_at)
             .select_from(model).join(Run, Run.run_id == run_id)
             .where(model.market_date == day, model.agent_name == role, model.symbol.in_(symbols),
                    Run.market_date == day, Run.status.in_(('completed', 'partial')), Run.completed_at.is_not(None),
                    Run.request_payload['knowledge_cutoff_at'].as_string() == proof['knowledge_cutoff_at']))
    if not summary:
        # Direct decisions are immutable. Only reuse requires the original mutable feedback receipt.
        query = (query.where(Decision.id.in_(identities))
                 .add_columns(Decision.content_fingerprint, Decision.feedback_received_at)
                 .outerjoin(Feedback, and_(Feedback.id == Decision.feedback_id, Feedback.market_date == day,
                                           Feedback.symbol == Decision.symbol, Feedback.agent_name == role,
                                           Feedback.run_id == Decision.decision_run_id)))
    rows = {}
    reused = None
    for row in db.execute(query.order_by(model.symbol)):
        if proof['source_run_id'] not in (row.run_id, row.request.get('parent_run_id')):
            if reused is None:
                reused = _reuse_evidence(db, day, role, symbols, proof, cutoff)
            if not _matches_reuse(row, reused.get((row.symbol, role)), summary):
                raise ValueError('Unproven cohort reuse')
        if (row.symbol in rows or (not summary and identities[row.id] != (row.symbol, row.run_id))
                or _request_payload_knowledge_cutoff_at(row.request) != cutoff
                or any(not isinstance(data, dict) or data.get('symbol') != row.symbol
                       or data.get('market_date') != day.isoformat()
                       for data in (row.context, row.baseline))
                or row.context.get('request_run_id') != row.run_id
                or row.context.get('role', role) != role or row.context.get('agent_name', role) != role
                or row.baseline.get('role') != role or row.baseline.get('response_contract_valid') is not True):
            raise ValueError('Invalid stored cohort row')
        original = {k: v for k, v in row.context.items()
                   if k not in ('reuse_metadata', 'signal_decider_trace', 'pre_decider_warning_resolution')}
        kind = 'feedback' if summary else 'decision'
        rows[row.symbol] = dict(source_id=f'{kind}:{row.id}:{row.run_id}', context=original,
                                baseline=row.baseline, baseline_metrics=_metrics(row, role, day))
    if not rows or rows.keys() != set(symbols):
        raise ValueError('Incomplete stored role cohort')
    return rows


def load_cohort(role: str, market_date: date) -> dict[str, dict]:
    """Fail closed if the daily stage changes, is unfinished or lacks an exact stored input."""
    if role not in DEFAULT_AGENT_NAMES or type(market_date) is not date:
        raise ValueError('Invalid KRX role or date')
    runs = _pipeline(market_date)
    if (not runs or runs[0]['status'] not in ('completed', 'partial')
            or any(r['completed_at'] is None for r in runs)):
        raise ValueError('Daily pipeline missing or unfinished')
    with session_scope(statement_timeout_ms=15000, lock_timeout_ms=1000) as db:
        db.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY'))
        rows = _rows(db, role, market_date)
    if _pipeline(market_date) != runs:
        raise ValueError('Daily pipeline changed during read')
    return rows
