from datetime import datetime, timezone

import pytest
from sqlalchemy.orm import sessionmaker

from app import db
from app.agent_cli.cohort import load_cohort
from app.agent_context.roles import DECISION_SUPPORT_AGENT_NAMES, DEFAULT_AGENT_NAMES, SUMMARIZER_AGENT_NAMES
from app.agent_context.run_modes import DAILY_RETRY_CYCLE_MODE
from app.db_models import (
    AgentContextFeedback as Feedback,
    AgentContextFeedbackRun as Run,
    DailyPipelineRun as Pipeline,
    DailyPipelineStageRun as Stage,
    SignalDeciderDecisionSnapshot as Decision,
)
from app.eod.daily_pipeline_stages import DailyPipelineStageService
from tests.test_daily_pipeline_stages import _completed_feedback_result, _terminal_decider_completion_proof

CUTOFF = datetime(2026, 12, 14, 12, tzinfo=timezone.utc)
DAY = CUTOFF.date()
SYMBOL = '000001'
TECH = 'technical-summarizer'


@pytest.fixture
def stored(monkeypatch):
    summary = DailyPipelineStageService._build_feedback_completion_scope_proof(
        _completed_feedback_result(symbols=[SYMBOL], cutoff_at=CUTOFF), invocation_symbols=None)
    decisions = _terminal_decider_completion_proof(symbols=[SYMBOL], cutoff_at=CUTOFF)
    with db.isolated_engine.connect() as connection:
        for model in (Pipeline, Stage, Run, Feedback, Decision):
            table = model.__tablename__
            connection.exec_driver_sql(f'CREATE TEMP TABLE {table} AS SELECT * FROM {table} WITH NO DATA')
        monkeypatch.setattr(db, 'SessionLocal', sessionmaker(bind=connection))

        def insert(model, **kwargs):
            connection.execute(model.__table__.insert().values(market_date=DAY, **kwargs))

        insert(Pipeline, id=1, status='partial', completed_at=CUTOFF)
        for stage, proof in [('agent_feedback_summaries', summary), ('signal_decider', decisions)]:
            insert(Stage, pipeline_run_id=1, stage_id=stage, status='completed',
                   details={'completion_scope_proof': proof})
        for i, role in enumerate(DEFAULT_AGENT_NAMES, 1):
            is_summary = role in SUMMARIZER_AGENT_NAMES
            if is_summary:
                run_id, row_id, parent = f'child-{role}', i, summary
            else:
                identity = next(r for r in decisions['decision_identities'] if r['decision_agent_name'] == role)
                run_id, row_id, parent = identity['decision_run_id'], identity['decision_snapshot_id'], decisions
            insert(Run, id=i, run_id=run_id, status='completed', completed_at=CUTOFF, request_payload=dict(
                parent_run_id=parent['source_run_id'], knowledge_cutoff_at=CUTOFF.isoformat()))
            keys = dict(role=role, market_date=DAY.isoformat(), symbol=SYMBOL)
            context = dict(**keys, request_run_id=run_id, signal_decider_trace={'answer': True})
            response = dict(**keys, response_contract_valid=True, answer='old')
            meta = dict(**keys, request_run_id=run_id, batch_symbols=[SYMBOL],
                        started_at=CUTOFF.isoformat(), completed_at=CUTOFF.replace(second=1).isoformat(),
                        raw_response={'usage': dict(input_tokens=20, output_tokens=30, total_tokens=50)})
            insert(Feedback, id=i, agent_name=role, symbol=SYMBOL, run_id=run_id, received_at=CUTOFF,
                   context_payload=context, feedback_payload=response, summary_payload=meta)
            if not is_summary:
                for snapshot_id in (row_id, row_id + 1000):
                    insert(Decision, id=snapshot_id, feedback_id=i, feedback_received_at=CUTOFF,
                           agent_name=role, symbol=SYMBOL, decision_run_id=run_id,
                           request_payload=context, response_payload={**response, 'snapshot': snapshot_id},
                           response_summary_payload=meta)
        connection.commit()
        yield connection


@pytest.mark.parametrize('role', DEFAULT_AGENT_NAMES)
def test_load_only_the_proven_role_and_snapshot(stored, role):
    rows = load_cohort(role, DAY)
    assert list(rows) == [SYMBOL]
    row = rows[SYMBOL]
    assert row['source_id']
    assert row['context']['role'] == role
    assert 'signal_decider_trace' not in row['context']
    assert 'answer' not in row['context']
    assert row['baseline']['answer'] == 'old'
    assert row['baseline'].get('snapshot', 0) < 1000
    assert row['baseline_metrics'] == dict(elapsed_ms=1000, input_tokens=20, output_tokens=30, total_tokens=50)


@pytest.mark.parametrize('mutation', [
    Pipeline.__table__.update().values(completed_at=None),
    Stage.__table__.update().values(details={'completion_scope_proof': {'proof_digest': 'invalid'}}),
    Run.__table__.update().values(request_payload=dict(parent_run_id='other', knowledge_cutoff_at=CUTOFF.isoformat())),
    Run.__table__.update().values(request_payload={'parent_run_id': 'summary-run', 'knowledge_cutoff_at': 'later'}),
    Feedback.__table__.update().values(context_payload={'symbol': '000002'}),
    Feedback.__table__.update().values(feedback_payload={}),
    Feedback.__table__.delete().where(Feedback.agent_name == TECH),
])
def test_no_partial_or_cross_run_fallback(stored, mutation):
    stored.execute(mutation)
    stored.commit()
    with pytest.raises(ValueError):
        load_cohort(TECH, DAY)


def test_new_failed_stage_supersedes_older_success(stored):
    stored.execute(Pipeline.__table__.insert().values(
        market_date=DAY, id=2, status='partial', completed_at=CUTOFF))
    stored.execute(Stage.__table__.insert().values(
        id=5, market_date=DAY, pipeline_run_id=2, stage_id='agent_feedback_summaries',
        status='failed', updated_at=CUTOFF))
    stored.commit()
    with pytest.raises(ValueError, match='completion evidence'):
        load_cohort(TECH, DAY)


def test_missing_exact_snapshot_does_not_use_newer_decision(stored):
    stored.execute(Decision.__table__.delete().where(Decision.id < 1000))
    stored.commit()
    with pytest.raises(ValueError):
        load_cohort('signal-decider', DAY)


def test_no_estimated_per_symbol_metrics_for_a_batch(stored):
    meta = dict(role=TECH, market_date=DAY.isoformat(), request_run_id=f'child-{TECH}',
                batch_symbols=[SYMBOL, '000002'], raw_response={'usage': {'input_tokens': 30}})
    stored.execute(Feedback.__table__.update().values(summary_payload=meta))
    stored.commit()
    assert all(value is None for value in load_cohort(TECH, DAY)[SYMBOL]['baseline_metrics'].values())


def test_changing_daily_pipeline_during_read_disqualifies_rows(stored, monkeypatch):
    from app.agent_cli import cohort

    runs = cohort._pipeline(DAY)
    versions = iter([runs, [{**runs[0], 'updated_at': 'changed'}]])
    monkeypatch.setattr(cohort, '_pipeline', lambda day: next(versions))
    with pytest.raises(ValueError, match='changed'):
        load_cohort(TECH, DAY)


def test_decision_must_reference_the_same_summary_proof(stored):
    unrelated = _terminal_decider_completion_proof(
        symbols=[SYMBOL], cutoff_at=CUTOFF, source_summary_run_id='different')
    stored.execute(Stage.__table__.update().where(Stage.stage_id == 'signal_decider')
                   .values(details={'completion_scope_proof': unrelated}))
    stored.commit()
    with pytest.raises(ValueError, match='disagree'):
        load_cohort('short-term-decider', DAY)


def test_payload_read_is_repeatable_and_read_only(stored, monkeypatch):
    from app.agent_cli import cohort
    from sqlalchemy import text

    rows = cohort._rows

    def check_transaction(session, role, day):
        assert session.scalar(text('SHOW transaction_read_only')) == 'on'
        assert session.scalar(text('SHOW transaction_isolation')) == 'repeatable read'
        assert session.scalar(text('SHOW statement_timeout')) != '0'
        return rows(session, role, day)

    monkeypatch.setattr(cohort, '_rows', check_transaction)
    assert SYMBOL in load_cohort(TECH, DAY)


def _prior_child(stored, role, *, symbols=(SYMBOL,), **changes):
    is_summary = role in SUMMARIZER_AGENT_NAMES
    roles = SUMMARIZER_AGENT_NAMES if is_summary else DECISION_SUPPORT_AGENT_NAMES
    parent_id = 'summary-run' if is_summary else 'signal-decider-completed'
    run_id = f'child-{role}' if is_summary else f'decision-run-{role}-{SYMBOL}'
    request = dict(mode=DAILY_RETRY_CYCLE_MODE, market_date=DAY.isoformat(), roles=list(roles),
                   role_symbol_scopes={name: list(symbols) for name in roles}, knowledge_cutoff_at=CUTOFF.isoformat(),
                   fs_div='CFS')
    if not is_summary:
        request['source_summary_run_id'] = 'summary-run'
    evidence = dict(schema_version='agent_feedback_reuse_evidence_v1',
                    feedback_id=DEFAULT_AGENT_NAMES.index(role) + 1, feedback_run_id=run_id,
                    feedback_received_at=CUTOFF.isoformat())
    evidence.update(changes)
    stored.execute(Run.__table__.insert().values(
        id=10, run_id=parent_id, market_date=DAY, status='completed', completed_at=CUTOFF,
        symbols_total=len(roles) * len(symbols), completed_count=len(roles) * len(symbols), failed_count=0,
        request_payload=request,
        summary_payload={'reused_symbols_by_role': {role: [SYMBOL]},
                         'reused_feedback_evidence_by_role': {role: {SYMBOL: evidence}}}))
    stored.execute(Run.__table__.update().where(Run.run_id == run_id).values(
        status='partial', request_payload=dict(
            parent_run_id='previous-parent', knowledge_cutoff_at=CUTOFF.isoformat())))
    stored.commit()
    return run_id


@pytest.mark.parametrize('role', [TECH, 'signal-decider'])
def test_recovered_stage_reads_only_its_proven_original_child(stored, role):
    original = load_cohort(role, DAY)
    _prior_child(stored, role)
    assert load_cohort(role, DAY) == original


@pytest.mark.parametrize('role', [TECH, 'signal-decider'])
@pytest.mark.parametrize('changes', [
    {'feedback_id': 900}, {'feedback_run_id': 'another-child'},
    {'feedback_received_at': CUTOFF.replace(second=1).isoformat()},
    {'schema_version': 'unknown'},
])
def test_reused_cohort_rejects_mismatched_feedback_receipts(stored, role, changes):
    _prior_child(stored, role, **changes)
    with pytest.raises(ValueError):
        load_cohort(role, DAY)


@pytest.mark.parametrize('role', [TECH, 'signal-decider'])
@pytest.mark.parametrize('changes', [
    {'status': 'running'}, {'completed_at': None}, {'market_date': DAY.replace(day=13)},
    {'request_payload': {'parent_run_id': 'previous-parent', 'knowledge_cutoff_at': 'wrong'}},
])
def test_reuse_cannot_override_original_child_validity(stored, role, changes):
    run_id = _prior_child(stored, role)
    stored.execute(Run.__table__.update().where(Run.run_id == run_id).values(**changes))
    stored.commit()
    with pytest.raises(ValueError):
        load_cohort(role, DAY)


def test_reused_snapshot_requires_matching_feedback_and_identity(stored):
    _prior_child(stored, 'signal-decider', decision_snapshot_id=1102)
    with pytest.raises(ValueError):
        load_cohort('signal-decider', DAY)


@pytest.mark.parametrize('role', [TECH, 'signal-decider'])
def test_receipt_for_another_role_does_not_authorize_reuse(stored, role):
    _prior_child(stored, role)
    parent = Run.__table__
    summary = stored.execute(parent.select().where(Run.id == 10)).one().summary_payload
    summary['reused_symbols_by_role'] = {'eod-summarizer': [SYMBOL]}
    stored.execute(parent.update().where(Run.id == 10).values(summary_payload=summary))
    stored.commit()
    with pytest.raises(ValueError, match='Unproven'):
        load_cohort(role, DAY)


@pytest.mark.parametrize('changes', [
    {'decision_snapshot_fingerprint': 'wrong'}, {'decision_snapshot_observed_at': CUTOFF.replace(hour=8).isoformat()},
])
def test_reused_decision_rejects_conflicting_optional_snapshot_evidence(stored, changes):
    _prior_child(stored, 'signal-decider', decision_snapshot_id=102, **changes)
    with pytest.raises(ValueError, match='Unproven'):
        load_cohort('signal-decider', DAY)


def test_reused_decision_rejects_replaced_feedback_receipt(stored):
    _prior_child(stored, 'signal-decider', decision_snapshot_id=102)
    stored.execute(Feedback.__table__.update().where(Feedback.agent_name == 'signal-decider')
                   .values(received_at=CUTOFF.replace(second=10)))
    stored.commit()
    with pytest.raises(ValueError, match='Unproven'):
        load_cohort('signal-decider', DAY)


@pytest.mark.parametrize('ranked_symbols', [[SYMBOL, '000002'], ['000002', SYMBOL]])
def test_one_reused_symbol_and_one_new_child_share_the_proven_role_scope(stored, ranked_symbols):
    symbols = [SYMBOL, '000002']
    proof = DailyPipelineStageService._build_feedback_completion_scope_proof(
        _completed_feedback_result(symbols=symbols, cutoff_at=CUTOFF), invocation_symbols=None)
    stored.execute(Stage.__table__.update().where(Stage.stage_id == 'agent_feedback_summaries')
                   .values(details={'completion_scope_proof': proof}))
    # A provider transition during recovery must preserve proven prior work.
    _prior_child(stored, TECH, symbols=ranked_symbols)
    stored.execute(Feedback.__table__.update().where(Feedback.agent_name == TECH)
                   .values(summary_payload={'model': 'openclaw/legacy'}))
    stored.execute(Run.__table__.insert().values(
        id=11, run_id='new', market_date=DAY, status='completed', completed_at=CUTOFF,
        request_payload={'parent_run_id': 'summary-run', 'knowledge_cutoff_at': CUTOFF.isoformat(),
                         'technical_backend': 'codex_cli'}))
    keys = dict(role=TECH, symbol='000002', market_date=DAY.isoformat())
    stored.execute(Feedback.__table__.insert().values(
        id=11, market_date=DAY, agent_name=TECH, symbol='000002', run_id='new',
        context_payload=dict(**keys, request_run_id='new'),
        summary_payload={'model': 'codex-cli/default',
                         'decision_provenance': {'runtime_contract': {'provider': 'codex_cli'}}},
        feedback_payload=dict(**keys, response_contract_valid=True)))
    stored.commit()
    rows = load_cohort(TECH, DAY)
    assert list(rows) == symbols
    assert rows[SYMBOL]['context']['request_run_id'] == f'child-{TECH}'
    assert rows['000002']['context']['request_run_id'] == 'new'


@pytest.mark.parametrize('changes', [
    {'roles': ['signal-decider']}, {'role_symbol_scopes': {'signal-decider': [SYMBOL]}},
    {'role_symbol_scopes': [SYMBOL]},
    *({'role_symbol_scopes': {'short-term-decider': [SYMBOL], 'signal-decider': invalid}}
      for invalid in (SYMBOL, [SYMBOL, None], [SYMBOL, SYMBOL], ['000002'])),
    {'source_summary_run_id': 'stale-summary'}, {'knowledge_cutoff_at': CUTOFF.replace(hour=1).isoformat()},
])
def test_reuse_requires_the_same_retry_parent_scope(stored, changes):
    _prior_child(stored, 'signal-decider')
    parent = Run.__table__
    request = stored.execute(parent.select().where(Run.id == 10)).one().request_payload
    stored.execute(parent.update().where(Run.id == 10).values(request_payload={**request, **changes}))
    stored.commit()
    with pytest.raises(ValueError, match='Unproven'):
        load_cohort('signal-decider', DAY)
