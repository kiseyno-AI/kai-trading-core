from datetime import datetime, timezone

import pytest
from sqlalchemy.orm import sessionmaker

from app import db
from app.agent_cli.cohort import load_cohort
from app.agent_context.roles import DEFAULT_AGENT_NAMES, SUMMARIZER_AGENT_NAMES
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
            insert(Run, run_id=run_id, request_payload=dict(
                parent_run_id=parent['source_run_id'], knowledge_cutoff_at=CUTOFF.isoformat()))
            keys = dict(role=role, market_date=DAY.isoformat(), symbol=SYMBOL)
            context = dict(**keys, request_run_id=run_id, signal_decider_trace={'answer': True})
            response = dict(**keys, response_contract_valid=True, answer='old')
            meta = dict(**keys, request_run_id=run_id, batch_symbols=[SYMBOL],
                        started_at=CUTOFF.isoformat(), completed_at=CUTOFF.replace(second=1).isoformat(),
                        raw_response={'usage': dict(input_tokens=20, output_tokens=30, total_tokens=50)})
            if is_summary:
                insert(Feedback, id=row_id, agent_name=role, symbol=SYMBOL, run_id=run_id,
                       context_payload=context, feedback_payload=response, summary_payload=meta)
            else:
                for snapshot_id in (row_id, row_id + 1000):
                    insert(Decision, id=snapshot_id, agent_name=role, symbol=SYMBOL, decision_run_id=run_id,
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
