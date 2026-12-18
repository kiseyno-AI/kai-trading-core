from contextlib import nullcontext
from datetime import date
from unittest.mock import patch

import pytest
from sqlalchemy import event
from sqlalchemy.orm import Session

from app.db import engine, session_timeout_budget
from app.db_models import DailyPipelineRun, EODCollectionRun
from app.repositories import eod_run_repository as repo

DAY = date(2099, 10, 21)


def _discover():
    return repo.load_oldest_outstanding_auto_eod_recovery_target(
        on_or_after=DAY, on_or_before=DAY,
    )


@pytest.mark.parametrize('budgeted', [False, True])
def test_discovery_leaves_no_idle_transaction_and_respects_set_local(budgeted):
    statuses = []

    def after_read(conn, cursor, statement, parameters, context, executemany):
        if 'FROM eod_collection_runs' in statement:
            statuses.append(conn.connection.driver_connection.info.transaction_status.name)

    event.listen(engine, 'after_cursor_execute', after_read)
    try:
        with session_timeout_budget(statement_timeout_ms=5000 if budgeted else None):
            _discover()
    finally:
        event.remove(engine, 'after_cursor_execute', after_read)

    assert statuses and set(statuses) == {'INTRANS' if budgeted else 'IDLE'}


def test_discovery_preserves_externally_bound_transaction():
    with engine.begin() as connection, Session(connection) as session:
        outer = connection.get_transaction()
        assert not session.in_transaction()
        with patch.object(repo, 'session_scope', return_value=nullcontext(session)):
            _discover()
        assert connection.get_transaction() is outer
        assert not connection.connection.driver_connection.autocommit


@pytest.mark.parametrize('conflicting', [False, True])
def test_discovery_counts_reused_ids_once_even_with_conflicting_lineage(conflicting):
    queries = []
    with Session(engine) as session:
        eod = EODCollectionRun(
            market='KRX', trade_date=DAY, source='pykrx', trigger='auto_close_scheduler',
            status='failed' if conflicting else 'completed',
            symbols_total=1, symbols_succeeded=1, symbols_failed=0,
            run_metadata={
                'mode': 'daily_auto', 'followup_recovery_required': True,
                'requested_symbols': ['000001'], 'collection_persisted_symbols_count': 1,
                'collection_expected_symbols_count': 1, 'collection_coverage_checked_at': 'ok',
                'collection_coverage_inconsistent': False,
            },
        )
        session.add(eod)
        session.flush()
        for attempt in range(6):
            # The old COUNT counted a conflicting reused ID against the retry cap,
            # even though it cannot be accepted as an exact recovery proof.
            session.add(DailyPipelineRun(
                market_date=DAY, status='failed',
                trigger='auto_eod_followup_resume' if attempt < 5 else 'manual',
                run_metadata={
                    'reused_eod_collection_run_id': eod.id + int(attempt == 4 and not conflicting),
                    'eod_collection_run_id': eod.id + int(attempt == 4 and conflicting),
                },
            ))
        session.flush()
        conn = session.connection()

        def record(conn, cursor, statement, parameters, context, executemany):
            queries.append(statement)

        event.listen(conn, 'before_cursor_execute', record)
        try:
            with patch.object(repo, 'session_scope', return_value=nullcontext(session)):
                target = _discover()
        finally:
            event.remove(conn, 'before_cursor_execute', record)
        assert target == (None if conflicting else repo.AutoEODRecoveryTarget(DAY.isoformat(), eod.id))
        assert session.in_transaction()
        assert not any('count(daily_pipeline_runs.id)' in sql for sql in queries)
        assert sum('requested_symbols' in sql for sql in queries) == int(conflicting)
