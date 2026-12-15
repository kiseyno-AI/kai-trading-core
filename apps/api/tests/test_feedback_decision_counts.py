from contextlib import nullcontext
from datetime import date
from unittest.mock import patch

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.agent_context.signal_decider_loop_service import SignalDeciderLoopRepository


def test_counts_use_latest_feedback_and_legacy_symbol_without_reading_payloads():
    engine = create_engine('sqlite://')
    with engine.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE signal_decider_decision_snapshots '
                             '(id integer, feedback_id integer, market_date date, symbol text, '
                             'agent_name text, decision_action text, created_at timestamp)')
        rows = [
            (1, 4, '2026-12-01', 'A', 'signal-decider', 'buy'),
            (2, 4, '2026-12-01', 'A', 'signal-decider', 'reject'),
            (3, None, '2026-12-01', 'B', 'signal-decider', 'reject'),
            (4, None, '2026-12-01', 'B', 'signal-decider', 'wait'),
            (5, 8, '2026-11-30', 'A', 'signal-decider', 'buy'),
            (6, 9, '2026-12-02', 'A', 'signal-decider', 'buy'),
            (7, 10, '2026-12-01', 'B', 'short-term-decider', 'buy'),
        ]
        conn.exec_driver_sql("INSERT INTO signal_decider_decision_snapshots VALUES (?,?,?,?,?,?,'2026-12-01')", rows)
    with Session(engine) as session, patch('app.agent_context.signal_decider_loop_service.session_scope',
                                            return_value=nullcontext(session)):
        result = SignalDeciderLoopRepository().daily_decision_counts(date(2026, 12, 1))
    assert result == [
        {'market_date': '2026-11-30', 'decision_count': 1, 'decision_actions': {'buy': 1, 'wait': 0, 'reject': 0}},
        {'market_date': '2026-12-01', 'decision_count': 2, 'decision_actions': {'buy': 0, 'wait': 1, 'reject': 1}},
    ]
