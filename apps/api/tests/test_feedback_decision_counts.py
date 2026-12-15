from contextlib import nullcontext
from datetime import date
from unittest.mock import patch

from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from app.agent_context.signal_decider_loop_service import SignalDeciderLoopRepository
from app.api.routes_agent_context import router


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
        rows.extend((i + 20, i + 20, f'2026-11-{i:02d}', 'X', 'signal-decider', 'wait') for i in range(1, 17))
        conn.exec_driver_sql("INSERT INTO signal_decider_decision_snapshots VALUES (?,?,?,?,?,?,'2026-12-01')", rows)
    with Session(engine) as session, patch('app.agent_context.signal_decider_loop_service.session_scope',
                                            return_value=nullcontext(session)):
        result = SignalDeciderLoopRepository().daily_decision_counts(date(2026, 12, 1))
    assert len(result) == 15
    assert result[0]['market_date'] == '2026-11-04'
    assert result[-2:] == [
        {'market_date': '2026-11-30', 'decision_count': 1, 'decision_actions': {'buy': 1, 'wait': 0, 'reject': 0}},
        {'market_date': '2026-12-01', 'decision_count': 2, 'decision_actions': {'buy': 0, 'wait': 1, 'reject': 1}},
    ]


def test_http_contract_requires_date_and_preserves_empty_history():
    app = FastAPI()
    app.include_router(router)
    with TestClient(app) as client, patch.object(SignalDeciderLoopRepository, 'daily_decision_counts', return_value=[]) as read:
        path = '/agent-context/feedback/decision-counts'
        assert client.get(path).status_code == 422
        assert client.get(path, params={'market_date': '2026-12-01'}).json() == {'items': []}
        read.assert_called_once_with(date(2026, 12, 1))
