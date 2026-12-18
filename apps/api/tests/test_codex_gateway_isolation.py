from unittest.mock import Mock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.agent_context import orchestrator, session_cleanup_service
from app.api import routes_agent_context as routes
from app.core.settings import settings


@pytest.fixture
def codex_client(monkeypatch):
    monkeypatch.setattr(settings, 'krx_daily_codex_enabled', True)
    app = FastAPI()
    app.include_router(routes.router)
    with TestClient(app) as client:
        yield client


@pytest.mark.parametrize('wait', [True, False])
def test_codex_rejects_subagent_experiment_before_lookup_or_dispatch(codex_client, monkeypatch, wait):
    forbidden = Mock(side_effect=AssertionError('unexpected legacy work'))
    monkeypatch.setattr(routes, 'split_requested_symbols_by_agent_feedback_eligibility', forbidden)
    monkeypatch.setattr(routes.agent_feedback_orchestrator, 'dispatch_for_symbols_via_subagents', forbidden)
    response = codex_client.post(
        '/agent-context/feedback/dispatch/subagent-experiment',
        json={'market_date': '2026-12-18', 'symbols': ['005930'], 'wait_for_completion': wait, 'force': True},
    )
    assert response.status_code == 409
    assert '/agent-context/feedback/dispatch/symbols' in response.json()['detail']
    forbidden.assert_not_called()


def test_codex_blocks_internal_subagent_dispatch_before_database_access(monkeypatch):
    monkeypatch.setattr(settings, 'krx_daily_codex_enabled', True)
    forbidden = Mock(side_effect=AssertionError('unexpected eligibility lookup'))
    monkeypatch.setattr(orchestrator, '_split_requested_symbols_by_agent_feedback_eligibility', forbidden)
    with pytest.raises(ValueError, match='OpenClaw'):
        routes.agent_feedback_orchestrator.dispatch_for_symbols_via_subagents(
            market_date='2026-12-18', symbols=['005930'], force=True,
        )
    forbidden.assert_not_called()


def test_codex_cleanup_skips_database_and_gateway_but_preserves_failure_history(codex_client, monkeypatch):
    cleanup = routes.agent_feedback_session_cleanup_service
    forbidden = Mock(side_effect=AssertionError('unexpected legacy cleanup'))
    monkeypatch.setattr(session_cleanup_service, 'session_scope', forbidden)
    monkeypatch.setattr(cleanup, 'delete_now', forbidden)
    response = codex_client.post('/agent-context/feedback/session-cleanup/run', json={'limit': 10})
    assert response.status_code == 200
    assert response.json() == {
        'ok': True,
        'status': 'skipped',
        'reason': 'codex_cli',
        'summary': {
            'selected': 0,
            'attempted': 0,
            'deleted': 0,
            'failed': 0,
            'deferred_for_budget': 0,
            'budget_exhausted': False,
            'selection_deferred_for_budget': False,
        },
        'items': [],
    }
    forbidden.assert_not_called()

    history = {'items': [{'id': 17}]}
    monkeypatch.setattr(cleanup, 'list_failures', Mock(return_value=history))
    assert codex_client.get('/agent-context/feedback/session-cleanup').json() == history
