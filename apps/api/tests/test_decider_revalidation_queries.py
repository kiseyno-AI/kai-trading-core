"""Keep both live decision checks fresh without one query per symbol and role."""

from contextlib import nullcontext
from datetime import UTC, date, datetime, timedelta
from unittest.mock import patch

from sqlalchemy.orm import Session

from app.agent_context import orchestrator, reuse_service
from app.agent_context.roles import DECISION_SUPPORT_AGENT_NAMES
from app.db import engine
from app.db_models import AgentContextFeedback, AgentContextFeedbackFailure


def test_revalidation_batches_decider_receipts_without_reusing_a_prior_pass(monkeypatch):
    day = date(2026, 12, 17)
    previous = day - timedelta(days=1)
    symbols = [f'R{i:05}' for i in range(7)]
    roles = DECISION_SUPPORT_AGENT_NAMES
    planner = orchestrator.AgentFeedbackOrchestrator()
    monkeypatch.setattr(planner, '_build_decider_policy_context', lambda **kw: {})
    monkeypatch.setattr(orchestrator.runtime_feedback_state_store, 'get_run', lambda *a, **kw: None)
    monkeypatch.setattr(
        orchestrator.agent_context_read_service, 'get_symbol_day_context',
        lambda **kw: {'items': [{'symbol': s} for s in symbols]},
    )
    monkeypatch.setattr(
        orchestrator, '_split_requested_symbols_by_agent_feedback_eligibility_with_diagnostics',
        lambda **kw: (symbols, [], {}),
    )
    lookup = orchestrator.agent_context_reuse_service
    read = lookup.build_latest_decisions
    observed = []

    def capture(**kwargs):
        observed.append(read(**kwargs))
        return observed[-1]

    monkeypatch.setattr(lookup, 'build_latest_decisions', capture)
    with Session(engine) as db:
        monkeypatch.setattr(reuse_service, 'session_scope', lambda: nullcontext(db))
        for market_date, role in [(previous, roles[0]), (day, roles[1]), (day, 'technical-summarizer')]:
            db.add(AgentContextFeedback(
                market_date=market_date, symbol=symbols[0], agent_name=role,
                received_at=datetime.combine(market_date, datetime.min.time(), tzinfo=UTC),
                summary_payload={}, feedback_payload={},
            ))
        db.flush()
        for attempt in range(2):
            if attempt:
                db.add(AgentContextFeedbackFailure(
                    market_date=previous, symbol=symbols[-1], agent_name=roles[0],
                    failure_kind='timeout', summary_payload={},
                ))
                db.flush()
            expected = read(market_date=day, symbols=symbols, roles=roles)
            with patch.object(db, 'execute', wraps=db.execute) as execute:
                planner._revalidate_decider_dispatch_inputs(
                    market_date=day, request_run_id='revalidate',
                    source_items=[{'role': role, 'symbol': s} for s in symbols for role in roles],
                    source_context_scope_symbols=symbols, eligibility_scope_symbols=symbols,
                    fs_div='CFS', disclosures_limit=5, revalidate_market_context=False,
                )
            assert observed[attempt] == expected
            assert execute.call_count <= 8
        assert observed[0][symbols[-1]][roles[0]].reason == 'missing_feedback'
        assert observed[1][symbols[-1]][roles[0]].reason == 'latest_failure_pending_retry'
