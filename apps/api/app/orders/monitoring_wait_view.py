"""Persist passive dashboard rows separately from live membership and quotes."""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
import hashlib
from typing import Any

from sqlalchemy import Text, cast, func, select
from sqlalchemy.dialects.postgresql import aggregate_order_by, insert

from app.agent_context.wait_price_observations import wait_price_observations
from app.db import session_scope
from app.db_models import (
    AgentContextFeedback, AgentContextFeedbackFailure, AgentContextFeedbackRun,
    DailyPipelineRun, DailyPriceBar, MonitoringWaitView, SignalDeciderActualExecutionOutcome,
    SignalDeciderDecisionSnapshot, SignalDeciderPolicyVersion,
)

DISPLAY_FIELDS = (
    'decision_snapshot_id', 'decision_agent_name', 'symbol', 'observed_at', 'trigger_price',
)


def source_revisions(day: date, source: date) -> tuple[str, str | None]:
    """Check source and stored versions in a single PostgreSQL statement and MVCC snapshot."""
    def digest(model, condition, *columns):
        # Aggregate in the database. No payloads, per-symbol requests or per-row transfers.
        fields = func.json_build_array(model.id, *columns)
        ordered = func.json_agg(aggregate_order_by(fields, model.id))
        return select(func.md5(cast(ordered, Text))).where(condition).scalar_subquery()

    outcome = SignalDeciderActualExecutionOutcome
    snapshot = SignalDeciderDecisionSnapshot
    policy = SignalDeciderPolicyVersion
    bar = DailyPriceBar
    checks = [
        digest(model, model.market_date == source, model.updated_at)
        for model in (AgentContextFeedback, AgentContextFeedbackFailure,
                      AgentContextFeedbackRun, DailyPipelineRun)
    ]
    checks.extend([
        digest(snapshot, snapshot.market_date == source, snapshot.updated_at,
               snapshot.content_fingerprint, snapshot.decision_run_id),
        digest(bar, bar.trade_date == source, bar.captured_at, bar.eod_run_id, bar.close_price),
        digest(policy, policy.status == 'active', policy.updated_at),
        # A readback may update timestamps without changing any executed quantity.
        digest(outcome, outcome.target_trade_date == day, outcome.decision_snapshot_id,
               outcome.lifecycle_status, outcome.entry_filled_quantity,
               outcome.exit_filled_quantity, outcome.open_quantity),
    ])
    stored = select(MonitoringWaitView.revision).where(MonitoringWaitView.market_date == day)
    with session_scope() as db:
        row = db.execute(select(*checks, stored.scalar_subquery())).one()
    recovery = wait_price_observations.recovery_watches(day)
    evidence = repr((day, source, row[:-1], recovery)).encode()
    return hashlib.sha256(evidence).hexdigest(), row[-1]


def read_view(day: date) -> MonitoringWaitView | None:
    with session_scope() as db:
        record = db.get(MonitoringWaitView, day)
        if record is not None:
            db.expunge(record)
        return record


def display_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    result = [{field: row.get(field) for field in DISPLAY_FIELDS} for row in rows]
    for row in result:
        price = row['trigger_price']
        if price is not None:
            row['trigger_price'] = format(Decimal(str(price)).normalize(), 'f')
    return sorted(result, key=lambda row: (row['decision_snapshot_id'], row['symbol']))


def publish_view(
    day: date, source: date, revision: str, rows: list[dict[str, Any]], started: datetime,
) -> bool:
    # Never persist sizing evidence, broker facts, prompts, raw decisions or account data.
    observations = display_rows(rows)
    values = dict(source_market_date=source, revision=revision, observations=observations, built_at=started)
    with session_scope() as db:
        result = db.scalar(
            insert(MonitoringWaitView).values(market_date=day, **values)
            .on_conflict_do_update(
                index_elements=[MonitoringWaitView.market_date],
                set_=values,
                where=MonitoringWaitView.built_at <= started,
            ).returning(MonitoringWaitView.market_date)
        )
    return result is not None
