"""Read the current KRX WAIT plan gates for an offline pre-open trial capture."""

from collections import Counter
from datetime import date

from sqlalchemy import and_, func, select, text

from app.agent_context.model_identity import DECIDER_ROLES
from app.agent_context.wait_price_observations import watch_from_snapshot
from app.analytics.monitor_learning import _aware
from app.analytics.weekly_opportunity_review import _identity, _plan_snapshot


def capture_plans(*, day: date) -> list[dict]:
    """Project plan evidence only. The caller owns both capture-time checks and persistence."""
    from app.db import SessionLocal
    from app.db_models import SignalDeciderDecisionSnapshot as Decision, SignalDeciderExecutionPlanItem as Plan

    context = Decision.request_payload['symbol_day_context']
    response = Decision.response_payload
    query = select(
        Decision.id, Decision.agent_name, Decision.symbol, Decision.market_date, Decision.created_at,
        Decision.feedback_received_at, Decision.agent_version, Decision.content_fingerprint,
        Decision.next_day_open_action, Decision.decision_action,
        context['market'].as_string().label('symbol_day_market_claim'),
        context['company']['market'].as_string().label('company_market_claim'),
        func.coalesce(func.nullif(response['tactical_action'].as_string(), ''),
                      response['preferred_action'].as_string()).label('projected_tactical_action'),
        response['wait_reason']['code'].as_string().label('wait_reason'),
        Plan.updated_at, Plan.eligibility_status, Plan.execution_status,
        Plan.validation_payload['entry_selection'].label('entry_selection'),
        Plan.validation_payload['blocking_reasons'].label('blocking_reasons'),
    ).select_from(Plan).join(Decision, and_(
        Decision.id == Plan.decision_snapshot_id, Decision.market_date == Plan.source_market_date,
        Decision.agent_name == Plan.decision_agent_name, Decision.symbol == Plan.symbol,
    )).where(
        Plan.broker_name == 'kis', Plan.planned_side == 'buy', Plan.execution_window == 'next_open',
        Plan.target_trade_date == day, Decision.market_date < day, Decision.agent_name.in_(DECIDER_ROLES),
        func.lower(func.trim(func.coalesce(func.nullif(Decision.next_day_open_action, ''),
                                           Decision.decision_action))) == 'wait',
    ).order_by(Decision.id, Plan.id).limit(10001)
    with SessionLocal() as db:
        db.execute(text('SET TRANSACTION READ ONLY'))
        db.execute(text("SET LOCAL statement_timeout = '10s'"))
        db.execute(text("SET LOCAL lock_timeout = '1s'"))
        rows = db.execute(query).all()
    if len(rows) > 10000:
        raise ValueError('Plan evidence exceeds the bounded query')

    counts = Counter(row.id for row in rows)
    result = []
    marked: set[int] = set()
    for row in rows:
        watch = watch_from_snapshot(row, market_date=day)
        if watch is None:
            continue
        identity = dict(decision_snapshot_id=str(watch.decision_snapshot_id), decision_agent_name=watch.decision_agent_name,
                        symbol=watch.symbol, market_date=day.isoformat(), source_market_date=watch.source_market_date)
        _identity(identity)
        if counts[row.id] != 1:
            if row.id not in marked:
                result.append(dict(identity, observed_at=_aware(watch.observed_at).isoformat(),
                                   ambiguous_plan_count=counts[row.id]))
                marked.add(row.id)
            continue
        plan = _plan_snapshot([dict(row._mapping, source_market_date=watch.source_market_date)], identity)
        if plan is None:
            continue
        result.append({
            'policy_fingerprint': (row.entry_selection or {}).get('policy_fingerprint'),
            **identity, 'observed_at': _aware(watch.observed_at).isoformat(), 'agent_version': row.agent_version,
            **{k: plan[k] for k in ('decision_fingerprint', 'as_of', 'wait_reason', 'policy',
                                    'eligibility', 'execution', 'blocking_codes')},
        })
    return result
