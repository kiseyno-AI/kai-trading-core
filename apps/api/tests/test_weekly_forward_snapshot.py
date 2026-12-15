from datetime import date, datetime, timezone

import pytest
from sqlalchemy.orm import sessionmaker

from app import db
from app.db_models import SignalDeciderDecisionSnapshot as Decision, SignalDeciderExecutionPlanItem as Plan
from app.internal.weekly_forward_snapshot import capture_plans


DAY = date(2026, 12, 7)
SOURCE = date(2026, 12, 4)


@pytest.fixture
def insert_plan(monkeypatch):
    # Exercise the real READ ONLY query against per-connection copies without touching shared data.
    with db.isolated_engine.connect() as connection:
        for table in (Decision.__tablename__, Plan.__tablename__):
            connection.exec_driver_sql(f'CREATE TEMP TABLE {table} AS SELECT * FROM {table} WITH NO DATA')
        monkeypatch.setattr(db, 'SessionLocal', sessionmaker(bind=connection))

        def insert(key, *, role='signal-decider', market='KOSPI', action='wait', tactical='wait',
                   duplicate=False, **overrides):
            if not duplicate:
                connection.execute(Decision.__table__.insert().values(
                    id=key, symbol='005930', agent_name=role, agent_version='2.3', market_date=SOURCE,
                    decision_action='wait', next_day_open_action=action, content_fingerprint='a' * 64,
                    created_at=datetime(2026, 12, 6, 21, tzinfo=timezone.utc),
                    feedback_received_at=datetime(2026, 12, 6, 22, tzinfo=timezone.utc),
                    request_payload={'symbol_day_context': {'company': {'market': market}}},
                    response_payload={'wait_reason': {'code': 'extended_entry_price'}, 'tactical_action': tactical},
                ))
            values = dict(
                id=key + (100 if duplicate else 0), decision_snapshot_id=key, decision_agent_name=role,
                target_trade_date=DAY, source_market_date=SOURCE, symbol='005930', account_reference='private',
                planned_quantity=25, eligibility_status='monitor_candidate', execution_status='awaiting_trigger',
                updated_at=datetime(2026, 12, 6, 23, tzinfo=timezone.utc),
                validation_payload={'blocking_reasons': [], 'entry_selection': {'policy_version': 'policy_v1', 'policy_fingerprint': 'b'*64}},
            )
            connection.execute(Plan.__table__.insert().values(**{**values, **overrides}))
            connection.commit()

        yield insert


def test_freezes_only_preopen_plan_evidence_without_account_or_sizing(insert_plan):
    insert_plan(91)
    assert capture_plans(day=DAY) == [{
        'decision_snapshot_id': '91', 'decision_agent_name': 'signal-decider', 'symbol': '005930',
        'market_date': '2026-12-07', 'source_market_date': '2026-12-04', 'decision_fingerprint': 'a' * 64,
        'agent_version': '2.3', 'policy': 'policy_v1', 'policy_fingerprint': 'b'*64, 'wait_reason': 'extended_entry_price',
        'eligibility': 'monitor_candidate', 'blocking_codes': [], 'execution': 'awaiting_trigger',
        'as_of': '2026-12-07T08:00:00+09:00', 'observed_at': '2026-12-07T07:00:00+09:00',
    }]


def test_wait_watch_scope_excludes_conflicting_accounts_and_preserves_independent_roles(insert_plan):
    insert_plan(12, role='short-term-decider', tactical='watch_for_trigger')
    insert_plan(10, eligibility_status='blocked', validation_payload={
        'blocking_reasons': [{'code': 'entry_pattern_not_matched', 'message': 'private'}],
    })
    insert_plan(11)
    insert_plan(11, duplicate=True, account_reference='second')
    insert_plan(13, role='short-term-decider', tactical='avoid_chase')
    insert_plan(14, market='NASDAQ')
    insert_plan(15, action='reject')
    insert_plan(16, target_trade_date=date(2026, 12, 8))
    insert_plan(17, planned_side='sell')
    insert_plan(18, source_market_date=date(2026, 12, 3))
    insert_plan(19, broker_name='other')
    plans = capture_plans(day=DAY)
    assert plans[1]['ambiguous_plan_count'] == 2 and plans[1]['decision_snapshot_id'] == '11'
    assert 'eligibility' not in plans[1]
    assert [(row['decision_snapshot_id'], row['decision_agent_name']) for row in plans if 'eligibility' in row] == [
        ('10', 'signal-decider'), ('12', 'short-term-decider'),
    ]
    assert plans[0]['eligibility'] == 'blocked'
    assert plans[0]['blocking_codes'] == ['entry_pattern_not_matched']
