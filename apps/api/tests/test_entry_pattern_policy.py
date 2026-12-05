from copy import deepcopy
from datetime import date
from decimal import Decimal
import json

import pytest

from app.agent_context.entry_pattern_policy import build_entry_pattern_policy


MARKET_DATE = date(2026, 12, 4)


@pytest.mark.parametrize(
    ('close_price', 'signed_change', 'matched'),
    [(99, -1.0, True), (104, 4.0, True), (98, -2.0, False), (105, 5.0, False)],
)
def test_short_term_uses_signed_candle_and_inclusive_planning_bounds(close_price, signed_change, matched):
    policy = build_entry_pattern_policy(
        role='short-term-decider', market_date=MARKET_DATE,
        price_context={'trade_date': '2026-12-04', 'open_price': 100, 'close_price': close_price},
    )

    assert policy['status'] == 'available'
    assert policy['source_price_facts']['signed_intraday_change_pct'] == signed_change
    assert policy['source_condition'] == {'min_pct': -1.0, 'max_pct': 4.0, 'matched': matched}
    assert policy['price_condition'] == {
        'applies_to_entry_price_basis': 'trigger_limit',
        'kind': 'trigger_at_or_below_source_close',
        'reference_close_price': float(close_price),
    }


@pytest.mark.parametrize(('close_price', 'matched'), [(104, False), (105, True), (110, True), (95, False)])
def test_signal_uses_positive_source_candle_and_its_own_plan_geometry(close_price, matched):
    policy = build_entry_pattern_policy(
        role='signal-decider', market_date=MARKET_DATE,
        price_context={'trade_date': MARKET_DATE, 'open_price': '100', 'close_price': close_price},
    )

    assert policy['source_condition'] == {'min_pct': 5.0, 'max_pct': None, 'matched': matched}
    assert policy['price_condition'] == {
        'applies_to_entry_price_basis': 'trigger_limit',
        'kind': 'gross_reward_risk_at_least',
        'minimum': 2.0,
        'worst_entry_definition': {
            'at_or_above': 'chase_limit_price',
            'at_or_below': 'trigger_price',
        },
    }


@pytest.mark.parametrize('role', ['short-term-decider', 'signal-decider'])
@pytest.mark.parametrize('field', ['open_price', 'close_price'])
@pytest.mark.parametrize('invalid', [None, 0, -1, True, False, '', 'bad', float('nan'), float('inf'), '1e400'])
def test_invalid_source_prices_produce_neutral_unavailable_context(role, field, invalid):
    context = {'trade_date': MARKET_DATE.isoformat(), 'open_price': 100, 'close_price': 105}
    context[field] = invalid

    policy = build_entry_pattern_policy(role=role, market_date=MARKET_DATE, price_context=context)

    assert policy['status'] == 'unavailable'
    assert policy['unavailable_reason'] == 'invalid_source_prices'
    assert policy['source_condition']['matched'] is None
    assert policy['source_price_facts']['open_price'] is None
    assert policy['source_price_facts']['close_price'] is None
    assert policy['source_price_facts']['signed_intraday_change_pct'] is None
    assert policy['missing_context_policy'] == 'neutral_continue_existing_planning'
    assert policy['execution_authority'] is False
    json.dumps(policy, allow_nan=False)


@pytest.mark.parametrize('context', [None, {}, [], 'not a price context'])
def test_missing_price_context_is_optional_planning_absence(context):
    policy = build_entry_pattern_policy(
        role='short-term-decider', market_date=MARKET_DATE, price_context=context,
    )

    assert policy['status'] == 'unavailable'
    assert policy['unavailable_reason'] == 'missing_price_context'
    assert policy['source_condition']['matched'] is None
    assert policy['price_condition']['reference_close_price'] is None


@pytest.mark.parametrize('source_date', [None, '2026-12-03', '2026-12-05', 'bad', '2026-12-04T09:00:00+09:00'])
def test_source_prices_must_belong_to_the_exact_planning_market_date(source_date):
    policy = build_entry_pattern_policy(
        role='short-term-decider', market_date=MARKET_DATE,
        price_context={'trade_date': source_date, 'open_price': 100, 'close_price': 103},
    )

    assert policy['status'] == 'unavailable'
    assert policy['unavailable_reason'] == 'source_trade_date_mismatch'
    assert policy['source_condition']['matched'] is None
    assert policy['price_condition']['reference_close_price'] is None


@pytest.mark.parametrize('role', ['short-term-decider', 'signal-decider'])
def test_finite_prices_with_nonserializable_percentage_remain_optional_absence(role):
    policy = build_entry_pattern_policy(
        role=role, market_date=MARKET_DATE,
        price_context={'trade_date': MARKET_DATE, 'open_price': 1e-300, 'close_price': 1e300},
    )

    assert policy['status'] == 'unavailable'
    assert policy['source_condition']['matched'] is None
    json.dumps(policy, allow_nan=False)


@pytest.mark.parametrize('role', ['short-term-decider', 'signal-decider'])
def test_research_cannot_appear_before_its_effective_market_date(role):
    assert build_entry_pattern_policy(
        role=role, market_date=date(2026, 12, 3),
        price_context={'trade_date': '2026-12-03', 'open_price': 100, 'close_price': 105},
    ) is None


@pytest.mark.parametrize('role', ['technical-summarizer', 'unknown', ''])
def test_unrelated_agents_do_not_receive_decider_planning_rules(role):
    assert build_entry_pattern_policy(role=role, market_date=MARKET_DATE, price_context=None) is None


def test_rules_are_independent_frozen_planning_evidence_without_input_mutation():
    source = {'trade_date': MARKET_DATE.isoformat(), 'open_price': Decimal('100'), 'close_price': Decimal('104')}
    original = deepcopy(source)

    short = build_entry_pattern_policy(role='short-term-decider', market_date=MARKET_DATE, price_context=source)
    signal = build_entry_pattern_policy(role='signal-decider', market_date=MARKET_DATE, price_context=source)

    assert short['source_condition']['matched'] is True
    assert signal['source_condition']['matched'] is False
    assert source == original
    for role, policy in [('short-term-decider', short), ('signal-decider', signal)]:
        assert policy['role'] == role
        assert policy['schema_version'] == 'entry_pattern_policy_v1'
        assert policy['authority'] == 'advisory_only'
        assert policy['use'] == 'active_price_planning'
        assert policy['effective_market_date'] == '2026-12-04'
        assert policy['research_cutoff_date'] == '2026-12-04'
        assert policy['evidence'] == {'is_in_sample': True, 'calibrated_expected_return': False}
        assert policy['execution_authority'] is False
        json.dumps(policy, allow_nan=False)

    short['price_condition']['reference_close_price'] = 1
    assert build_entry_pattern_policy(
        role='short-term-decider', market_date=MARKET_DATE, price_context=source,
    )['price_condition']['reference_close_price'] == 104.0
