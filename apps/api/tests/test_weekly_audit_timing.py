from app.analytics.weekly_opportunity_review import build_review
from tests.test_weekly_opportunity_review import DAY, WEEK, watch
from tests.test_weekly_portfolio_replay import closed


def audit(**overrides):
    return {**watch(), 'event_type': 'core_buy_authority_blocked', 'reason_code': None,
            'first_at': DAY+'T09:00:00+09:00', 'last_at': DAY+'T09:00:03+09:00',
            'count': 5, **overrides}


def report(audits, paper, observation=None):
    return build_review(
        week_start=WEEK, sessions=[dict(market_date=DAY, observations=[observation or watch()], paper_trades=paper)],
        execution=dict(orders=0, fills=0, by_decision={}, unattributed=False, sha256='a'*64),
        plans=[], audits=audits, starting_cash_krw=10000000,
    )


def test_repeated_group_crossing_entry_preserves_only_known_endpoints(tmp_path):
    row = closed(tmp_path, symbol='005930')
    later_watch = watch(ask_entry={'price_received_at': DAY+'T10:00:00+09:00'})
    result = report([audit()], [row], later_watch)
    role = result['roles']['signal-decider']
    assert role['exec_event_entry_timing']['core_buy_authority_blocked'] == {
        'before': 1, 'after': 1, 'unresolved': 3,
    }
    assert role['exec_event_counts']['core_buy_authority_blocked'] == 5
    assert result['promotion_allowed'] is False


def verified(event):
    from app.analytics.monitor_learning import _digest
    from app.internal.weekly_opportunity_review import verified_audits
    doc = dict(schema_version='weekly-monitor-audits-v1', runtime_mode='live', week_start=DAY, rows=[event])
    return verified_audits(dict(doc, content_sha256=_digest(doc)), WEEK)


def test_known_occurrences_include_tied_retries_without_implying_order(tmp_path):
    times = [DAY+'T00:00:0'+str(i)+'Z' for i in (0, 1, 1, 2, 3)]
    events = verified(audit(event_times=times))
    paper = [closed(tmp_path, symbol='005930')]
    result = report(events, paper)
    event, = result['cases'][0]['exec_events']
    assert event['entry_timing'] == {'before': 1, 'same_time': 2, 'after': 2}
    assert event['event_times'] == [DAY+'T09:00:0'+str(i)+'+09:00' for i in (0, 1, 1, 2, 3)]
    legacy = report(verified(audit()), paper)
    assert 'event_times' not in legacy['cases'][0]['exec_events'][0]
    for key in ('score_sensitivity', 'plan_sensitivity', 'end_of_day_diagnostic'):
        assert result[key] == legacy[key]


def test_reject_inconsistent_audit_times_even_with_valid_content_hash():
    import pytest
    a, b, c = [DAY+'T09:00:0'+str(i)+'+09:00' for i in (0, 1, 3)]
    for times in (None, 'abc', [a, c], [a, None, c], [b, b, c], [a, a, b],
                  [a, DAY+'T09:00:01', c], [a, DAY+'T10:00:00+09:00', c]):
        with pytest.raises(ValueError):
            verified(audit(count=3, event_times=times))
    with pytest.raises(ValueError):
        verified(audit(count=1))


def test_watch_alone_is_not_a_paper_entry_clock():
    result = report(verified(audit()), [], watch(ask_entry={'price_received_at': DAY+'T09:00:05+09:00'}))
    assert result['cases'][0]['exec_events'][0]['entry_timing'] == {'no_entry_ask': 5}


def test_endpoints_and_ties_preserve_totals_by_event_type(tmp_path):
    stamp = DAY+'T09:00:01+09:00'
    same = audit(first_at=stamp, last_at=stamp, count=2)
    before = audit(last_at=DAY+'T09:00:00+09:00', count=3, reason_code='market')
    after = audit(first_at=DAY+'T09:00:02+09:00', event_type='core_buy_authority_recovered', count=4)
    touching = audit(first_at=stamp, count=3, reason_code='other')
    result = report([same, before, after, touching], [closed(tmp_path, symbol='005930')])
    role = result['roles']['signal-decider']
    assert role['exec_event_entry_timing'] == {
        'core_buy_authority_blocked': {'same_time': 3, 'before': 3, 'after': 1, 'unresolved': 1},
        'core_buy_authority_recovered': {'after': 4},
    }
    assert role['exec_event_decisions']['core_buy_authority_blocked'] == 1
    assert result['roles']['short-term-decider']['exec_event_entry_timing'] == {}
