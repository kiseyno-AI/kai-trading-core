from datetime import date, datetime, timedelta
import fcntl
import json

from app.analytics.monitor_learning import analyze_week


WEEK = date(2026, 11, 23)


def paper(key=1, role='signal-decider', **updates):
    return {
        'decision_snapshot_id': key, 'decision_agent_name': role,
        'symbol': '005930', 'market_date': WEEK.isoformat(),
        'confidence_score_10': '5.5', 'coverage': 'complete',
        'coverage_reasons': [], 'status': 'target_exited',
        'entry': {'price': '100', 'price_as_of': '2026-11-23T09:01:00+09:00'},
        'exit': {'price_as_of': '2026-11-23T10:00:00+09:00'},
        'filled_quantity': '10', 'realized_gross_pnl_krw': '100',
        'realized_net_pnl_krw': '94.75',
        'quantity_basis': {'accounts': [{'account_reference': 'private-test-account'}]},
        **updates,
    }


def session(rows, day=WEEK):
    return {
        'market_date': day.isoformat(),
        'observations': [
            {k: row[k] for k in ('decision_snapshot_id', 'decision_agent_name', 'symbol', 'confidence_score_10')}
            for row in rows if row['market_date'] == day.isoformat()
        ],
        'paper_trades': rows,
    }


def test_week_keeps_roles_separate_and_uses_frozen_cost_adjusted_capital_weights():
    signal = paper()
    short = paper(2, 'short-term-decider', realized_gross_pnl_krw='-30',
                  realized_net_pnl_krw='-31.41', status='stop_exited')
    report = analyze_week(week_start=WEEK, sessions=[session([signal, short])])

    assert report['roles']['signal-decider']['new_cohort']['closed_net_return_pct'] == 9.475
    assert report['roles']['short-term-decider']['new_cohort']['closed_net_return_pct'] == -3.141
    assert report['roles']['signal-decider']['registrations'] == 1
    assert report['status'] == 'completed'
    public = json.dumps(report)
    assert 'private-test-account' not in public
    assert 'quantity_basis' not in public
    assert 'filled_quantity' not in public


def test_carry_exits_are_deduplicated_and_open_path_gaps_are_not_zero_returns():
    current = paper()
    carry = paper(3, market_date='2026-11-20', filled_quantity='20',
                  realized_net_pnl_krw='-100', status='stop_exited',
                  exit={'price_as_of': '2026-11-24T10:00:00+09:00'})
    unknown = paper(2, 'short-term-decider', status='open', exit=None,
                    coverage='incomplete', coverage_reasons=['restart_path_gap'],
                    realized_net_pnl_krw=None)
    report = analyze_week(week_start=WEEK, sessions=[
        session([current, unknown]),
        session([current, carry, unknown], date(2026, 11, 24)),
    ])

    signal = report['roles']['signal-decider']
    assert signal['new_cohort']['closed_count'] == 1
    assert signal['exits_during_week']['closed_count'] == 2
    assert signal['exits_during_week']['closed_net_return_pct'] == -0.175
    short = report['roles']['short-term-decider']
    assert short['new_cohort']['closed_net_return_pct'] is None
    assert short['new_cohort']['unresolved_entered_count'] == 1
    assert short['coverage']['path_gap_count'] == 1


def test_saved_week_is_restart_safe_read_only_and_not_visible_before_publication(tmp_path):
    from app.agent_context.wait_paper_ledger import WaitPaperLedger
    from app.agent_context.wait_price_observations import WaitPriceObservations
    from app.analytics.monitor_learning import build_weekly_report, get_learning_context, list_reports
    from app.market.clock import KST
    from app.side_agents.store import SideAgentStore

    store = SideAgentStore(tmp_path / 'reviews')
    ledger = WaitPaperLedger(tmp_path / 'ledger')
    observations = WaitPriceObservations(tmp_path / 'observations', paper_ledger=ledger)
    published = datetime(2026, 11, 28, 10, tzinfo=KST)
    report = build_weekly_report(week_start=WEEK, now=published, observations=observations,
                                 ledger=ledger, store=store)
    before = {path: path.stat().st_mtime_ns for path in tmp_path.rglob('*') if path.is_file()}

    assert report['status'] == 'completed_no_observations'
    assert list_reports(store=SideAgentStore(store.root))['reports'] == [report]
    assert get_learning_context(role='signal-decider', as_of=published-timedelta(seconds=1), store=store) is None
    assert get_learning_context(role='signal-decider', as_of=published+timedelta(seconds=1), store=store)['authority'] == 'advisory_only'
    assert before == {path: path.stat().st_mtime_ns for path in tmp_path.rglob('*') if path.is_file()}


def test_shadow_score_comparison_exposes_censoring_and_never_promotes_a_live_cutoff():
    winner = paper(confidence_score_10='5.5')
    unknown = paper(2, confidence_score_10='5.8', status='open', exit=None,
                    coverage='incomplete', realized_net_pnl_krw=None)
    report = analyze_week(week_start=WEEK, sessions=[session([winner, unknown])])
    role = report['roles']['signal-decider']

    assert role['score_buckets'][0]['closed_net_return_pct'] == 9.475
    comparison = role['shadow_comparison']
    assert comparison['baseline_min_score'] == 6.0
    assert comparison['challenger_min_score'] == 5.5
    assert comparison['additional_decision_count'] == 2
    assert comparison['unresolved_additional_count'] == 1
    assert comparison['verdict'] == 'insufficient_evidence'
    assert comparison['promotion_allowed'] is False
    rules = {item['rule'] for item in role['recommendations']}
    assert 'repair_observation_coverage' in rules
    assert 'validate_role_score_calibration' in rules


def test_closed_losers_do_not_tighten_the_policy_while_other_outcomes_are_censored():
    loser = paper(status='stop_exited', realized_net_pnl_krw='-100')
    unresolved = paper(2, status='open', exit=None, realized_net_pnl_krw=None)
    report = analyze_week(week_start=WEEK, sessions=[session([loser, unresolved])])

    signal = report['roles']['signal-decider']
    assert signal['new_cohort']['closed_net_return_pct'] == -10
    assert 'review_entry_quality_after_costs' not in {item['rule'] for item in signal['recommendations']}
    assert signal['shadow_comparison']['promotion_allowed'] is False


def test_watched_carry_is_known_evidence_but_not_a_new_entry_cutoff_experiment():
    carry = paper(market_date='2026-11-20')
    data = session([carry])
    data['observations'] = [{k: carry[k] for k in (
        'decision_snapshot_id', 'decision_agent_name', 'symbol', 'confidence_score_10',
    )}]
    report = analyze_week(week_start=WEEK, sessions=[data])
    signal = report['roles']['signal-decider']

    assert signal['carry_exits']['closed_count'] == 1
    assert signal['coverage']['missing_ledger_count'] == 0
    assert signal['score_buckets'][0]['missing_ledger_count'] == 0
    assert signal['shadow_comparison']['additional_decision_count'] == 0


def test_zero_is_a_supported_configured_confidence_floor():
    report = analyze_week(week_start=WEEK, sessions=[session([paper(confidence_score_10='0')])],
                          baseline_min_score=0)
    signal = report['roles']['signal-decider']

    assert signal['unknown_score_count'] == 0
    assert signal['score_buckets'][0]['score_floor'] == 0
    assert signal['shadow_comparison']['baseline_decision_count'] == 1
    assert signal['shadow_comparison']['additional_decision_count'] == 0


def sources(tmp_path):
    from app.agent_context.wait_paper_ledger import WaitPaperLedger
    from app.agent_context.wait_price_observations import WaitPriceObservations

    ledger = WaitPaperLedger(tmp_path / 'paper')
    return {'ledger': ledger, 'observations': WaitPriceObservations(tmp_path / 'prices', paper_ledger=ledger)}


def test_weekday_catchup_and_restart_keep_the_completed_week_identity(tmp_path):
    from app.analytics.monitor_learning import run_due
    from app.market.clock import KST
    from app.side_agents.store import SideAgentStore

    store = SideAgentStore(tmp_path / 'reviews')
    data = sources(tmp_path)
    saturday = datetime(2026, 11, 28, 9, tzinfo=KST)
    before = run_due(now=saturday-timedelta(seconds=1), store=store, **data)
    ready = run_due(now=saturday, store=store, **data)
    tuesday = run_due(now=saturday+timedelta(days=3), store=SideAgentStore(store.root), **data)

    assert before['week_start'] == '2026-11-16'
    assert ready == {'status': 'completed_no_observations', 'week_start': '2026-11-23'}
    assert tuesday == {'status': 'already_completed', 'week_start': '2026-11-23'}


def test_week_lock_and_storage_failure_do_not_mark_the_week_complete(tmp_path):
    from app.analytics.monitor_learning import CATEGORY, run_due
    from app.market.clock import KST
    from app.side_agents.store import SideAgentStore

    now = datetime(2026, 11, 28, 9, tzinfo=KST)
    root = tmp_path / 'reviews'
    root.write_text('not a directory')
    store = SideAgentStore(root)
    data = sources(tmp_path)
    assert run_due(now=now, store=store, **data)['status'] == 'failed'
    root.unlink()
    lock = root / CATEGORY / '.locks' / WEEK.isoformat()
    lock.parent.mkdir(parents=True)
    with lock.open('a') as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        assert run_due(now=now, store=store, **data)['status'] == 'already_running'
        assert not store.result_path(CATEGORY, WEEK.isoformat()).exists()
    assert run_due(now=now, store=store, **data)['status'] == 'completed_no_observations'


def test_holiday_records_are_excluded_and_late_arriving_exits_do_not_leak(tmp_path):
    from decimal import Decimal
    from app.agent_context.wait_price_observations import WaitPriceWatch
    from app.analytics.monitor_learning import build_weekly_report
    from app.market.clock import KST
    from app.side_agents.store import SideAgentStore

    data = sources(tmp_path)
    day = date(2026, 11, 23)
    opening = datetime(2026, 11, 23, 9, tzinfo=KST)
    watch = WaitPriceWatch(1, 'signal-decider', '005930', '2026-11-20',
                           opening.isoformat(), '100', 'at_or_below', '103', '110', '90',
                           '10', 'core_plan', '50', confidence_score_10='5.5')
    data['observations'].configure(day, [watch], now=opening)
    data['ledger'].observe_trade('005930', Decimal('100'), price_as_of=opening+timedelta(minutes=1),
                                received_at=opening+timedelta(minutes=1))
    close = datetime(2026, 11, 27, 15, 30, tzinfo=KST)
    data['ledger'].observe_trade('005930', Decimal('110'), price_as_of=close,
                                received_at=close+timedelta(seconds=1))
    result = build_weekly_report(week_start=WEEK, now=close+timedelta(days=1),
                                 store=SideAgentStore(tmp_path/'reviews'), **data)
    assert result['roles']['signal-decider']['new_cohort']['closed_count'] == 0
    assert result['roles']['signal-decider']['new_cohort']['unresolved_entered_count'] == 1
    # Hangul Day is a non-session: even malformed records there must not be read.
    holiday = data['observations'].root / '2026-10-09'
    holiday.mkdir(parents=True)
    (holiday/'1.watch.json').write_text('{')
    report = build_weekly_report(week_start=date(2026, 10, 5), now=close+timedelta(days=1),
                                 store=SideAgentStore(tmp_path/'old-reviews'), **data)
    assert report['status'] == 'completed_no_observations'


def test_more_recent_archive_weeks_cannot_change_a_historical_learning_context(tmp_path):
    from app.analytics.monitor_learning import build_weekly_report, get_learning_context
    from app.market.clock import KST
    from app.side_agents.store import SideAgentStore

    first = date(2026, 8, 3)
    store = SideAgentStore(tmp_path / 'reviews')
    data = sources(tmp_path)
    build_weekly_report(week_start=first, now=datetime(2026, 8, 8, 10, tzinfo=KST), store=store, **data)
    as_of = datetime(2026, 8, 9, 9, tzinfo=KST)
    original = get_learning_context(role='signal-decider', as_of=as_of, store=store)
    for offset in range(1, 14):
        week = first+timedelta(weeks=offset)
        published = datetime.combine(week+timedelta(days=5), datetime.min.time(), KST)+timedelta(hours=10)
        build_weekly_report(week_start=week, now=published, store=store, **data)

    assert get_learning_context(role='signal-decider', as_of=as_of, store=store) == original


def test_rebuilding_a_completed_week_keeps_its_original_publication_and_hash(tmp_path):
    from app.analytics.monitor_learning import build_weekly_report
    from app.market.clock import KST
    from app.side_agents.store import SideAgentStore

    now = datetime(2026, 11, 28, 10, tzinfo=KST)
    store = SideAgentStore(tmp_path / 'reviews')
    data = sources(tmp_path)
    original = build_weekly_report(week_start=WEEK, now=now, store=store, **data)
    assert build_weekly_report(week_start=WEEK, now=now+timedelta(days=2), store=store, **data) == original
