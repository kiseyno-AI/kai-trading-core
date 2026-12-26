from datetime import date
import json

import pytest

from app.analytics.weekly_opportunity_review import review_cases


WEEK = date(2026, 12, 7)
DAY = WEEK.isoformat()


def watch(key=1, role='signal-decider', **other):
    return dict(decision_snapshot_id=key, decision_agent_name=role, symbol='005930',
                market_date=DAY, source_market_date='2026-12-04',
                status='not_observed', confidence_score_10='5.2', **other)


def review(watches, ledger=(), *, execution=None, plans=(), audits=()):
    return review_cases(
        week_start=WEEK, sessions=[dict(market_date=DAY, observations=watches, paper_trades=ledger)],
        execution=execution or dict(orders=0, fills=0, by_decision={}, unattributed=False),
        plans=plans, audits=audits,
    )


def test_same_symbol_two_roles_trade_touch_and_ask_are_not_fills():
    first = watch()
    first['status'] = 'touched'
    second = watch(2, 'short-term-decider', ask_entry={'price_received_at': DAY+'T10:00:00+09:00'})
    actual = dict(orders=1, fills=1, unattributed=False, by_decision={
        '2': dict(symbol='005930', decision_agent_name='short-term-decider', orders=1,
                  buy_fills=1, sell_fills=0, closed_net_outcome=None, source_market_date='2026-12-04', target_market_date=DAY),
    })
    first_case, second_case = review([first, second], execution=actual)
    assert first_case['touch'] == 'trade_only'
    assert first_case['actual'] == 'no_fill'
    assert first_case['paper'] == 'missing'
    assert second_case['touch'] == 'ask_in_range'
    assert second_case['actual'] == 'buy_fill'
    assert second_case['closed_net_outcome'] is None
    assert 'quantity' not in json.dumps(first_case)


def plan(**changes):
    return {**watch(), 'market_date': DAY, 'updated_at': DAY+'T14:30:00+09:00',
            'eligibility_status': 'blocked', 'execution_status': 'planned',
            'entry_selection': {'entry_score_10': 4.7, 'status': 'matched', 'pattern_id': 'rounded_short_7'},
            'blocking_reasons': [{'code': 'confidence_below_threshold', 'message': 'private detail'}],
            **changes}


def test_statement_after_ask_is_not_proof_of_earlier_gate_and_audit_is_date_scoped():
    row = watch(ask_entry={'price_received_at': DAY+'T09:12:00+09:00'})
    audit = dict(decision_snapshot_id='1', symbol='005930', decision_agent_name='signal-decider',
                 market_date=DAY, event_type='core_buy_authority_blocked', reason_code='market', count=3,
                 first_at=DAY+'T09:13:00+09:00', last_at=DAY+'T09:14:00+09:00')
    case, = review([row], plans=[plan()], audits=[audit, dict(audit, decision_snapshot_id='2')])
    assert case['plan']['blocking_codes'] == ['confidence_below_threshold']
    assert case['plan']['known_by_ask'] is False
    assert case['confidence_score_10'] == 5.2
    assert case['plan']['entry_score_10'] == 4.7
    assert len(case['exec_events']) == 1
    assert case['exec_events'][0]['count'] == 3
    assert 'private detail' not in json.dumps(case)


def test_ambiguous_missing_or_later_plan_and_unattributed_fills_do_not_guess():
    for plans in ([plan(), plan()], [plan(source_market_date='2026-12-03')],
                  [plan(updated_at='2026-12-12T03:00:00+09:00')]):
        case, = review([watch()], plans=plans, execution=dict(
            orders=1, fills=1, by_decision={}, unattributed=True))
        assert case['plan'] is None
        assert case['actual'] == 'unknown'
    with pytest.raises(ValueError, match='identity'):
        review([watch()], execution=dict(orders=1, fills=1, unattributed=False,
            by_decision={'1': dict(symbol='000660', decision_agent_name='signal-decider')}))


def test_only_verified_closed_book_trips_show_potential_gain_or_loss(tmp_path):
    from tests.test_weekly_portfolio_replay import closed
    gain = closed(tmp_path, key=1, symbol='005930')
    loss = closed(tmp_path, key=2, symbol='005930', sell='90')
    gap = dict(loss, decision_snapshot_id=3, coverage='incomplete')
    trade = dict(gain, decision_snapshot_id=4, exit=dict(gain['exit'], kind='trade'))
    rows = [gain, loss, gap, trade]
    cases = review([watch(i) for i in range(1, 5)], rows)
    assert [c['paper'] for c in cases] == ['win', 'loss', 'incomplete_path', 'unverified_liquidity']
    assert [c['paper_return_pct'] for c in cases] == [9.475, -10.475, None, None]
    assert cases[0]['comparison'] == 'unbought_paper_win'
    assert cases[1]['comparison'] == 'unbought_paper_loss'
    assert cases[2]['comparison'] is None
    assert 'quantity' not in json.dumps(cases)


def test_carry_is_separate_and_repeated_days_do_not_duplicate_decision():
    from app.analytics.weekly_opportunity_review import review_cases
    carry = dict(watch(3), market_date='2026-12-04', status='open', entry={}, coverage='complete')
    sessions = [dict(market_date=DAY, observations=[watch()], paper_trades=[carry]),
                dict(market_date='2026-12-08', observations=[], paper_trades=[carry])]
    cases = review_cases(week_start=WEEK, sessions=sessions, plans=[], audits=[],
                         execution=dict(by_decision={}, unattributed=False))
    assert len(cases) == 2
    assert [(c['decision_snapshot_id'], c['cohort']) for c in cases] == [('1', 'new'), ('3', 'carry')]


def test_review_compares_single_strategy_gate_without_removing_other_controls(tmp_path):
    from app.analytics.weekly_opportunity_review import build_review
    from tests.test_weekly_portfolio_replay import closed
    rows = [closed(tmp_path, i, symbol='005930', start=4*i, end=4*i+1) for i in (1, 2)]
    report = build_review(
        week_start=WEEK, sessions=[dict(market_date=DAY, observations=[watch(), watch(2)], paper_trades=rows)],
        execution=dict(orders=0, fills=0, by_decision={}, unattributed=False, sha256='a'*64),
        plans=[plan(updated_at=DAY+'T08:30:00+09:00'),
               plan(updated_at=DAY+'T08:30:00+09:00', decision_snapshot_id=2, blocking_reasons=[
            {'code': 'confidence_below_threshold'}, {'code': 'exec_contract_quarantined'}])],
        audits=[], starting_cash_krw=2000,
    )
    assert report['promotion_allowed'] is False
    assert report['roles']['signal-decider']['paper'] == {'win': 2}
    assert report['roles']['signal-decider']['blocking_codes']['confidence_below_threshold'] == 2
    simulation = report['plan_sensitivity']
    assert simulation['monitor_candidates']['executed_count'] == 0
    assert simulation['signal-decider:score_only']['executed_count'] == 1
    assert simulation['signal-decider:score_only']['net_return_pct'] == 4.7375
    assert simulation['short-term-decider:score_only']['executed_count'] == 0
    assert 'quantity' not in json.dumps(report)


def test_weekly_audit_import_requires_matching_live_range_digest_and_aware_times():
    from app.analytics.monitor_learning import _digest
    from app.internal.weekly_opportunity_review import verified_audits
    event = dict(decision_snapshot_id='1', symbol='005930', decision_agent_name='signal-decider',
                 market_date=DAY, event_type='live_watch_buy_submission_veto', reason_code='low_trigger_turnover',
                 count=3, first_at=DAY+'T09:13:00+09:00', last_at=DAY+'T09:14:00+09:00')
    doc = dict(schema_version='weekly-monitor-audits-v1', runtime_mode='live', week_start=DAY, rows=[event])
    assert verified_audits(dict(doc, content_sha256=_digest(doc)), WEEK) == [event]
    for bad in (dict(doc, runtime_mode='paper'), dict(doc, week_start='2026-11-30'),
                dict(doc, rows=[event, event]), dict(doc, rows=[dict(event, count=True)]),
                dict(doc, rows=[dict(event, first_at=DAY+'T09:13:00')]),
                dict(doc, rows=[dict(event, last_at='2026-12-09T09:15:00+09:00')])):
        with pytest.raises(ValueError):
            verified_audits(dict(bad, content_sha256=_digest(bad)), WEEK)
    with pytest.raises(ValueError):
        verified_audits(dict(doc, content_sha256='a'*64), WEEK)


def test_private_week_is_write_once_and_changed_evidence_requires_explicit_new_destination(tmp_path):
    from app.internal.weekly_opportunity_review import save_review
    data = {'week_start': DAY, 'promotion_allowed': False, 'cases': []}
    path = save_review(data, tmp_path)
    original = path.stat()
    assert original.st_mode & 0o777 == 0o600
    assert save_review(data, tmp_path).stat().st_ino == original.st_ino
    with pytest.raises(ValueError):
        save_review(dict(data, cases=['unexpected']), tmp_path)
    assert json.loads(path.read_text())['cases'] == []


def test_archive_reuses_strict_krx_session_cutoffs_and_rejects_missing_sources(tmp_path):
    from app.internal.weekly_opportunity_review import load_sessions
    with pytest.raises(ValueError):
        load_sessions(WEEK, tmp_path)
    for name in ('price-observations', 'paper-ledger'):
        (tmp_path / name / DAY).mkdir(parents=True)
    folder = tmp_path / 'price-observations' / DAY
    (folder / '1.watch.json').write_text(json.dumps(watch(tracking_started_at=DAY+'T09:00:00+09:00')))
    (folder / '1.ask-entry.json').write_text(json.dumps({'price_received_at': DAY+'T15:31:00+09:00'}))
    sessions = load_sessions(WEEK, tmp_path)
    assert len(sessions) == 5
    assert 'ask_entry' not in sessions[0]['observations'][0]
    assert sessions[0]['observations'][0]['decision_snapshot_id'] == 1


def test_command_seals_matching_core_and_exec_inputs_and_refuses_later_revisions(tmp_path):
    from app.analytics.monitor_learning import _digest, build_weekly_report
    from app.agent_context.wait_paper_ledger import WaitPaperLedger
    from app.agent_context.wait_price_observations import WaitPriceObservations
    from app.internal.weekly_opportunity_review import run_review
    from app.side_agents.store import SideAgentStore
    from tests.test_weekly_execution_evidence import signed
    from datetime import datetime
    for name in ('paper-ledger', 'price-observations'):
        (tmp_path / name).mkdir()
    stored = build_weekly_report(
        week_start=WEEK, now=datetime.fromisoformat('2026-12-12T10:00:00+09:00'),
        store=SideAgentStore(tmp_path), observations=WaitPriceObservations(tmp_path / 'price-observations'),
        ledger=WaitPaperLedger(tmp_path / 'paper-ledger'))
    audits = dict(schema_version='weekly-monitor-audits-v1', runtime_mode='live', week_start=DAY, rows=[])
    (tmp_path / 'audits.json').write_text(json.dumps(dict(audits, content_sha256=_digest(audits))))
    (tmp_path / 'trades.json').write_text(json.dumps(signed()))
    args = dict(week_start=WEEK, watch_root=tmp_path, side_agents_root=tmp_path,
                now=datetime.fromisoformat('2026-12-12T12:00:00+09:00'),
                execution_export=tmp_path/'trades.json', audit_export=tmp_path/'audits.json',
                output_dir=tmp_path/'results', starting_cash_krw=10000000)
    archive = json.loads(run_review(**args).read_text())
    assert archive['source_sha256']['monitor_learning'] == stored['content_sha256']
    assert archive['cases'] == []
    folder = tmp_path / 'price-observations' / DAY
    folder.mkdir()
    (folder / '1.watch.json').write_text(json.dumps(watch(tracking_started_at=DAY+'T09:00:00+09:00')))
    with pytest.raises(ValueError, match='published'):
        run_review(**args)


def test_plan_changed_after_entry_cannot_select_a_winner_for_replay(tmp_path):
    from app.analytics.weekly_opportunity_review import build_review
    from tests.test_weekly_portfolio_replay import closed
    trade = closed(tmp_path, symbol='005930')
    snapshot = plan(eligibility_status='monitor_candidate', blocking_reasons=[],
                    entry_selection={'entry_score_10': 7.0})
    report = build_review(
        week_start=WEEK, sessions=[dict(market_date=DAY, observations=[watch()], paper_trades=[trade])],
        execution=dict(orders=1, fills=0, by_decision={}, unattributed=True, unattributed_fills=False, sha256='a'*64),
        plans=[snapshot], audits=[], starting_cash_krw=2000)
    assert report['cases'][0]['comparison'] == 'unbought_paper_win'
    assert report['plan_sensitivity']['monitor_candidates']['net_return_pct'] is None
    assert report['score_sensitivity']['entry_score_10']['scenarios']['baseline']['net_return_pct'] is None
    assert report['end_of_day_diagnostic']['monitor_candidates']['net_return_pct'] == 4.7375


def test_overlapping_flags_expose_counterexamples_and_unresolved_cases_separately(tmp_path):
    from app.analytics.weekly_opportunity_review import build_review
    from tests.test_weekly_portfolio_replay import closed
    rows = [closed(tmp_path, key=1, symbol='005930'), closed(tmp_path, key=2, symbol='005930', sell='90')]
    plans = [plan(decision_snapshot_id=i, gate_checks={'has_specialist_disagreement': True}) for i in (1,2,3)]
    result = build_review(
        week_start=WEEK, sessions=[dict(market_date=DAY, observations=[watch(i) for i in (1,2,3)], paper_trades=rows)],
        execution=dict(orders=0, fills=0, by_decision={}, unattributed=False, sha256='a'*64),
        plans=plans, audits=[], starting_cash_krw=2000)
    groups = result['roles']['signal-decider']['retrospective_flags']
    assert groups['context:has_specialist_disagreement'] == {'win': 1, 'loss': 1, 'unresolved': 1}
    assert groups['plan:confidence_below_threshold'] == groups['context:has_specialist_disagreement']
    with pytest.raises(ValueError, match='identity'):
        review([watch()], [dict(rows[0], source_market_date='2026-12-03')])


def test_model_payoff_trial_uses_only_scores_saved_before_entry_and_reports_flat_scores(tmp_path):
    from app.analytics.weekly_opportunity_review import build_review
    from tests.test_weekly_portfolio_replay import closed
    rows = [closed(tmp_path, i, symbol='005930', start=4*i, end=4*i+1) for i in (1, 2, 3)]
    plans = [plan(updated_at=DAY+at+'+09:00', decision_snapshot_id=i,
                  entry_selection={'entry_score_10': 4.7, 'shadow_score_10': 7.1,
                                   'policy_version': 'example', 'status': 'scored'})
             for i, at in [(1, 'T08:30:00'), (2, 'T08:30:00'), (3, 'T15:30:00')]]
    report = build_review(
        week_start=WEEK, sessions=[dict(market_date=DAY, observations=[], paper_trades=rows)],
        execution=dict(orders=0, fills=0, by_decision={}, unattributed=False, sha256='a'*64),
        plans=plans, audits=[], starting_cash_krw=2000,
    )
    assert report['promotion_allowed'] is False
    assert report['score_sensitivity']['shadow_score_10']['scenarios']['baseline']['executed_count'] == 2
    assert report['score_sensitivity']['entry_score_10']['scenarios']['baseline']['executed_count'] == 0
    counts = report['roles']['signal-decider']['entry_scores']
    assert counts == {'scored': 3, 'distinct': 1, 'constant': True, 'at_or_above_floor': 0}


def test_saved_plan_timing_distinguishes_watch_ask_from_paper_entry(tmp_path):
    from app.analytics.weekly_opportunity_review import build_review
    from tests.test_weekly_portfolio_replay import closed

    ask = {'price_received_at': DAY + 'T00:00:01Z'}
    watches = [watch(key, ask_entry=ask) for key in range(1, 5)]
    watches.extend([watch(5, ask_touch=ask), watch(6)])
    watches[-1]['status'] = 'touched'
    plans = [plan(decision_snapshot_id=key, updated_at=DAY + 'T09:00:02+09:00')
             for key in (1, 2, 5, 6)]
    plans.append(plan(decision_snapshot_id=4, updated_at=DAY + 'T09:00:01+09:00'))
    trades = [closed(tmp_path, key, symbol='005930', start=start)
              for key, start in [(1, 2), (2, 1), (3, 1)]]
    report = build_review(
        week_start=WEEK, sessions=[dict(market_date=DAY, observations=watches, paper_trades=trades)],
        execution=dict(orders=0, fills=0, by_decision={}, unattributed=False, sha256='a'*64),
        plans=plans, audits=[], starting_cash_krw=2000)

    first = next(c['plan'] for c in report['cases'] if c['decision_snapshot_id'] == '1')
    assert first['watch_ask_received_at'] == DAY + 'T09:00:01+09:00'
    assert first['entry_ask_received_at'] == DAY + 'T09:00:02+09:00'
    assert first['known_by_ask'] is False and first['known_by_entry'] is True
    summary = report['roles']['signal-decider']
    assert summary['plan_known_by_ask'] == 1
    assert summary['plan_timing_counts'] == {
        'watch_ask': {'plan_unknown': 1, 'no_ask_time': 2, 'updated_after_receipt': 2, 'updated_by_receipt': 1},
        'paper_entry': {'plan_unknown': 1, 'no_ask_time': 3, 'updated_after_receipt': 1, 'updated_by_receipt': 1},
    }
    assert report['roles']['short-term-decider']['plan_timing_counts'] == {'watch_ask': {}, 'paper_entry': {}}


def test_missing_watch_and_non_ask_entry_do_not_supply_receipts(tmp_path):
    from app.analytics.weekly_opportunity_review import build_review
    from tests.test_weekly_portfolio_replay import closed

    trade = closed(tmp_path, symbol='005930')
    trade['entry'] = dict(trade['entry'], kind='trade')
    carry = dict(watch(2), market_date='2026-12-04', source_market_date='2026-12-03',
                 status='open', entry={'kind': 'ask', 'price_received_at': '2026-12-04T09:00:01+09:00'})
    report = build_review(
        week_start=WEEK, sessions=[dict(market_date=DAY, observations=[], paper_trades=[trade, carry])],
        execution=dict(orders=0, fills=0, by_decision={}, unattributed=False, sha256='b'*64),
        plans=[plan(updated_at=DAY + 'T09:00:00+09:00')], audits=[], starting_cash_krw=2000)

    case = next(c for c in report['cases'] if c['cohort'] == 'new')
    assert case['touch'] == 'missing_watch'
    assert case['plan']['known_by_ask'] is None
    assert case['plan']['watch_ask_received_at'] is None
    assert case['plan']['entry_ask_received_at'] is None
    assert case['plan']['known_by_entry'] is False
    assert report['roles']['signal-decider']['plan_timing_counts'] == {
        'watch_ask': {'no_ask_time': 1}, 'paper_entry': {'no_ask_time': 1},
    }
    assert report['carry']['plan_timing_counts'] == {
        'watch_ask': {'plan_unknown': 1}, 'paper_entry': {'plan_unknown': 1},
    }


def test_watch_timing_rejects_an_ambiguous_local_clock():
    with pytest.raises(ValueError, match='timezone-aware'):
        review([watch(ask_entry={'price_received_at': DAY + 'T09:00:00'})], plans=[plan()])
