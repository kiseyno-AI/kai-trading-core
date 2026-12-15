from datetime import date, datetime, timedelta

import pytest

from app.analytics.monitor_learning import _digest
from app.internal.weekly_forward_trial import ForwardTrial
from app.market.clock import KST

NOW = datetime(2026, 12, 2, 16, tzinfo=KST)
WEEK = date(2026, 12, 7)
AGENTS = 'a' * 64


def test_register_once_and_pin_full_future_weeks(tmp_path):
    trial = ForwardTrial.register(tmp_path, now=NOW, agent_hash=AGENTS)
    assert trial.contract['first_week'] == '2026-12-07'
    assert trial.pin == _digest(trial.contract)
    assert trial.status()['state'] == 'collecting'
    assert trial.status()['promotion_allowed'] is False
    assert ForwardTrial(tmp_path, trial.pin).status() == trial.status()
    with pytest.raises(ValueError):
        ForwardTrial.register(tmp_path, now=NOW + timedelta(days=7), agent_hash=AGENTS)
    with pytest.raises(ValueError):
        ForwardTrial(tmp_path, 'b' * 64)


def test_capture_is_preopen_only_and_idempotent(tmp_path):
    trial = ForwardTrial.register(tmp_path, now=NOW, agent_hash=AGENTS)
    calls = []
    def plans(*, day):
        calls.append(day)
        return []

    start = datetime(2026, 12, 7, 8, 30, tzinfo=KST)
    assert trial.capture(clock=lambda: NOW, agent_hash=AGENTS, query=plans) == 'not_started'
    assert trial.capture(clock=lambda: start-timedelta(days=1), agent_hash=AGENTS, query=plans) == 'not_started'
    assert trial.capture(clock=lambda: start+timedelta(days=5), agent_hash=AGENTS, query=plans) == 'closed'
    with pytest.raises(ValueError):
        trial.capture(clock=lambda: start+timedelta(hours=1), agent_hash=AGENTS, query=plans)
    assert not calls
    times = iter([start, start+timedelta(minutes=30)])
    with pytest.raises(ValueError):
        trial.capture(clock=lambda: next(times), agent_hash=AGENTS, query=plans)
    assert trial.capture(clock=lambda: start, agent_hash=AGENTS, query=plans) == 'captured'
    assert trial.capture(clock=lambda: start, agent_hash=AGENTS, query=plans) == 'reused'
    assert calls == [WEEK, WEEK]


def sample(tmp_path, *, change=None, agent=AGENTS, skip=None):
    from app.analytics.weekly_opportunity_review import build_review
    from tests.test_weekly_portfolio_replay import closed, SHORT

    trial = ForwardTrial.register(tmp_path, now=NOW, agent_hash=AGENTS)
    start = datetime(2026, 12, 7, 8, 30, tzinfo=KST)
    sessions, plans = [], []
    rows = [closed(tmp_path, sell='90'), closed(tmp_path, 2, role=SHORT, symbol='005930')]
    for row in rows:
        row["quantity_source"] = row["entry"]["quantity_source"] = "core_frozen_quantity"
        row['observed_at'] = '2026-12-07T07:00:00+09:00'
        plan = {k: row[k] for k in ('decision_agent_name', 'symbol', 'market_date', 'source_market_date', 'observed_at')}
        plans.append(dict(plan, decision_snapshot_id=str(row['decision_snapshot_id']),
                          as_of='2026-12-07T08:00:00+09:00', decision_fingerprint='b'*64,
                          policy=trial.contract['policy'], policy_fingerprint=trial.contract['policy_fingerprint'],
                          eligibility='monitor_candidate', blocking_codes=[],
                          execution='awaiting_trigger', wait_reason='extended_entry_price'))
    if change:
        change(plans[0], rows[0])
    for i in range(5):
        day = start + timedelta(days=i)
        if skip != i:
            trial.capture(clock=lambda: day, agent_hash=agent, query=lambda **_: plans if not i else [])
        sessions.append(dict(market_date=day.date().isoformat(), observations=rows if not i else [],
                             paper_trades=rows if not i else []))
    report = build_review(week_start=WEEK, sessions=sessions, plans=[], audits=[],
                          execution=dict(sha256='d'*64, by_decision={}, unattributed=False, unattributed_fills=False),
                          starting_cash_krw=10_000_000)
    report['source_sha256'].update(monitor_learning='a'*64, audit_export='b'*64)
    report['content_sha256'] = _digest(report)
    return trial, report, sessions


SAT = datetime(2026, 12, 12, 9, tzinfo=KST)


def test_frozen_plan_before_entry_survives_absent_end_of_day_plan(tmp_path):
    trial, report, sessions = sample(tmp_path)
    with pytest.raises(ValueError):
        trial.assess(report, sessions, now=SAT-timedelta(seconds=1))
    assert not list((tmp_path/'weeks').glob('*.json'))
    result = trial.assess(report, sessions, now=SAT)
    assert result['state'] == 'collecting'
    assert result['changed_weeks'] == 1
    assert result['latest']['removed_ids'] == ['1']
    assert result['latest']['pair']['candidate_pct'] == round(94.75 / 10_000_000 * 100, 6)
    assert result['latest']['pair']['baseline_pct'] < 0
    assert result == ForwardTrial(tmp_path, trial.pin).assess(report, sessions, now=SAT+timedelta(days=1))
    assert len(list((tmp_path/'weeks').glob('*.json'))) == 1


def pair(base=0.1, candidate=0.3, stressed=0.2):
    return dict(removed_ids=['1'], reason=None, pair=dict(
        baseline_pct=base, candidate_pct=candidate, stress_baseline_pct=base-0.1, stress_candidate_pct=stressed))


def test_review_gate_requires_independent_changed_weeks_and_robust_positive_edge():
    from app.analytics.weekly_forward_trial import protocol, verdict
    contract = protocol(NOW, AGENTS)
    assert verdict(contract, [pair()] * 7)['state'] == 'collecting'
    assert verdict(contract, [dict(pair(), removed_ids=[])] * 8)['changed_weeks'] == 0
    assert verdict(contract, [pair(0.29)] * 7 + [pair(-0.6)])['state'] == 'hold'
    assert verdict(contract, [pair(stressed=-0.05)] * 8)['state'] == 'hold'
    assert verdict(contract, [pair()] * 7 + [dict(pair(), pair=None, reason='gap')])['state'] == 'hold'
    interrupted = [pair()] * 7 + [dict(pair(), pair=None, reason='gap')]
    assert verdict(contract, interrupted + [pair()] * 7)['state'] == 'hold'
    assert verdict(contract, interrupted + [pair()] * 8)['state'] == 'ready_for_review'
    ready = verdict(contract, [pair()] * 8)
    assert ready['state'] == 'ready_for_review'
    assert ready['promotion_allowed'] is False


@pytest.mark.parametrize('bad, reason', [
    ([pair(1.3)], 'weekly_lag'),
    ([pair(-1, -1, -1.1)] * 3, 'drawdown'),
    ([dict(pair(), pair=None, reason='contract_drift')], 'contract_drift'),
])
def test_stop_is_latched_even_after_ready_and_later_wins(bad, reason):
    from app.analytics.weekly_forward_trial import protocol, verdict
    result = verdict(protocol(NOW, AGENTS), [pair()] * 8 + bad + [pair()] * 15)
    assert result['state'] == 'rolled_back'
    assert result['stop_reason'] == reason
    assert result['selected'] == 'baseline'
    assert result['promotion_allowed'] is False


@pytest.mark.parametrize('change, expected', [
    (lambda p, r: p.update(ambiguous_plan_count=2), 'hold'),
    (lambda p, r: p.update(policy_fingerprint='c'*64), 'rolled_back'),
    (lambda p, r: p.update(policy='changed'), 'rolled_back'),
    (lambda p, r: p.update(eligibility='blocked'), 'collecting'),
    (lambda p, r: p.update(wait_reason=None), 'hold'),
    (lambda p, r: r.update(coverage='incomplete'), 'hold'),
    (lambda p, r: r.update(status='open', exit=None), 'hold'),
    (lambda p, r: r.update(quantity_source='paper_budget_risk_reference_v1'), 'hold'),
    (lambda p, r: p.update(observed_at=NOW.isoformat()), 'collecting'),
])
def test_ineligible_or_unverified_entries_cannot_improve_candidate(tmp_path, change, expected):
    trial, report, sessions = sample(tmp_path, change=change)
    result = trial.assess(report, sessions, now=SAT)
    assert result['state'] == expected
    assert result['changed_weeks'] == 0


def test_missing_preopen_is_not_reconstructed_from_weekly_report(tmp_path):
    trial, report, sessions = sample(tmp_path, skip=2)
    assert trial.assess(report, sessions, now=SAT)['latest']['reason'] == 'missing_preopen'


def test_changed_evidence_and_history_are_rejected(tmp_path):
    trial, report, sessions = sample(tmp_path)
    with pytest.raises(ValueError):
        trial.assess(dict(report, week_start='2026-12-14'), sessions, now=SAT)
    with pytest.raises(ValueError):
        trial.assess(report, sessions[:-1], now=SAT)
    trial.assess(report, sessions, now=SAT)
    report.pop('content_sha256')
    report['source_sha256']['exec'] = 'f'*64
    report['content_sha256'] = _digest(report)
    with pytest.raises(ValueError):
        trial.assess(report, sessions, now=SAT)
    path = tmp_path/'weeks'/'2026-12-07.json'
    path.write_text(path.read_text().replace('baseline_pct', 'altered_pct'))
    with pytest.raises(ValueError):
        trial.status()


def test_cli_pins_both_agents_and_exposes_no_mutation_or_clock_override(tmp_path, monkeypatch, capsys):
    import json
    from app.internal.weekly_forward_trial import main
    for role in ('signal-decider', 'short-term-decider'):
        path = tmp_path / ('workspace-' + role)
        path.mkdir()
        (path / 'AGENTS.md').write_text(role)
    args = ['--root', str(tmp_path/'trial')]
    main(['register', *args, '--agent-root', str(tmp_path)])
    registered = json.loads(capsys.readouterr().out)
    main(['status', *args, '--pin', registered['trial']])
    assert json.loads(capsys.readouterr().out) == registered
    with pytest.raises(SystemExit):
        main(['register', *args, '--now', NOW.isoformat()])
    with pytest.raises(SystemExit):
        main(['status', *args, '--pin', 'f'*64])
    assert not (tmp_path/'trial'/'weeks').exists()


def test_drift_wins_over_missing_evidence_and_cannot_restart(tmp_path):
    trial, report, sessions = sample(tmp_path, agent='d'*64, skip=4)
    assert trial.assess(report, sessions, now=SAT)['state'] == 'rolled_back'
    restored = ForwardTrial(tmp_path, trial.pin)
    assert restored.capture(clock=lambda: SAT+timedelta(days=2, minutes=-20), agent_hash=AGENTS,
                            query=lambda **_: pytest.fail('restarted stopped trial')) == 'stopped'


def test_unverified_entered_monitor_holds_even_if_another_trade_won(tmp_path):
    def mismatch(plan, row):
        row.update(status='pending', entry=None, coverage='complete')
        row['ask_entry'] = {'price_received_at': '2026-12-07T09:12:00+09:00'}
    trial, report, sessions = sample(tmp_path, change=mismatch)
    assert trial.assess(report, sessions, now=SAT)['state'] == 'hold'


def test_preopen_hash_must_match_the_weekly_decision_when_available(tmp_path):
    trial, report, sessions = sample(tmp_path)
    report.pop('content_sha256')
    report['cases'][0]['plan'] = {'decision_fingerprint': 'c'*64}
    report['content_sha256'] = _digest(report)
    with pytest.raises(ValueError):
        trial.assess(report, sessions, now=SAT)


@pytest.mark.parametrize('at, state', [(None, 'hold'), ('09:00:01', 'hold'), ('15:19:02', 'collecting')])
def test_no_trade_requires_evidence_of_ask_monitoring(tmp_path, at, state):
    def pending(plan, row):
        row.update(status='pending', entry=None, exit=None, channel_events={})
        if at:
            stamp = f'2026-12-07T{at}+09:00'
            row['channel_events']['ask'] = dict(kind='ask', price='102', size=20,
                                                price_as_of=stamp, price_received_at=stamp)
    trial, report, sessions = sample(tmp_path, change=pending)
    assert trial.assess(report, sessions, now=SAT)['state'] == state


def test_missing_terminal_week_cannot_resurrect_the_experiment(tmp_path):
    trial, report, sessions = sample(tmp_path, agent='d'*64)
    assert trial.assess(report, sessions, now=SAT)['state'] == 'rolled_back'
    (tmp_path/'weeks'/'2026-12-07.json').unlink()
    with pytest.raises(ValueError):
        ForwardTrial(tmp_path, trial.pin).status()


def test_competing_preopen_writers_cannot_overwrite_winner(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    trial = ForwardTrial.register(tmp_path, now=NOW, agent_hash=AGENTS)
    start = datetime(2026, 12, 7, 8, 30, tzinfo=KST)
    barrier = Barrier(2)

    def write(i):
        def query(**_):
            barrier.wait(timeout=5)
            return [{'writer': i}]
        try:
            return trial.capture(clock=lambda: start, agent_hash=AGENTS, query=query)
        except ValueError:
            return 'conflict'

    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(write, [1, 2])) == ['captured', 'conflict']
    assert trial.capture(clock=lambda: start, agent_hash=AGENTS, query=lambda **_: pytest.fail()) == 'reused'


def test_interrupted_stop_only_accepts_exact_retry(tmp_path, monkeypatch):
    from app.internal import weekly_forward_trial as cli

    trial, report, sessions = sample(tmp_path, agent='d'*64)
    with monkeypatch.context() as m:
        def fail(*_):
            raise OSError('interrupted')
        m.setattr(cli, 'save_review', fail)
        with pytest.raises(OSError):
            trial.assess(report, sessions, now=SAT)
    with pytest.raises(ValueError):
        trial.status()
    other = {k: v for k, v in report.items() if k != 'content_sha256'}
    other['changed'] = True
    with pytest.raises(ValueError):
        trial.assess(dict(other, content_sha256=_digest(other)), sessions, now=SAT)
    assert trial.assess(report, sessions, now=SAT)['state'] == 'rolled_back'
