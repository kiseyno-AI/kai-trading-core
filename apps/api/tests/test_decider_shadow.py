"""Prospective checks use synthetic, isolated WAIT ledgers and preopen evidence."""

from datetime import date

from app.analytics.decider_shadow import compare_decider_shadow

WEEK = date(2026, 12, 7)


def test_no_prior_produces_no_results_or_decider_authority():
    result = compare_decider_shadow(week_start=WEEK, previous_review=None, snapshots={}, sessions=[])
    assert result['status'] == 'missing_prior'
    assert result['comparisons'] == []
    assert result['advisory_only'] is True
    assert result['promotion_allowed'] is False


def _prior():
    return {
        'schema_version': 'krx_numeric_review_v2',
        'week_start': '2026-11-30',
        'advisory_only': True,
        'sealed_at_kst': '2026-12-05T12:00:00+09:00',
    }


def _frozen(tmp_path):
    from app.analytics.decider_shadow import freeze_decider_shadow
    from tests.test_weekly_forward_trial import sample

    trial, _, sessions = sample(tmp_path)
    snapshot = trial._snapshot(WEEK)
    groups = []
    for horizon, row in zip((3, 1), sessions[0]['paper_trades']):
        chosen = horizon == 1
        # Same stock and separate decisions, one inside and one outside the frozen basket.
        row['symbol'] = snapshot['plans'][len(groups)]['symbol'] = '005930'
        groups.append(
            {
                'market': 'KOSPI',
                'horizon': horizon,
                'status': 'review',
                'evidence': {
                    '005930': {
                        'as_of': '2026-12-04',
                        'horizon_days': horizon,
                        'status': 'paper_candidate' if chosen else 'hold',
                        'predicted_net_pct': 1.0 if chosen else -0.5,
                    }
                },
                'shadow': {
                    'buy': ['005930'] if chosen else [],
                    'entry_day': '2026-12-07',
                    'advisory_only': True,
                    'exit_day': '2026-12-07' if chosen else '2026-12-09',
                },
            }
        )
    frozen = freeze_decider_shadow(
        day=WEEK, previous_review=_prior(), snapshot=snapshot, groups=groups, captured_at='2026-12-07T08:45:00+09:00'
    )
    return frozen, sessions


def _compare(frozen, sessions, **kwargs):
    return compare_decider_shadow(
        week_start=WEEK, previous_review=_prior(), snapshots={str(WEEK): frozen}, sessions=sessions, **kwargs
    )


def test_independent_roles_keep_cash_and_never_rerank_around_an_exclusion(tmp_path):
    from app.analytics.decider_shadow import assert_summary_safe

    frozen, sessions = _frozen(tmp_path)
    result = _compare(frozen, sessions)
    assert_summary_safe(result)
    assert result['status'] == 'measured'
    roles = {row['decision_agent_name']: row for row in result['comparisons'] if row['pair']}
    assert roles['signal-decider']['horizon'] == 3
    assert roles['signal-decider']['pair']['baseline_pct'] == -0.001048
    assert roles['signal-decider']['pair']['candidate_pct'] == 0.0
    assert roles['short-term-decider']['horizon'] == 1
    assert roles['short-term-decider']['pair']['baseline_pct'] == 0.000947
    assert roles['short-term-decider']['pair']['candidate_pct'] == 0.000947
    assert result['missing_preopen_days'] == 4


def test_capture_never_asks_for_prior_data_on_weekends_or_before_start(tmp_path):
    from app.internal.decider_shadow import capture_preopen

    for time, outcome in [
        ('2026-12-18T08:45:00+09:00', 'not_started'),
        ('2026-12-26T08:45:00+09:00', 'closed'),
        ('2026-12-21T08:45:00+09:00', 'missing_prior'),
    ]:
        assert capture_preopen(review_root=tmp_path, trial_pin='a' * 64, clock=lambda time=time: time) == outcome
    assert not list(tmp_path.iterdir())


def test_open_at_horizon_is_only_an_unrealized_mark_and_never_a_closed_trade(tmp_path):
    import pandas as pd

    frozen, sessions = _frozen(tmp_path)
    row = sessions[0]['paper_trades'][0]
    row.update(status='open', exit=None)
    sessions[1]['paper_trades'] = sessions[2]['paper_trades'] = [row]
    panel = pd.DataFrame(
        [
            {
                'symbol': '005930',
                'market': 'KOSPI',
                'day': date(2026, 12, 9),
                'available': True,
                'close': 102,
                'volume': 100,
            }
        ]
    )
    signal = _compare(frozen, sessions, panel=panel)['comparisons'][1]
    assert signal['pair'] is None
    assert signal['status'] == 'unresolved'
    assert signal['counts']['open_at_horizon'] == 1
    assert signal['unrealized_open_gross_pct'] == 2.0
    panel['available'] = False
    assert _compare(frozen, sessions, panel=panel)['comparisons'][1]['unrealized_open_gross_pct'] is None


def test_missing_forecast_keeps_original_and_hold_is_exploratory_only(tmp_path):
    frozen, sessions = _frozen(tmp_path)
    frozen['plans'][0]['forecast']['reviewed'] = False
    frozen['plans'][1]['forecast'] = None
    result = _compare(frozen, sessions)
    short, signal = result['comparisons']
    assert short['counts']['missing_forecast'] == 1
    assert short['pair']['baseline_pct'] == short['pair']['candidate_pct']
    assert signal['counts']['research_hold'] == 1
    assert signal['pair']['candidate_pct'] == signal['pair']['baseline_pct']
    assert signal['exploratory_pair']['candidate_pct'] == 0


def test_losing_path_must_be_verified_even_if_excluded(tmp_path):
    frozen, sessions = _frozen(tmp_path)
    row = sessions[0]['paper_trades'][0]
    row['exit']['kind'] = 'trade'
    signal = _compare(frozen, sessions)['comparisons'][1]
    assert signal['status'] == 'unresolved'
    assert signal['counts']['unverified_exit'] == 1
    assert signal['pair'] is None
    row['retrospective'] = True
    assert _compare(frozen, sessions)['comparisons'][1]['counts']['gap'] == 1


def test_invalid_windows_and_aggregate_leaks_fail_closed(tmp_path):
    import pytest

    from app.analytics.decider_shadow import assert_summary_safe

    frozen, sessions = _frozen(tmp_path)
    result = _compare(frozen, sessions)
    result['comparisons'][0]['counts']['005930'] = 1
    with pytest.raises(ValueError):
        assert_summary_safe(result)
    frozen['captured_at'] = '2026-12-07T09:00:00+09:00'
    with pytest.raises(ValueError):
        _compare(frozen, sessions)


def test_daily_capture_reuses_prior_and_binds_archives_without_reconstructing(tmp_path, monkeypatch):
    import pytest

    from app.analytics.decider_shadow import unavailable
    from app.analytics.weekly_numeric import build_numeric_review_v2
    from app.internal import decider_shadow as cli
    from app.internal.weekly_opportunity_review import save_artifact
    from tests.test_weekly_forward_trial import sample
    from tests.test_weekly_numeric import panel

    monkeypatch.setattr(cli, 'FIRST_DAY', WEEK)
    trial, weekly, sessions = sample(tmp_path / 'signal-entry-v1')
    prior_week = date(2026, 11, 30)
    prior = build_numeric_review_v2(panel(), week_start=prior_week)
    prior['sealed_at_kst'] = _prior()['sealed_at_kst']
    prior['summary'].update(
        decider_shadow=unavailable(prior_week, 'missing_prior'), paper_costs=prior['protocol']['forward_costs']
    )
    save_artifact(prior, tmp_path / 'numeric-v2' / '2026-11-30.json')
    options = {'review_root': tmp_path, 'trial_pin': trial.pin}
    path = tmp_path / 'numeric-v2' / 'preopen' / '2026-12-07.json'
    clock = iter(['2026-12-07T08:45:00+09:00', '2026-12-07T09:00:00+09:00'])
    with pytest.raises(ValueError):
        cli.capture_preopen(**options, clock=lambda: next(clock))
    assert not path.exists()
    for expected in ('captured', 'reused'):
        assert cli.capture_preopen(**options, clock=lambda: '2026-12-07T08:45:00+09:00') == expected
        assert path.stat().st_mode & 0o777 == 0o600

    watch = tmp_path / 'watch'
    for subdir in ('paper-ledger', 'price-observations'):
        (watch / subdir).mkdir(parents=True)
    monkeypatch.setattr(cli, 'load_sessions', lambda *args: sessions)
    options.update(watch_root=watch, week_start=WEEK, previous_review=prior)
    assert cli.load_decider_shadow(**options)['status'] == 'unavailable'
    weekly.pop('content_sha256')
    week_file = tmp_path / 'weeks' / f'{WEEK}.json'
    save_artifact(weekly, week_file)
    report = cli.load_decider_shadow(**options)
    assert report['status'] == 'measured'
    assert report['missing_preopen_days'] == 4
    weekly['cases'][0]['plan'] = {'decision_fingerprint': 'c' * 64}
    week_file.unlink()
    save_artifact(weekly, week_file)
    assert cli.load_decider_shadow(**options)['status'] == 'integrity_error'
    path.write_text('{}')
    assert cli.load_decider_shadow(**options)['status'] == 'integrity_error'
    assert path.read_text() == '{}'


def test_week_ending_before_signal_horizon_never_reuses_next_week_outcomes(tmp_path):
    from app.analytics.decider_shadow import freeze_decider_shadow

    frozen, sessions = _frozen(tmp_path)
    friday = date(2026, 12, 11)
    plan = frozen['plans'][0]['plan']
    plan.update(
        market_date=str(friday),
        source_market_date='2026-12-10',
        observed_at='2026-12-10T22:00:00+09:00',
        as_of='2026-12-11T08:00:00+09:00',
    )
    snapshot = {'captured_at': '2026-12-11T08:30:00+09:00', 'plans': [plan]}
    item = freeze_decider_shadow(
        day=friday, previous_review=_prior(), snapshot=snapshot, groups=[], captured_at='2026-12-11T08:45:00+09:00'
    )
    result = compare_decider_shadow(
        week_start=WEEK, previous_review=_prior(), snapshots={str(friday): item}, sessions=sessions
    )
    signal = result['comparisons'][1]
    assert signal['status'] == 'right_censored' and signal['pair'] is None
    assert signal['counts']['right_censored'] == 1


def test_drift_and_missing_preopen_membership_are_never_measured(tmp_path):
    import pytest

    frozen, sessions = _frozen(tmp_path)
    sessions[0]['paper_trades'][0]['input_drift'] = ['trigger_price']
    row = _compare(frozen, sessions)['comparisons'][1]
    assert row['status'] == 'unresolved' and row['pair'] is None
    frozen['plans'].pop()
    with pytest.raises(ValueError):
        _compare(frozen, sessions)
