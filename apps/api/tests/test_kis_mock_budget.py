from kis_mock.budget import simulate


def test_whole_session_is_seeded_and_includes_shared_ledger_and_bursts():
    result = simulate(daily_limit=50000, mode='fast')
    assert result == simulate(daily_limit=50000, mode='fast')
    assert result['total'] == sum(result['hourly_rest'].values()) == sum(result['by_workload'].values())
    assert result['daily_limit_exceeded'] and result['total'] > 50000
    assert result['unpaced_peak'] > result['paced_peak']
    assert result['paced_peak'] <= 10
    assert result['ledger_peak'] == 1
    assert result['by_workload']['core_watch'] > result['by_workload']['exec_ledger'] > 0
    assert result['hourly_rest']['15'] < result['hourly_rest']['14']


def test_unknown_daily_cap_and_overload_are_explicit():
    result = simulate(mode='observed')
    assert result['daily_limit_exceeded'] is None
    assert result['paced_peak'] <= 10
    busy = simulate(extra_rps=12, mode='fast')
    assert busy['admission_timeouts'] > 0
    assert busy['paced_peak'] <= 10
    assert busy['total'] + busy['admission_timeouts'] + busy['after_close'] == busy['attempts']
