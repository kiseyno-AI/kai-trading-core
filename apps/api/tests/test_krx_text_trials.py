import numpy as np
import pytest

from app.krx_archive.text_trials import event_strength


def test_publication_day_and_missing_denominators_never_imply_a_tradable_ratio():
    days = ['2026-01-02', '2026-01-05', '2026-01-06', '2026-01-07', '2026-01-08', '2026-01-09', '2026-01-12']
    notices = [
        {'symbol': '001234', 'date': days[0], 'amount_krw': '10000000000', 'sales_pct': ''},
        {'symbol': '001234', 'date': '2026-01-04', 'dilution_pct': '12'},
        {'symbol': '001234', 'date': days[1], 'amount_krw': '1000000000', 'sales_pct': '24'},
    ]
    panel = event_strength(days, notices)
    assert not panel[days[0]]
    assert panel[days[1]]['001234'] == (1e10, 0., 12.)
    assert panel[days[2]]['001234'] == (7.5e9, 24., 9.)
    assert panel[days[-1]]['001234'][2] == 0.
    with pytest.raises(ValueError):
        event_strength(days, [dict(notices[1], dilution_pct='nan')])


def test_sector_shocks_are_relative_to_todays_mix_with_no_common_drift():
    from app.krx_archive.text_trials import sector_shocks
    result = sector_shocks(np.array([0, 0, 1, 1]), [2., -1.], 3)
    np.testing.assert_allclose(result[0], [1., -.5, -1., .5, 0., 0.])
    np.testing.assert_allclose(result.sum(0), np.zeros(6))
    with pytest.raises(ValueError):
        sector_shocks(np.array([-1]), [2., -1.], 2)


def test_bad_news_veto_leaves_the_budget_in_cash_without_promoting_rank_16():
    from app.krx_archive.text_paper import choose
    ranks = np.arange(16, 0, -1) / 100
    args = ('hedged', ranks, ranks.copy(), .75, .995, 0.)
    _ids, weights, budget = choose(*args)
    blocked = np.zeros(16, dtype=bool)
    blocked[0] = True
    other_ids, other_weights, other_budget = choose(*args, blocked=blocked)
    assert other_ids.tolist() == list(range(1, 15))
    np.testing.assert_array_equal(other_weights, weights[1:])
    assert other_budget == pytest.approx(budget - weights[0])
    assert other_budget - sum(other_weights) == pytest.approx(budget - sum(weights))
    with pytest.raises(ValueError):
        choose(*args, blocked=blocked[:-1])


def test_scenario_replay_veto_only_shifts_the_selected_slots_to_cash():
    from app.krx_archive.text_replay import simulate
    n = 216
    days = np.arange('2025-01-01', '2025-08-05', dtype='datetime64[D]').astype(str)
    data = {'t': np.arange(201, 214), 'symbol': np.zeros(13, int), 'offsets': np.arange(14),
                'x': np.ones((13, 8)), 'ic': np.full(n, 100.), 'io': np.full(n, 100.),
                'opened': np.full((n, 1), 100.), 'closed': np.full((n, 1), 110.),
                'ko': np.full(n, 100.), 'kc': np.full(n, 105.), 'horizon': 2, 'days': days}
    opts = {'first': days[206], 'last': days[215], 'minimum': 2, 'slippages': (15,)}
    rows, _ = simulate(data, **opts, blocked=np.ones(13, dtype=bool))
    assert all(r['fills'] == 0 for r in rows)
    assert all(r['net'] == 0 for r in rows if r['policy'] == 'cash')
    with pytest.raises(ValueError):
        simulate(data, **opts, blocked=np.ones(12, dtype=bool))


def test_separate_releases_do_not_turn_possible_shares_into_exercised_shares():
    from app.krx_archive.text_trials import company_inputs
    days = np.array(['2026-01-02', '2026-01-05', '2026-01-06'])
    data = {'days': days, 'codes': np.array(['KOSPI-123456', 'KOSDAQ-654321']),
                't': np.array([0, 1]), 'symbol': np.array([0, 1, 0]), 'offsets': np.array([0, 2, 3])}
    sales = [{'symbol': '123456', 'date': days[0], 'amount_krw': '1000000000', 'sales_pct': '20'}]
    equity = [{'symbol': '123456', 'date': days[0], 'dilution_pct': '25', 'kind': 'cb_potential'},
              {'symbol': '123456', 'date': days[1], 'dilution_pct': '100', 'kind': 'cb_claim'}]
    raw = company_inputs(data, sales, equity)
    np.testing.assert_allclose(raw[0], [1e9, 20., 0., 20., 0.])
    np.testing.assert_allclose(raw[1], [0.] * 5)
    np.testing.assert_allclose(raw[2], [7.5e8, 15., 0., 15., 50.])
    with pytest.raises(ValueError):
        company_inputs(data, [], [dict(equity[0], kind='unknown')])


def test_bad_news_filter_uses_each_separate_stage_and_the_larger_news_risk():
    from app.krx_archive.text_trials import veto_mask
    raw = np.array([[1e11, 90., 0., 6., 6.], [0., 0., 0., 10., 0.], [0.] * 5])
    risk = np.array([.25, 0., .50])
    assert veto_mask(raw, risk).tolist() == [False, True, True]
    assert veto_mask(raw, risk, broad=True).all()
    with pytest.raises(ValueError):
        veto_mask(raw, risk[:2])


def test_trial_inputs_separate_sector_surprises_and_bound_extreme_contracts():
    from app.krx_archive.text_trials import trial_inputs
    data = {'x': np.ones((3, 8)), 'names': ['A', 'B'], 'sector': np.array([0, 1, 0]), 'offsets': [0, 2, 3]}
    mixed = np.zeros((3, 29))
    mixed[:, -7] = [2., 2., 1.]
    mixed[:, 9] = [.2, .1, .7]
    mixed[:, 15] = [0., .4, .1]
    raw = np.zeros((3, 5))
    raw[0] = [1e15, 20000., 15., 0., 0.]
    sectors, numeric, risk = trial_inputs(data, mixed, raw)
    assert sectors[:, 0].tolist() == [1., -1., 0.]
    assert numeric[0, :2].tolist() == [1., 1.]
    assert not numeric[1:].any()
    assert risk.tolist() == [.2, .4, .7]


def test_etf_changes_only_trade_the_delta_and_exit_costs_are_counted_once():
    from app.krx_archive.text_trials import etf_paths
    weights = np.array([[1., .5, 0.], [1., .5, 1.]])
    opens = np.array([100., 110.])
    marks = np.array([[100., 110.], [110., 121.]])
    nav = etf_paths(weights, opens, marks, buy=1., sell=.98)
    assert nav.shape == (5, 3)
    np.testing.assert_allclose(nav[-1], [1.1858, .5245 + .525 * 1.1 * .98, 1.078])
    with pytest.raises(ValueError):
        etf_paths(weights + .1, opens, marks, buy=1., sell=.98)


def test_mixed_etf_cash_path_matches_the_single_account_engine():
    from app.krx_archive.text_paper import settle
    from app.krx_archive.text_trials import etf_paths
    weights = np.array([[1.], [.5], [.75], [0.]])
    prices = np.array([110., 90., 93., 95.])
    marks = np.column_stack([prices - 1, prices + 5])
    paths = etf_paths(weights, prices, marks, buy=1.002, sell=.997)
    expected, cash, units = [1.], 1., 0.
    for i, price in enumerate(prices):
        path, cash, units = settle(cash, units, weights[i, 0], price, marks[i], np.array([]),
                                   np.empty((2, 0)), np.array([]), 1.002, .997, final=i == 3)
        expected.extend(path)
    np.testing.assert_allclose(paths[:, 0], expected)


def test_vintage_replay_contract_and_announcement_columns_remain_aligned(tmp_path):
    from app.krx_archive.text_replay import mixed_features
    from app.krx_archive.text_trials import trial_inputs

    header = 'day,symbol,n,risk,direction,contract,financing,pledge\n'
    (tmp_path / 'filing.csv').write_text(header + '2026-01-22,000001,1,.6,-1,0,1,0\n')
    (tmp_path / 'public.csv').write_text(header + '2026-01-22,000002,1,.5,-1,0,0,1\n')
    (tmp_path / 'extended.json').write_text('{}')
    (tmp_path / 'global').mkdir()
    (tmp_path / 'global' / 'all_vintage.csv').write_text(
        'day,series,value,available_day\n2026-01-02,GPRD_THREAT,100,2026-01-02\n'
        '2026-01-21,GPRD_THREAT,300,2026-01-22\n2026-01-22,GPRD_ACT,800,2026-01-23\n'
    )
    data = {
        'days': np.arange('2026-01-01', '2026-01-23', dtype='datetime64[D]').astype(str),
        'codes': ['KOSPI-000001', 'KOSDAQ-000002'], 't': [20], 'offsets': [0, 2],
        'symbol': [0, 1], 'sector': np.array([0, 1]), 'names': np.array(['A', 'B']),
        'x': np.ones((2, 8)),
    }
    inputs = mixed_features(tmp_path, data, 'vintage')
    raw = np.zeros((2, 5))
    sectors, _, risk = trial_inputs(data, inputs, raw)
    assert risk.tolist() == [.6, .5]
    np.testing.assert_allclose(sectors[0], [0., .25, 0., 0., -.25, 0.])
    for offsets in ([0, 2, 2], [0, 1]):
        with pytest.raises(ValueError):
            trial_inputs({**data, 'offsets': offsets}, inputs, raw)
