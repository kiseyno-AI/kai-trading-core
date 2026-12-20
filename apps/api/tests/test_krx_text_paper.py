import numpy as np
import pytest

from app.krx_archive.text_paper import RollingModel, settle


def test_confirmed_outcomes_only():
    model = RollingModel(5, minimum=2)
    x = np.ones((2, 1))
    for t, change in enumerate((.1, .3, -.3)):
        model.observe(t, x, np.array([change] * 2), np.array([0., 1.]))
    assert model.predict(6, x) is None
    expected, risk = model.predict(7, x)
    np.testing.assert_allclose(expected, [.2, .2])
    np.testing.assert_allclose(risk, [.5, .5])
    assert model.predict(790, x) is None


def test_avoid_forced_etf_sale_and_fill_only_unused_slots():
    marks, cash, units = settle(1000., 0., 1., 10., np.array([12., 12.]),
                                np.array([100.]), np.array([[100.], [110.]]), np.array([.5]),
                                1., 1., final=False)
    assert units == 50
    assert cash == pytest.approx(550)
    assert marks.tolist() == [1100, 1150]
    marks, cash, units = settle(cash, units, 1., 10., np.array([11.]),
                                np.array([]), np.empty((1, 0)), np.array([]),
                                1., .9, final=True)
    assert cash == pytest.approx(1039.5)
    assert marks[-1] == cash
    assert units == 0


def test_positive_forecast_after_costs_only_and_no_forced_substitution():
    from app.krx_archive.text_paper import choose
    choices, weights, budget = choose(
        'hedged', np.array([.05, .03, .002]), np.array([.9, .3, .0]), .5, .995, .03)
    assert choices.tolist() == [0, 1]
    assert weights.tolist() == pytest.approx([.5 / 15 * .5, .5 / 15])
    assert budget == pytest.approx(.5 - .5 / 30)
    choices, weights, budget = choose(
        'hybrid', np.array([.001]), np.array([.1]), .75, .995, .03)
    assert choices.size == weights.size == 0 and budget == .75


def test_execution_uncertainty_is_a_risk_label_only():
    from app.krx_archive.text_paper import outcomes
    sample = outcomes(np.array([10., 10., 10.]), np.array([10., 10., 15.]),
                      np.array([[8., 11., 12.], [10.4, np.nan, 12.]]))
    assert sample.entered.tolist() == [True, True, False]
    assert sample.tail.tolist() == [True, True, False]
    assert sample.returns[0] == pytest.approx(.04)
    assert np.isnan(sample.returns[1:]).all()


def test_stock_and_index_use_the_same_horizon_and_information_cutoff():
    from app.krx_archive.text_paper import forecast_windows
    n = 215
    data = {'t': np.arange(201, 211), 'symbol': np.zeros(10, int), 'offsets': np.arange(11),
                'x': np.ones((10, 8)), 'ic': np.full(n, 100.), 'io': np.full(n, 100.),
                'opened': np.full((n, 1), 100.), 'closed': np.full((n, 1), 110.)}
    forecasts = list(forecast_windows(data, 2, minimum=2))
    assert forecasts[0][0] == 205
    assert forecasts[0][1][0] == pytest.approx(.1)
    data['closed'][206:, :] = 65.
    again = list(forecast_windows(data, 2, minimum=2))
    assert again[0][1][0] == forecasts[0][1][0]


def test_paper_benchmark_offsets_and_missing_market_day():
    from app.krx_archive.text_replay import simulate

    n = 216
    days = np.arange('2025-01-01', '2025-08-05', dtype='datetime64[D]').astype(str)
    data = {'t': np.arange(201, 214), 'symbol': np.zeros(13, int), 'offsets': np.arange(14),
                'x': np.ones((13, 8)), 'ic': np.full(n, 100.), 'io': np.full(n, 100.),
                'opened': np.full((n, 1), 100.), 'closed': np.full((n, 1), 110.),
                'ko': np.full(n, 100.), 'kc': np.full(n, 100.), 'horizon': 2, 'days': days}
    args = {'first': days[206], 'last': days[215], 'minimum': 2, 'slippages': (15,)}
    results, predictions = simulate(data, **args)
    assert len(predictions) == 9
    holds = [r for r in results if r['policy'] == 'hold']
    assert len(holds) == 2
    assert all(-.51 < r['net'] < -.50 for r in holds)
    assert all(r['net'] > 0 for r in results if r['policy'] == 'cash')
    data['kc'][208] = np.nan
    with pytest.raises(ValueError):
        simulate(data, **args)


def test_paper_data_disallows_a_truncated_or_out_of_order_snapshot():
    from app.krx_archive.text_replay import load_panel
    with pytest.raises(ValueError):
        load_panel({'days': np.array(['2026-01-02', '2025-12-30'])}, 20)


def test_enabling_an_empty_feed_does_not_create_an_alpha_feature():
    from app.krx_archive.text_replay import shock_vector
    assert shock_vector({}, {}, {}) == shock_vector(
        {'GPRD_ACT': 50.}, {'GPRD_ACT': 50.},
        {'market_risk': .8, 'market_risk_7d': 0., 'market_relief_7d': 0.})
    assert shock_vector({'GPRD_ACT': 50.}, {}, {}) == shock_vector({}, {}, {})
    assert shock_vector({'GPRD_ACT': 100.}, {'GPRD_ACT': 50.}, {})[0] == .25


def test_untradable_entries_are_not_counted_as_safe_observations():
    model = RollingModel(1, minimum=1)
    x = np.ones((2, 1))
    model.observe(0, x, np.array([.02, np.nan]), np.array([1., np.nan]))
    assert model.predict(2, x)[1][0] == pytest.approx(1.)


def test_nonfinite_forecasts_fail_at_selection():
    from app.krx_archive.text_paper import choose
    with pytest.raises(ValueError, match='forecast'):
        choose('hedged', np.array([.1]), np.array([np.nan]), 1., .995, .01)


def test_a_day_with_only_failed_exits_still_contributes_to_tail_risk():
    model = RollingModel(1, minimum=1)
    x = np.ones((1, 1))
    model.observe(0, x, np.array([np.nan]), np.array([1.]))
    assert model.predict(2, x) is None
    model.observe(2, x, np.array([.1]), np.array([0.]))
    excess, downside = model.predict(4, x)
    assert excess[0] == pytest.approx(.1)
    assert downside[0] == pytest.approx(.5)
    assert model.predict(757, x)[1][0] == pytest.approx(0.)


def test_all_failed_exits_do_not_remove_index_or_tail_labels():
    from app.krx_archive.text_paper import forecast_windows
    n = 210
    data = {'t': np.arange(201, 205), 'symbol': np.zeros(4, int), 'offsets': np.arange(5),
            'x': np.ones((4, 8)), 'ic': np.full(n, 100.), 'io': np.full(n, 100.),
            'opened': np.full((n, 1), 100.), 'closed': np.full((n, 1), 100.)}
    data['closed'][203, 0] = np.nan
    data['ic'][203] = 120.
    t, excess, risk, market = list(forecast_windows(data, 1, minimum=1))[-1]
    assert t == 204
    assert excess[0] == pytest.approx(0.)
    assert risk[0] == pytest.approx(.5)
    assert market == pytest.approx(.1)
