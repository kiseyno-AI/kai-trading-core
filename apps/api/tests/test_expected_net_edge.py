from datetime import date, timedelta
from copy import deepcopy

import pytest

from app.analytics.expected_net_edge import (
    evaluate_candidate,
    fit_fill_probability_model,
    fit_outcome_model,
    predict_outcome_fields,
)
from app.analytics.expected_net_edge_features import FEATURE_NAMES, FEATURE_VERSION


def examples(gross=2.0):
    first = date(2026, 1, 2)
    return [
        {
            'symbol': f'{index % 4:06}',
            'source_date': (first + timedelta(days=index)).isoformat(),
            'label_end_date': (first + timedelta(days=index + 3)).isoformat(),
            'gross_return_pct': gross,
            'features': {name: float(index % 2) for name in FEATURE_NAMES},
        }
        for index in range(60)
    ]


def feature_row():
    return {
        'status': 'available', 'feature_version': FEATURE_VERSION,
        'source_date': '2026-05-01', 'symbol': '000001',
        'features': {name: 0.0 for name in FEATURE_NAMES},
    }


def test_learned_constant_return_has_explicit_costs_without_execution_authority():
    model = fit_outcome_model(
        examples(), role='signal-decider', horizon=3,
        training_cutoff=date(2026, 4, 1),
    )
    result = evaluate_candidate(model, feature_row(), as_of=date(2026, 5, 1))

    assert result['expected_gross_return_pct'] == pytest.approx(2.0)
    assert result['expected_net_return_pct'] == pytest.approx(1.495)
    assert result['stress_net_return_pct'] == pytest.approx(1.192)
    assert result['positive_probability'] is None
    assert result['selection'] == 'insufficient_evidence'
    assert result['shadow_selection'] == 'select'
    assert result['execution_authority'] is False


def test_unresolved_future_outcome_does_not_change_the_fitted_model():
    rows = examples()
    future = {**rows[0], 'symbol': '999999', 'label_end_date': '2026-05-02', 'gross_return_pct': 99.0}
    arguments = {'role': 'signal-decider', 'horizon': 3, 'training_cutoff': date(2026, 4, 1)}

    original = fit_outcome_model(rows, **arguments)
    with_future = fit_outcome_model([*rows, future], **arguments)

    assert predict_outcome_fields(original, rows[0]['features']) == predict_outcome_fields(with_future, rows[0]['features'])
    assert with_future['training_sample_count'] == 60


def test_candidate_with_a_negative_cost_adjusted_outlook_is_not_selected():
    model = fit_outcome_model(examples(-1.0), role='short-term-decider', horizon=1, training_cutoff=date(2026, 4, 1))
    result = evaluate_candidate(model, feature_row(), as_of=date(2026, 5, 1))

    assert result['expected_net_return_pct'] == pytest.approx(-1.4975)
    assert result['shadow_selection'] == 'avoid'


@pytest.mark.parametrize('family', ['ridge', 'logistic', 'state'])
def test_all_families_learn_a_known_constant_and_leave_probability_status_honest(family):
    model = fit_outcome_model(examples(), role='signal-decider', horizon=3,
                              training_cutoff=date(2026, 4, 1), family=family)
    value = predict_outcome_fields(model, feature_row()['features'])
    assert value['expected_gross_return_pct'] == pytest.approx(2.0, abs=0.0001)
    if family == 'logistic':
        assert 0 < value['positive_probability'] < 1
        assert value['calibration_status'] == 'uncalibrated_model_estimate'
        assert value['positive_probability_cost_bps'] == 80.0
        assert value['positive_probability_target'] == 'net_return_above_zero_at_the_stated_cost_scenario'
    else:
        assert value['positive_probability'] is None


def test_one_busy_source_day_does_not_outweigh_the_other_fifty_nine_days():
    rows = examples(0)
    for row in rows:
        row['features'] = {name: 0.0 for name in FEATURE_NAMES}
    busy = [dict(rows[0], symbol=f'busy-{index}', gross_return_pct=10.0) for index in range(100)]
    model = fit_outcome_model([*rows[1:], *busy], role='signal-decider', horizon=3,
                              training_cutoff=date(2026, 4, 1))

    assert predict_outcome_fields(model, feature_row()['features'])['expected_gross_return_pct'] == pytest.approx(1 / 6)
    assert model['training_session_count'] == 60
    assert model['training_sample_count'] == 159


def test_fit_does_not_rewrite_original_returns_while_limiting_training_outliers():
    rows = examples(30)
    original = deepcopy(rows)
    model = fit_outcome_model(rows, role='signal-decider', horizon=3, training_cutoff=date(2026, 4, 1))

    assert rows == original
    assert predict_outcome_fields(model, feature_row()['features'])['expected_gross_return_pct'] == pytest.approx(20)


def test_too_few_source_dates_produce_an_insufficient_model_and_no_candidate():
    model = fit_outcome_model(examples()[:39], role='signal-decider', horizon=3,
                              training_cutoff=date(2026, 4, 1))

    assert model['status'] == 'insufficient_training_history'
    assert evaluate_candidate(model, feature_row(), as_of=date(2026, 5, 1))['selection'] == 'insufficient_evidence'


def test_duplicate_symbol_date_cannot_inflate_training_support():
    rows = examples()
    with pytest.raises(ValueError, match='duplicate'):
        fit_outcome_model([*rows, rows[0]], role='signal-decider', horizon=3, training_cutoff=date(2026, 4, 1))


@pytest.mark.parametrize('value', [float('nan'), float('inf'), True, -100.1])
def test_invalid_target_cannot_be_fitted(value):
    rows = examples()
    rows[0]['gross_return_pct'] = value
    with pytest.raises(ValueError):
        fit_outcome_model(rows, role='signal-decider', horizon=3, training_cutoff=date(2026, 4, 1))


@pytest.mark.parametrize('change', ['future_features', 'future_model', 'wrong_schema', 'invalid_coefficient', 'missing_feature'])
def test_stale_or_corrupt_model_inputs_remain_neutral(change):
    model = fit_outcome_model(examples(), role='signal-decider', horizon=3, training_cutoff=date(2026, 4, 1))
    row = feature_row()
    if change == 'future_features':
        row['source_date'] = '2026-05-02'
    elif change == 'future_model':
        model['training_cutoff'] = '2026-05-02'
    elif change == 'wrong_schema':
        model['feature_version'] = 'other-version'
    elif change == 'invalid_coefficient':
        model['return_coef'] = [float('nan')] * 17
    else:
        row['features'].pop(FEATURE_NAMES[0])
    result = evaluate_candidate(model, row, as_of=date(2026, 5, 1))
    assert result['selection'] == 'insufficient_evidence'
    assert result['execution_authority'] is False


def test_selection_uses_cost_stressed_outlook_and_separate_validation_evidence():
    model = fit_outcome_model(examples(0.7), role='signal-decider', horizon=3, training_cutoff=date(2026, 4, 1))
    model['validation'] = {'status': 'supported_chronological_evidence'}
    result = evaluate_candidate(model, feature_row(), as_of=date(2026, 5, 1))

    assert result['expected_net_return_pct'] > 0
    assert result['stress_net_return_pct'] < 0
    assert result['selection'] == 'avoid'
    assert result['execution_authority'] is False


def test_price_touch_probability_weights_conditional_return_without_using_future_fills():
    rows = examples()
    fill_rows = [{**row, 'filled': index % 2 == 0,
                  'features': {name: 0.0 for name in FEATURE_NAMES}}
                 for index, row in enumerate(rows)]
    model = fit_outcome_model(rows, role='signal-decider', horizon=3, training_cutoff=date(2026, 4, 1))
    model['entry_basis'] = 'next_session_atr_pullback_limit'
    model['entry_parameters'] = {'offset_atr': 0.5, 'gap_abort_atr': 1.0, 'valid_sessions': 1}
    model['fill_model'] = fit_fill_probability_model(fill_rows, training_cutoff=date(2026, 4, 1))
    row = {**feature_row(), 'source_close': 10000.0}
    row['features']['atr14_pct'] = 4.0
    result = evaluate_candidate(model, row, as_of=date(2026, 5, 1))

    assert result['fill_probability'] == pytest.approx(0.5)
    assert result['suggested_entry_limit_price'] == pytest.approx(9800)
    assert result['expected_order_net_return_pct'] == pytest.approx(0.7475)
    assert result['stress_order_net_return_pct'] == pytest.approx(0.596)
    assert result['fill_probability_calibration_status'] == 'uncalibrated_model_estimate'
    assert result['selection'] == 'insufficient_evidence'


def test_future_fill_outcomes_do_not_improve_the_fill_probability():
    rows = [{**row, 'filled': index % 2 == 0,
             'features': {name: 0.0 for name in FEATURE_NAMES}}
            for index, row in enumerate(examples())]
    future = {**rows[0], 'symbol': 'future', 'label_end_date': '2026-05-01', 'filled': True}
    original = fit_fill_probability_model(rows, training_cutoff=date(2026, 4, 1))
    changed = fit_fill_probability_model([*rows, future], training_cutoff=date(2026, 4, 1))

    assert original == changed
