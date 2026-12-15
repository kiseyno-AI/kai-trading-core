import json

from app.agent_cli.comparison import summarize


def test_comparison_keeps_only_paired_metrics_and_never_exposes_content():
    feedback = {'summary': 'private', 'confidence': 0.75, 'risk_flags': ['private'], 'preferred_action': 'wait'}
    baseline = {'summary': 'private', 'confidence': 0.5, 'risk_flags': [], 'preferred_action': 'reject'}
    records = [
        {'status': 'ok', 'symbol': 'private', 'source_id': 'private', 'feedback': feedback,
         'baseline': baseline, 'elapsed_ms': elapsed, 'baseline_metrics': {'elapsed_ms': previous}}
        for elapsed, previous in [(120, 100), (100, 20), (110, 10), (9999, None)]
    ]
    report = summarize([*records, {'status': 'error', 'error': 'private'}, {'status': 'dry_run'}])

    assert (report['count'], report['valid'], report['error'], report['dry_run']) == (6, 4, 1, 1)
    assert report['paired'] == 4
    timings = report['timings_ms']
    assert timings['paired_codex'] == {'known': 3, 'median': 110, 'p95': 119}
    assert timings['paired_baseline'] == {'known': 3, 'median': 20, 'p95': 92}
    assert timings['median_delta'] == 80
    assert report['confidence'] == {'paired': 4, 'mean_absolute_gap': 0.25}
    assert report['risk_flags'] == {'paired': 4, 'codex': 4, 'baseline': 0}
    assert report['preferred_action'] == {'paired': 4, 'agreed': 0}
    assert 'private' not in json.dumps(report, allow_nan=False)


def test_missing_token_counts_do_not_turn_into_zeros_or_double_count_cached_input():
    report = summarize([
        {'status': 'ok', 'feedback': {}, 'usage': {'input_tokens': 12, 'cached_input_tokens': 5, 'output_tokens': 0},
         'baseline_metrics': {'input_tokens': 8, 'output_tokens': 2, 'total_tokens': 14}},
        {'status': 'ok', 'feedback': {}, 'usage': {'input_tokens': 0}, 'baseline_metrics': {'total_tokens': None}},
        {'status': 'ok', 'feedback': {}, 'usage': None, 'baseline_metrics': None},
        {'status': 'error', 'usage': {'input_tokens': 12345}},
    ])
    tokens = report['tokens']
    assert tokens['codex']['input_tokens'] == {'known': 2, 'missing': 1, 'sum': 12}
    assert tokens['codex']['output_tokens'] == {'known': 1, 'missing': 2, 'sum': 0}
    assert tokens['codex']['total_tokens'] == {'known': 1, 'missing': 2, 'sum': 12}
    assert tokens['codex']['cached_input_tokens'] == {'known': 1, 'missing': 2, 'sum': 5}
    assert tokens['baseline']['total_tokens'] == {'known': 1, 'missing': 2, 'sum': 14}


def test_advisory_and_dry_runs_have_no_inferred_comparisons():
    record = {'status': 'ok', 'elapsed_ms': 0, 'feedback': {'confidence': 0.5}}
    report = summarize([record])
    assert report['timings_ms']['codex'] == {'known': 1, 'median': 0, 'p95': 0}
    for rows in ([], [record], [{'status': 'dry_run'}]):
        report = summarize(rows)
        assert report['paired'] == 0
        assert report['timings_ms']['median_delta'] is None
        assert report['timings_ms']['paired_baseline']['p95'] is None
        assert report['confidence']['mean_absolute_gap'] is None
        assert report['preferred_action']['agreed'] is None
        assert report['risk_flags']['codex'] is None
        assert report['tokens']['baseline']['total_tokens']['sum'] is None
        assert 'forward outcomes' in report['scope']


def test_agreement_uses_only_fields_present_on_both_sides():
    answer = {'confidence': 0, 'preferred_action': 'wait', 'risk_flags': []}
    report = summarize([
        {'status': 'ok', 'feedback': answer, 'baseline': answer},
        {'status': 'ok', 'feedback': answer, 'baseline': {'confidence': None}},
    ])
    assert report['confidence'] == {'paired': 1, 'mean_absolute_gap': 0.0}
    assert report['risk_flags'] == {'paired': 1, 'codex': 0, 'baseline': 0}
    assert report['preferred_action'] == {'paired': 1, 'agreed': 1}


def test_technical_review_highlights_overconfidence_and_scenario_coverage_without_rewriting():
    def observation(confidence, view):
        return dict(role='technical-summarizer', confidence=confidence, details={'house_view': view})

    def view(*weights):
        return dict(extension='high', invalidation='private', scenarios=[
            {'probability_pct': w} for w in weights
        ])

    records = [
        dict(status='ok', feedback=observation(0.64, view(50, 40)), baseline=observation(0.60, view(40, 60))),
        dict(status='ok', feedback=observation(0.54, view(60, 40)), baseline=observation(0.9, None)),
        dict(status='ok', feedback=observation(0.5, view(True, 99)), baseline=observation(0.9, 'missing')),
    ]
    report = summarize(records)
    assert report['technical_review']['codex'] == {
        'observations': 3, 'house_views': 3, 'invalidations': 3, 'balanced_scenario_weights': 1,
        'high_extension': 3, 'above_extension_cap': 1,
    }
    before = report['technical_review']['baseline']
    assert before['above_extension_cap'] == 0 and before['house_views'] == before['balanced_scenario_weights'] == 1
    assert records[0]['feedback']['confidence'] == 0.64 and 'private' not in json.dumps(report)
    assert 'technical_review' not in summarize([{'status': 'ok', 'feedback': {'role': 'signal-decider'}}])
