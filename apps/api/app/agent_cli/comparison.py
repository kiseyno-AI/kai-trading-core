"""Aggregate validated shadow observations without copying any model text."""

from statistics import fmean, median, quantiles
from typing import TypeGuard


def _count(value: object) -> TypeGuard[int]:
    return type(value) is int and value >= 0


def _timings(values):
    if not values:
        return {'known': 0, 'median': None, 'p95': None}
    p95 = quantiles(values, n=100, method='inclusive')[94] if len(values) > 1 else values[0]
    return {'known': len(values), 'median': median(values), 'p95': p95}


def _tokens(rows, *, cached=False):
    fields = ('input_tokens', 'output_tokens', 'total_tokens')
    if cached:
        fields += ('cached_input_tokens',)
    totals = {key: [] for key in fields}
    for row in rows:
        for key in fields:
            if _count(row.get(key)):
                totals[key].append(row[key])
        # Cached input is already included in input tokens.
        if (not _count(row.get('total_tokens'))
                and _count(row.get('input_tokens')) and _count(row.get('output_tokens'))):
            totals['total_tokens'].append(row['input_tokens'] + row['output_tokens'])
    return {
        key: {'known': len(values), 'missing': len(rows) - len(values), 'sum': sum(values) if values else None}
        for key, values in totals.items()
    }


def _technical_review(rows):
    # Only count explicit evidence. A missing extension label cannot establish a cap breach.
    result = dict(observations=len(rows), house_views=0, invalidations=0, balanced_scenario_weights=0,
                  high_extension=0, above_extension_cap=0)
    for row in rows:
        details = row.get('details')
        view = details.get('house_view') if isinstance(details, dict) else None
        if not isinstance(view, dict) or not view:
            continue
        result['house_views'] += 1
        invalidation = view.get('invalidation')
        if isinstance(invalidation, str) and invalidation.strip():
            result['invalidations'] += 1
        if view.get('extension') == 'high':
            result['high_extension'] += 1
            confidence = row.get('confidence')
            if type(confidence) in (int, float) and confidence > 0.60:
                result['above_extension_cap'] += 1
        scenarios = view.get('scenarios')
        if isinstance(scenarios, list) and 2 <= len(scenarios) <= 4:
            weights = [x.get('probability_pct') for x in scenarios if isinstance(x, dict)]
            if (len(weights) == len(scenarios) and all(type(w) in (int, float) and 0 <= w <= 100 for w in weights)
                    and abs(sum(weights) - 100) < 1e-6):
                result['balanced_scenario_weights'] += 1
    return result


def summarize(records: list[dict]) -> dict:
    """Measure coverage over all records and compare only valid outputs on the same evidence."""
    valid = [r for r in records if r['status'] == 'ok' and isinstance(r.get('feedback'), dict)]
    dry = sum(r['status'] == 'dry_run' for r in records)
    pairs = [(r['feedback'], r['baseline']) for r in valid if isinstance(r.get('baseline'), dict)]
    timings = [(r.get('elapsed_ms'), (r.get('baseline_metrics') or {}).get('elapsed_ms')) for r in valid]
    matched = [(a, b) for a, b in timings if _count(a) and _count(b)]

    gaps, flags, actions = [], [], []
    for current, original in pairs:
        confidence = (current.get('confidence'), original.get('confidence'))
        if all(type(v) in (int, float) and 0 <= v <= 1 for v in confidence):
            gaps.append(abs(confidence[0] - confidence[1]))
        if all(isinstance(row.get('risk_flags'), list) for row in (current, original)):
            flags.append((len(current['risk_flags']), len(original['risk_flags'])))
        if all(isinstance(row.get('preferred_action'), str) and row['preferred_action'].strip()
               for row in (current, original)):
            actions.append(current['preferred_action'] == original['preferred_action'])

    report = {
        'scope': 'Output coverage and agreement only. Investment accuracy requires forward outcomes.',
        'count': len(records), 'valid': len(valid), 'error': len(records) - len(valid) - dry, 'dry_run': dry,
        'paired': len(pairs),
        'timings_ms': {
            'codex': _timings([a for a, _ in timings if _count(a)]),
            'paired_codex': _timings([a for a, _ in matched]),
            'paired_baseline': _timings([b for _, b in matched]),
            'median_delta': median(a - b for a, b in matched) if matched else None,
        },
        'tokens': {
            'codex': _tokens([r.get('usage') or {} for r in valid], cached=True),
            'baseline': _tokens([r.get('baseline_metrics') or {} for r in valid]),
        },
        'confidence': {'paired': len(gaps), 'mean_absolute_gap': fmean(gaps) if gaps else None},
        'risk_flags': {
            'paired': len(flags),
            'codex': sum(a for a, _ in flags) if flags else None,
            'baseline': sum(b for _, b in flags) if flags else None,
        },
        'preferred_action': {'paired': len(actions), 'agreed': sum(actions) if actions else None},
    }
    technical = [(a, b) for a, b in pairs if a.get('role') == b.get('role') == 'technical-summarizer']
    if technical:
        report['technical_review'] = {
            'codex': _technical_review([a for a, _ in technical]),
            'baseline': _technical_review([b for _, b in technical]),
        }
    return report
