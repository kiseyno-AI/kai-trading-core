from copy import deepcopy

from app.eod.pykrx_backfill import (
    AUTO_FOLLOWUP_RECOVERY_TRIGGER,
    _resolve_followup_stage_debt_state,
    _validated_followup_stage_debt_state,
)
from app.eod.pykrx_pipeline_runner import (
    FACTOR_FOLLOWUP_STAGE_ORDER,
    NON_DART_FACTOR_FOLLOWUP_STAGE_IDS,
)
from tests.test_pipeline_gap_recovery import (
    SYMBOLS,
    _exact_result,
    _parent_admission_outcome,
)


def test_last_piotroski_recovery_preserves_full_price_factor_proofs() -> None:
    # One financial retry and one non-preferred DART exclusion. Completing the
    # retry makes Piotroski successes + exclusions equal the full price cohort.
    common = {'market_date': '2026-10-30', 'eod_collection_run_id': 77}
    metadata = {'followup_admission_scope_outcome': _parent_admission_outcome()}
    results = {
        'fundamentals_daily_refresh': _exact_result(
            selected=SYMBOLS, successful=SYMBOLS[:2], retry_debt=[],
            terminal_not_applicable=SYMBOLS[2:], version='dart_fundamentals_scope_outcomes_v1',
        ),
        'piotroski_filter': _exact_result(
            selected=SYMBOLS[:2], successful=SYMBOLS[:1], retry_debt=SYMBOLS[1:2],
            publication_symbols=SYMBOLS, version='piotroski_scope_outcomes_v1',
        ),
    }
    for stage_id in FACTOR_FOLLOWUP_STAGE_ORDER:
        selected = SYMBOLS if stage_id in NON_DART_FACTOR_FOLLOWUP_STAGE_IDS else SYMBOLS[:1]
        results[stage_id] = _exact_result(
            selected=selected, successful=selected, retry_debt=[],
            publication_symbols=SYMBOLS, version='factor_scope_outcomes_v1', stage_id=stage_id,
        )
    results['signal_features'] = _exact_result(
        selected=SYMBOLS[:1], successful=SYMBOLS[:1], retry_debt=[],
        version='signal_features_scope_outcomes_v1',
    )
    initial = _resolve_followup_stage_debt_state(
        **common, latest_eod_metadata=metadata, incomplete_stages=['piotroski_filter'],
        stage_rows={k: {'status': v['status'], 'result': v} for k, v in results.items()},
    )
    state = initial['state']
    assert state['pending_by_stage'] == {'piotroski_filter': SYMBOLS[1:2]}
    recovered = _exact_result(
        selected=SYMBOLS[1:2], successful=SYMBOLS[1:2], retry_debt=[],
        version='piotroski_scope_outcomes_v1',
    )
    reconciled = _resolve_followup_stage_debt_state(
        **common,
        latest_eod_metadata={**metadata, 'followup_stage_debt': state},
        incomplete_stages=[],
        stage_rows={'piotroski_filter': {'status': 'completed', 'result': recovered}},
        latest_pipeline_run={
            'id': 743, 'trigger': AUTO_FOLLOWUP_RECOVERY_TRIGGER,
            'run_metadata': {
                'resolved_stages': ['piotroski_filter'], 'reused_eod_collection_run_id': 77,
            },
        },
    )
    assert reconciled['source'] == 'persisted_stage_debt_reconciled'
    advanced = reconciled['state']
    assert advanced['pending_by_stage'] == {
        stage: SYMBOLS[1:2]
        for stage in ('advanced_value_factors', 'unified_value_factors', 'quality_factors')
    }
    for stage_id in NON_DART_FACTOR_FOLLOWUP_STAGE_IDS:
        assert advanced['successful_by_stage'][stage_id] == SYMBOLS
        assert stage_id not in advanced['terminal_by_stage']
    assert advanced['terminal_by_stage']['advanced_value_factors'] == SYMBOLS[2:]
    validation = dict(**common, parent_symbols=SYMBOLS, publication_symbols=SYMBOLS)
    assert _validated_followup_stage_debt_state(advanced, **validation) is not None

    tampered = deepcopy(advanced)
    tampered['successful_by_stage']['momentum_factors'] = SYMBOLS[:2]
    tampered['terminal_by_stage']['momentum_factors'] = SYMBOLS[2:]
    assert _validated_followup_stage_debt_state(tampered, **validation) is None
