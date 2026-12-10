from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

from app.core.settings import settings
from app.db import session_scope
from app.db_models import MacroContextObservation
from app.macro_context.service import MacroContextService
from app.macro_context.store import MacroContextObservationStore
from sqlalchemy import delete
from tests.test_macro_context_service import FakeWorldBankClient, _InMemoryMacroStore, _SeriesFredClient


def _refresh(observations, *, store=None, force=True, world_bank_enabled=True):
    client = _SeriesFredClient(observations)
    service = MacroContextService(store=store or _InMemoryMacroStore(), world_bank_client=FakeWorldBankClient(), fred_client=client)
    with (
        patch.object(settings, 'macro_context_enabled', True),
        patch.object(settings, 'macro_context_world_bank_enabled', world_bank_enabled),
        patch.object(settings, 'macro_context_fred_enabled', True),
        patch.object(settings, 'fred_api_key', 'test-fred-key'),
        patch.object(settings, 'macro_context_fred_series', ','.join(observations)),
    ):
        return client, service.refresh_context(force=force, trigger='unit_test')


def test_reported_missing_year_ago_cpi_uses_latest_calculable_month_without_failure():
    client, result = _refresh({'CPIAUCSL': [
        ('2026-10-01', '337.476'), ('2026-09-01', '336.298'),
        ('2025-10-01', '.'), ('2025-09-01', '324.245'),
    ]})

    assert result['status'] == 'completed'
    assert result['observations_failed'] == 0
    assert client.limits == {'CPIAUCSL': 15}
    cpi = next(row for row in result['context']['series'] if row['series_id'] == 'CPIAUCSL')
    assert cpi['latest_period'] == '2026-09-01'
    assert cpi['latest_value'] == 3.717
    assert cpi['availability']['latest_provider_period'] == '2026-10-01'
    assert cpi['availability']['status'] == 'fallback_previous_period'
    assert cpi['availability']['unavailable_periods'][0]['base_period'] == '2025-10-01'


def test_valid_missing_base_without_a_usable_pair_is_unavailable_not_failed_or_zero():
    _, result = _refresh({'CPIAUCSL': [('2026-10-01', '337.476'), ('2025-10-01', '.')]})
    assert result['status'] == 'completed'
    assert result['observations_failed'] == 0
    assert result['observations_unavailable'] == 1
    series = next(row for row in result['series_statuses'] if row['series_id'] == 'CPIAUCSL')
    assert series['status'] == 'unavailable' and series['retryable'] is False
    cpi = next(row for row in result['context']['series'] if row['series_id'] == 'CPIAUCSL')
    assert cpi['latest_value'] is None
    assert result['context']['macro_regime_summary']['us_inflation_label'] == 'us_inflation_unknown'


@pytest.mark.parametrize('bad', ['garbage', '', None, 'NaN', 'Infinity', '0', '-1', True])
def test_invalid_base_is_a_real_failure_and_never_falls_back(bad):
    _, result = _refresh({'CPIAUCSL': [
        ('2026-10-01', '337.476'), ('2026-09-01', '336.298'),
        ('2025-10-01', bad), ('2025-09-01', '324.245'),
    ]})
    assert result['observations_failed'] == 1
    assert result['observations_unavailable'] == 0
    assert next(row for row in result['series_statuses'] if row['series_id'] == 'CPIAUCSL')['status'] == 'failed'


def test_newly_released_month_advances_normally_past_the_gap():
    _, result = _refresh({'CPIAUCSL': [
        ('2026-11-01', '337.196'), ('2026-10-01', '337.476'),
        ('2025-11-01', '325.063'), ('2025-10-01', '.'),
    ]})
    assert result['status'] == 'completed' and result['observations_failed'] == 0
    cpi = next(row for row in result['context']['series'] if row['series_id'] == 'CPIAUCSL')
    assert cpi['latest_period'] == '2026-11-01' and cpi['latest_value'] == 3.733
    assert 'availability' not in cpi


def test_valid_no_result_counts_as_processed_in_both_daily_pipeline_paths():
    from app.eod.daily_pipeline_stages import DailyPipelineStageService
    from app.eod.pykrx_pipeline_runner import _extract_result_counts

    _, result = _refresh({'CPIAUCSL': [('2026-10-01', '337.476'), ('2025-10-01', '.')]})
    expected = {'processed': 4, 'total': 4, 'succeeded': 4, 'failed': 0}
    assert _extract_result_counts(result, stage_id='macro_context_refresh') == expected
    assert DailyPipelineStageService._extract_stage_counts(stage_id='macro_context_refresh', result=result) == expected


def test_missing_latest_month_keeps_the_actual_selected_period():
    _, result = _refresh({'CPIAUCSL': [
        ('2026-10-01', '.'), ('2026-09-01', '336.298'),
        ('2025-10-01', '325.0'), ('2025-09-01', '324.245'),
    ]})
    cpi = next(row for row in result['context']['series'] if row['series_id'] == 'CPIAUCSL')
    assert result['observations_failed'] == 0
    assert cpi['latest_period'] == '2026-09-01'
    assert cpi['availability']['selected_period'] == '2026-09-01'
    assert cpi['availability']['unavailable_periods'] == [
        {'period': '2026-10-01', 'reason': 'observation_missing'},
    ]


@pytest.mark.parametrize('rows', [
    [('2026-10-01', '337.476')],
    [('2026-10-01', '.'), ('2026-07-01', '330'), ('2025-06-01', '320')],
    [('2026-10-01', '337.476'), ('2026-09-01', '336.298'),
     ('2026-08-01', '335'), ('2025-10-01', '.'), ('2025-08-01', '323')],
    [('2026-10-02', '337.476'), ('2025-10-01', '324.245')],
    [('2026-10-01', '337.476'), ('2026-10-01', '324.245')],
    [('2025-10-01', '324.245'), ('2026-10-01', '337.476')],
])
def test_incomplete_or_malformed_observation_windows_remain_failures(rows):
    _, result = _refresh({'CPIAUCSL': rows})
    assert result['observations_failed'] == 1
    assert result['observations_unavailable'] == 0


def test_missing_latest_point_does_not_hide_a_truncated_numeric_base_window():
    _, result = _refresh({'CPIAUCSL': [('2026-10-01', '.'), ('2026-09-01', '336.298')]})
    assert result['observations_failed'] == 1
    assert result['observations_unavailable'] == 0


def test_full_requested_window_with_all_calculable_bases_missing_is_not_a_failure():
    periods = [
        '2026-10-01', '2026-09-01', '2026-08-01', '2026-07-01', '2026-06-01',
        '2026-05-01', '2026-04-01', '2026-03-01', '2026-02-01', '2026-01-01',
        '2025-12-01', '2025-11-01', '2025-10-01', '2025-09-01', '2025-08-01',
    ]
    _, result = _refresh({'CPIAUCSL': [(period, '.' if period in periods[-3:] else '330') for period in periods]})
    assert result['status'] == 'completed'
    assert result['observations_unavailable'] == 1
    assert result['observations_failed'] == 0


def test_both_daily_execution_wrappers_preserve_success_and_missing_data_quality():
    from app.eod.daily_pipeline_stages import DailyPipelineStageService
    from app.eod.pykrx_pipeline_runner import _run_daily_macro_context_followup

    _, result = _refresh({'CPIAUCSL': [('2026-10-01', '337.476'), ('2025-10-01', '.')]})
    assert result['context']['status'] == 'partial'
    with patch('app.macro_context.service.macro_context_service.refresh_context', return_value=result):
        scheduled = _run_daily_macro_context_followup(market_date='2026-12-10', enabled=True)
        explicit = DailyPipelineStageService()._execute_stage(
            stage_id='macro_context_refresh', market_date='2026-12-10', symbols=[], markets=None,
            force=False, bypass_prerequisite_gate=False, fs_div='CFS', symbol_limit=None,
            symbol_offset=0, capture_limit=500, retry_cycles=None, feedback_max_cycles=3,
            feedback_outer_batch_size=20, reuse_existing_feedback=True,
        )
    for outcome in (scheduled, explicit):
        assert outcome['status'] == 'completed'
        assert outcome['context']['status'] == 'partial'
        assert outcome['observations_unavailable'] == 1
        assert outcome['observations_failed'] == 0


def test_no_usable_pair_preserves_cached_value_and_records_the_successful_missing_read():
    store = MacroContextObservationStore()
    original = datetime(2026, 12, 9, 20, tzinfo=timezone.utc)
    checked = original + timedelta(hours=25)
    with session_scope() as session:
        session.execute(delete(MacroContextObservation))
    try:
        with patch('app.macro_context.service._utcnow', return_value=original):
            _refresh({'CPIAUCSL': [('2026-09-01', '336.298'), ('2025-09-01', '324.245')]}, store=store)
        store.mark_refresh_failure(source='fred', series_id='CPIAUCSL', failed_at=original + timedelta(minutes=30), reason='old failure')
        with patch('app.macro_context.service._utcnow', return_value=checked):
            _, result = _refresh({'CPIAUCSL': [('2026-10-01', '337.476'), ('2025-10-01', '.')]}, store=store, world_bank_enabled=False)
        cpi = next(row for row in result['context']['series'] if row['series_id'] == 'CPIAUCSL')
        assert cpi['latest_value'] == 3.717 and cpi['latest_period'] == '2026-09-01'
        assert datetime.fromisoformat(cpi['freshness']['fetched_at']) == original
        assert cpi['availability']['status'] == 'cached_previous_period'
        assert cpi['availability']['latest_provider_period'] == '2026-10-01'
        assert cpi['availability']['selected_period'] == '2026-09-01'
        saved = store.load_latest_by_series(series_keys=[('fred', 'CPIAUCSL')])[('fred', 'CPIAUCSL')]
        assert saved.status_detail is None
        assert store.mark_refresh_unavailable(
            source='fred', series_id='CPIAUCSL', checked_at=checked - timedelta(minutes=1),
            availability={'latest_provider_period': '2026-08-01'},
        ) is False
        with (
            patch.object(settings, 'macro_context_fred_enabled', True),
            patch.object(settings, 'fred_api_key', 'test-fred-key'),
            patch.object(settings, 'macro_context_fred_series', 'CPIAUCSL'),
        ):
            historical = MacroContextService(store=store).get_context(as_of_date=original.date(), now=checked)
        prior = next(row for row in historical['series'] if row['series_id'] == 'CPIAUCSL')
        assert prior['latest_value'] == 3.717
        assert 'availability' not in prior
        with (
            patch('app.macro_context.service._utcnow', return_value=checked + timedelta(minutes=1)),
            patch.object(settings, 'macro_context_refresh_min_interval_hours', 24),
        ):
            client, followup = _refresh({'CPIAUCSL': []}, store=store, force=False, world_bank_enabled=False)
        assert followup['status'] == 'skipped'
        assert not client.limits
        reread = next(row for row in followup['context']['series'] if row['series_id'] == 'CPIAUCSL')
        assert reread['availability'] == cpi['availability']
        assert store.mark_refresh_failure(
            source='fred', series_id='CPIAUCSL', failed_at=checked - timedelta(minutes=1),
            reason='older failed request',
        ) is False
        store.mark_refresh_failure(source='fred', series_id='CPIAUCSL', failed_at=checked + timedelta(minutes=2), reason='newer real failure')
        assert store.mark_refresh_unavailable(
            source='fred', series_id='CPIAUCSL', checked_at=checked + timedelta(minutes=1),
            availability={'latest_provider_period': '2026-10-01'},
        ) is False
        saved = store.load_latest_by_series(series_keys=[('fred', 'CPIAUCSL')])[('fred', 'CPIAUCSL')]
        assert 'newer real failure' in saved.status_detail
    finally:
        with session_scope() as session:
            session.execute(delete(MacroContextObservation))
