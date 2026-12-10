import unittest
from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch

from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError, OperationalError

from app.core.settings import settings
from app.db import engine, session_scope
from app.db_models import MacroContextObservation
from app.integrations.fred.client import FREDAPIError
from app.integrations.world_bank.client import WorldBankAPIError
from app.macro_context.service import (
    DEFAULT_WORLD_BANK_SERIES,
    FRED_SOURCE,
    MacroContextService,
    WORLD_BANK_SOURCE,
)
from app.macro_context.store import MacroContextObservationRecord, MacroContextObservationStore


class FakeWorldBankClient:
    def __init__(self, values: dict[str, float] | None = None) -> None:
        self.values = values or {
            'NY.GDP.MKTP.KD.ZG': 2.8,
            'FP.CPI.TOTL.ZG': 2.2,
            'SL.UEM.TOTL.ZS': 2.7,
        }
        self.calls: list[dict] = []

    async def fetch_indicator(self, **kwargs):
        self.calls.append(kwargs)
        indicator = kwargs['indicator']
        return {
            'metadata': {'source': 'fake-world-bank'},
            'rows': [
                {
                    'date': '2024',
                    'value': str(self.values[indicator]),
                    'indicator': {'id': indicator, 'value': DEFAULT_WORLD_BANK_SERIES[indicator].series_name},
                    'country': {'id': 'KOR', 'value': 'Korea, Rep.'},
                }
            ],
            'raw': {},
        }


class FailingFredClient:
    async def fetch_latest_observations(self, **kwargs):  # pragma: no cover - should not be called without key.
        raise AssertionError('FRED should not be called when FRED_API_KEY is missing')


class FakeFredClient:
    async def fetch_latest_observations(self, **kwargs):
        return {
            'observations': [
                {
                    'date': '2026-06-19',
                    'value': '1380.5',
                }
            ]
        }


class EmptyErrorWorldBankClient:
    async def fetch_indicator(self, **kwargs):
        raise WorldBankAPIError()


class EmptyErrorFredClient:
    async def fetch_latest_observations(self, **kwargs):
        raise FREDAPIError()


class UnknownFailureWorldBankClient:
    async def fetch_indicator(self, **kwargs):
        raise RuntimeError('unexpected world bank invariant')


class UnknownFailureFredClient:
    async def fetch_latest_observations(self, **kwargs):
        raise RuntimeError('unexpected fred invariant')


class MalformedDateWorldBankClient:
    async def fetch_indicator(self, **kwargs):
        period = (
            'not-a-date'
            if kwargs['indicator'] == 'NY.GDP.MKTP.KD.ZG'
            else '2024'
        )
        return {
            'metadata': {'source': 'fake-world-bank'},
            'rows': [{'date': period, 'value': '2.5'}],
            'raw': {},
        }


class MalformedDateFredClient:
    async def fetch_latest_observations(self, **kwargs):
        period = (
            'not-a-date'
            if kwargs['series_id'] == 'DEXKOUS'
            else '2026-06-19'
        )
        return {'observations': [{'date': period, 'value': '1380.5'}]}


class MacroContextServiceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        MacroContextObservation.__table__.create(bind=engine, checkfirst=True)

    def setUp(self) -> None:
        self.original_settings = {
            'macro_context_enabled': settings.macro_context_enabled,
            'macro_context_refresh_min_interval_hours': settings.macro_context_refresh_min_interval_hours,
            'macro_context_stale_after_hours': settings.macro_context_stale_after_hours,
            'macro_context_world_bank_enabled': settings.macro_context_world_bank_enabled,
            'macro_context_world_bank_country': settings.macro_context_world_bank_country,
            'macro_context_world_bank_series': settings.macro_context_world_bank_series,
            'macro_context_world_bank_mrnev': settings.macro_context_world_bank_mrnev,
            'macro_context_fred_enabled': settings.macro_context_fred_enabled,
            'macro_context_fred_series': settings.macro_context_fred_series,
            'fred_api_key': settings.fred_api_key,
        }
        settings.macro_context_enabled = True
        settings.macro_context_refresh_min_interval_hours = 24
        settings.macro_context_stale_after_hours = 72
        settings.macro_context_world_bank_enabled = True
        settings.macro_context_world_bank_country = 'KOR'
        settings.macro_context_world_bank_series = 'NY.GDP.MKTP.KD.ZG,FP.CPI.TOTL.ZG,SL.UEM.TOTL.ZS'
        settings.macro_context_world_bank_mrnev = 1
        settings.macro_context_fred_enabled = True
        settings.macro_context_fred_series = 'DEXKOUS'
        settings.fred_api_key = ''
        with session_scope() as session:
            session.execute(delete(MacroContextObservation))

    def tearDown(self) -> None:
        with session_scope() as session:
            session.execute(delete(MacroContextObservation))
        for key, value in self.original_settings.items():
            setattr(settings, key, value)

    def _service(self, world_bank_client: FakeWorldBankClient | None = None) -> MacroContextService:
        return MacroContextService(
            store=MacroContextObservationStore(),
            world_bank_client=world_bank_client or FakeWorldBankClient(),
            fred_client=FailingFredClient(),
        )

    def test_refresh_persists_world_bank_series(self) -> None:
        world_bank = FakeWorldBankClient()
        service = self._service(world_bank)
        now = datetime(2026, 6, 20, 9, tzinfo=timezone.utc)

        with patch('app.macro_context.service._utcnow', return_value=now):
            result = service.refresh_context(force=True, trigger='unit_test')

        self.assertEqual(result['status'], 'partial')
        self.assertEqual(result['observations_upserted'], 3)
        self.assertEqual(result['observations_failed'], 1)
        self.assertEqual(result['source_statuses'][WORLD_BANK_SOURCE]['status'], 'available')
        self.assertEqual(
            result['source_statuses'][FRED_SOURCE]['status'],
            'blocked_missing_credential',
        )
        self.assertEqual(len(world_bank.calls), 3)
        with session_scope() as session:
            row_payloads = [
                {
                    'source': row.source,
                    'series_id': row.series_id,
                    'source_status': row.source_status,
                    'observation_period': row.observation_period,
                    'observation_date': row.observation_date.isoformat(),
                    'value': row.value,
                    'fetched_at': row.fetched_at,
                }
                for row in session.execute(
                    select(MacroContextObservation).order_by(MacroContextObservation.series_id.asc())
                ).scalars().all()
            ]
            count = session.execute(select(func.count(MacroContextObservation.id))).scalar_one()
        self.assertEqual(count, 3)
        self.assertEqual({row['source'] for row in row_payloads}, {WORLD_BANK_SOURCE})
        self.assertEqual({row['source_status'] for row in row_payloads}, {'available'})
        self.assertEqual({row['observation_period'] for row in row_payloads}, {'2024'})
        self.assertEqual({row['observation_date'] for row in row_payloads}, {'2024-12-31'})
        self.assertTrue(all(row['value'] is not None for row in row_payloads))
        self.assertTrue(all(row['fetched_at'] is not None for row in row_payloads))

        context = service.get_context(as_of_date='2026-06-20', now=now)

        self.assertEqual(context['status'], 'available')
        self.assertEqual(
            context['source_statuses'][FRED_SOURCE]['status'],
            'blocked_missing_credential',
        )
        self.assertEqual(context['macro_regime_summary']['growth_label'], 'growth_expansion')
        self.assertEqual(context['macro_regime_summary']['inflation_label'], 'inflation_stable')
        self.assertEqual(context['macro_regime_summary']['labor_label'], 'labor_tight')
        self.assertFalse(context['macro_regime_summary']['llm_generated'])
        self.assertTrue(context['usage_policy']['contextual_input_only'])
        self.assertFalse(context['usage_policy']['direct_buy_sell_signal'])

    def test_refresh_integrity_failure_remains_fatal(self) -> None:
        service = self._service()
        integrity_error = IntegrityError(
            'insert into macro_context_observations',
            {},
            RuntimeError('constraint violation'),
        )

        with (
            patch.object(
                service.store,
                'upsert_observation',
                side_effect=integrity_error,
            ),
            self.assertRaises(IntegrityError),
        ):
            service.refresh_context(force=True, trigger='unit_test')

    def test_refresh_operational_failure_remains_fatal(self) -> None:
        settings.macro_context_world_bank_series = 'NY.GDP.MKTP.KD.ZG'
        settings.macro_context_fred_enabled = False
        service = self._service()
        operational_error = OperationalError(
            'insert into macro_context_observations',
            {},
            RuntimeError('database unavailable'),
        )

        with (
            patch.object(
                service.store,
                'upsert_observation',
                side_effect=operational_error,
            ),
            self.assertRaises(OperationalError),
        ):
            service.refresh_context(force=True, trigger='unit_test')

    def test_context_read_integrity_failure_remains_fatal(self) -> None:
        service = self._service()
        integrity_error = IntegrityError(
            'select from macro_context_observations',
            {},
            RuntimeError('corrupt row'),
        )

        with (
            patch.object(
                service.store,
                'load_latest_by_series',
                side_effect=integrity_error,
            ),
            self.assertRaises(IntegrityError),
        ):
            service.get_context(as_of_date='2026-06-20')

    def test_context_read_operational_failure_remains_fatal(self) -> None:
        service = self._service()
        operational_error = OperationalError(
            'select from macro_context_observations',
            {},
            RuntimeError('database unavailable'),
        )

        with (
            patch.object(
                service.store,
                'load_latest_by_series',
                side_effect=operational_error,
            ),
            self.assertRaises(OperationalError),
        ):
            service.get_context(as_of_date='2026-06-20')

    def test_enabled_keyed_provider_without_credential_is_configuration_blocked(self) -> None:
        service = self._service()

        result = service.refresh_context(force=True, trigger='unit_test')

        self.assertEqual(result['status'], 'partial')
        self.assertEqual(
            result['source_statuses'][FRED_SOURCE],
            {
                'status': 'blocked_missing_credential',
                'reason': 'FRED_API_KEY is not configured',
                'series_count': 1,
                'observations_upserted': 0,
                'observations_failed': 1,
                'retryable': False,
                'action_required': 'configure_fred_api_key',
            },
        )
        self.assertEqual(result['observations_failed'], 1)
        self.assertEqual(
            result['series_statuses'][-1],
            {
                'source': FRED_SOURCE,
                'series_id': 'DEXKOUS',
                'status': 'blocked_missing_credential',
                'reason': 'FRED_API_KEY is not configured',
                'retryable': False,
                'action_required': 'configure_fred_api_key',
            },
        )
        self.assertEqual(
            service._configured_source_statuses()[FRED_SOURCE],
            {
                'status': 'blocked_missing_credential',
                'reason': 'FRED_API_KEY is not configured',
                'retryable': False,
                'action_required': 'configure_fred_api_key',
            },
        )

    def test_world_bank_failure_reports_retry_contract_with_nonblank_reason(self) -> None:
        settings.macro_context_world_bank_series = 'NY.GDP.MKTP.KD.ZG'
        settings.macro_context_fred_enabled = False
        service = self._service(EmptyErrorWorldBankClient())
        now = datetime(2026, 6, 20, 9, tzinfo=timezone.utc)
        config = DEFAULT_WORLD_BANK_SERIES['NY.GDP.MKTP.KD.ZG']
        service.store.upsert_observation(
            source=WORLD_BANK_SOURCE,
            series_id=config.series_id,
            series_name=config.series_name,
            country_code='KOR',
            observation_period='2024',
            observation_date=date(2024, 12, 31),
            value=2.8,
            unit=config.unit,
            frequency=config.frequency,
            fetched_at=now - timedelta(hours=1),
            source_status='available',
        )

        with patch('app.macro_context.service._utcnow', return_value=now):
            result = service.refresh_context(force=True, trigger='unit_test')

        self.assertEqual(result['status'], 'unavailable')
        self.assertEqual(result['observations_failed'], 1)
        self.assertEqual(
            result['series_statuses'][0],
            {
                'source': WORLD_BANK_SOURCE,
                'series_id': 'NY.GDP.MKTP.KD.ZG',
                'status': 'failed',
                'reason': 'WorldBankAPIError',
                'error_type': 'WorldBankAPIError',
                'retryable': True,
                'action_required': 'automatic_retry_pending',
            },
        )
        self.assertEqual(result['context']['status'], 'available')
        self.assertEqual(result['context']['series'][0]['latest_value'], 2.8)
        latest = service.store.load_latest_by_series(
            series_keys=[(WORLD_BANK_SOURCE, config.series_id)],
            as_of_date=now.date(),
        )
        self.assertEqual(
            latest[(WORLD_BANK_SOURCE, config.series_id)].status_detail,
            f'refresh_failed_at={now.isoformat()}; WorldBankAPIError',
        )

    def test_unknown_world_bank_failure_remains_fatal(self) -> None:
        settings.macro_context_world_bank_series = 'NY.GDP.MKTP.KD.ZG'
        settings.macro_context_fred_enabled = False
        service = self._service(UnknownFailureWorldBankClient())

        with self.assertRaisesRegex(
            RuntimeError,
            'unexpected world bank invariant',
        ):
            service.refresh_context(force=True, trigger='unit_test')

    def test_invalid_world_bank_period_isolated_from_sibling_series(
        self,
    ) -> None:
        settings.macro_context_world_bank_series = (
            'NY.GDP.MKTP.KD.ZG,FP.CPI.TOTL.ZG'
        )
        settings.macro_context_fred_enabled = False
        service = self._service(MalformedDateWorldBankClient())

        result = service.refresh_context(force=True, trigger='unit_test')

        self.assertEqual(result['status'], 'partial')
        self.assertEqual(result['observations_upserted'], 1)
        self.assertEqual(result['observations_failed'], 1)
        self.assertEqual(
            [item['status'] for item in result['series_statuses']],
            ['failed', 'available', 'disabled'],
        )
        self.assertIn(
            'invalid observation period',
            result['series_statuses'][0]['reason'],
        )

    def test_unknown_world_bank_failure_checkpoint_error_remains_fatal(
        self,
    ) -> None:
        settings.macro_context_world_bank_series = 'NY.GDP.MKTP.KD.ZG'
        settings.macro_context_fred_enabled = False
        service = self._service(EmptyErrorWorldBankClient())

        with (
            patch.object(
                service.store,
                'mark_refresh_failure',
                side_effect=RuntimeError('failure checkpoint invariant'),
            ),
            self.assertRaisesRegex(
                RuntimeError,
                'failure checkpoint invariant',
            ),
        ):
            service.refresh_context(force=True, trigger='unit_test')

    def test_fred_failure_reports_retry_contract_with_nonblank_reason(self) -> None:
        settings.macro_context_world_bank_enabled = False
        settings.fred_api_key = 'test-fred-key'
        service = MacroContextService(
            store=MacroContextObservationStore(),
            world_bank_client=FakeWorldBankClient(),
            fred_client=EmptyErrorFredClient(),
        )

        result = service.refresh_context(force=True, trigger='unit_test')

        self.assertEqual(result['status'], 'unavailable')
        self.assertEqual(result['observations_failed'], 1)
        self.assertEqual(
            result['series_statuses'][0],
            {
                'source': FRED_SOURCE,
                'series_id': 'DEXKOUS',
                'status': 'failed',
                'reason': 'FREDAPIError',
                'error_type': 'FREDAPIError',
                'retryable': True,
                'action_required': 'automatic_retry_pending',
            },
        )

    def test_fred_operational_failure_remains_fatal(self) -> None:
        settings.macro_context_world_bank_enabled = False
        settings.fred_api_key = 'test-fred-key'
        service = MacroContextService(
            store=MacroContextObservationStore(),
            world_bank_client=FakeWorldBankClient(),
            fred_client=FakeFredClient(),
        )
        operational_error = OperationalError(
            'insert into macro_context_observations',
            {},
            RuntimeError('database unavailable'),
        )

        with (
            patch.object(
                service.store,
                'upsert_observation',
                side_effect=operational_error,
            ),
            self.assertRaises(OperationalError),
        ):
            service.refresh_context(force=True, trigger='unit_test')

    def test_unknown_fred_failure_remains_fatal(self) -> None:
        settings.macro_context_world_bank_enabled = False
        settings.fred_api_key = 'test-fred-key'
        service = MacroContextService(
            store=MacroContextObservationStore(),
            world_bank_client=FakeWorldBankClient(),
            fred_client=UnknownFailureFredClient(),
        )

        with self.assertRaisesRegex(RuntimeError, 'unexpected fred invariant'):
            service.refresh_context(force=True, trigger='unit_test')

    def test_invalid_fred_date_isolated_from_sibling_series(self) -> None:
        settings.macro_context_world_bank_enabled = False
        settings.macro_context_fred_series = 'DEXKOUS,UNRATE'
        settings.fred_api_key = 'test-fred-key'
        service = MacroContextService(
            store=MacroContextObservationStore(),
            world_bank_client=FakeWorldBankClient(),
            fred_client=MalformedDateFredClient(),
        )

        result = service.refresh_context(force=True, trigger='unit_test')

        self.assertEqual(result['status'], 'partial')
        self.assertEqual(result['observations_upserted'], 1)
        self.assertEqual(result['observations_failed'], 1)
        self.assertEqual(
            [item['status'] for item in result['series_statuses']],
            ['failed', 'available'],
        )
        self.assertIn(
            'invalid observation date',
            result['series_statuses'][0]['reason'],
        )

    def test_unknown_fred_failure_checkpoint_error_remains_fatal(self) -> None:
        settings.macro_context_world_bank_enabled = False
        settings.fred_api_key = 'test-fred-key'
        service = MacroContextService(
            store=MacroContextObservationStore(),
            world_bank_client=FakeWorldBankClient(),
            fred_client=EmptyErrorFredClient(),
        )

        with (
            patch.object(
                service.store,
                'mark_refresh_failure',
                side_effect=RuntimeError('failure checkpoint invariant'),
            ),
            self.assertRaisesRegex(
                RuntimeError,
                'failure checkpoint invariant',
            ),
        ):
            service.refresh_context(force=True, trigger='unit_test')

    def test_get_context_marks_stale_data(self) -> None:
        settings.macro_context_stale_after_hours = 24
        service = self._service()
        now = datetime(2026, 6, 20, 9, tzinfo=timezone.utc)
        old_fetched_at = now - timedelta(days=4)
        for series_id, config in DEFAULT_WORLD_BANK_SERIES.items():
            service.store.upsert_observation(
                source=WORLD_BANK_SOURCE,
                series_id=series_id,
                series_name=config.series_name,
                country_code='KOR',
                observation_period='2024',
                observation_date='2024-12-31',
                value=2.0,
                unit=config.unit,
                frequency=config.frequency,
                fetched_at=old_fetched_at,
                source_status='available',
            )

        context = service.get_context(as_of_date='2026-06-20', now=now)

        self.assertEqual(context['status'], 'stale')
        self.assertEqual(context['freshness']['status'], 'stale')
        self.assertEqual(context['macro_regime_summary']['freshness_label'], 'macro_context_stale')
        self.assertEqual(
            {item['freshness']['freshness_status'] for item in context['series']},
            {'stale'},
        )

    def test_get_context_excludes_rows_fetched_after_historical_as_of_date(self) -> None:
        service = self._service()
        fetched_after_replay = datetime(2026, 6, 19, 12, tzinfo=timezone.utc)
        now = datetime(2026, 6, 20, 9, tzinfo=timezone.utc)
        for series_id, config in DEFAULT_WORLD_BANK_SERIES.items():
            service.store.upsert_observation(
                source=WORLD_BANK_SOURCE,
                series_id=series_id,
                series_name=config.series_name,
                country_code='KOR',
                observation_period='2024',
                observation_date='2024-12-31',
                value=2.0,
                unit=config.unit,
                frequency=config.frequency,
                fetched_at=fetched_after_replay,
                source_status='available',
            )

        historical_context = service.get_context(as_of_date='2025-01-01', now=now)

        self.assertEqual(historical_context['status'], 'unavailable')
        self.assertIsNone(historical_context['latest_fetched_at'])
        self.assertTrue(historical_context['freshness']['knowledge_cutoff_applied'])
        self.assertEqual(historical_context['freshness']['knowledge_cutoff_at'], '2025-01-02T00:00:00+00:00')
        self.assertEqual(historical_context['freshness']['status'], 'unavailable')
        self.assertEqual(historical_context['macro_regime_summary']['freshness_label'], 'macro_context_unavailable')
        self.assertEqual(historical_context['source_statuses'][WORLD_BANK_SOURCE]['status'], 'unavailable')
        self.assertEqual(historical_context['source_statuses'][WORLD_BANK_SOURCE]['available_count'], 0)
        self.assertEqual(historical_context['source_statuses'][WORLD_BANK_SOURCE]['missing_count'], 3)
        self.assertEqual({item['status'] for item in historical_context['series']}, {'missing'})
        self.assertTrue(all(item['latest_value'] is None for item in historical_context['series']))

        current_context = service.get_context(as_of_date='2026-06-20', now=now)

        self.assertEqual(current_context['status'], 'available')
        self.assertFalse(current_context['freshness']['knowledge_cutoff_applied'])
        self.assertEqual({item['status'] for item in current_context['series']}, {'available'})

    def test_get_context_reports_partial_when_cutoff_excludes_one_historical_series(self) -> None:
        service = self._service()
        now = datetime(2025, 1, 3, tzinfo=timezone.utc)
        fetched_before_cutoff = datetime(2025, 1, 1, 12, tzinfo=timezone.utc)
        fetched_after_cutoff = datetime(2026, 6, 19, 12, tzinfo=timezone.utc)
        excluded_series_id = 'NY.GDP.MKTP.KD.ZG'
        for series_id, config in DEFAULT_WORLD_BANK_SERIES.items():
            service.store.upsert_observation(
                source=WORLD_BANK_SOURCE,
                series_id=series_id,
                series_name=config.series_name,
                country_code='KOR',
                observation_period='2024',
                observation_date=date(2024, 12, 31),
                value=2.0,
                unit=config.unit,
                frequency=config.frequency,
                fetched_at=fetched_after_cutoff if series_id == excluded_series_id else fetched_before_cutoff,
                source_status='available',
            )

        context = service.get_context(as_of_date=date(2025, 1, 1), now=now)
        series_by_id = {item['series_id']: item for item in context['series']}

        self.assertEqual(context['status'], 'partial')
        self.assertEqual(context['freshness']['status'], 'partial')
        self.assertTrue(context['freshness']['knowledge_cutoff_applied'])
        self.assertEqual(context['macro_regime_summary']['freshness_label'], 'macro_context_partial')
        self.assertEqual(context['source_statuses'][WORLD_BANK_SOURCE]['status'], 'partial')
        self.assertEqual(context['source_statuses'][WORLD_BANK_SOURCE]['available_count'], 2)
        self.assertEqual(context['source_statuses'][WORLD_BANK_SOURCE]['missing_count'], 1)
        self.assertEqual(series_by_id[excluded_series_id]['status'], 'missing')
        self.assertIsNone(series_by_id[excluded_series_id]['latest_value'])


if __name__ == '__main__':
    unittest.main()


class _InMemoryMacroStore:
    def __init__(self) -> None:
        self.records: dict[tuple[str, str], MacroContextObservationRecord] = {}

    def latest_fetched_at(self):
        return max((record.fetched_at for record in self.records.values()), default=None)

    def load_latest_by_series(self, *, series_keys, as_of_date=None, fetched_at_before=None):
        return {
            key: self.records[key]
            for key in series_keys
            if key in self.records
            and (as_of_date is None or self.records[key].observation_date <= as_of_date)
            and (fetched_at_before is None or self.records[key].fetched_at < fetched_at_before)
        }

    def upsert_observation(self, **values):
        observation_date = values['observation_date']
        if isinstance(observation_date, str):
            observation_date = date.fromisoformat(observation_date)
        record = MacroContextObservationRecord(
            id=len(self.records) + 1,
            source=values['source'],
            series_id=values['series_id'],
            series_name=values.get('series_name'),
            country_code=values.get('country_code'),
            observation_period=values['observation_period'],
            observation_date=observation_date,
            value=float(values['value']),
            unit=values.get('unit'),
            frequency=values.get('frequency'),
            fetched_at=values['fetched_at'],
            source_status=values['source_status'],
            status_detail=values.get('status_detail'),
            payload=values.get('payload'),
            created_at=None,
            updated_at=None,
        )
        self.records[(record.source, record.series_id)] = record
        return record

    def mark_refresh_failure(self, *, source, series_id, failed_at, reason):
        key = (source, series_id)
        record = self.records.get(key)
        if record is None:
            return False
        if record.fetched_at >= failed_at:
            return False
        self.records[key] = MacroContextObservationRecord(
            **{
                **record.__dict__,
                'status_detail': (
                    f'refresh_failed_at={failed_at.isoformat()}; {reason}'
                ),
            }
        )
        return True

    def mark_refresh_unavailable(self, *, source, series_id, checked_at, availability):
        key = (source, series_id)
        record = self.records.get(key)
        if record is None or record.fetched_at >= checked_at:
            return False
        payload = dict(record.payload or {})
        raw = dict(payload.get('raw_observation') or {})
        raw['yoy_availability'] = {
            **availability, 'status': 'cached_previous_period',
            'selected_period': record.observation_period, 'checked_at': checked_at.isoformat(),
        }
        payload['raw_observation'] = raw
        self.records[key] = MacroContextObservationRecord(**{**record.__dict__, 'payload': payload, 'status_detail': None})
        return True


class _OnceFailingWorldBankClient(FakeWorldBankClient):
    def __init__(self, failed_series_id: str) -> None:
        super().__init__()
        self.failed_series_id = failed_series_id
        self.failed_once = False

    async def fetch_indicator(self, **kwargs):
        self.calls.append(kwargs)
        if kwargs['indicator'] == self.failed_series_id and not self.failed_once:
            self.failed_once = True
            raise WorldBankAPIError('temporary provider error')
        indicator = kwargs['indicator']
        return {
            'metadata': {'source': 'fake-world-bank'},
            'rows': [{'date': '2024', 'value': str(self.values[indicator])}],
            'raw': {},
        }


def test_partial_refresh_retries_only_missing_series_inside_global_cooldown() -> None:
    failed_series_id = 'FP.CPI.TOTL.ZG'
    store = _InMemoryMacroStore()
    world_bank = _OnceFailingWorldBankClient(failed_series_id)
    service = MacroContextService(
        store=store,
        world_bank_client=world_bank,
        fred_client=FailingFredClient(),
    )
    first_now = datetime(2026, 6, 20, 9, tzinfo=timezone.utc)
    second_now = first_now + timedelta(hours=1)

    with (
        patch.object(settings, 'macro_context_enabled', True),
        patch.object(settings, 'macro_context_refresh_min_interval_hours', 24),
        patch.object(settings, 'macro_context_stale_after_hours', 72),
        patch.object(settings, 'macro_context_world_bank_enabled', True),
        patch.object(
            settings,
            'macro_context_world_bank_series',
            'NY.GDP.MKTP.KD.ZG,FP.CPI.TOTL.ZG,SL.UEM.TOTL.ZS',
        ),
        patch.object(settings, 'macro_context_fred_enabled', False),
        patch('app.macro_context.service._utcnow', side_effect=[first_now, second_now]),
    ):
        first = service.refresh_context(force=True, trigger='unit_test')
        calls_after_first = len(world_bank.calls)
        second = service.refresh_context(force=False, trigger='unit_test')

    self_retry_calls = world_bank.calls[calls_after_first:]
    assert first['status'] == 'partial'
    assert second['status'] == 'completed'
    assert second['retry_scope']['missing_or_due_series'] == [[WORLD_BANK_SOURCE, failed_series_id]]
    assert [call['indicator'] for call in self_retry_calls] == [failed_series_id]


def test_partial_refresh_retries_failed_series_with_prior_success_inside_cooldown() -> None:
    failed_series_id = 'FP.CPI.TOTL.ZG'
    store = _InMemoryMacroStore()
    world_bank = _OnceFailingWorldBankClient(failed_series_id)
    world_bank.failed_once = True
    service = MacroContextService(
        store=store,
        world_bank_client=world_bank,
        fred_client=FailingFredClient(),
    )
    first_now = datetime(2026, 6, 20, 9, tzinfo=timezone.utc)
    failed_now = first_now + timedelta(hours=1)
    retry_now = failed_now + timedelta(hours=1)

    with (
        patch.object(settings, 'macro_context_enabled', True),
        patch.object(settings, 'macro_context_refresh_min_interval_hours', 24),
        patch.object(settings, 'macro_context_stale_after_hours', 72),
        patch.object(settings, 'macro_context_world_bank_enabled', True),
        patch.object(
            settings,
            'macro_context_world_bank_series',
            'NY.GDP.MKTP.KD.ZG,FP.CPI.TOTL.ZG,SL.UEM.TOTL.ZS',
        ),
        patch.object(settings, 'macro_context_fred_enabled', False),
        patch(
            'app.macro_context.service._utcnow',
            side_effect=[first_now, failed_now, retry_now],
        ),
    ):
        baseline = service.refresh_context(force=True, trigger='unit_test')
        world_bank.failed_once = False
        partial = service.refresh_context(force=True, trigger='unit_test')
        calls_after_partial = len(world_bank.calls)
        retry = service.refresh_context(force=False, trigger='unit_test')

    retry_calls = world_bank.calls[calls_after_partial:]
    assert baseline['status'] == 'completed'
    assert partial['status'] == 'partial'
    assert retry['status'] == 'completed'
    assert retry['retry_scope']['missing_or_due_series'] == [
        [WORLD_BANK_SOURCE, failed_series_id]
    ]
    assert [call['indicator'] for call in retry_calls] == [failed_series_id]
    assert store.records[(WORLD_BANK_SOURCE, failed_series_id)].status_detail is None


class _SeriesFredClient:
    """Returns per-series FRED observations (newest first)."""

    def __init__(self, observations: dict[str, list[tuple[str, str]]]) -> None:
        self.observations = observations
        self.limits: dict[str, int] = {}

    async def fetch_latest_observations(self, *, series_id: str, limit: int = 1):
        self.limits[series_id] = limit
        return {
            'observations': [
                {'date': day, 'value': value}
                for day, value in self.observations[series_id]
            ]
        }


def _global_macro_refresh(observations: dict[str, list[tuple[str, str]]]):
    client = _SeriesFredClient(observations)
    service = MacroContextService(
        store=_InMemoryMacroStore(),
        world_bank_client=FakeWorldBankClient(),
        fred_client=client,
    )
    with (
        patch.object(settings, 'macro_context_enabled', True),
        patch.object(settings, 'macro_context_world_bank_enabled', False),
        patch.object(settings, 'macro_context_fred_enabled', True),
        patch.object(settings, 'fred_api_key', 'test-fred-key'),
        patch.object(settings, 'macro_context_fred_series', ','.join(observations)),
    ):
        result = service.refresh_context(force=True, trigger='unit_test')
    return client, result


def test_us_cpi_is_stored_as_year_over_year_change_not_index_level() -> None:
    monthly = [(f'2026-{month:02d}-01', str(320.0 + month)) for month in range(9, 0, -1)]
    monthly += [(f'2025-{month:02d}-01', str(310.0 + month)) for month in range(12, 8, -1)]
    client, result = _global_macro_refresh({'CPIAUCSL': monthly})

    assert result['observations_failed'] == 0
    assert client.limits['CPIAUCSL'] == 15
    cpi = next(item for item in result['context']['series'] if item['series_id'] == 'CPIAUCSL')
    # 2026-09 = 329.0 against 2025-09 = 319.0
    assert cpi['latest_value'] == round((329.0 / 319.0 - 1) * 100, 3)
    assert cpi['unit'] == 'percent YoY'
    assert result['context']['macro_regime_summary']['us_inflation_label'] == 'us_inflation_above_target'


def test_us_cpi_without_a_base_month_fails_that_series_only() -> None:
    _, result = _global_macro_refresh(
        {
            'CPIAUCSL': [('2026-09-01', '329.0'), ('2026-08-01', '328.0')],
            'UNRATE': [('2026-09-01', '4.3')],
        }
    )

    statuses = {item['series_id']: item for item in result['series_statuses']}
    assert statuses['CPIAUCSL']['status'] == 'failed'
    assert 'YoY' in statuses['CPIAUCSL']['reason']
    assert statuses['UNRATE']['status'] == 'available'


def test_global_risk_labels_from_fred_drivers() -> None:
    def labels(vix: str, hy: str, curve: str) -> dict:
        _, result = _global_macro_refresh(
            {
                'VIXCLS': [('2026-11-05', vix)],
                'BAMLH0A0HYM2': [('2026-11-05', hy)],
                'T10Y2Y': [('2026-11-05', curve)],
                'DGS10': [('2026-11-05', '4.84')],
                'DCOILWTICO': [('2026-11-03', '.'), ('2026-11-02', '61.5')],
            }
        )
        return result['context']['macro_regime_summary']

    stressed = labels('31.2', '3.1', '-0.2')
    assert stressed['risk_label'] == 'risk_stress'
    assert stressed['global_risk_label'] == 'global_risk_off'
    assert stressed['us_curve_label'] == 'curve_inverted'
    assert stressed['us_10y_label'] == 'us_10y_high'
    # FRED's '.' placeholder is skipped for the latest numeric value.
    assert stressed['oil_label'] == 'oil_normal'

    calm = labels('13.0', '3.0', '0.8')
    assert calm['global_risk_label'] == 'global_risk_on'
    assert calm['us_curve_label'] == 'curve_normal'

    caution = labels('22.0', '4.0', '0.3')
    assert caution['global_risk_label'] == 'global_risk_caution'
    assert caution['us_curve_label'] == 'curve_flat'
    assert caution['us_policy_label'] == 'us_policy_unknown'


def test_stale_risk_series_do_not_produce_a_risk_on_label() -> None:
    from app.macro_context.service import _global_labels

    calm = {
        'risk': {'status': 'available', 'latest_value': 12.0},
        'credit': {'status': 'available', 'latest_value': 3.0},
    }
    assert _global_labels(calm)['global_risk_label'] == 'global_risk_on'

    stale = {key: {**item, 'status': 'stale'} for key, item in calm.items()}
    labels = _global_labels(stale)
    assert labels['risk_label'] == 'risk_unknown'
    assert labels['credit_label'] == 'credit_unknown'
    assert labels['global_risk_label'] == 'global_risk_unknown'

    one_stale = {'risk': calm['risk'], 'credit': {**calm['credit'], 'status': 'stale'}}
    assert _global_labels(one_stale)['global_risk_label'] == 'global_risk_neutral'
