import asyncio
import threading
import unittest
from copy import deepcopy
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import patch

from sqlalchemy import delete

from app.brokers.kis.client import KISClient, KISClientError
from app.core.settings import settings
from app.db import engine, session_scope
from app.db_models import CurrentMarketSnapshotCache
from app.fx.snapshot_store import FXRateSnapshotRecord
from app.integrations.fx.client import KoreaEximAPIError
from app.market.snapshot import (
    MARKET_SNAPSHOT_TARGETS,
    MarketSnapshotConfigurationError,
    MarketSnapshotService,
    MarketSnapshotUnavailableError,
    MarketSnapshotUpstreamError,
    _parse_float,
    _parse_int,
)
from app.market.snapshot_store import (
    MarketSnapshotCacheRecord, MarketSnapshotCacheStore, merge_market_snapshot_optional_legs,
)
from app.orders.next_open_execution import (
    _run_live_market_snapshot_refresher_on_loop,
)


def test_market_snapshot_numeric_parsers_reject_nonfinite_values() -> None:
    for value in ('NaN', 'Infinity', '-Infinity', float('nan'), float('inf')):
        with unittest.TestCase().assertRaises(MarketSnapshotUpstreamError):
            _parse_float(value, field_name='test_float')
        with unittest.TestCase().assertRaises(MarketSnapshotUpstreamError):
            _parse_int(value, field_name='test_int')


def test_market_snapshot_integer_parser_rejects_fractional_and_exponent_values() -> None:
    for value in ('1.9', '-2.5', '1e3', '1E+3', '1,23', '1,234.5'):
        with unittest.TestCase().assertRaises(MarketSnapshotUpstreamError):
            _parse_int(value, field_name='test_int')

    for value, expected in (('1,234', 1234), ('1.0', 1), ('-2.000', -2)):
        with unittest.TestCase().subTest(value=value):
            assert _parse_int(value, field_name='test_int') == expected


class FakeKISClient:
    def __init__(self) -> None:
        self.index_calls: list[str] = []
        self.index_time_calls: list[str] = []
        self.flow_calls: list[tuple[str, str]] = []
        self.token_calls = 0
        self.provider_business_date = '20260429'
        self.provider_session_time = '100500'

    async def issue_access_token(self, force_refresh: bool = False) -> dict:
        self.token_calls += 1
        return {'access_token': 'token', 'cached': False}

    async def fetch_market_index_price(self, *, index_code: str) -> dict:
        self.index_calls.append(index_code)
        if index_code == '0001':
            return {
                'output': {
                    'bstp_nmix_prpr': '2642.07',
                    'bstp_nmix_prdy_vrss': '2.78',
                    'bstp_nmix_prdy_ctrt': '0.11',
                    'bstp_nmix_oprc': '2651.63',
                    'bstp_nmix_hgpr': '2653.87',
                    'bstp_nmix_lwpr': '2634.29',
                    'acml_vol': '305715',
                    'acml_tr_pbmn': '4736153',
                    'prdy_tr_pbmn': '18944612',
                    'uplm_issu_cnt': '3',
                    'ascn_issu_cnt': '512',
                    'stnr_issu_cnt': '94',
                    'down_issu_cnt': '330',
                    'lslm_issu_cnt': '1',
                }
            }
        return {
            'output': {
                'bstp_nmix_prpr': '857.60',
                'bstp_nmix_prdy_vrss': '-1.61',
                'bstp_nmix_prdy_ctrt': '-0.19',
                'bstp_nmix_oprc': '863.69',
                'bstp_nmix_hgpr': '864.24',
                'bstp_nmix_lwpr': '854.72',
                'acml_vol': '1312496',
                'acml_tr_pbmn': '11507962',
                'prdy_tr_pbmn': '46031848',
                'uplm_issu_cnt': '7',
                'ascn_issu_cnt': '828',
                'stnr_issu_cnt': '94',
                'down_issu_cnt': '716',
                'lslm_issu_cnt': '2',
            }
        }

    async def fetch_market_index_time_series(self, *, index_code: str) -> dict:
        self.index_time_calls.append(index_code)
        return {
            'output1': {},
            'output2': [
                {
                    'stck_bsop_date': self.provider_business_date,
                    'stck_cntg_hour': self.provider_session_time,
                    'bstp_nmix_prpr': '2642.07' if index_code == '0001' else '857.60',
                    'acml_tr_pbmn': '4736153' if index_code == '0001' else '11507962',
                }
            ],
        }

    async def fetch_investor_time_by_market(self, *, market_code: str, sector_code: str) -> dict:
        self.flow_calls.append((market_code, sector_code))
        if market_code == 'KSP':
            return {
                'output': [
                    {
                        'frgn_ntby_qty': '-5290',
                        'frgn_ntby_tr_pbmn': '-1455933',
                        'orgn_ntby_qty': '720',
                        'orgn_ntby_tr_pbmn': '283792',
                    }
                ]
            }
        return {
            'output': [
                {
                    'frgn_ntby_qty': '-18565',
                    'frgn_ntby_tr_pbmn': '-211205',
                    'orgn_ntby_qty': '-4738',
                    'orgn_ntby_tr_pbmn': '-304502',
                }
            ]
        }


class RecordingKISClient(KISClient):
    def __init__(self) -> None:
        super().__init__(use_mock=False)
        self.request: tuple[str, str, dict] | None = None

    async def _get(self, path: str, *, tr_id: str, params: dict) -> dict:
        self.request = (path, tr_id, dict(params))
        return {'output1': {}, 'output2': []}


class FailingFlowKISClient(FakeKISClient):
    async def fetch_investor_time_by_market(self, *, market_code: str, sector_code: str) -> dict:
        self.flow_calls.append((market_code, sector_code))
        raise KISClientError('flow unavailable')


class FailingIndexObservationKISClient(FakeKISClient):
    async def fetch_market_index_time_series(self, *, index_code: str) -> dict:
        self.index_time_calls.append(index_code)
        raise KISClientError('index observation unavailable')


class MismatchedIndexObservationKISClient(FakeKISClient):
    async def fetch_market_index_time_series(self, *, index_code: str) -> dict:
        payload = await super().fetch_market_index_time_series(index_code=index_code)
        payload['output2'][0]['bstp_nmix_prpr'] = '2500.00'
        return payload


class PriorSessionIndexObservationKISClient(FakeKISClient):
    async def fetch_market_index_time_series(self, *, index_code: str) -> dict:
        payload = await super().fetch_market_index_time_series(index_code=index_code)
        payload['output2'][0]['stck_bsop_date'] = '20260428'
        return payload


class AfterHoursIndexObservationKISClient(FakeKISClient):
    def __init__(self) -> None:
        super().__init__()
        self.provider_session_time = '153000'


class BlockingKISClient(FakeKISClient):
    def __init__(self) -> None:
        super().__init__()
        self.index_started = asyncio.Event()
        self.release_index = asyncio.Event()

    async def fetch_market_index_price(self, *, index_code: str) -> dict:
        result = await super().fetch_market_index_price(index_code=index_code)
        self.index_started.set()
        await self.release_index.wait()
        return result


class ReceiptTimedKISClient(FakeKISClient):
    def __init__(self, *, clock: dict[str, datetime], receipt_at: datetime) -> None:
        super().__init__()
        self.clock = clock
        self.receipt_at = receipt_at

    async def fetch_market_index_time_series(self, *, index_code: str) -> dict:
        payload = await super().fetch_market_index_time_series(index_code=index_code)
        self.clock['now'] = self.receipt_at
        return payload


class BracketedIndexKISClient(FakeKISClient):
    def __init__(
        self,
        *,
        clock: dict[str, datetime],
        before_turnover: int,
        bar_turnover: int,
        after_turnover: int,
        before_price: str = '2642.07',
        bar_price: str = '2640.50',
        after_price: str = '2643.10',
        provider_session_time: str = '100510',
    ) -> None:
        super().__init__()
        self.clock = clock
        self.before_turnover = before_turnover
        self.bar_turnover = bar_turnover
        self.after_turnover = after_turnover
        self.before_price = before_price
        self.bar_price = bar_price
        self.after_price = after_price
        self.provider_session_time = provider_session_time
        self.current_call_count = 0

    async def fetch_market_index_price(self, *, index_code: str) -> dict:
        payload = await super().fetch_market_index_price(index_code=index_code)
        self.current_call_count += 1
        if self.current_call_count == 1:
            payload['output']['acml_tr_pbmn'] = str(self.before_turnover)
            payload['output']['bstp_nmix_prpr'] = self.before_price
            self.clock['now'] = datetime.fromisoformat(
                '2026-04-29T10:05:05+09:00'
            )
        else:
            payload['output']['acml_tr_pbmn'] = str(self.after_turnover)
            payload['output']['bstp_nmix_prpr'] = self.after_price
            self.clock['now'] = datetime.fromisoformat(
                '2026-04-29T10:05:15+09:00'
            )
        return payload

    async def fetch_market_index_time_series(self, *, index_code: str) -> dict:
        payload = await super().fetch_market_index_time_series(
            index_code=index_code
        )
        payload['output2'][0]['acml_tr_pbmn'] = str(self.bar_turnover)
        payload['output2'][0]['bstp_nmix_prpr'] = self.bar_price
        return payload


class RecheckedIndexKISClient(FakeKISClient):
    def __init__(self, *, clock: dict[str, datetime]) -> None:
        super().__init__()
        self.clock = clock
        self.current_rows: list[dict | Exception] = [
            {'acml_tr_pbmn': '4736153'},
            {'acml_tr_pbmn': '4736170'},
            {'acml_tr_pbmn': '4736190', 'bstp_nmix_prpr': '2644.10', 'ascn_issu_cnt': '514'},
        ]
        self.observation_rows: list[dict | Exception] = [
            {'stck_cntg_hour': '100510', 'acml_tr_pbmn': '4736175'},
            {'stck_cntg_hour': '100520', 'acml_tr_pbmn': '4736180'},
        ]

    async def fetch_market_index_price(self, *, index_code: str) -> dict:
        payload = await super().fetch_market_index_price(index_code=index_code)
        attempt = self.index_calls.count(index_code) - 1
        row = self.current_rows[attempt]
        if isinstance(row, Exception):
            raise row
        payload['output'].update(row)
        self.clock['now'] = datetime.fromisoformat(
            f'2026-04-29T10:05:{5 + attempt * 10:02d}+09:00'
        )
        return payload

    async def fetch_market_index_time_series(self, *, index_code: str) -> dict:
        payload = await super().fetch_market_index_time_series(index_code=index_code)
        attempt = self.index_time_calls.count(index_code) - 1
        row = self.observation_rows[attempt]
        if isinstance(row, Exception):
            raise row
        payload['output2'][0].update(row)
        return payload


class KISMarketIndexObservationContractTests(unittest.IsolatedAsyncioTestCase):
    async def test_fetch_market_index_time_series_uses_official_intraday_index_contract(self) -> None:
        client = RecordingKISClient()

        result = await client.fetch_market_index_time_series(index_code='0001')

        self.assertEqual(result, {'output1': {}, 'output2': []})
        self.assertEqual(
            client.request,
            (
                '/uapi/domestic-stock/v1/quotations/inquire-time-indexchartprice',
                'FHKUP03500200',
                {
                    'FID_COND_MRKT_DIV_CODE': 'U',
                    'FID_ETC_CLS_CODE': '0',
                    'FID_INPUT_ISCD': '0001',
                    'FID_INPUT_HOUR_1': '60',
                    'FID_PW_DATA_INCU_YN': 'Y',
                },
            ),
        )


class FakeFXService:
    def __init__(self) -> None:
        self.calls: list[dict] = []

    async def get_exchange_rates(self, **kwargs):
        self.calls.append(dict(kwargs))
        return {
            'provider': 'koreaexim',
            'requested_date': '20260429',
            'effective_date': '20260429',
            'fallback_applied': False,
            'currency': kwargs.get('currency'),
            'count': 1,
            'items': [{'currency_code': 'USD', 'exchange_rate': 1444.5}],
        }


class BlockingFXService(FakeFXService):
    def __init__(self) -> None:
        super().__init__()
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def get_exchange_rates(self, **kwargs):
        self.started.set()
        await self.release.wait()
        return await super().get_exchange_rates(**kwargs)


class SequencedFXService:
    def __init__(self, responses: list[dict | Exception]) -> None:
        self.responses = list(responses)
        self.calls: list[dict] = []

    async def get_exchange_rates(self, **kwargs):
        self.calls.append(dict(kwargs))
        if not self.responses:
            raise AssertionError('No more fake FX responses are configured')
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response


def _parse_datetime(value) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if isinstance(value, str):
        return datetime.fromisoformat(value)
    return None


def _parse_date(value) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        normalized = value.strip()
        if len(normalized) == 8 and normalized.isdigit():
            return date.fromisoformat(f'{normalized[:4]}-{normalized[4:6]}-{normalized[6:8]}')
        return date.fromisoformat(normalized)
    raise ValueError(f'Unsupported test date value: {value!r}')


class InMemoryCacheStore:
    def __init__(self) -> None:
        self.record: MarketSnapshotCacheRecord | None = None
        self.claim_result = True
        self.claim_calls: list[dict] = []

    def load(self) -> MarketSnapshotCacheRecord | None:
        return deepcopy(self.record)

    def try_claim_refresh_bucket(self, **kwargs) -> bool:
        self.claim_calls.append(dict(kwargs))
        return self.claim_result

    def save(
        self,
        *,
        payload: dict | None,
        last_refresh_attempted_at: datetime | None,
        last_refresh_succeeded_at: datetime | None,
        last_refresh_status: str,
        last_refresh_error: str | None,
        refresh_trigger: str | None,
        preserve_indices: bool = False,
    ) -> MarketSnapshotCacheRecord:
        created_at = self.record.created_at if self.record is not None else last_refresh_attempted_at
        payload_copy = deepcopy(payload) if isinstance(payload, dict) else None
        if preserve_indices and self.record is not None and self.record.payload is not None and payload_copy is not None:
            payload_copy = merge_market_snapshot_optional_legs(self.record.payload, payload_copy)
            if self.record.last_refresh_attempted_at is not None and (last_refresh_attempted_at is None or self.record.last_refresh_attempted_at > last_refresh_attempted_at):
                last_refresh_attempted_at = self.record.last_refresh_attempted_at
        self.record = MarketSnapshotCacheRecord(
            payload=payload_copy,
            snapshot_status=payload_copy.get('status') if payload_copy is not None else None,
            stale_reason=payload_copy.get('stale_reason') if payload_copy is not None else None,
            as_of=_parse_datetime(payload_copy.get('as_of')) if payload_copy is not None else None,
            last_refresh_attempted_at=last_refresh_attempted_at,
            last_refresh_succeeded_at=last_refresh_succeeded_at,
            last_refresh_status=last_refresh_status,
            last_refresh_error=last_refresh_error,
            refresh_trigger=refresh_trigger,
            created_at=created_at,
            updated_at=last_refresh_attempted_at,
        )
        return deepcopy(self.record)


class InMemoryFXSnapshotStore:
    def __init__(self) -> None:
        self.record: FXRateSnapshotRecord | None = None
        self.saved_records: list[FXRateSnapshotRecord] = []

    def load_latest_usable(
        self,
        *,
        provider: str,
        currency_pair: str,
    ) -> FXRateSnapshotRecord | None:
        if self.record is None:
            return None
        if self.record.provider != provider or self.record.currency_pair != currency_pair:
            return None
        return deepcopy(self.record)

    def upsert_snapshot(
        self,
        *,
        provider: str,
        currency_pair: str,
        base_currency: str,
        quote_currency: str,
        exchange_rate: float,
        requested_date: date | str,
        effective_date: date | str,
        fallback_applied: bool,
        snapshot_status: str,
        stale_reason: str | None,
        detail: str | None,
        payload: dict | None,
        captured_at: datetime | str,
    ) -> FXRateSnapshotRecord:
        captured_dt = _parse_datetime(captured_at)
        assert captured_dt is not None
        created_at = self.record.created_at if self.record is not None else captured_dt
        self.record = FXRateSnapshotRecord(
            provider=provider,
            currency_pair=currency_pair,
            base_currency=base_currency,
            quote_currency=quote_currency,
            exchange_rate=float(exchange_rate),
            requested_date=_parse_date(requested_date),
            effective_date=_parse_date(effective_date),
            fallback_applied=fallback_applied,
            snapshot_status=snapshot_status,
            stale_reason=stale_reason,
            detail=detail,
            payload=deepcopy(payload) if isinstance(payload, dict) else None,
            captured_at=captured_dt,
            created_at=created_at,
            updated_at=captured_dt,
        )
        self.saved_records.append(deepcopy(self.record))
        return deepcopy(self.record)


class MarketSnapshotServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_snapshot_read_keeps_event_loop_running_during_cache_wait(self) -> None:
        loop = asyncio.get_running_loop()
        ready = threading.Event()

        class SlowStore(InMemoryCacheStore):
            def load(self):
                loop.call_soon_threadsafe(ready.set)
                if not ready.wait(timeout=1):
                    raise TimeoutError('event loop blocked by the database read')
                return super().load()

        service = MarketSnapshotService(cache_store=SlowStore())
        settings.kis_use_mock = False
        with self.assertRaisesRegex(MarketSnapshotUnavailableError, 'cache is empty'):
            await service.get_market_snapshot()

    async def test_snapshot_retains_verified_same_session_intraday_context_after_restart(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        cache = InMemoryCacheStore()
        master_symbols = [
            *(SimpleNamespace(symbol=f'P{index:04d}', market='KOSPI') for index in range(940)),
            *(SimpleNamespace(symbol=f'Q{index:04d}', market='KOSDAQ') for index in range(1838)),
        ]
        master_state = SimpleNamespace(
            symbols=master_symbols,
            snapshot=lambda: {
                'market_date': '2026-04-29', 'last_status': 'completed',
                'last_completed_at': '2026-04-29T00:00:00+00:00',
                'symbol_count': 2778, 'kospi_count': 940, 'kosdaq_count': 1838,
            },
        )
        with patch('app.market.snapshot.master_refresh_state', master_state):
            first = MarketSnapshotService(
                kis_api_client=client, koreaexim_service=FakeFXService(), cache_store=cache,
                fx_snapshot_store_instance=self.fx_snapshot_store,
            )
            snapshot = await first.refresh_market_snapshot_if_due(trigger='test', force=True)
            self.assertEqual(snapshot['markets']['kospi']['intraday_context']['status'], 'warming')
            client.provider_session_time = '101000'
            first._now = lambda: datetime.fromisoformat('2026-04-29T10:10:20+09:00')
            snapshot = await first.refresh_market_snapshot_if_due(trigger='test', force=True)
            self.assertEqual(snapshot['markets']['kospi']['intraday_context']['status'], 'warming')
            client.provider_session_time = '101500'
            restarted = MarketSnapshotService(
                kis_api_client=client, koreaexim_service=FakeFXService(), cache_store=cache,
                fx_snapshot_store_instance=self.fx_snapshot_store,
            )
            restarted._now = lambda: datetime.fromisoformat('2026-04-29T10:15:20+09:00')
            snapshot = await restarted.refresh_market_snapshot_if_due(trigger='test', force=True)
            context = snapshot['markets']['kospi']['intraday_context']
            self.assertEqual(context['status'], 'ready')
            self.assertEqual(context['market'], 'KOSPI')
            self.assertEqual(context['window_seconds'], 600)
            self.assertEqual([row['observed_at'] for row in context['observations']], [
                '2026-04-29T10:05:00+09:00', '2026-04-29T10:10:00+09:00',
                '2026-04-29T10:15:00+09:00',
            ])
            self.assertEqual(context['risk_count_basis'], 'observed_only')
            self.assertEqual(context['observations'][-1]['up_ratio'], 512 / 936)
            self.assertEqual(context['observations'][-1]['up_ratio_upper'], 512 / 936)
            self.assertEqual(context['up_ratio_delta'], 0.0)
            self.assertEqual(len(client.index_time_calls), 6)
            # Repeated reads of one provider bar never manufacture independent history.
            snapshot = await restarted.refresh_market_snapshot_if_due(trigger='duplicate', force=True)
            self.assertEqual(len(snapshot['markets']['kospi']['intraday_context']['observations']), 3)
            from app.schemas.market import MarketSnapshotResponse

            validated = MarketSnapshotResponse.model_validate(snapshot).model_dump()
            self.assertEqual(validated['markets']['kospi']['intraday_context']['status'], 'ready')
            for minute in range(16, 46):
                client.provider_session_time = f'10{minute:02d}00'
                checked = datetime.fromisoformat(f'2026-04-29T10:{minute:02d}:20+09:00')
                restarted._now = lambda checked=checked: checked
                snapshot = await restarted.refresh_market_snapshot_if_due(trigger='bounded', force=True)
            context = snapshot['markets']['kospi']['intraday_context']
            self.assertEqual(len(context['observations']), 12)
            self.assertLessEqual(context['window_seconds'], 1200)
            client.provider_session_time = '112000'
            restarted._now = lambda: datetime.fromisoformat('2026-04-29T11:20:20+09:00')
            snapshot = await restarted.refresh_market_snapshot_if_due(trigger='gap', force=True)
            self.assertEqual(snapshot['markets']['kospi']['intraday_context']['status'], 'warming')
            self.assertEqual(len(snapshot['markets']['kospi']['intraday_context']['observations']), 1)
            client.provider_business_date = '20260430'
            client.provider_session_time = '101500'
            restarted._now = lambda: datetime.fromisoformat('2026-04-30T10:15:20+09:00')
            snapshot = await restarted.refresh_market_snapshot_if_due(trigger='new_session', force=True)
            self.assertEqual(snapshot['markets']['kospi']['intraday_context']['status'], 'unavailable')
            self.assertEqual(snapshot['markets']['kospi']['intraday_context']['observations'], [])

    def setUp(self) -> None:
        self.now_patcher = patch.object(
            MarketSnapshotService,
            '_now',
            return_value=datetime.fromisoformat('2026-04-29T10:05:20+09:00'),
        )
        self.now_patcher.start()
        self.original_settings = {
            'kis_use_mock': settings.kis_use_mock,
            'market_snapshot_kis_use_real': settings.market_snapshot_kis_use_real,
            'kis_app_key': settings.kis_app_key,
            'kis_app_secret': settings.kis_app_secret,
            'koreaexim_api_key': settings.koreaexim_api_key,
        }
        settings.kis_app_key = 'test-kis-key'
        settings.kis_app_secret = 'test-kis-secret'
        settings.koreaexim_api_key = 'test-koreaexim-key'
        self.fx_snapshot_store = InMemoryFXSnapshotStore()

    def tearDown(self) -> None:
        self.now_patcher.stop()
        for field_name, value in self.original_settings.items():
            setattr(settings, field_name, value)

    async def test_refresh_primes_cache_and_repeated_reads_do_not_hit_upstream(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        fx_service = FakeFXService()
        cache_store = InMemoryCacheStore()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=fx_service,
            cache_store=cache_store,
            fx_snapshot_store_instance=self.fx_snapshot_store,
            refresh_interval_seconds=3600,
        )

        refreshed = await service.refresh_market_snapshot_if_due(trigger='test_refresh', force=True)
        first_read = await service.get_market_snapshot()
        second_read = await service.get_market_snapshot()

        self.assertIsNotNone(refreshed)
        self.assertEqual(client.token_calls, 1)
        self.assertEqual(len(client.index_calls), 4)
        self.assertEqual(client.index_calls.count('0001'), 2)
        self.assertEqual(client.index_calls.count('1001'), 2)
        self.assertEqual(client.flow_calls, [('KSP', '0001'), ('KSQ', '1001')])
        self.assertEqual(len(fx_service.calls), 1)
        self.assertEqual(first_read['status'], 'ready')
        self.assertEqual(first_read['markets']['kospi']['value'], 2642.07)
        self.assertEqual(first_read['markets']['kospi']['trading_value_unit'], 'million_krw')
        self.assertEqual(first_read['markets']['kospi']['foreign_net_value'], -1_455_933_000_000)
        self.assertEqual(first_read['markets']['kospi']['institution_net_value'], 283_792_000_000)
        self.assertEqual(first_read['markets']['kospi']['investor_flow_value_unit'], 'krw')
        self.assertEqual(first_read['markets']['kosdaq']['foreign_net_value'], -211_205_000_000)
        self.assertEqual(first_read['markets']['kosdaq']['institution_net_value'], -304_502_000_000)
        self.assertEqual(first_read['usd_krw']['source'], 'live')
        self.assertTrue(first_read['freshness']['served_from_cache'])
        self.assertEqual(first_read['freshness']['last_refresh_status'], 'success')
        self.assertEqual(first_read['as_of'], second_read['as_of'])
        self.assertEqual(len(fx_service.calls), 1)

    async def test_refresh_preserves_provider_session_prior_turnover_and_all_breadth_buckets(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: datetime.fromisoformat('2026-04-29T10:05:20+09:00')

        result = await service.refresh_market_snapshot_if_due(trigger='provider_provenance', force=True)

        self.assertIsNotNone(result)
        assert result is not None
        kospi = result['markets']['kospi']
        self.assertEqual(client.index_time_calls, ['0001', '1001'])
        self.assertEqual(kospi['provider_business_date'], '2026-04-29')
        self.assertEqual(kospi['provider_session_time'], '10:05:00')
        self.assertEqual(kospi['provider_observed_at'], '2026-04-29T10:05:00+09:00')
        self.assertEqual(kospi['prior_trading_value'], 18_944_612)
        self.assertEqual(kospi['prior_trading_value_unit'], 'million_krw')
        self.assertEqual(
            kospi['breadth_raw_buckets'],
            {
                'upper_limit_count': 3,
                'advancers': 512,
                'unchanged': 94,
                'decliners': 330,
                'lower_limit_count': 1,
            },
        )
        self.assertEqual(kospi['index_leg']['status'], 'ready')
        self.assertEqual(kospi['index_leg']['observation_source'], 'kis_index_intraday_bar')
        self.assertEqual(kospi['breadth_completeness']['status'], 'unverified')
        self.assertEqual(kospi['intraday_context']['status'], 'unavailable')

    async def test_refresh_binds_provider_age_and_success_to_response_receipt_time(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        refresh_started_at = datetime.fromisoformat('2026-04-29T10:05:00+09:00')
        response_received_at = datetime.fromisoformat('2026-04-29T10:05:02+09:00')
        clock = {'now': refresh_started_at}
        client = ReceiptTimedKISClient(
            clock=clock,
            receipt_at=response_received_at,
        )
        client.provider_session_time = '100501'
        cache_store = InMemoryCacheStore()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=cache_store,
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: clock['now']

        result = await service.refresh_market_snapshot_if_due(
            trigger='receipt_time_provenance',
            force=True,
        )

        assert result is not None
        self.assertEqual(result['status'], 'ready')
        self.assertEqual(result['collected_at'], response_received_at.isoformat())
        self.assertEqual(
            result['markets']['kospi']['index_leg']['collected_at'],
            response_received_at.isoformat(),
        )
        self.assertEqual(
            result['markets']['kospi']['index_leg']['observation_age_seconds'],
            1.0,
        )
        self.assertEqual(
            result['freshness']['last_refresh_attempted_at'],
            refresh_started_at.isoformat(),
        )
        self.assertEqual(
            result['freshness']['last_refresh_succeeded_at'],
            response_received_at.isoformat(),
        )

    async def test_completed_same_date_kis_master_preserves_bounded_breadth_below_95_percent(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        service = MarketSnapshotService(
            kis_api_client=FakeKISClient(),
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: datetime.fromisoformat('2026-04-29T10:05:20+09:00')
        master_symbols = [
            *(SimpleNamespace(symbol=f'P{index:04d}', market='KOSPI') for index in range(940)),
            *(SimpleNamespace(symbol=f'Q{index:04d}', market='KOSDAQ') for index in range(1838)),
        ]
        master_state = SimpleNamespace(
            symbols=master_symbols,
            snapshot=lambda: {
                'market_date': '2026-04-29',
                'last_status': 'completed',
                'last_completed_at': '2026-04-29T00:00:00+00:00',
                'symbol_count': 2778,
                'kospi_count': 940,
                'kosdaq_count': 1838,
            },
        )

        with patch('app.market.snapshot.master_refresh_state', master_state):
            result = await service.refresh_market_snapshot_if_due(
                trigger='breadth_completeness',
                force=True,
            )

        assert result is not None
        kospi = result['markets']['kospi']
        kosdaq = result['markets']['kosdaq']
        self.assertEqual(kospi['breadth_completeness']['status'], 'bounded')
        self.assertEqual(kospi['breadth_completeness']['expected_symbol_count'], 940)
        self.assertEqual(kospi['breadth_completeness']['observed_symbol_count'], 936)
        self.assertEqual(kospi['breadth_completeness']['coverage_ratio'], 0.995745)
        self.assertEqual(
            kospi['breadth_completeness']['limit_bucket_semantics'],
            'included_in_direction_counts',
        )
        self.assertEqual(
            kospi['breadth_completeness']['verification_basis'],
            'kis_directional_buckets_with_same_date_completed_master_upper_bound',
        )
        self.assertEqual(
            kospi['breadth_completeness']['master_count_relation'],
            'upper_bound',
        )
        self.assertEqual(kosdaq['breadth_completeness']['status'], 'bounded')
        self.assertEqual(kosdaq['breadth_completeness']['expected_symbol_count'], 1838)
        self.assertEqual(kosdaq['breadth_completeness']['observed_symbol_count'], 1638)
        self.assertEqual(kosdaq['breadth_completeness']['unobserved_symbol_count'], 200)
        self.assertEqual(kosdaq['breadth_completeness']['risk_count_basis'], 'observed_only')
        self.assertEqual(kosdaq['decliners'], 716)
        self.assertEqual(
            kospi['breadth_completeness']['expected_universe']['provider'],
            'kis_master',
        )

        # Old cache rows have raw KIS counts but their trend history used master bounds.
        assert isinstance(service.cache_store, InMemoryCacheStore)
        assert service.cache_store.record and service.cache_store.record.payload
        cached = service.cache_store.record.payload['markets']['kospi']
        cached['breadth_completeness']['risk_count_basis'] = 'unobserved_as_decliners'
        cached['intraday_context'].pop('risk_count_basis', None)
        cached['intraday_context']['observations'][0].update(
            up_ratio=512 / 940, up_ratio_upper=516 / 940,
        )
        restored = (await service.get_market_snapshot())['markets']['kospi']
        self.assertEqual(restored['breadth_completeness']['risk_count_basis'], 'observed_only')
        self.assertEqual(restored['breadth_raw_buckets'], kospi['breadth_raw_buckets'])
        self.assertIsNone(restored.get('intraday_context'))
        self.assertEqual(cached['breadth_completeness']['risk_count_basis'], 'unobserved_as_decliners')
        with (
            patch('app.market.snapshot.master_refresh_state', master_state),
            patch.object(service, '_now', return_value=datetime.fromisoformat('2026-04-29T10:10:20+09:00')),
            patch.object(service.kis_api_client, 'provider_session_time', '101000'),
        ):
            refreshed = await service.refresh_market_snapshot_if_due(trigger='test', force=True)
        assert refreshed is not None
        trend = refreshed['markets']['kospi']['intraday_context']
        self.assertEqual(trend['status'], 'warming')
        self.assertEqual(len(trend['observations']), 1)
        self.assertEqual(trend['observations'][0]['up_ratio'], 512 / 936)

    async def test_breadth_completeness_rejects_limit_bucket_subset_violations(self) -> None:
        service = MarketSnapshotService(
            kis_api_client=FakeKISClient(),
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        target = MARKET_SNAPSHOT_TARGETS[0]
        master_symbols = [
            SimpleNamespace(symbol=f'P{index:04d}', market='KOSPI')
            for index in range(940)
        ]
        master_state = SimpleNamespace(
            symbols=master_symbols,
            snapshot=lambda: {
                'market_date': '2026-04-29',
                'last_status': 'completed',
                'last_completed_at': '2026-04-29T00:00:00+00:00',
                'symbol_count': 940,
                'kospi_count': 940,
                'kosdaq_count': 0,
            },
        )
        base_row = {
            'provider_observed_at': '2026-04-29T10:05:00+09:00',
            'breadth_raw_buckets': {
                'upper_limit_count': 3,
                'advancers': 512,
                'unchanged': 94,
                'decliners': 330,
                'lower_limit_count': 1,
            },
        }

        with patch('app.market.snapshot.master_refresh_state', master_state):
            upper_violation = deepcopy(base_row)
            upper_violation['breadth_raw_buckets']['upper_limit_count'] = 513
            upper_result = service._build_breadth_completeness(
                target=target,
                market_row=upper_violation,
            )
            lower_violation = deepcopy(base_row)
            lower_violation['breadth_raw_buckets']['lower_limit_count'] = 331
            lower_result = service._build_breadth_completeness(
                target=target,
                market_row=lower_violation,
            )

        self.assertEqual(upper_result['status'], 'unverified')
        self.assertEqual(upper_result['reason'], 'provider_limit_bucket_subset_invalid')
        self.assertEqual(lower_result['status'], 'unverified')
        self.assertEqual(lower_result['reason'], 'provider_limit_bucket_subset_invalid')

    async def test_breadth_completeness_rejects_directional_count_above_master(self) -> None:
        service = MarketSnapshotService(
            kis_api_client=FakeKISClient(),
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        target = MARKET_SNAPSHOT_TARGETS[0]
        master_symbols = [
            SimpleNamespace(symbol=f'P{index:04d}', market='KOSPI')
            for index in range(940)
        ]
        master_state = SimpleNamespace(
            symbols=master_symbols,
            snapshot=lambda: {
                'market_date': '2026-04-29',
                'last_status': 'completed',
                'last_completed_at': '2026-04-29T00:00:00+00:00',
                'symbol_count': 940,
                'kospi_count': 940,
                'kosdaq_count': 0,
            },
        )
        market_row = {
            'provider_observed_at': '2026-04-29T10:05:00+09:00',
            'breadth_raw_buckets': {
                'upper_limit_count': 3,
                'advancers': 520,
                'unchanged': 94,
                'decliners': 327,
                'lower_limit_count': 1,
            },
        }

        with patch('app.market.snapshot.master_refresh_state', master_state):
            result = service._build_breadth_completeness(
                target=target,
                market_row=market_row,
            )

        self.assertEqual(result['status'], 'unverified')
        self.assertEqual(
            result['reason'],
            'provider_directional_count_exceeds_master_upper_bound',
        )

    async def test_breadth_completeness_bounds_low_directional_coverage_without_claiming_complete(self) -> None:
        service = MarketSnapshotService(
            kis_api_client=FakeKISClient(),
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        target = MARKET_SNAPSHOT_TARGETS[0]
        master_symbols = [
            SimpleNamespace(symbol=f'P{index:04d}', market='KOSPI')
            for index in range(940)
        ]
        master_state = SimpleNamespace(
            symbols=master_symbols,
            snapshot=lambda: {
                'market_date': '2026-04-29',
                'last_status': 'completed',
                'last_completed_at': '2026-04-29T00:00:00+00:00',
                'symbol_count': 940,
                'kospi_count': 940,
                'kosdaq_count': 0,
            },
        )
        market_row = {
            'provider_observed_at': '2026-04-29T10:05:00+09:00',
            'breadth_raw_buckets': {
                'upper_limit_count': 1,
                'advancers': 300,
                'unchanged': 50,
                'decliners': 400,
                'lower_limit_count': 1,
            },
        }

        with patch('app.market.snapshot.master_refresh_state', master_state):
            result = service._build_breadth_completeness(
                target=target,
                market_row=market_row,
            )

        self.assertEqual(result['status'], 'bounded')
        self.assertIsNone(result['reason'])
        self.assertEqual(result['coverage_ratio'], 0.797872)
        self.assertEqual(result['unobserved_symbol_count'], 190)
        self.assertEqual(result['expected_universe']['symbol_count'], 940)

    async def test_flow_failure_keeps_fresh_index_leg_available(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        service = MarketSnapshotService(
            kis_api_client=FailingFlowKISClient(),
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )

        result = await service.refresh_market_snapshot_if_due(trigger='flow_failure', force=True)

        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual(result['status'], 'partial')
        self.assertEqual(result['legs']['index']['status'], 'ready')
        self.assertEqual(result['legs']['flow']['status'], 'unavailable')
        self.assertEqual(result['legs']['fx']['status'], 'ready')
        self.assertEqual(result['markets']['kospi']['index_leg']['status'], 'ready')
        self.assertEqual(result['markets']['kospi']['flow_leg']['status'], 'unavailable')
        self.assertEqual(result['markets']['kospi']['value'], 2642.07)
        self.assertIsNone(result['markets']['kospi']['foreign_net_value'])

    async def test_missing_fx_configuration_does_not_block_index_leg(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        settings.koreaexim_api_key = ''
        fx_service = FakeFXService()
        service = MarketSnapshotService(
            kis_api_client=FakeKISClient(),
            koreaexim_service=fx_service,
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )

        result = await service.refresh_market_snapshot_if_due(trigger='fx_unconfigured', force=True)

        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual(result['status'], 'partial')
        self.assertEqual(result['legs']['index']['status'], 'ready')
        self.assertEqual(result['legs']['fx']['status'], 'missing')
        self.assertEqual(result['usd_krw']['stale_reason'], 'koreaexim_not_configured')
        self.assertEqual(fx_service.calls, [])
        self.assertTrue(service.runtime_status()['ready'])

    async def test_missing_provider_time_proof_keeps_cold_cache_unavailable(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        cache_store = InMemoryCacheStore()
        service = MarketSnapshotService(
            kis_api_client=FailingIndexObservationKISClient(),
            koreaexim_service=FakeFXService(),
            cache_store=cache_store,
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )

        with self.assertRaises(MarketSnapshotUpstreamError) as refresh_error:
            await service.refresh_market_snapshot_if_due(
                trigger='observation_failure',
                force=True,
            )

        self.assertIn('provider observation timestamp', str(refresh_error.exception))
        self.assertIsNotNone(cache_store.record)
        assert cache_store.record is not None
        self.assertIsNone(cache_store.record.payload)
        self.assertEqual(cache_store.record.last_refresh_status, 'error')
        self.assertTrue(service._refresh_is_due(cache_store.record))
        self.assertIsNone(service._next_refresh_due_at(cache_store.record))
        with self.assertRaises(MarketSnapshotUnavailableError):
            await service.get_market_snapshot()

    async def test_missing_provider_time_proof_preserves_last_good_snapshot_as_stale(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        cache_store = InMemoryCacheStore()
        service = MarketSnapshotService(
            kis_api_client=FakeKISClient(),
            koreaexim_service=FakeFXService(),
            cache_store=cache_store,
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        last_good = await service.refresh_market_snapshot_if_due(
            trigger='last_good',
            force=True,
        )
        assert last_good is not None
        service.kis_api_client = FailingIndexObservationKISClient()

        result = await service.refresh_market_snapshot_if_due(
            trigger='observation_failure_with_cache',
            force=True,
        )

        assert result is not None
        self.assertEqual(result['status'], 'stale')
        self.assertEqual(result['as_of'], last_good['as_of'])
        self.assertEqual(
            result['markets']['kospi']['value'],
            last_good['markets']['kospi']['value'],
        )
        self.assertEqual(
            result['stale_reason'],
            'market_snapshot_kis_upstream_error',
        )
        self.assertEqual(result['freshness']['last_refresh_status'], 'error')

    async def test_legacy_null_as_of_cache_is_due_and_heals_from_prior_session_row(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        cache_store = InMemoryCacheStore()
        attempted_at = datetime.fromisoformat('2026-04-29T08:29:00+09:00')
        cache_store.record = MarketSnapshotCacheRecord(
            payload={
                'as_of': None,
                'collected_at': attempted_at.isoformat(),
                'status': 'partial',
                'markets': {
                    'kospi': {'provider_observed_at': None},
                    'kosdaq': {'provider_observed_at': None},
                },
            },
            snapshot_status='partial',
            stale_reason=None,
            as_of=None,
            last_refresh_attempted_at=attempted_at,
            last_refresh_succeeded_at=attempted_at,
            last_refresh_status='degraded',
            last_refresh_error='provider timestamp unavailable',
            refresh_trigger='legacy_preopen_refresh',
            created_at=attempted_at,
            updated_at=attempted_at,
        )
        client = PriorSessionIndexObservationKISClient()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=cache_store,
            fx_snapshot_store_instance=self.fx_snapshot_store,
            refresh_interval_seconds=3600,
        )
        service._now = lambda: datetime.fromisoformat('2026-04-29T08:30:00+09:00')

        self.assertTrue(service._refresh_is_due(cache_store.record))
        self.assertIsNone(service._next_refresh_due_at(cache_store.record))
        with self.assertRaises(MarketSnapshotUnavailableError):
            await service.get_market_snapshot()

        result = await service.refresh_market_snapshot_if_due(trigger='heal_legacy_cache')

        assert result is not None
        self.assertEqual(result['as_of'], '2026-04-28T10:05:00+09:00')
        self.assertEqual(client.token_calls, 1)
        self.assertIsNotNone(cache_store.record)
        assert cache_store.record is not None
        self.assertEqual(
            cache_store.record.as_of,
            datetime.fromisoformat('2026-04-28T10:05:00+09:00'),
        )

    async def test_nonmonotonic_price_move_does_not_invalidate_same_provider_turnover_proof(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        service = MarketSnapshotService(
            kis_api_client=MismatchedIndexObservationKISClient(),
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )

        result = await service.refresh_market_snapshot_if_due(
            trigger='mismatched_index_observation',
            force=True,
        )

        assert result is not None
        self.assertEqual(result['status'], 'ready')
        self.assertEqual(result['markets']['kospi']['value'], 2642.07)
        self.assertEqual(result['markets']['kospi']['index_leg']['status'], 'ready')
        self.assertTrue(
            result['markets']['kospi']['index_leg']['observation_payload_match']
        )

    async def test_async_current_reads_bracket_intraday_turnover(self) -> None:
        clock = {
            'now': datetime.fromisoformat('2026-04-29T10:05:00+09:00')
        }
        client = BracketedIndexKISClient(
            clock=clock,
            before_turnover=4_736_153,
            bar_turnover=4_736_160,
            after_turnover=4_736_170,
        )
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: clock['now']

        result = await service._fetch_market_row(
            client,
            MARKET_SNAPSHOT_TARGETS[0],
            include_optional_legs=False,
            cached_market_row=None,
        )

        self.assertEqual(client.index_calls, ['0001', '0001'])
        self.assertEqual(client.index_time_calls, ['0001'])
        self.assertEqual(result['value'], 2643.10)
        self.assertEqual(result['trading_value'], 4_736_170)
        self.assertEqual(result['index_leg']['status'], 'ready')
        self.assertTrue(result['index_leg']['observation_payload_match'])
        self.assertEqual(
            result['index_leg']['collected_at'],
            '2026-04-29T10:05:15+09:00',
        )

    async def test_transient_index_mismatch_rechecks_once_and_uses_final_coherent_row(self) -> None:
        clock = {'now': datetime.fromisoformat('2026-04-29T10:05:00+09:00')}
        client = RecheckedIndexKISClient(clock=clock)
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: clock['now']

        result = await service._fetch_market_row(
            client,
            MARKET_SNAPSHOT_TARGETS[0],
            include_optional_legs=False,
            cached_market_row=None,
        )

        self.assertEqual(result['index_leg']['status'], 'ready')
        self.assertEqual(client.index_calls, ['0001', '0001', '0001'])
        self.assertEqual(client.index_time_calls, ['0001', '0001'])
        self.assertEqual(result['value'], 2644.10)
        self.assertEqual(result['trading_value'], 4_736_190)
        self.assertEqual(result['advancers'], 514)
        self.assertEqual(result['breadth_raw_buckets']['advancers'], 514)
        self.assertEqual(result['provider_observed_at'], '2026-04-29T10:05:20+09:00')
        self.assertEqual(result['provider_session_time'], '10:05:20')
        self.assertEqual(result['index_leg']['provider_observed_at'], result['provider_observed_at'])
        self.assertEqual(result['index_leg']['current_before_collected_at'], '2026-04-29T10:05:15+09:00')
        self.assertEqual(result['index_leg']['collected_at'], '2026-04-29T10:05:25+09:00')
        self.assertEqual(result['index_leg']['current_after_collected_at'], '2026-04-29T10:05:25+09:00')
        self.assertEqual(result['index_leg']['observation_age_seconds'], 5.0)
        self.assertIsNone(result['index_leg']['error'])

    async def test_refresh_persists_only_the_final_coherent_index_attempt(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        clock = {'now': datetime.fromisoformat('2026-04-29T10:05:00+09:00')}
        client = RecheckedIndexKISClient(clock=clock)
        cache_store = InMemoryCacheStore()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=cache_store,
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: clock['now']

        result = await service.refresh_market_snapshot_if_due(trigger='coherent_index_recheck', force=True)

        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual(result['status'], 'ready')
        self.assertEqual(result['as_of'], '2026-04-29T10:05:20+09:00')
        for market in ('kospi', 'kosdaq'):
            row = result['markets'][market]
            self.assertEqual(row['value'], 2644.10)
            self.assertEqual(row['advancers'], 514)
            self.assertEqual(row['provider_observed_at'], result['as_of'])
            self.assertEqual(row['index_leg']['collected_at'], '2026-04-29T10:05:25+09:00')
            self.assertEqual(row['index_leg']['current_before_collected_at'], '2026-04-29T10:05:15+09:00')
            self.assertEqual(row['flow_leg']['provider_observed_at'], result['as_of'])
        assert cache_store.record is not None
        self.assertEqual(cache_store.record.as_of.isoformat(), result['as_of'])
        self.assertEqual(cache_store.record.payload['markets'], result['markets'])
        self.assertEqual(client.index_calls.count('0001'), 3)
        self.assertEqual(client.index_calls.count('1001'), 3)
        self.assertEqual(client.index_time_calls.count('0001'), 2)
        self.assertEqual(client.index_time_calls.count('1001'), 2)

    async def test_persistent_index_mismatch_stops_after_one_recheck(self) -> None:
        clock = {'now': datetime.fromisoformat('2026-04-29T10:05:00+09:00')}
        client = RecheckedIndexKISClient(clock=clock)
        client.observation_rows[1]['acml_tr_pbmn'] = '4736200'
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: clock['now']

        result = await service._fetch_market_row(
            client, MARKET_SNAPSHOT_TARGETS[0],
            include_optional_legs=False, cached_market_row=None,
        )

        self.assertEqual(result['index_leg']['status'], 'unverified')
        self.assertFalse(result['index_leg']['observation_payload_match'])
        self.assertEqual(len(client.index_calls), 3)
        self.assertEqual(len(client.index_time_calls), 2)

    async def test_unsafe_first_index_attempt_is_not_hidden_by_a_good_recheck(self) -> None:
        for fault in (
            'missing_before_price', 'missing_bar_turnover', 'nan_bar_turnover',
            'decreasing_turnover', 'cross_session', 'expired', 'future',
            'invalid_date', 'chart_http_error',
        ):
            with self.subTest(fault=fault):
                clock = {'now': datetime.fromisoformat('2026-04-29T10:05:00+09:00')}
                client = RecheckedIndexKISClient(clock=clock)
                if fault == 'missing_before_price':
                    client.current_rows[0]['bstp_nmix_prpr'] = None
                elif fault == 'missing_bar_turnover':
                    client.observation_rows[0]['acml_tr_pbmn'] = None
                elif fault == 'nan_bar_turnover':
                    client.observation_rows[0]['acml_tr_pbmn'] = 'NaN'
                elif fault == 'decreasing_turnover':
                    client.current_rows[1]['acml_tr_pbmn'] = '4736150'
                elif fault == 'cross_session':
                    client.observation_rows[0]['stck_bsop_date'] = '20260428'
                elif fault == 'expired':
                    client.observation_rows[0]['stck_cntg_hour'] = '095800'
                elif fault == 'future':
                    client.observation_rows[0]['stck_cntg_hour'] = '100516'
                elif fault == 'invalid_date':
                    client.observation_rows[0]['stck_bsop_date'] = '20260230'
                else:
                    client.observation_rows[0] = KISClientError('chart unavailable')
                service = MarketSnapshotService(
                    kis_api_client=client,
                    koreaexim_service=FakeFXService(),
                    cache_store=InMemoryCacheStore(),
                    fx_snapshot_store_instance=self.fx_snapshot_store,
                )
                service._now = lambda: clock['now']

                result = await service._fetch_market_row(
                    client, MARKET_SNAPSHOT_TARGETS[0],
                    include_optional_legs=False, cached_market_row=None,
                )

                self.assertEqual(result['index_leg']['status'], 'unverified')
                self.assertIsNotNone(result['index_leg']['error'])
                self.assertEqual(len(client.index_calls), 2)
                self.assertEqual(len(client.index_time_calls), 1)

    async def test_index_recheck_still_rejects_unsafe_or_unavailable_final_proof(self) -> None:
        for fault in (
            'missing_price', 'missing_turnover', 'nan_turnover', 'decreasing_turnover',
            'cross_session', 'expired', 'invalid_date', 'chart_http_error', 'current_http_error',
        ):
            with self.subTest(fault=fault):
                clock = {'now': datetime.fromisoformat('2026-04-29T10:05:00+09:00')}
                client = RecheckedIndexKISClient(clock=clock)
                if fault == 'missing_price':
                    client.current_rows[2]['bstp_nmix_prpr'] = None
                elif fault == 'missing_turnover':
                    client.observation_rows[1]['acml_tr_pbmn'] = None
                elif fault == 'nan_turnover':
                    client.observation_rows[1]['acml_tr_pbmn'] = 'NaN'
                elif fault == 'decreasing_turnover':
                    client.current_rows[2]['acml_tr_pbmn'] = '4736160'
                elif fault == 'cross_session':
                    client.observation_rows[1]['stck_bsop_date'] = '20260428'
                elif fault == 'expired':
                    client.observation_rows[1].update(stck_cntg_hour='095800', acml_tr_pbmn='4736160')
                elif fault == 'invalid_date':
                    client.observation_rows[1]['stck_bsop_date'] = '20260230'
                elif fault == 'chart_http_error':
                    client.observation_rows[1] = KISClientError('recheck chart unavailable')
                else:
                    client.current_rows[2] = KISClientError('recheck current unavailable')
                service = MarketSnapshotService(
                    kis_api_client=client,
                    koreaexim_service=FakeFXService(),
                    cache_store=InMemoryCacheStore(),
                    fx_snapshot_store_instance=self.fx_snapshot_store,
                )
                service._now = lambda: clock['now']

                if fault == 'current_http_error':
                    with self.assertRaises(KISClientError):
                        await service._fetch_market_row(
                            client, MARKET_SNAPSHOT_TARGETS[0],
                            include_optional_legs=False, cached_market_row=None,
                        )
                else:
                    result = await service._fetch_market_row(
                        client, MARKET_SNAPSHOT_TARGETS[0],
                        include_optional_legs=False, cached_market_row=None,
                    )
                    self.assertEqual(result['index_leg']['status'], 'unverified')
                    self.assertIsNotNone(result['index_leg']['error'])
                    if fault == 'chart_http_error':
                        self.assertIsNone(result['provider_observed_at'])
                        self.assertIsNone(result['index_leg']['observation_payload_match'])
                    if fault == 'expired':
                        self.assertTrue(result['index_leg']['observation_payload_match'])
                        self.assertEqual(result['provider_observed_at'], '2026-04-29T09:58:00+09:00')
                self.assertEqual(len(client.index_calls), 3)
                self.assertEqual(len(client.index_time_calls), 2)

    async def test_decreasing_current_turnover_fails_provider_bracket(self) -> None:
        clock = {
            'now': datetime.fromisoformat('2026-04-29T10:05:00+09:00')
        }
        client = BracketedIndexKISClient(
            clock=clock,
            before_turnover=4_736_170,
            bar_turnover=4_736_170,
            after_turnover=4_736_150,
            before_price='2642.07',
            bar_price='2642.07',
            after_price='2642.07',
            provider_session_time='100500',
        )
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: clock['now']

        result = await service._fetch_market_row(
            client,
            MARKET_SNAPSHOT_TARGETS[0],
            include_optional_legs=False,
            cached_market_row=None,
        )

        self.assertEqual(client.index_calls, ['0001', '0001'])
        self.assertEqual(result['index_leg']['status'], 'unverified')
        self.assertFalse(result['index_leg']['observation_payload_match'])

    async def test_preopen_refresh_uses_prior_session_provider_row_without_relabeling_it(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        service = MarketSnapshotService(
            kis_api_client=PriorSessionIndexObservationKISClient(),
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: datetime.fromisoformat('2026-04-29T08:30:20+09:00')

        result = await service.refresh_market_snapshot_if_due(
            trigger='prior_session_provenance',
            force=True,
        )

        assert result is not None
        self.assertEqual(result['as_of'], '2026-04-28T10:05:00+09:00')
        self.assertEqual(result['collected_at'], '2026-04-29T08:30:20+09:00')
        self.assertEqual(
            result['markets']['kospi']['provider_business_date'],
            '2026-04-28',
        )
        self.assertEqual(result['markets']['kospi']['index_leg']['status'], 'unverified')
        self.assertEqual(
            result['markets']['kospi']['provider_observed_at'],
            '2026-04-28T10:05:00+09:00',
        )

    async def test_after_hours_collection_does_not_mark_closing_bar_fresh(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        service = MarketSnapshotService(
            kis_api_client=AfterHoursIndexObservationKISClient(),
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: datetime.fromisoformat('2026-04-29T20:00:00+09:00')

        result = await service.refresh_market_snapshot_if_due(
            trigger='after_hours_provenance',
            force=True,
        )

        assert result is not None
        self.assertEqual(result['markets']['kospi']['provider_observed_at'], '2026-04-29T15:30:00+09:00')
        self.assertEqual(result['markets']['kospi']['index_leg']['status'], 'unverified')
        self.assertEqual(result['legs']['index']['status'], 'unverified')

    async def test_weekend_refresh_does_not_relabel_prior_session_bar(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        client.provider_business_date = '20260424'
        client.provider_session_time = '153000'
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: datetime.fromisoformat('2026-04-26T10:00:00+09:00')

        result = await service.refresh_market_snapshot_if_due(
            trigger='weekend_provenance',
            force=True,
        )

        assert result is not None
        self.assertEqual(result['collected_at'], '2026-04-26T10:00:00+09:00')
        self.assertEqual(result['as_of'], '2026-04-24T15:30:00+09:00')
        self.assertEqual(result['markets']['kospi']['provider_business_date'], '2026-04-24')
        self.assertEqual(result['markets']['kospi']['index_leg']['status'], 'unverified')

    async def test_concurrent_forced_refreshes_share_one_process_local_flight(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = BlockingKISClient()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )

        first = asyncio.create_task(
            service.refresh_market_snapshot_if_due(trigger='concurrent:first', force=True)
        )
        await client.index_started.wait()
        second = asyncio.create_task(
            service.refresh_market_snapshot_if_due(trigger='concurrent:second', force=True)
        )
        await asyncio.sleep(0)
        client.release_index.set()
        first_result, second_result = await asyncio.gather(first, second)

        self.assertIsNotNone(first_result)
        self.assertIsNotNone(second_result)
        self.assertEqual(client.token_calls, 1)
        self.assertEqual(len(client.index_calls), 4)
        self.assertEqual(client.index_calls.count('0001'), 2)
        self.assertEqual(client.index_calls.count('1001'), 2)
        self.assertEqual(client.index_time_calls, ['0001', '1001'])

    async def test_cache_reads_continue_during_index_write_even_if_waiter_cancels(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        for operation in ('try_claim_refresh_bucket', 'save'):
            with self.subTest(operation=operation):
                cache = InMemoryCacheStore()
                client = FakeKISClient()
                service = MarketSnapshotService(
                    kis_api_client=client, koreaexim_service=FakeFXService(),
                    cache_store=cache, fx_snapshot_store_instance=self.fx_snapshot_store,
                )
                await service.refresh_market_indices_if_due(trigger='seed', force=True)
                service._now = lambda: datetime.fromisoformat('2026-04-29T10:06:20+09:00')
                loop = asyncio.get_running_loop()
                started = asyncio.Event()
                release = threading.Event()
                write = getattr(cache, operation)

                def blocked_write(**kwargs):
                    loop.call_soon_threadsafe(started.set)
                    if not release.wait(timeout=2):
                        raise AssertionError('Cache writer blocked the API event loop')
                    return write(**kwargs)

                with patch.object(cache, operation, side_effect=blocked_write):
                    first = asyncio.create_task(service.refresh_market_indices_if_due(trigger='first'))
                    try:
                        await asyncio.wait_for(started.wait(), timeout=3)
                        cached = await service.get_market_snapshot()
                        self.assertEqual(cached['markets']['kospi']['provider_session_time'], '10:05:00')
                        first.cancel()
                        with self.assertRaises(asyncio.CancelledError):
                            await first
                        follower = asyncio.create_task(service.refresh_market_indices_if_due(trigger='second'))
                        await asyncio.sleep(0)
                        self.assertFalse(follower.done())
                    finally:
                        release.set()
                        await asyncio.gather(first, return_exceptions=True)
                    self.assertIsNotNone(await follower)
                self.assertEqual(len(cache.claim_calls), 1)
                self.assertEqual(client.token_calls, 2)  # Seed plus one shared refresh.

    async def test_fast_index_refresh_does_not_wait_for_slow_optional_refresh(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        fx = BlockingFXService()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=fx,
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        full_refresh = asyncio.create_task(
            service.refresh_market_snapshot_if_due(trigger='slow_optional', force=True)
        )
        try:
            await asyncio.wait_for(fx.started.wait(), timeout=1)
            snapshot = await asyncio.wait_for(
                service.refresh_market_indices_if_due(trigger='fast_market'),
                timeout=1,
            )
            self.assertIsNotNone(snapshot)
            assert snapshot is not None
            self.assertEqual(snapshot['markets']['kospi']['provider_session_time'], '10:05:00')
            self.assertFalse(full_refresh.done())
            self.assertEqual(len(client.index_calls), 4)
            self.assertEqual(client.index_time_calls, ['0001', '1001'])
        finally:
            fx.release.set()
            await full_refresh

    async def test_fast_and_full_refresh_share_one_index_flight(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = BlockingKISClient()
        fx = FakeFXService()
        service = MarketSnapshotService(
            kis_api_client=client, koreaexim_service=fx,
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        fast = asyncio.create_task(service.refresh_market_indices_if_due(trigger='fast_first'))
        await asyncio.wait_for(client.index_started.wait(), timeout=1)
        full = asyncio.create_task(
            service.refresh_market_snapshot_if_due(trigger='full_same_bucket', force_index=True)
        )
        await asyncio.sleep(0)
        client.release_index.set()
        fast_result, full_result = await asyncio.gather(fast, full)

        assert fast_result is not None and full_result is not None
        self.assertEqual(client.token_calls, 1)
        self.assertEqual(len(client.index_calls), 4)
        self.assertEqual(client.index_time_calls, ['0001', '1001'])
        self.assertEqual(len(fx.calls), 1)

    async def _assert_pending_shared_index_claim(self, *, read_before_claim: bool) -> None:
        from tests.test_bounded_breadth_buy_authority import _observation, _snapshot_context

        class PreviouslyReadCacheStore(MarketSnapshotCacheStore):
            def __init__(self, previously_read: MarketSnapshotCacheRecord) -> None:
                self.previously_read = previously_read

            def load(self):
                if self.previously_read is not None:
                    result = self.previously_read
                    self.previously_read = None
                    return result
                return super().load()

        CurrentMarketSnapshotCache.__table__.create(bind=engine, checkfirst=True)
        cache = MarketSnapshotCacheStore()
        previous = _snapshot_context(kosdaq_counts=(1000, 100, 600))
        self.assertEqual(_observation(previous).action, 'allow')
        previous_completed_at = datetime.fromisoformat('2026-12-08T11:50:20+09:00')
        current = datetime.fromisoformat('2026-12-08T11:50:36+09:00')
        with session_scope() as session:
            session.execute(delete(CurrentMarketSnapshotCache))
        cache.save(
            payload=previous['payload'],
            last_refresh_attempted_at=previous_completed_at,
            last_refresh_succeeded_at=previous_completed_at,
            last_refresh_status='success', last_refresh_error=None, refresh_trigger='previous_allow',
        )
        previously_read = cache.load()
        owner_client = BlockingKISClient()
        owner_client.provider_business_date = '20261208'
        owner_client.provider_session_time = '115030'
        loser_client = FakeKISClient()
        owner = MarketSnapshotService(
            kis_api_client=owner_client, cache_store=cache,
            koreaexim_service=FakeFXService(), fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        loser = MarketSnapshotService(
            kis_api_client=loser_client,
            cache_store=PreviouslyReadCacheStore(previously_read) if read_before_claim else MarketSnapshotCacheStore(),
            koreaexim_service=FakeFXService(), fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        owner._now = loser._now = lambda: current
        refresh = asyncio.create_task(owner.refresh_market_indices_if_due(trigger='bucket_owner'))
        try:
            await asyncio.wait_for(owner_client.index_started.wait(), timeout=1)
            pending = await loser.refresh_market_indices_if_due(trigger='losing_worker')
            self.assertIsNone(pending)
            self.assertEqual(loser_client.token_calls, 0)
            self.assertEqual(loser_client.index_calls, [])
            cached_read = await loser.get_market_snapshot()
            self.assertEqual(cached_read['as_of'], '2026-12-08T11:50:00+09:00')
        finally:
            owner_client.release_index.set()
            await refresh
            with session_scope() as session:
                session.execute(delete(CurrentMarketSnapshotCache))

    async def test_shared_index_claim_returns_pending_instead_of_previous_allow(self) -> None:
        await self._assert_pending_shared_index_claim(read_before_claim=False)

    async def test_lost_shared_index_claim_returns_pending_after_stale_initial_read(self) -> None:
        await self._assert_pending_shared_index_claim(read_before_claim=True)

    async def test_rejected_provider_regression_disables_retained_allow_until_valid_retry(self) -> None:
        from tests.test_bounded_breadth_buy_authority import _observation, _snapshot_context

        CurrentMarketSnapshotCache.__table__.create(bind=engine, checkfirst=True)
        cache = MarketSnapshotCacheStore()
        previous = _snapshot_context(kosdaq_counts=(1000, 100, 600))
        self.assertEqual(_observation(previous).action, 'allow')
        prior_attempt = datetime.fromisoformat('2026-12-08T11:50:20+09:00')
        current = datetime.fromisoformat('2026-12-08T11:50:36+09:00')
        with session_scope() as session:
            session.execute(delete(CurrentMarketSnapshotCache))
        cache.save(
            payload=previous['payload'], last_refresh_attempted_at=prior_attempt,
            last_refresh_succeeded_at=prior_attempt,
            last_refresh_status='success', last_refresh_error=None, refresh_trigger='initial_allow',
        )
        client = FakeKISClient()
        client.provider_business_date = '20261208'
        client.provider_session_time = '114945'
        service = MarketSnapshotService(
            kis_api_client=client, cache_store=cache,
            koreaexim_service=FakeFXService(), fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: current
        try:
            rejected = await service.refresh_market_indices_if_due(trigger='fresh_but_regressed_index')
            assert rejected is not None
            self.assertEqual(rejected['as_of'], '2026-12-08T11:50:00+09:00')
            self.assertEqual(rejected['markets']['kospi']['value'], 2700.0)
            self.assertEqual(rejected['markets']['kospi']['index_leg']['status'], 'unavailable')
            ordinary_read = await service.get_market_snapshot()
            record = cache.load()
            assert record is not None
            context = {**previous, 'payload': ordinary_read, 'last_refresh_status': record.last_refresh_status}
            self.assertEqual(_observation(context, server_time=current.isoformat()).action, 'block_new_buy')

            retry = _snapshot_context(kosdaq_counts=(1000, 100, 600), observed_at='2026-12-08T11:50:45+09:00')
            completed = datetime.fromisoformat('2026-12-08T11:50:51+09:00')
            cache.save(
                payload=retry['payload'], last_refresh_attempted_at=completed,
                last_refresh_succeeded_at=completed,
                last_refresh_status='success', last_refresh_error=None, refresh_trigger='validated_retry',
            )
            recovered = await service.get_market_snapshot()
            self.assertEqual(_observation({**retry, 'payload': recovered}, server_time=completed.isoformat()).action, 'allow')
        finally:
            with session_scope() as session:
                session.execute(delete(CurrentMarketSnapshotCache))

    async def test_optional_flow_parse_failure_does_not_invalidate_completed_index(self) -> None:
        class MalformedFlowClient(FakeKISClient):
            async def fetch_investor_time_by_market(self, **kwargs):
                result = await super().fetch_investor_time_by_market(**kwargs)
                result['output'][0]['frgn_ntby_qty'] = 'malformed flow'
                return result

        CurrentMarketSnapshotCache.__table__.create(bind=engine, checkfirst=True)
        with session_scope() as session:
            session.execute(delete(CurrentMarketSnapshotCache))
        service = MarketSnapshotService(
            kis_api_client=MalformedFlowClient(), cache_store=MarketSnapshotCacheStore(),
            koreaexim_service=FakeFXService(), fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        try:
            snapshot = await service.refresh_market_snapshot_if_due(trigger='malformed_optional_flow', force=True)
            assert snapshot is not None
            self.assertEqual(snapshot['markets']['kospi']['index_leg']['status'], 'ready')
            self.assertEqual(snapshot['markets']['kosdaq']['index_leg']['status'], 'ready')
        finally:
            with session_scope() as session:
                session.execute(delete(CurrentMarketSnapshotCache))

    async def test_cancelled_fast_waiter_does_not_start_a_second_index_flight(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = BlockingKISClient()
        service = MarketSnapshotService(
            kis_api_client=client, koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        first = asyncio.create_task(service.refresh_market_indices_if_due(trigger='cancelled_waiter'))
        await asyncio.wait_for(client.index_started.wait(), timeout=1)
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        second = asyncio.create_task(service.refresh_market_indices_if_due(trigger='replacement_waiter'))
        client.release_index.set()
        snapshot = await second

        self.assertIsNotNone(snapshot)
        self.assertEqual(client.token_calls, 1)
        self.assertEqual(len(client.index_calls), 4)
        self.assertEqual(client.flow_calls, [])

    async def test_fast_index_only_refresh_preserves_optional_receipt_times(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        fx = FakeFXService()
        current = datetime.fromisoformat('2026-04-29T10:05:20+09:00')
        service = MarketSnapshotService(
            kis_api_client=client, koreaexim_service=fx,
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: current
        previous = await service.refresh_market_snapshot_if_due(trigger='initial_full', force=True)
        assert previous is not None
        current = datetime.fromisoformat('2026-04-29T10:05:36+09:00')
        client.provider_session_time = '100530'
        snapshot = await service.refresh_market_indices_if_due(trigger='fast_next_bucket')
        assert snapshot is not None

        self.assertEqual(len(client.index_calls), 8)
        self.assertEqual(len(client.flow_calls), 2)
        self.assertEqual(len(fx.calls), 1)
        self.assertEqual(snapshot['optional_legs_refreshed_at'], previous['optional_legs_refreshed_at'])
        self.assertEqual(snapshot['usd_krw'], previous['usd_krw'])
        self.assertEqual(snapshot['markets']['kospi']['flow_leg']['status'], 'cached')
        self.assertEqual(snapshot['markets']['kospi']['flow_leg']['collected_at'], previous['markets']['kospi']['flow_leg']['collected_at'])

    async def test_one_failed_index_read_only_blocks_that_listing_market(self) -> None:
        from app.schemas.market import MarketSnapshotResponse
        from tests.test_bounded_breadth_buy_authority import (
            _observation,
            _snapshot_context,
        )

        class PartialClient(FakeKISClient):
            failure = ''

            async def fetch_market_index_price(self, *, index_code: str) -> dict:
                payload = await super().fetch_market_index_price(index_code=index_code)
                if self.failure == 'malformed' and index_code == '1001':
                    return {}
                if self.failure == 'price' and index_code == '1001':
                    raise KISClientError('private provider detail')
                return payload

            async def fetch_market_index_time_series(self, *, index_code: str) -> dict:
                payload = await super().fetch_market_index_time_series(index_code=index_code)
                if self.failure == 'bar' and index_code == '0001':
                    raise KISClientError('private transport detail') from ConnectionResetError()
                if self.failure == 'regression' and index_code == '0001':
                    payload['output2'][0]['stck_cntg_hour'] = '115000'
                return payload

        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = PartialClient()
        client.provider_business_date = '20261208'
        client.provider_session_time = '115100'
        current = datetime.fromisoformat('2026-12-08T11:51:20+09:00')
        previous = _snapshot_context(kosdaq_counts=(1000, 100, 600))
        prior_at = datetime.fromisoformat('2026-12-08T11:50:20+09:00')
        cache = MarketSnapshotCacheStore()
        CurrentMarketSnapshotCache.__table__.create(bind=engine, checkfirst=True)
        with session_scope() as session:
            session.execute(delete(CurrentMarketSnapshotCache))
        cache.save(
            payload=previous['payload'], last_refresh_attempted_at=prior_at,
            last_refresh_succeeded_at=prior_at,
            last_refresh_status='success', last_refresh_error=None, refresh_trigger='initial_allow',
        )
        service = MarketSnapshotService(
            kis_api_client=client, koreaexim_service=FakeFXService(), cache_store=cache,
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: current
        master = SimpleNamespace(
            symbols=[SimpleNamespace(symbol=f'{market}{i}', market=market)
                     for market, count in (('KOSPI', 940), ('KOSDAQ', 1838)) for i in range(count)],
            snapshot=lambda: {
                'market_date': '2026-12-08', 'last_status': 'completed',
                'last_completed_at': '2026-12-08T08:00:00+09:00',
                'symbol_count': 2778, 'kospi_count': 940, 'kosdaq_count': 1838,
            },
        )
        try:
            with patch('app.market.snapshot.master_refresh_state', master):
                for seconds, failure, failed, healthy, cause in (
                    (20, 'price', 'KOSDAQ', 'KOSPI', 'KISClientError'),
                    (36, 'bar', 'KOSPI', 'KOSDAQ', 'ConnectionResetError'),
                ):
                    current = current.replace(second=seconds)
                    client.failure = failure
                    await service.refresh_market_indices_if_due(trigger=failure)
                    persisted = await service.get_market_snapshot()
                    self.assertEqual(persisted['status'], 'partial')
                    self.assertEqual(persisted['as_of'], '2026-12-08T11:51:00+09:00')
                    response = MarketSnapshotResponse.model_validate(persisted)
                    public_row = response.markets[failed.lower()].model_dump()
                    self.assertIsNone(public_row['value'])
                    self.assertIsNone(public_row['provider_observed_at'])
                    self.assertNotIn('last_provider_observed_at', public_row['index_leg'])
                    row = persisted['markets'][failed.lower()]
                    self.assertIsNone(row.get('value'))
                    self.assertIsNone(row.get('provider_observed_at'))
                    self.assertEqual(row['index_leg']['error'], f'index_{failure}_unavailable: {cause}')
                    self.assertNotIn('private', str(persisted))
                    self.assertIn(failed, persisted['freshness']['last_refresh_error'])
                    observation = _observation({
                        **previous, 'payload': persisted,
                        'as_of': persisted['as_of'], 'snapshot_status': persisted['status'],
                        'last_refresh_status': persisted['freshness']['last_refresh_status'],
                    }, server_time=current.isoformat())
                    evidence = {item.market: item for item in observation.market_evidence}
                    self.assertEqual(evidence[healthy].action, 'allow')
                    self.assertEqual(evidence[healthy].observed_at, datetime.fromisoformat(persisted['as_of']))
                    self.assertEqual(evidence[failed].action, 'block_new_buy')
                    self.assertEqual(evidence[failed].reason_code, 'snapshot_index_leg_not_ready')
                    self.assertIsNone(evidence[failed].observed_at)

                self.assertEqual(len(client.index_calls), 7)
                self.assertEqual(len(client.index_time_calls), 3)

                # A missing bar cannot erase the last market-specific ordering constraint.
                client.failure = 'regression'
                current = current.replace(second=51)
                rejected = await service.refresh_market_indices_if_due(trigger='regression')
                self.assertEqual(rejected['freshness']['last_refresh_error'], 'market_snapshot_observation_regressed')
                self.assertEqual(rejected['markets']['kospi']['index_leg']['status'], 'unavailable')

                client.failure = ''
                current = current.replace(minute=52, second=5)
                recovered = await service.refresh_market_indices_if_due(trigger='next_bucket')
                self.assertEqual(recovered['legs']['index']['status'], 'ready')

                client.failure = 'malformed'
                current = current.replace(second=21)
                partial = await service.refresh_market_indices_if_due(trigger='malformed')
                self.assertEqual(partial['markets']['kospi']['index_leg']['status'], 'ready')
                self.assertEqual(partial['markets']['kosdaq']['index_leg']['status'], 'unavailable')
                self.assertIsNone(partial['markets']['kosdaq'].get('value'))
        finally:
            with session_scope() as session:
                session.execute(delete(CurrentMarketSnapshotCache))

    async def test_transient_index_transport_failure_recovers_before_publishing_a_block(self) -> None:
        class TransientClient(FakeKISClient):
            def __init__(self, phase: str) -> None:
                super().__init__()
                self.phase = phase
                self.price_reads = 0
                self.failed = False

            async def fetch_market_index_price(self, *, index_code: str) -> dict:
                payload = await super().fetch_market_index_price(index_code=index_code)
                if index_code == '0001':
                    self.price_reads += 1
                    if (self.phase, self.price_reads) in {('before', 1), ('after', 2)}:
                        self.failed = True
                        raise KISClientError('temporary admission failure', retryable=True) from TimeoutError()
                return payload

            async def fetch_market_index_time_series(self, *, index_code: str) -> dict:
                payload = await super().fetch_market_index_time_series(index_code=index_code)
                if self.phase == 'bar' and index_code == '0001' and not self.failed:
                    self.failed = True
                    raise KISClientError('temporary connection failure', retryable=True) from ConnectionResetError()
                return payload

        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        for phase in ('before', 'bar', 'after'):
            with self.subTest(phase=phase):
                client = TransientClient(phase)
                cache = InMemoryCacheStore()
                service = MarketSnapshotService(
                    kis_api_client=client, cache_store=cache,
                    koreaexim_service=FakeFXService(), fx_snapshot_store_instance=self.fx_snapshot_store,
                )
                with patch.object(cache, 'save', wraps=cache.save) as save:
                    snapshot = await service.refresh_market_indices_if_due(trigger='transient_transport')

                self.assertTrue(client.failed)
                self.assertEqual(snapshot['markets']['kospi']['index_leg']['status'], 'ready')
                self.assertEqual(snapshot['markets']['kosdaq']['index_leg']['status'], 'ready')
                self.assertEqual(snapshot['markets']['kospi']['provider_observed_at'], '2026-04-29T10:05:00+09:00')
                self.assertEqual(client.index_calls.count('1001'), 2)
                self.assertEqual(save.call_count, 1)
                self.assertEqual(save.call_args.kwargs['payload']['markets']['kospi']['index_leg']['status'], 'ready')

    async def test_index_transport_retry_is_bounded_and_does_not_hide_invalid_proof(self) -> None:
        class FailingClient(FakeKISClient):
            failure = 'persistent'
            retryable = True
            failures = 0

            async def fetch_market_index_price(self, *, index_code: str) -> dict:
                payload = await super().fetch_market_index_price(index_code=index_code)
                if index_code == '0001' and (self.failure == 'persistent' or self.failures == 0):
                    self.failures += 1
                    raise KISClientError('private failure detail', retryable=self.retryable) from TimeoutError()
                return payload

        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        for failure, retryable, expected_failures in (
            ('persistent', True, 2), ('persistent', False, 1), ('stale_after_retry', True, 1),
        ):
            with self.subTest(failure=failure, retryable=retryable):
                client = FailingClient()
                client.failure, client.retryable = failure, retryable
                if failure == 'stale_after_retry':
                    client.provider_business_date = '20260428'
                service = MarketSnapshotService(
                    kis_api_client=client, cache_store=InMemoryCacheStore(),
                    koreaexim_service=FakeFXService(), fx_snapshot_store_instance=self.fx_snapshot_store,
                )
                snapshot = await service.refresh_market_indices_if_due(trigger='unsafe_retry')

                self.assertEqual(client.failures, expected_failures)
                self.assertNotEqual(snapshot['markets']['kospi']['index_leg']['status'], 'ready')
                self.assertNotIn('private failure detail', str(snapshot))
                if failure == 'persistent':
                    self.assertIsNone(snapshot['markets']['kospi'].get('provider_observed_at'))
                    self.assertEqual(snapshot['markets']['kosdaq']['index_leg']['status'], 'ready')

    async def test_failed_fast_index_proof_stays_unavailable_until_valid_retry(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        current = datetime.fromisoformat('2026-04-29T10:05:20+09:00')
        service = MarketSnapshotService(
            kis_api_client=FakeKISClient(), koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: current
        previous = await service.refresh_market_snapshot_if_due(trigger='initial', force=True)
        assert previous is not None
        current = datetime.fromisoformat('2026-04-29T10:05:36+09:00')
        service.kis_api_client = FailingIndexObservationKISClient()
        failed = await service.refresh_market_indices_if_due(trigger='failed_fast')
        assert failed is not None
        self.assertEqual(failed['as_of'], previous['as_of'])
        for row in failed['markets'].values():
            self.assertEqual(row['index_leg']['status'], 'unavailable')
        ordinary = await service.refresh_market_snapshot_if_due(trigger='ordinary_same_bucket', force_index=True)
        assert ordinary is not None
        self.assertEqual(ordinary['markets']['kospi']['index_leg']['status'], 'unavailable')
        self.assertEqual(ordinary['freshness']['last_refresh_status'], 'error')

        current = datetime.fromisoformat('2026-04-29T10:05:51+09:00')
        client = FakeKISClient()
        client.provider_session_time = '100545'
        service.kis_api_client = client
        recovered = await service.refresh_market_indices_if_due(trigger='valid_retry')
        assert recovered is not None
        self.assertEqual(recovered['markets']['kospi']['index_leg']['status'], 'ready')
        self.assertEqual(recovered['markets']['kosdaq']['index_leg']['status'], 'ready')

    async def test_late_optional_completion_cannot_restore_failed_index_authority(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        current = datetime.fromisoformat('2026-04-29T10:05:20+09:00')
        fx = BlockingFXService()
        service = MarketSnapshotService(
            kis_api_client=FakeKISClient(), koreaexim_service=fx,
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: current
        full_refresh = asyncio.create_task(
            service.refresh_market_snapshot_if_due(trigger='slow_optional', force=True)
        )
        try:
            await asyncio.wait_for(fx.started.wait(), timeout=1)
            current = datetime.fromisoformat('2026-04-29T10:05:36+09:00')
            service.kis_api_client = FailingIndexObservationKISClient()
            await service.refresh_market_indices_if_due(trigger='failed_fast')
        finally:
            fx.release.set()
            await full_refresh

        snapshot = await service.get_market_snapshot()
        self.assertEqual(snapshot['markets']['kospi']['index_leg']['status'], 'unavailable')
        self.assertEqual(snapshot['markets']['kosdaq']['index_leg']['status'], 'unavailable')
        self.assertEqual(snapshot['usd_krw']['rate'], 1444.5)

    async def test_full_optional_completion_preserves_newer_fast_index(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        fx = BlockingFXService()
        cache = InMemoryCacheStore()
        current = datetime.fromisoformat('2026-04-29T10:05:20+09:00')
        service = MarketSnapshotService(
            kis_api_client=client, koreaexim_service=fx, cache_store=cache,
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: current
        full_refresh = asyncio.create_task(
            service.refresh_market_snapshot_if_due(trigger='slow_optional', force=True)
        )
        try:
            await asyncio.wait_for(fx.started.wait(), timeout=1)
            current = datetime.fromisoformat('2026-04-29T10:05:36+09:00')
            client.provider_session_time = '100530'
            refreshed = await asyncio.wait_for(
                service.refresh_market_indices_if_due(trigger='next_fast_bucket'), timeout=1,
            )
            assert refreshed is not None
            self.assertEqual(refreshed['markets']['kospi']['provider_session_time'], '10:05:30')
            self.assertEqual(len(client.index_calls), 8)
        finally:
            fx.release.set()
            await full_refresh

        snapshot = await service.get_market_snapshot()
        self.assertEqual(snapshot['markets']['kospi']['provider_session_time'], '10:05:30')
        self.assertEqual(snapshot['markets']['kosdaq']['provider_session_time'], '10:05:30')
        self.assertEqual(snapshot['usd_krw']['rate'], 1444.5)
        self.assertEqual(snapshot['usd_krw']['source'], 'live')
        self.assertEqual(snapshot['markets']['kospi']['flow_leg']['provider_session_time'], '10:05:00')

    async def test_plan_thread_refresh_joins_app_loop_snapshot_flight(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = BlockingKISClient()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        app_loop = asyncio.get_running_loop()
        refresh_loops: list[asyncio.AbstractEventLoop] = []
        plan_refresh_started = asyncio.Event()

        async def refresh(**kwargs):
            refresh_loops.append(asyncio.get_running_loop())
            if kwargs['trigger'] == 'next_open_plan:test':
                plan_refresh_started.set()
            return await service.refresh_market_snapshot_if_due(**kwargs)

        app_refresh = asyncio.create_task(
            refresh(trigger='background_runner:open', force=True)
        )
        await client.index_started.wait()
        plan_refresh = asyncio.create_task(
            asyncio.to_thread(
                _run_live_market_snapshot_refresher_on_loop,
                refresh,
                event_loop=app_loop,
                trigger='next_open_plan:test',
            )
        )
        await asyncio.wait_for(plan_refresh_started.wait(), timeout=1)
        client.release_index.set()
        app_result, plan_result = await asyncio.gather(
            app_refresh,
            plan_refresh,
        )

        self.assertIsNotNone(app_result)
        self.assertIsNotNone(plan_result)
        self.assertEqual(refresh_loops, [app_loop, app_loop])
        self.assertEqual(client.token_calls, 1)
        self.assertEqual(len(client.index_calls), 4)

    async def test_index_refresh_skips_provider_when_another_process_owns_bucket(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        cache_store = InMemoryCacheStore()
        cache_store.claim_result = False
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=cache_store,
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )

        result = await service.refresh_market_snapshot_if_due(
            trigger='other_process_same_bucket',
            force_index=True,
        )

        self.assertIsNone(result)
        self.assertEqual(client.token_calls, 0)
        self.assertEqual(len(cache_store.claim_calls), 1)
        self.assertEqual(
            cache_store.claim_calls[0]['refresh_trigger'],
            'other_process_same_bucket',
        )

    async def test_forced_index_refresh_refreshes_investor_flow_but_reuses_fx(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        fx_service = FakeFXService()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=fx_service,
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
            refresh_interval_seconds=3600,
        )
        current = datetime.fromisoformat('2026-04-29T09:00:20+09:00')
        client.provider_session_time = '090000'
        service._now = lambda: current
        await service.refresh_market_snapshot_if_due(trigger='initial', force=True)
        current = datetime.fromisoformat('2026-04-29T09:05:20+09:00')
        client.provider_session_time = '090500'

        result = await service.refresh_market_snapshot_if_due(
            trigger='five_minute_index',
            force_index=True,
        )

        self.assertIsNotNone(result)
        assert result is not None
        self.assertEqual(len(client.index_calls), 8)
        self.assertEqual(client.index_calls.count('0001'), 4)
        self.assertEqual(client.index_calls.count('1001'), 4)
        self.assertEqual(
            client.flow_calls,
            [
                ('KSP', '0001'),
                ('KSQ', '1001'),
                ('KSP', '0001'),
                ('KSQ', '1001'),
            ],
        )
        self.assertEqual(len(fx_service.calls), 1)
        self.assertEqual(result['legs']['flow']['status'], 'ready')
        self.assertEqual(result['legs']['fx']['status'], 'cached')
        self.assertEqual(result['markets']['kospi']['flow_leg']['status'], 'ready')
        self.assertTrue(result['markets']['kospi']['flow_leg']['current_session'])
        self.assertEqual(
            result['markets']['kospi']['flow_leg']['provider_business_date'],
            '2026-04-29',
        )
        self.assertEqual(
            result['markets']['kospi']['flow_leg']['provider_session_time'],
            '09:05:00',
        )
        self.assertLessEqual(
            result['markets']['kospi']['flow_leg']['observation_age_seconds'],
            settings.market_snapshot_open_drive_max_age_seconds,
        )
        self.assertEqual(result['markets']['kospi']['foreign_net_value'], -1_455_933_000_000)

    async def test_preopen_flow_is_fetched_but_stays_unverified_until_current_session_row_exists(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        client.provider_business_date = '20260428'
        client.provider_session_time = '153000'
        fx_service = FakeFXService()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=fx_service,
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
            refresh_interval_seconds=3600,
        )
        current = datetime.fromisoformat('2026-04-29T08:50:20+09:00')
        service._now = lambda: current

        preopen = await service.refresh_market_snapshot_if_due(
            trigger='preopen_prepare',
            force_index=True,
        )

        assert preopen is not None
        self.assertEqual(preopen['markets']['kospi']['flow_leg']['status'], 'unverified')
        self.assertFalse(preopen['markets']['kospi']['flow_leg']['current_session'])
        self.assertEqual(
            preopen['markets']['kospi']['flow_leg']['provider_business_date'],
            '2026-04-28',
        )
        self.assertIn('markets.investor_flow', preopen['missing_fields'])

        current = datetime.fromisoformat('2026-04-29T09:00:20+09:00')
        client.provider_business_date = '20260429'
        client.provider_session_time = '090000'
        opened = await service.refresh_market_snapshot_if_due(
            trigger='first_regular_session_bucket',
            force_index=True,
        )

        assert opened is not None
        self.assertEqual(opened['markets']['kospi']['flow_leg']['status'], 'ready')
        self.assertTrue(opened['markets']['kospi']['flow_leg']['current_session'])
        self.assertEqual(opened['markets']['kospi']['flow_leg']['provider_business_date'], '2026-04-29')
        self.assertEqual(opened['markets']['kospi']['flow_leg']['provider_session_time'], '09:00:00')
        self.assertEqual(len(client.flow_calls), 4)
        self.assertEqual(len(fx_service.calls), 1)

    async def test_postclose_flow_preserves_same_day_session_provenance_without_live_freshness(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        client.provider_session_time = '153000'
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )
        service._now = lambda: datetime.fromisoformat(
            '2026-04-29T20:10:00+09:00'
        )

        result = await service.refresh_market_snapshot_if_due(
            trigger='postclose_eod_context',
            force_index=True,
        )

        assert result is not None
        flow_leg = result['markets']['kospi']['flow_leg']
        self.assertEqual(flow_leg['status'], 'unverified')
        self.assertTrue(flow_leg['current_session'])
        self.assertEqual(flow_leg['provider_business_date'], '2026-04-29')
        self.assertEqual(flow_leg['provider_session_time'], '15:30:00')
        self.assertGreater(
            flow_leg['observation_age_seconds'],
            settings.market_snapshot_open_drive_max_age_seconds,
        )

    async def test_postclose_refresh_keeps_last_trusted_same_day_flow_as_cached(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        fx_service = FakeFXService()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=fx_service,
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
            refresh_interval_seconds=3600,
        )
        current = datetime.fromisoformat('2026-04-29T15:30:20+09:00')
        client.provider_session_time = '153000'
        service._now = lambda: current
        trusted = await service.refresh_market_snapshot_if_due(
            trigger='closing_bucket',
            force_index=True,
        )
        assert trusted is not None
        trusted_flow = trusted['markets']['kospi']['flow_leg']
        self.assertEqual(trusted_flow['status'], 'ready')

        current = datetime.fromisoformat('2026-04-29T20:10:00+09:00')
        refreshed = await service.refresh_market_snapshot_if_due(
            trigger='postclose_hourly',
            force=True,
        )

        assert refreshed is not None
        cached_flow = refreshed['markets']['kospi']['flow_leg']
        self.assertEqual(cached_flow['status'], 'cached')
        self.assertTrue(cached_flow['current_session'])
        self.assertEqual(
            cached_flow['provider_observed_at'],
            trusted_flow['provider_observed_at'],
        )
        self.assertEqual(
            refreshed['markets']['kospi']['foreign_net_value'],
            trusted['markets']['kospi']['foreign_net_value'],
        )

    async def test_index_only_refresh_does_not_relabel_unavailable_flow_as_cached(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FailingFlowKISClient()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
            refresh_interval_seconds=3600,
        )
        current = datetime.fromisoformat('2026-04-29T10:05:20+09:00')
        service._now = lambda: current
        await service.refresh_market_snapshot_if_due(trigger='flow_failure', force=True)
        current = datetime.fromisoformat('2026-04-29T10:10:20+09:00')
        client.provider_session_time = '101000'

        result = await service.refresh_market_snapshot_if_due(
            trigger='index_only_after_flow_failure',
            force_index=True,
        )

        assert result is not None
        self.assertEqual(result['markets']['kospi']['index_leg']['status'], 'ready')
        self.assertEqual(result['markets']['kospi']['flow_leg']['status'], 'unavailable')
        self.assertEqual(result['legs']['flow']['status'], 'unavailable')
        self.assertEqual(result['status'], 'partial')

    async def test_index_only_refresh_does_not_relabel_missing_fx_as_cached(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        settings.koreaexim_api_key = ''
        client = FakeKISClient()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
            refresh_interval_seconds=3600,
        )
        current = datetime.fromisoformat('2026-04-29T10:05:20+09:00')
        service._now = lambda: current
        await service.refresh_market_snapshot_if_due(trigger='fx_missing', force=True)
        current = datetime.fromisoformat('2026-04-29T10:10:20+09:00')
        client.provider_session_time = '101000'

        result = await service.refresh_market_snapshot_if_due(
            trigger='index_only_after_fx_missing',
            force_index=True,
        )

        assert result is not None
        self.assertEqual(result['markets']['kospi']['index_leg']['status'], 'ready')
        self.assertEqual(result['legs']['fx']['status'], 'missing')
        self.assertEqual(result['usd_krw']['status'], 'missing')
        self.assertEqual(result['status'], 'partial')

    async def test_index_only_refresh_does_not_delay_hourly_optional_leg_due_time(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        fx_service = FakeFXService()
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=fx_service,
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
            refresh_interval_seconds=3600,
        )
        current = datetime.fromisoformat('2026-04-29T14:00:20+09:00')
        client.provider_session_time = '140000'
        service._now = lambda: current
        await service.refresh_market_snapshot_if_due(trigger='initial', force=True)

        current = datetime.fromisoformat('2026-04-29T14:30:20+09:00')
        client.provider_session_time = '143000'
        index_only_result = await service.refresh_market_snapshot_if_due(
            trigger='last_index_window_bucket',
            force_index=True,
        )
        assert index_only_result is not None
        self.assertEqual(
            index_only_result['freshness']['next_refresh_due_at'],
            '2026-04-29T15:00:20+09:00',
        )

        current = datetime.fromisoformat('2026-04-29T15:00:20+09:00')
        client.provider_session_time = '150000'
        result = await service.refresh_market_snapshot_if_due(
            trigger='regular_hourly_due',
        )

        assert result is not None
        self.assertEqual(len(client.index_calls), 12)
        self.assertEqual(client.index_calls.count('0001'), 6)
        self.assertEqual(client.index_calls.count('1001'), 6)
        self.assertEqual(client.flow_calls, [('KSP', '0001'), ('KSQ', '1001')] * 3)
        self.assertEqual(len(fx_service.calls), 2)
        self.assertEqual(result['legs']['flow']['status'], 'ready')
        self.assertEqual(result['legs']['fx']['status'], 'ready')

    async def test_get_market_snapshot_normalizes_legacy_cached_investor_flow_values(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        client = FakeKISClient()
        fx_service = FakeFXService()
        cache_store = InMemoryCacheStore()
        cached_at = datetime.fromisoformat('2026-04-29T10:05:12+09:00')
        cache_store.record = MarketSnapshotCacheRecord(
            payload={
                'as_of': cached_at.isoformat(),
                'status': 'ready',
                'missing_fields': [],
                'stale_reason': None,
                'markets': {
                    'kospi': {
                        'label': 'KOSPI',
                        'index_code': '0001',
                        'value': 2642.07,
                        'change': 2.78,
                        'change_percent': 0.11,
                        'open': 2651.63,
                        'high': 2653.87,
                        'low': 2634.29,
                        'volume': 305715,
                        'trading_value': 4736153,
                        'advancers': 512,
                        'unchanged': 94,
                        'decliners': 330,
                        'foreign_net_quantity': -5290,
                        'foreign_net_value': -1455933,
                        'institution_net_quantity': 720,
                        'institution_net_value': 283792,
                    },
                    'kosdaq': {
                        'label': 'KOSDAQ',
                        'index_code': '1001',
                        'value': 857.60,
                        'change': -1.61,
                        'change_percent': -0.19,
                        'open': 863.69,
                        'high': 864.24,
                        'low': 854.72,
                        'volume': 1312496,
                        'trading_value': 11507962,
                        'advancers': 828,
                        'unchanged': 94,
                        'decliners': 716,
                        'foreign_net_quantity': -18565,
                        'foreign_net_value': -211205,
                        'institution_net_quantity': -4738,
                        'institution_net_value': -304502,
                    },
                },
                'usd_krw': {
                    'pair': 'USD/KRW',
                    'rate': 1444.5,
                    'effective_date': '2026-04-29',
                    'fallback_applied': False,
                    'status': 'ready',
                    'source': 'live',
                    'stale_reason': None,
                    'detail': None,
                    'captured_at': cached_at.isoformat(),
                },
            },
            snapshot_status='ready',
            stale_reason=None,
            as_of=cached_at,
            last_refresh_attempted_at=cached_at,
            last_refresh_succeeded_at=cached_at,
            last_refresh_status='success',
            last_refresh_error=None,
            refresh_trigger='seed_cache',
            created_at=cached_at,
            updated_at=cached_at,
        )
        service = MarketSnapshotService(
            kis_api_client=client,
            koreaexim_service=fx_service,
            cache_store=cache_store,
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )

        result = await service.get_market_snapshot()

        self.assertEqual(client.token_calls, 0)
        self.assertEqual(len(fx_service.calls), 0)
        self.assertEqual(result['markets']['kospi']['trading_value_unit'], 'million_krw')
        self.assertEqual(result['markets']['kospi']['foreign_net_value'], -1_455_933_000_000)
        self.assertEqual(result['markets']['kospi']['institution_net_value'], 283_792_000_000)
        self.assertEqual(result['markets']['kospi']['investor_flow_value_unit'], 'krw')
        self.assertEqual(result['markets']['kosdaq']['foreign_net_value'], -211_205_000_000)
        self.assertEqual(result['markets']['kosdaq']['institution_net_value'], -304_502_000_000)
        self.assertEqual(result['markets']['kosdaq']['investor_flow_value_unit'], 'krw')
        self.assertTrue(result['freshness']['served_from_cache'])

    async def test_get_market_snapshot_requires_real_kis_domain_when_override_is_disabled_without_cache(self) -> None:
        settings.kis_use_mock = True
        settings.market_snapshot_kis_use_real = False
        service = MarketSnapshotService(
            kis_api_client=FakeKISClient(),
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )

        with self.assertRaises(MarketSnapshotConfigurationError) as ctx:
            await service.get_market_snapshot()

        self.assertIn('MARKET_SNAPSHOT_KIS_USE_REAL', str(ctx.exception))

    async def test_refresh_returns_partial_when_fx_quota_is_exhausted_without_cache(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        fx_service = SequencedFXService([KoreaEximAPIError('Korea Exim returned result=4')])
        service = MarketSnapshotService(
            kis_api_client=FakeKISClient(),
            koreaexim_service=fx_service,
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
        )

        result = await service.refresh_market_snapshot_if_due(trigger='test_partial', force=True)
        cached_result = await service.get_market_snapshot()

        self.assertIsNotNone(result)
        self.assertEqual(result['status'], 'partial')
        self.assertIn('usd_krw.rate', result['missing_fields'])
        self.assertEqual(result['stale_reason'], 'koreaexim_quota_exhausted')
        self.assertEqual(result['usd_krw']['status'], 'missing')
        self.assertEqual(result['usd_krw']['source'], 'unavailable')
        self.assertEqual(result['freshness']['last_refresh_status'], 'degraded')
        self.assertIn('result=4', result['freshness']['last_refresh_error'])
        self.assertEqual(cached_result['status'], 'partial')
        self.assertEqual(len(fx_service.calls), 1)

    async def test_refresh_uses_cached_fx_after_quota_exhaustion_and_skips_same_day_retry(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        fx_service = SequencedFXService(
            [
                {
                    'provider': 'koreaexim',
                    'requested_date': '20260429',
                    'effective_date': '20260429',
                    'fallback_applied': False,
                    'currency': 'USD',
                    'count': 1,
                    'items': [{'currency_code': 'USD', 'exchange_rate': 1444.5}],
                },
                KoreaEximAPIError('Korea Exim returned result=4'),
            ]
        )
        service = MarketSnapshotService(
            kis_api_client=FakeKISClient(),
            koreaexim_service=fx_service,
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=self.fx_snapshot_store,
            refresh_interval_seconds=0,
        )

        ready_result = await service.refresh_market_snapshot_if_due(trigger='test_ready', force=True)
        stale_result = await service.refresh_market_snapshot_if_due(trigger='test_stale', force=True)
        throttled_result = await service.refresh_market_snapshot_if_due(trigger='test_throttled', force=True)

        self.assertIsNotNone(ready_result)
        self.assertEqual(ready_result['status'], 'ready')
        self.assertEqual(stale_result['status'], 'stale')
        self.assertEqual(stale_result['stale_reason'], 'koreaexim_quota_exhausted')
        self.assertEqual(stale_result['usd_krw']['status'], 'stale')
        self.assertEqual(stale_result['usd_krw']['source'], 'cache')
        self.assertEqual(stale_result['usd_krw']['rate'], 1444.5)
        self.assertIn('result=4', stale_result['freshness']['last_refresh_error'])
        self.assertEqual(throttled_result['status'], 'stale')
        self.assertEqual(throttled_result['usd_krw']['source'], 'cache')
        self.assertEqual(throttled_result['usd_krw']['stale_reason'], 'koreaexim_quota_exhausted')
        self.assertEqual(len(fx_service.calls), 2)

    async def test_refresh_uses_persisted_fx_fallback_after_restart_when_live_fx_is_unavailable(self) -> None:
        settings.kis_use_mock = False
        settings.market_snapshot_kis_use_real = True
        durable_fx_store = InMemoryFXSnapshotStore()

        seed_service = MarketSnapshotService(
            kis_api_client=FakeKISClient(),
            koreaexim_service=FakeFXService(),
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=durable_fx_store,
        )
        seeded = await seed_service.refresh_market_snapshot_if_due(trigger='seed_snapshot', force=True)

        failing_fx_service = SequencedFXService([KoreaEximAPIError('Korea Exim returned result=4')])
        restarted_service = MarketSnapshotService(
            kis_api_client=FakeKISClient(),
            koreaexim_service=failing_fx_service,
            cache_store=InMemoryCacheStore(),
            fx_snapshot_store_instance=durable_fx_store,
        )
        recovered = await restarted_service.refresh_market_snapshot_if_due(trigger='restart_refresh', force=True)

        self.assertIsNotNone(seeded)
        self.assertEqual(len(durable_fx_store.saved_records), 1)
        self.assertIsNotNone(recovered)
        self.assertEqual(recovered['status'], 'stale')
        self.assertEqual(recovered['stale_reason'], 'koreaexim_quota_exhausted')
        self.assertEqual(recovered['usd_krw']['status'], 'stale')
        self.assertEqual(recovered['usd_krw']['source'], 'cache')
        self.assertEqual(recovered['usd_krw']['rate'], 1444.5)
        self.assertEqual(recovered['usd_krw']['effective_date'], '2026-04-29')
        self.assertEqual(recovered['usd_krw']['captured_at'], seeded['usd_krw']['captured_at'])
        self.assertEqual(recovered['missing_fields'], [])
        self.assertEqual(recovered['freshness']['last_refresh_status'], 'degraded')
        self.assertEqual(len(failing_fx_service.calls), 1)


if __name__ == '__main__':
    unittest.main()
