import unittest
from copy import deepcopy
from datetime import date
from unittest.mock import AsyncMock, patch

from sqlalchemy import delete, select

from app.agent_context.eligibility import (
    build_agent_feedback_role_funnel,
    load_agent_feedback_eligibility_records,
)
from app.agent_context.run_modes import FEEDBACK_SCOPE_MODE_DECIDER_SCOPE_FAST_PATH
from app.db import engine, session_scope
from app.db_models import (
    DailyMarketRiskFilterResult,
    DailyMarketRiskSnapshot,
    DailyPriceBar,
    EODCollectionRun,
    Symbol,
)
from app.market_data_store import (
    load_daily_market_risk_filter_results,
    load_daily_market_risk_snapshots,
    persist_daily_price_bar,
)
from app.repositories.eod_run_repository import create_eod_collection_run
from app.signals.market_risk_evaluators import (
    build_market_risk_filter_result_from_snapshot,
    evaluate_market_risk_snapshot,
    evaluate_market_warning_reasons,
)
from app.signals.market_risk_filter import DailyMarketRiskFilterService
from app.signals.market_risk_snapshot import (
    DailyMarketRiskSnapshotService,
    MarketRiskSymbolInput,
    build_market_risk_snapshot,
)


class FakeKISRiskClient:
    def __init__(self, responses: dict[str, dict], errors: dict[str, Exception] | None = None):
        self.responses = responses
        self.errors = errors or {}

    async def fetch_domestic_quote_risk_status(self, symbol: str, market_code: str = 'J') -> dict:
        if symbol in self.errors:
            raise self.errors[symbol]
        return self.responses[symbol]


def _snapshot_receipts(collection):
    return [
        {**item, 'captured_at': f"{collection['market_date']}T21:00:00+09:00"}
        for item in collection['items']
    ]


class MarketRiskEvaluatorTests(unittest.TestCase):
    def test_single_price_requires_a_confirmed_kis_designation(self) -> None:
        for fields, reason in (
            ({'low_current_yn': ' Y '}, 'single_price_low_liquidity'),
            ({'sltr_yn': 'Y'}, 'single_price_liquidation'),
            ({'short_over_yn': 'Y', 'short_over_cls_code': '과열지정 '}, 'single_price_short_overheat'),
            ({'short_over_yn': 'Y', 'short_over_cls_code': '과열연장'}, 'single_price_short_overheat'),
            ({'short_over_yn': 'N', 'short_over_cls_code': '과열예고'}, None),
            ({'short_over_yn': 'Y', 'short_over_cls_code': '과열예고'}, None),
            ({'short_over_yn': 'N', 'short_over_cls_code': '과열지정'}, None),
            ({'ssts_hot_yn': 'Y', 'vi_cls_code': 'Y', 'low_current_yn': 'N'}, None),
            ({'low_current_yn': 'unknown', 'sltr_yn': None}, None),
            ({}, None),
        ):
            with self.subTest(fields=fields):
                snapshot = build_market_risk_snapshot(
                    symbol='005745', market_date='2026-12-17', quote_response={'output': fields},
                )
                result = build_market_risk_filter_result_from_snapshot(snapshot)
                self.assertEqual(result['passed_filter'], reason is None)
                self.assertEqual(result['filter_payload']['blocking_reasons'], [reason] if reason else [])

    def test_unknown_vi_evidence_is_conservatively_watchlisted_and_auditable(self) -> None:
        snapshot = {
            'symbol': '005930',
            'market_date': '2026-04-14',
            'vi_class_code': 'unexpected',
            'is_vi_triggered': False,
            'snapshot_payload': {'vi_evidence_status': 'unknown'},
        }

        result = build_market_risk_filter_result_from_snapshot(snapshot)

        self.assertTrue(result['passed_filter'])
        self.assertTrue(result['watchlist_flagged'])
        self.assertIn('volatility_interruption_evidence_unknown', result['filter_payload']['watchlist_reasons'])
        self.assertEqual(result['filter_payload']['vi_evidence_status'], 'unknown')

    def test_vi_code_reclassifies_legacy_stale_boolean_snapshot(self) -> None:
        result = build_market_risk_filter_result_from_snapshot(
            {
                'symbol': '005930',
                'market_date': '2026-04-14',
                'vi_class_code': 'N',
                'is_vi_triggered': True,
                'snapshot_payload': {},
            }
        )

        self.assertFalse(result['watchlist_flagged'])
        self.assertEqual(result['filter_payload']['vi_evidence_status'], 'inactive')

    def test_no_recent_trading_blocks_even_without_a_kis_halt_flag(self) -> None:
        snapshot = {
            'symbol': '000300',
            'market_date': '2026-11-06',
            'market_warning_code': '00',
            'is_trade_halted': False,
            'no_recent_trading': True,
        }

        evaluation = evaluate_market_risk_snapshot(snapshot)

        self.assertFalse(evaluation['passed_filter'])
        self.assertEqual(evaluation['risk_state'], 'fail')
        self.assertEqual(evaluation['blocking_reasons'], ['no_recent_trading'])
        self.assertTrue(evaluate_market_risk_snapshot({**snapshot, 'no_recent_trading': False})['passed_filter'])
        self.assertTrue(
            evaluate_market_risk_snapshot(
                {k: v for k, v in snapshot.items() if k != 'no_recent_trading'}
            )['passed_filter']
        )

    def test_evaluate_market_warning_reasons_distinguishes_blocking_and_watchlist_codes(self) -> None:
        blocking, watchlist = evaluate_market_warning_reasons({'market_warning_code': '03'})
        self.assertEqual(blocking, ['market_warning_03'])
        self.assertEqual(watchlist, [])

        blocking, watchlist = evaluate_market_warning_reasons({'market_warning_code': '01'})
        self.assertEqual(blocking, [])
        self.assertEqual(watchlist, ['market_warning_01'])

    def test_build_market_risk_filter_result_from_snapshot_combines_focused_evaluators(self) -> None:
        snapshot = {
            'symbol': '005930',
            'market_date': '2026-04-14',
            'market': 'KOSPI',
            'name_ko': '삼성전자',
            'source': 'kis_quote2_snapshot_v1',
            'feature_version': 'kis_quote2_snapshot_v1',
            'market_code': 'J',
            'source_endpoint': 'inquire-price-2',
            'market_warning_code': '01',
            'market_warning_name': '투자주의',
            'is_management_item': False,
            'is_investment_caution': True,
            'is_short_overheated': True,
            'short_overheat_class_code': '01',
            'is_short_sale_overheated': False,
            'vi_class_code': '01',
            'is_vi_triggered': True,
            'is_dishonest_disclosure': False,
            'is_trade_halted': False,
            'snapshot_payload': {'raw': {'fid': 'value'}},
            'captured_at': '2026-04-14T15:00:00+09:00',
        }

        evaluation = evaluate_market_risk_snapshot(snapshot)
        result = build_market_risk_filter_result_from_snapshot(snapshot)

        self.assertEqual(
            evaluation['watchlist_reasons'],
            ['market_warning_01', 'investment_caution', 'short_overheated', 'volatility_interruption'],
        )
        self.assertTrue(result['passed_filter'])
        self.assertTrue(result['watchlist_flagged'])
        self.assertEqual(result['risk_state'], 'watchlist')
        self.assertEqual(result['filter_payload']['snapshot_source'], 'kis_quote2_snapshot_v1')
        self.assertEqual(result['filter_payload']['snapshot_source_endpoint'], 'inquire-price-2')
        self.assertEqual(result['_snapshot_fields']['market_warning_code'], '01')


class DailyMarketRiskFilterServiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_rebuild_for_market_date_uses_snapshot_collection_and_continues_on_filter_persist_failures(self) -> None:
        snapshot_service = DailyMarketRiskSnapshotService()
        service = DailyMarketRiskFilterService(snapshot_service=snapshot_service)
        snapshot_collection = {
            'market_date': '2026-04-14',
            'source': 'kis_quote2_snapshot_v1',
            'feature_version': 'kis_quote2_snapshot_v1',
            'requested_symbols': ['005930', '000660', '051910'],
            'matched_symbols': ['005930', '000660', '051910'],
            'missing_symbols': [],
            'summary': {
                'matched_symbol_count': 3,
                'collected_count': 2,
                'management_item_count': 0,
                'warning_count': 1,
                'trade_halted_count': 0,
            },
            'snapshots_persisted': 2,
            'snapshots_failed': 1,
            'failed_symbols': ['051910'],
            'failed_symbol_errors': [{'symbol': '051910', 'error': 'kis unavailable'}],
            'items': [
                build_market_risk_snapshot(
                    symbol='005930',
                    market_date='2026-04-14',
                    market='KOSPI',
                    name_ko='삼성전자',
                    quote_response={
                        'output': {
                            'mrkt_warn_cls_code': '01',
                            'mrkt_warn_cls_name': '투자주의',
                            'mang_issu_yn': 'N',
                            'invt_caful_yn': 'Y',
                            'short_over_yn': 'N',
                            'ssts_hot_yn': 'N',
                            'vi_cls_code': '00',
                            'insn_pbnt_yn': 'N',
                            'trht_yn': 'N',
                        }
                    },
                ),
                build_market_risk_snapshot(
                    symbol='000660',
                    market_date='2026-04-14',
                    market='KOSPI',
                    name_ko='SK하이닉스',
                    quote_response={
                        'output': {
                            'mrkt_warn_cls_code': '00',
                            'mrkt_warn_cls_name': '해당없음',
                            'mang_issu_yn': 'N',
                            'invt_caful_yn': 'N',
                            'short_over_yn': 'N',
                            'ssts_hot_yn': 'N',
                            'vi_cls_code': '00',
                            'insn_pbnt_yn': 'N',
                            'trht_yn': 'N',
                        }
                    },
                ),
            ],
        }

        def upsert_side_effect(item: dict) -> None:
            if item['symbol'] == '000660':
                raise ValueError('malformed persisted row')

        with (
            patch.object(
                snapshot_service,
                'collect_for_market_date',
                new=AsyncMock(return_value=snapshot_collection),
            ) as collect_snapshots,
            patch('app.signals.market_risk_filter.load_daily_market_risk_snapshots',
                  return_value=_snapshot_receipts(snapshot_collection)),
            patch(
                'app.signals.market_risk_filter.upsert_daily_market_risk_filter_results',
                side_effect=ValueError('batch contains malformed row'),
            ) as bulk_upsert,
            patch(
                'app.signals.market_risk_filter.upsert_daily_market_risk_filter_result',
                side_effect=upsert_side_effect,
            ) as upsert,
        ):
            result = await service.rebuild_for_market_date(market_date='2026-04-14')

        collect_snapshots.assert_awaited_once_with(
            market_date=date(2026, 4, 14),
            symbols=None,
            market_code='J',
            run_id=None,
            fetch_concurrency=None,
            progress_callback=None,
        )
        self.assertEqual(result['results_persisted'], 1)
        self.assertEqual(result['results_failed'], 2)
        self.assertEqual(result['snapshot_collection']['snapshots_persisted'], 2)
        self.assertEqual(result['summary']['matched_symbol_count'], 3)
        self.assertEqual(result['summary']['evaluated_count'], 2)
        self.assertEqual(result['summary']['watchlist_count'], 1)
        self.assertEqual(
            result['summary']['screening_rejected_count'],
            0,
        )
        self.assertNotIn('failed_count', result['summary'])
        self.assertEqual(result['failed_symbols'], ['051910', '000660'])
        self.assertEqual(
            result['scope_outcome_manifest_version'],
            'market_risk_filter_scope_outcomes_v1',
        )
        self.assertEqual(
            result['successful_stock_codes'],
            ['005930'],
        )
        self.assertEqual(
            result['retry_debt_stock_codes'],
            ['000660', '051910'],
        )
        bulk_upsert.assert_called_once()
        self.assertEqual(upsert.call_count, 2)
        self.assertEqual([item['symbol'] for item in result['items']], ['005930'])
        self.assertEqual(
            result['items'][0]['filter_payload']['watchlist_reasons'],
            ['market_warning_01', 'investment_caution'],
        )

    @staticmethod
    def _quiet_snapshot(symbol: str) -> dict:
        return build_market_risk_snapshot(
            symbol=symbol,
            market_date='2026-11-06',
            market='KOSPI',
            name_ko=symbol,
            quote_response={
                'output': {
                    'mrkt_warn_cls_code': '00',
                    'mrkt_warn_cls_name': '해당없음',
                    'mang_issu_yn': 'N',
                    'invt_caful_yn': 'N',
                    'short_over_yn': 'N',
                    'ssts_hot_yn': 'N',
                    'vi_cls_code': '00',
                    'insn_pbnt_yn': 'N',
                    'trht_yn': 'N',
                }
            },
        )

    def _service_with(self, symbols: list[str]):
        snapshot_service = DailyMarketRiskSnapshotService()
        service = DailyMarketRiskFilterService(snapshot_service=snapshot_service)
        collection = {
            'market_date': '2026-11-06',
            'source': 'kis_quote2_snapshot_v1',
            'feature_version': 'kis_quote2_snapshot_v1',
            'requested_symbols': symbols,
            'matched_symbols': symbols,
            'missing_symbols': [],
            'summary': {'matched_symbol_count': len(symbols)},
            'snapshots_persisted': len(symbols),
            'snapshots_failed': 0,
            'failed_symbols': [],
            'failed_symbol_errors': [],
            'items': [self._quiet_snapshot(symbol) for symbol in symbols],
        }
        return service, snapshot_service, collection

    async def test_dormant_symbol_is_screened_out_and_traded_symbol_still_passes(self) -> None:
        service, snapshot_service, collection = self._service_with(['000300', '005930'])

        with (
            patch.object(snapshot_service, 'collect_for_market_date', new=AsyncMock(return_value=collection)),
            patch('app.signals.market_risk_filter.load_daily_market_risk_snapshots',
                  return_value=_snapshot_receipts(collection)),
            patch(
                'app.signals.market_risk_filter.load_symbols_without_recent_trading',
                return_value=['000300'],
            ) as loader,
            patch('app.signals.market_risk_filter.upsert_daily_market_risk_filter_results'),
        ):
            result = await service.rebuild_for_market_date(market_date='2026-11-06')

        by_symbol = {item['symbol']: item for item in result['items']}
        self.assertFalse(by_symbol['000300']['passed_filter'])
        self.assertEqual(by_symbol['000300']['risk_state'], 'fail')
        self.assertEqual(
            by_symbol['000300']['filter_payload']['blocking_reasons'],
            ['no_recent_trading'],
        )
        self.assertTrue(by_symbol['005930']['passed_filter'])
        self.assertEqual(result['summary']['screening_rejected_count'], 1)
        self.assertEqual(loader.call_args.kwargs['symbols'], ['000300', '005930'])

    async def test_dormancy_lookup_failure_does_not_fail_the_stage(self) -> None:
        service, snapshot_service, collection = self._service_with(['000300', '005930'])

        with (
            patch.object(snapshot_service, 'collect_for_market_date', new=AsyncMock(return_value=collection)),
            patch('app.signals.market_risk_filter.load_daily_market_risk_snapshots',
                  return_value=_snapshot_receipts(collection)),
            patch(
                'app.signals.market_risk_filter.load_symbols_without_recent_trading',
                side_effect=RuntimeError('db hiccup'),
            ),
            patch('app.signals.market_risk_filter.upsert_daily_market_risk_filter_results'),
            self.assertLogs('app.signals.market_risk_filter', level='ERROR'),
        ):
            result = await service.rebuild_for_market_date(market_date='2026-11-06')

        self.assertEqual(result['results_failed'], 0)
        self.assertTrue(all(item['passed_filter'] for item in result['items']))

    async def test_mismatched_snapshot_receipt_keeps_valid_sibling_and_real_debt(self) -> None:
        service, snapshot_service, collection = self._service_with(['000300', '005930'])
        for case in ('missing', 'wrong_eod', 'wrong_date', 'wrong_symbol', 'wrong_source',
                     'changed_raw', 'changed_halt', 'missing_capture'):
            with self.subTest(case=case):
                receipts = deepcopy(_snapshot_receipts(collection))
                bad = receipts[0]
                if case == 'missing':
                    receipts.pop(0)
                elif case == 'wrong_eod':
                    bad['eod_run_id'] = 999
                elif case == 'wrong_date':
                    bad['market_date'] = '2026-11-05'
                elif case == 'wrong_symbol':
                    bad['symbol'] = '999999'
                elif case == 'wrong_source':
                    bad['source'] = 'other_provider'
                elif case == 'changed_raw':
                    bad['snapshot_payload']['raw']['vi_cls_code'] = 'Y'
                elif case == 'changed_halt':
                    bad['is_trade_halted'] = True
                else:
                    bad['captured_at'] = None
                with (
                    patch.object(snapshot_service, 'collect_for_market_date', new=AsyncMock(return_value=collection)),
                    patch('app.signals.market_risk_filter.load_daily_market_risk_snapshots', return_value=receipts),
                    patch('app.signals.market_risk_filter.load_symbols_without_recent_trading', return_value=[]),
                    patch('app.signals.market_risk_filter.upsert_daily_market_risk_filter_results'),
                ):
                    result = await service.rebuild_for_market_date(market_date='2026-11-06')
                self.assertEqual(result['successful_stock_codes'], ['005930'])
                self.assertEqual(result['retry_debt_stock_codes'], ['000300'])
                self.assertEqual(result['results_failed'], 1)
                self.assertIn('persisted_market_risk_snapshot_receipt_mismatch', result['failed_symbol_errors'][0]['error'])

    async def test_exact_scope_preserves_causally_skipped_symbols_as_retry_debt(
        self,
    ) -> None:
        snapshot_service = DailyMarketRiskSnapshotService()
        service = DailyMarketRiskFilterService(
            snapshot_service=snapshot_service
        )
        exact_symbols = ['000001', '000002', '000003']
        admitted_symbols = exact_symbols[1:]
        snapshot_items = [
            build_market_risk_snapshot(
                symbol=symbol,
                market_date='2026-04-14',
                quote_response={'output': {}},
            )
            for symbol in admitted_symbols
        ]
        snapshot_collection = {
            'market_date': '2026-04-14',
            'source': 'kis_quote2_snapshot_v1',
            'feature_version': 'kis_quote2_snapshot_v1',
            'requested_symbols': admitted_symbols,
            'matched_symbols': admitted_symbols,
            'missing_symbols': [],
            'snapshots_persisted': 2,
            'snapshots_failed': 0,
            'failed_symbols': [],
            'failed_symbol_errors': [],
            'items': snapshot_items,
            'scope_finalization': {'ready': True},
        }

        with (
            patch.object(
                snapshot_service,
                'collect_for_market_date',
                new=AsyncMock(return_value=snapshot_collection),
            ),
            patch('app.signals.market_risk_filter.load_daily_market_risk_snapshots',
                  return_value=_snapshot_receipts(snapshot_collection)),
            patch(
                'app.signals.market_risk_filter.'
                'replace_daily_market_risk_filter_results_exact_scope',
                return_value={
                    'successful_symbols': admitted_symbols,
                    'failed_symbols': exact_symbols[:1],
                    'failed_symbol_errors': [{
                        'symbol': exact_symbols[0],
                        'error': 'result_not_persisted',
                    }],
                    'scope_finalization': {'ready': True},
                },
            ),
        ):
            result = await service.rebuild_for_market_date(
                market_date='2026-04-14',
                symbols=admitted_symbols,
                exact_scope_symbols=exact_symbols,
            )

        self.assertEqual(result['selected_stock_codes'], exact_symbols)
        self.assertEqual(
            result['successful_stock_codes'],
            admitted_symbols,
        )
        self.assertEqual(
            result['retry_debt_stock_codes'],
            exact_symbols[:1],
        )
        self.assertEqual(result['results_persisted'], 2)
        self.assertEqual(result['results_failed'], 1)

    async def test_rebuild_propagates_checkpoint_failure_before_persistence(
        self,
    ) -> None:
        snapshot_service = DailyMarketRiskSnapshotService()
        service = DailyMarketRiskFilterService(
            snapshot_service=snapshot_service
        )
        snapshot_collection = {
            'market_date': '2026-04-14',
            'source': 'kis_quote2_snapshot_v1',
            'feature_version': 'kis_quote2_snapshot_v1',
            'requested_symbols': ['005930'],
            'matched_symbols': ['005930'],
            'missing_symbols': [],
            'failed_symbols': [],
            'failed_symbol_errors': [],
            'items': [
                build_market_risk_snapshot(
                    symbol='005930',
                    market_date='2026-04-14',
                    quote_response={'output': {}},
                )
            ],
        }

        def _failing_checkpoint_callback(**_payload) -> None:
            raise RuntimeError('checkpoint store unavailable')

        with (
            patch.object(
                snapshot_service,
                'collect_for_market_date',
                new=AsyncMock(return_value=snapshot_collection),
            ),
            patch('app.signals.market_risk_filter.load_daily_market_risk_snapshots',
                  return_value=_snapshot_receipts(snapshot_collection)),
            patch(
                'app.signals.market_risk_filter.'
                'upsert_daily_market_risk_filter_results'
            ) as persist_results,
        ):
            with self.assertRaisesRegex(
                RuntimeError,
                'checkpoint store unavailable',
            ):
                await service.rebuild_for_market_date(
                    market_date='2026-04-14',
                    progress_callback=_failing_checkpoint_callback,
                )

        persist_results.assert_not_called()

    def test_inspect_resolves_latest_on_or_before_requested_market_date(self) -> None:
        service = DailyMarketRiskFilterService()
        stored_items = [
            {
                'symbol': '005930',
                'feature_version': 'kis_market_risk_v1',
                'market_date': '2026-04-14',
                'passed_filter': True,
                'watchlist_flagged': True,
            }
        ]

        with (
            patch(
                'app.signals.market_risk_filter.load_latest_available_daily_market_risk_filter_result_date',
                return_value='2026-04-14',
            ) as latest_date,
            patch(
                'app.signals.market_risk_filter.load_daily_market_risk_filter_results',
                return_value=stored_items,
            ) as loader,
        ):
            result = service.inspect(market_date='2026-04-15', symbol='5930', limit=50)

        latest_date.assert_called_once_with(
            market_date=date(2026, 4, 15),
            symbols=['005930'],
        )
        loader.assert_called_once_with(
            market_date='2026-04-14',
            symbols=['005930'],
            limit=1,
        )
        self.assertEqual(result['requested_market_date'], '2026-04-15')
        self.assertEqual(result['resolved_market_date'], '2026-04-14')
        self.assertTrue(result['is_latest_fallback'])
        self.assertEqual(result['summary']['watchlist_count'], 1)
        self.assertEqual(result['item'], stored_items[0])


class MarketRiskFilterPersistenceIntegrationTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls) -> None:
        DailyMarketRiskSnapshot.__table__.create(bind=engine, checkfirst=True)

    def setUp(self) -> None:
        snapshot_client = FakeKISRiskClient(
            responses={
                '196001': {
                    'output': {
                        'mrkt_warn_cls_code': '01',
                        'mrkt_warn_cls_name': '투자주의',
                        'mang_issu_yn': 'N',
                        'invt_caful_yn': 'Y',
                        'short_over_yn': 'N',
                        'ssts_hot_yn': 'N',
                        'vi_cls_code': '00',
                        'insn_pbnt_yn': 'N',
                        'trht_yn': 'N',
                    }
                },
                '196002': {
                    'output': {
                        'mrkt_warn_cls_code': '00',
                        'mrkt_warn_cls_name': '해당없음',
                        'mang_issu_yn': 'Y',
                        'invt_caful_yn': 'N',
                        'short_over_yn': 'N',
                        'ssts_hot_yn': 'N',
                        'vi_cls_code': '00',
                        'insn_pbnt_yn': 'N',
                        'trht_yn': 'Y',
                    }
                },
            }
        )
        self.snapshot_service = DailyMarketRiskSnapshotService(client=snapshot_client)
        self.filter_service = DailyMarketRiskFilterService(snapshot_service=self.snapshot_service)
        self.market_date = date(2026, 4, 25)
        self.symbols = ['196001', '196002']
        self.run_id = create_eod_collection_run(
            market='KRX',
            trade_date=self.market_date.isoformat(),
            source='pykrx',
            trigger='test_market_risk_filter',
            symbols_total=2,
            run_metadata={'mode': 'daily_auto'},
        )
        for symbol in self.symbols:
            persist_daily_price_bar(
                {
                    'symbol': symbol,
                    'market': 'KRX',
                    'business_date': self.market_date.isoformat(),
                    'open_price': 100,
                    'high_price': 110,
                    'low_price': 90,
                    'close_price': 105,
                    'volume': 1_000,
                    'turnover': 105_000,
                    'source': 'test',
                },
                run_id=self.run_id,
            )

    def tearDown(self) -> None:
        with session_scope() as session:
            symbol_ids = list(session.execute(select(Symbol.id).where(Symbol.symbol.in_(self.symbols))).scalars().all())
            if symbol_ids:
                session.execute(delete(DailyMarketRiskFilterResult).where(DailyMarketRiskFilterResult.symbol_id.in_(symbol_ids)))
                session.execute(delete(DailyMarketRiskSnapshot).where(DailyMarketRiskSnapshot.symbol_id.in_(symbol_ids)))
                session.execute(delete(DailyPriceBar).where(DailyPriceBar.symbol_id.in_(symbol_ids)))
            session.execute(delete(Symbol).where(Symbol.symbol.in_(self.symbols)))
            session.execute(delete(EODCollectionRun).where(EODCollectionRun.id == self.run_id))

    async def test_rebuild_persists_snapshot_and_filter_views(self) -> None:
        inputs = [
            MarketRiskSymbolInput(symbol='196001', name_ko='테스트주의', market='KOSPI'),
            MarketRiskSymbolInput(symbol='196002', name_ko='테스트관리', market='KOSDAQ'),
        ]

        with patch.object(self.snapshot_service, '_load_symbol_rows', return_value=(inputs, self.symbols, [])):
            result = await self.filter_service.rebuild_for_market_date(
                market_date=self.market_date.isoformat(),
                run_id=self.run_id,
            )

        snapshot_inspection = self.snapshot_service.inspect(market_date=self.market_date, symbol='196001')
        filter_inspection = self.filter_service.inspect(market_date=self.market_date, symbol='196001')
        stored_snapshots = load_daily_market_risk_snapshots(
            market_date=self.market_date,
            symbols=['196001'],
        )
        stored_filters = load_daily_market_risk_filter_results(
            market_date=self.market_date,
            symbols=['196001'],
        )

        self.assertEqual(result['snapshot_collection']['snapshots_persisted'], 2)
        self.assertEqual(result['results_persisted'], 2)
        self.assertEqual(result['summary']['watchlist_count'], 1)
        self.assertEqual(
            result['summary']['screening_rejected_count'],
            1,
        )
        self.assertNotIn('failed_count', result['summary'])
        self.assertEqual(
            result['selected_stock_codes'],
            self.symbols,
        )
        self.assertEqual(
            result['successful_stock_codes'],
            self.symbols,
        )
        self.assertEqual(result['retry_debt_stock_codes'], [])
        self.assertEqual(snapshot_inspection['item']['market_warning_code'], '01')
        self.assertEqual(filter_inspection['item']['risk_state'], 'watchlist')
        self.assertTrue(filter_inspection['item']['watchlist_flagged'])
        self.assertEqual(
            filter_inspection['summary']['screening_rejected_count'],
            0,
        )
        self.assertNotIn('failed_count', filter_inspection['summary'])
        self.assertTrue(stored_snapshots)
        self.assertTrue(stored_filters)
        self.assertEqual(stored_snapshots[0]['eod_run_id'], self.run_id)
        self.assertEqual(stored_filters[0]['eod_run_id'], self.run_id)
        self.assertEqual(
            stored_filters[0]['filter_payload']['snapshot_captured_at'],
            stored_snapshots[0]['captured_at'],
        )
        self.assertEqual(
            stored_filters[0]['filter_payload']['watchlist_reasons'],
            ['market_warning_01', 'investment_caution'],
        )
        self.assertNotIn('market_warning_code', stored_filters[0])

    async def test_low_liquidity_is_a_completed_exclusion_and_clears_on_exact_rebuild(self) -> None:
        symbol = self.symbols[0]
        inputs = [MarketRiskSymbolInput(symbol=symbol, name_ko='테스트', market='KOSPI')]
        output = self.snapshot_service.client.responses[symbol]['output']
        for flag in ('Y', 'N'):
            output['low_current_yn'] = flag
            with patch.object(self.snapshot_service, '_load_symbol_rows', return_value=(inputs, [symbol], [])):
                result = await self.filter_service.rebuild_for_market_date(
                    market_date=self.market_date, symbols=[symbol], exact_scope_symbols=[symbol], run_id=self.run_id,
                )
            self.assertEqual(result['successful_stock_codes'], [symbol])
            self.assertEqual(result['retry_debt_stock_codes'], [])
            self.assertEqual(result['summary']['screening_rejected_count'], int(flag == 'Y'))
            records = load_agent_feedback_eligibility_records(
                market_date=self.market_date, requested_symbols=[symbol], apply_entry_economics=False,
            )
            self.assertEqual(
                [reason['code'] for reason in records[0]['hard_block_reasons']],
                ['market_risk_single_price_low_liquidity'] if flag == 'Y' else [],
            )
            roles = ['short-term-decider', 'signal-decider']
            funnel = build_agent_feedback_role_funnel(
                records=records, roles=roles, requested_symbols=[symbol], candidate_symbols=[symbol],
                feedback_scope_mode=FEEDBACK_SCOPE_MODE_DECIDER_SCOPE_FAST_PATH,
            )
            self.assertEqual(funnel['role_symbols'], {role: [symbol] if flag == 'N' else [] for role in roles})

    async def test_targeted_exact_retry_preserves_unaffected_filter_rows(
        self,
    ) -> None:
        inputs = [
            MarketRiskSymbolInput(
                symbol='196001',
                name_ko='테스트주의',
                market='KOSPI',
            ),
            MarketRiskSymbolInput(
                symbol='196002',
                name_ko='테스트관리',
                market='KOSDAQ',
            ),
        ]
        retry_symbol = '196002'

        with patch.object(
            self.snapshot_service,
            '_load_symbol_rows',
            return_value=(inputs, self.symbols, []),
        ):
            initial = await self.filter_service.rebuild_for_market_date(
                market_date=self.market_date.isoformat(),
                run_id=self.run_id,
            )

        before_retry = load_daily_market_risk_filter_results(
            market_date=self.market_date,
            symbols=self.symbols,
        )
        unaffected_before = next(
            item for item in before_retry if item['symbol'] == '196001'
        )

        with patch.object(
            self.snapshot_service,
            '_load_symbol_rows',
            return_value=(inputs[1:], [retry_symbol], []),
        ):
            recovered = await self.filter_service.rebuild_for_market_date(
                market_date=self.market_date.isoformat(),
                symbols=[retry_symbol],
                exact_scope_symbols=[retry_symbol],
                run_id=self.run_id,
            )

        after_retry = load_daily_market_risk_filter_results(
            market_date=self.market_date,
            symbols=self.symbols,
        )
        unaffected_after = next(
            item for item in after_retry if item['symbol'] == '196001'
        )

        self.assertEqual(initial['results_persisted'], 2)
        self.assertEqual(
            recovered['selected_stock_codes'],
            [retry_symbol],
        )
        self.assertEqual(
            recovered['successful_stock_codes'],
            [retry_symbol],
        )
        self.assertEqual(recovered['retry_debt_stock_codes'], [])
        self.assertEqual(
            {item['symbol'] for item in after_retry},
            set(self.symbols),
        )
        self.assertEqual(unaffected_after, unaffected_before)


if __name__ == '__main__':
    unittest.main()
