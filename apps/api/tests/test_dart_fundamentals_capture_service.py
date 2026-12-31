import unittest
import asyncio
from datetime import date, timedelta
from unittest.mock import AsyncMock, Mock, patch

from sqlalchemy.exc import SQLAlchemyError

from app.agent_context.prerequisite_service import FEEDBACK_DATA_PREREQUISITE_STAGE_ORDER
from app.dart.fundamentals_capture_service import (
    DartFundamentalsProgressCallbackError,
    DartFundamentalsCaptureService as _DartFundamentalsCaptureService,
    _bounded_missing_probe_codes,
    _exact_reusable_fundamentals_scope_outcome,
    _load_active_symbols,
    _load_share_issuance_activation_audit,
    _normalize_active_universe_stock_codes,
    _normalize_exact_stock_code_manifest,
    build_row_payloads,
    infer_fundamentals_request,
    legacy_cfs_recovery_candidate_manifest_sha256,
    resolve_supported_dart_corp_record,
)
from app.dart.fundamentals_store import (
    LegacyCfsRecoveryCandidateDriftError,
)
from app.dart.signals_service import build_authoritative_absence_audit_signal
from app.integrations.dart.client import DartLookupError


def DartFundamentalsCaptureService(**kwargs):
    kwargs.setdefault('global_share_issuance_enabled', False)
    return _DartFundamentalsCaptureService(**kwargs)


def _feedback_prerequisites(*, status: str = 'ready', missing_stage_ids: list[str] | None = None) -> dict:
    missing_stage_ids = list(missing_stage_ids or [])
    ready = status == 'ready'
    return {
        'market_date': '2026-04-14',
        'fs_div': 'CFS',
        'status': status,
        'ready': ready,
        'required_stage_ids': list(FEEDBACK_DATA_PREREQUISITE_STAGE_ORDER),
        'ready_stage_ids': list(FEEDBACK_DATA_PREREQUISITE_STAGE_ORDER) if ready else [],
        'waiting_stage_ids': missing_stage_ids if status == 'waiting' else [],
        'blocked_stage_ids': missing_stage_ids if status == 'blocked' else [],
        'missing_prerequisites': [
            {
                'stage': stage_id,
                'label': stage_id.replace('_', ' '),
                'status': 'running' if status == 'waiting' else 'partial',
                'gate_status': status,
                'current_activity': f'{status} {stage_id}',
                'details': {},
            }
            for stage_id in missing_stage_ids
        ],
        'stages': {},
    }


def _exact_fundamentals_scope_outcome(
    selected_stock_codes: list[str],
    *,
    retry_debt_stock_codes: list[str] | None = None,
) -> dict:
    retry_debt = set(retry_debt_stock_codes or [])
    successful = [
        stock_code
        for stock_code in selected_stock_codes
        if stock_code not in retry_debt
    ]
    return {
        'scope_outcome_manifest_version': (
            'dart_fundamentals_scope_outcomes_v1'
        ),
        'selected_stock_codes': list(selected_stock_codes),
        'successful_stock_codes': successful,
        'retry_debt_stock_codes': sorted(retry_debt),
        'scope_outcome_manifest': [
            {
                'stock_code': stock_code,
                'outcome': (
                    'retry_debt'
                    if stock_code in retry_debt
                    else 'success'
                ),
            }
            for stock_code in selected_stock_codes
        ],
    }


def _complete_negative_audit_diagnostics() -> dict:
    return {
        'version': 'dart_audit_archive_diagnostics_v1',
        'archive_sha256': 'a' * 64,
        'archive_size_bytes': 321,
        'member_count': 1,
        'members': [],
        'decoded_member_count': 1,
        'aud_opn_table_count': 1,
        'audit_report_label_row_count': 1,
        'known_opinion_token_row_count': 1,
        'positive_authority_evidence_count': 0,
        'negative_authority_evidence_count': 1,
        'ambiguous_authority_evidence_count': 0,
        'truncated': False,
    }


def test_bounded_missing_probe_rotates_by_batch_without_daily_starvation() -> None:
    candidates = [f'{index:06d}' for index in range(300)]

    first = _bounded_missing_probe_codes(
        candidates,
        probe_limit=100,
        market_date=date(2026, 4, 14),
    )
    same_day = _bounded_missing_probe_codes(
        candidates,
        probe_limit=100,
        market_date=date(2026, 4, 14),
    )
    next_day = _bounded_missing_probe_codes(
        candidates,
        probe_limit=100,
        market_date=date(2026, 4, 15),
    )

    assert first == same_day
    assert len(first) == 100
    assert set(first).isdisjoint(next_day)


def test_fundamentals_stock_code_manifests_support_canonical_alpha_codes() -> None:
    assert _normalize_exact_stock_code_manifest(
        ['00088k', '5930', '00088K']
    ) == ['00088K', '005930']
    assert _normalize_active_universe_stock_codes(
        [{'symbol': '00088K'}, {'symbol': '5930'}]
    ) == ['00088K', '005930']

    with unittest.TestCase().assertRaisesRegex(
        ValueError,
        'invalid stock code',
    ):
        _normalize_exact_stock_code_manifest(['ABC123'])
    with unittest.TestCase().assertRaisesRegex(
        ValueError,
        'invalid stock code',
    ):
        _normalize_active_universe_stock_codes([{'symbol': 'ABC123'}])


def test_active_symbol_loader_keeps_only_canonical_krx_scope() -> None:
    rows = [
        {'symbol': '005930', 'market': 'KOSPI'},
        {'symbol': '0010A0', 'market': 'KOSDAQ'},
        {'symbol': 'AAPL', 'market': 'NASDAQ'},
        {'symbol': 'TQF2601', 'market': 'KOSPI'},
    ]

    with patch(
        'app.dart.fundamentals_capture_service.load_symbols',
        return_value=rows,
    ) as loader:
        assert _load_active_symbols() == rows[:2]

    loader.assert_called_once_with(
        is_active=True,
        markets=['KOSPI', 'KOSDAQ', 'KONEX', 'KRX'],
    )


def test_reusable_fundamentals_scope_accepts_alpha_and_rejects_malformed_codes() -> None:
    scope = _exact_fundamentals_scope_outcome(['00088K'])
    assert _exact_reusable_fundamentals_scope_outcome(
        {'fundamentals_scope_outcome': scope},
        selected_stock_codes=['00088K'],
    ) == scope

    malformed = _exact_fundamentals_scope_outcome(['ABC123'])
    assert _exact_reusable_fundamentals_scope_outcome(
        {'fundamentals_scope_outcome': malformed},
        selected_stock_codes=['ABC123'],
    ) is None


class FakeCaptureClient:
    def __init__(self):
        self.calls = []
        self.overview_calls = []
        self.lookup_calls = []

    async def fetch_company_overview(self, corp_code):
        self.overview_calls.append(corp_code)
        if corp_code == 'quarterly-non-calendar':
            return {'acc_mt': '03'}
        return {'acc_mt': '12'}

    async def fetch_financial_statements(self, **kwargs):
        self.calls.append(kwargs)
        if kwargs['corp_code'] == 'fail-me':
            raise RuntimeError('upstream timeout')
        if kwargs['corp_code'] == 'no-data':
            return {
                'status': '013',
                'message': 'No data',
                'list': [],
            }
        return {
            'status': '000',
            'message': 'OK',
            'list': [
                {
                    'rcept_no': '20260407000003',
                    'reprt_code': kwargs['reprt_code'],
                    'bsns_year': kwargs['bsns_year'],
                    'sj_div': 'IS',
                    'sj_nm': '손익계산서',
                    'account_id': 'ifrs-full_Revenue',
                    'account_nm': '매출액',
                    'thstrm_nm': '당기',
                    'thstrm_amount': '100,000',
                    'frmtrm_nm': '전기',
                    'frmtrm_amount': '90,000',
                    'ord': '1',
                    'currency': 'KRW',
                }
            ],
        }

    async def lookup_corp_code(self, *, stock_code=None, corp_code=None, corp_name=None):
        self.lookup_calls.append({'stock_code': stock_code, 'corp_code': corp_code, 'corp_name': corp_name})
        if stock_code == '999999':
            raise LookupError('Unknown stock_code: 999999')
        return {
            'corp_code': f'corp-{stock_code}',
            'corp_name': f'Corp {stock_code}',
            'stock_code': stock_code,
            'modify_date': '20260407',
        }


class FakeCaptureRepository:
    def __init__(self):
        self.created_runs = []
        self.completed_runs = []
        self.progress_updates = []
        self.stale_run_failures = []
        self.created_refresh_runs = []
        self.completed_refresh_runs = []
        self.refresh_progress_updates = []
        self.stale_refresh_run_failures = []
        self.latest_refresh_run = None
        self.symbol_states = {}
        self.successes = []
        self.failures = []
        self.terminals = []
        self.snapshots = []
        self.candidate_call_kwargs = []
        self.legacy_recovery_call_kwargs = []

    def create_capture_run(self, **kwargs):
        self.created_runs.append(kwargs)
        return 88

    def complete_capture_run(self, run_id, **kwargs):
        self.completed_runs.append((run_id, kwargs))

    def update_capture_run_progress(self, run_id, **kwargs):
        self.progress_updates.append((run_id, kwargs))

    def fail_stale_capture_runs(self, *, stale_before, error_message):
        self.stale_run_failures.append((stale_before, error_message))
        return []

    def create_refresh_run(self, **kwargs):
        self.created_refresh_runs.append(kwargs)
        return 188

    def complete_refresh_run(self, run_id, **kwargs):
        self.completed_refresh_runs.append((run_id, kwargs))

    def update_refresh_run_progress(self, run_id, **kwargs):
        self.refresh_progress_updates.append((run_id, kwargs))

    def fail_stale_refresh_runs(self, *, stale_before, error_message):
        self.stale_refresh_run_failures.append((stale_before, error_message))
        return []

    def get_latest_refresh_run(self, **kwargs):
        return self.latest_refresh_run

    def list_refresh_runs(self, **kwargs):
        return [self.latest_refresh_run] if self.latest_refresh_run else []

    def list_symbol_fundamentals_states(self, *, stock_codes, fs_div):
        return {
            stock_code: self.symbol_states.get(
                stock_code,
                {
                    'stock_code': stock_code,
                    'has_fundamentals': False,
                    'latest_fundamentals_receipt_date': None,
                    'latest_snapshot': None,
                },
            )
            for stock_code in stock_codes
        }

    def list_capture_candidates(
        self,
        *,
        limit=20,
        force=False,
        stock_codes=None,
        receipt_date_from=None,
        receipt_date_to=None,
        event_ids=None,
        oldest_first=False,
    ):
        self.candidate_call_kwargs.append(
            {
                'limit': limit,
                'force': force,
                'stock_codes': stock_codes,
                'receipt_date_from': receipt_date_from,
                'receipt_date_to': receipt_date_to,
                'event_ids': event_ids,
                'oldest_first': oldest_first,
            }
        )
        events = [
            {
                'id': 1,
                'rcept_no': '20260407000003',
                'corp_code': '00126380',
                'corp_name': '삼성전자',
                'stock_code': '005930',
                'report_nm': '사업보고서 (2025.12)',
                'filing_category': 'annual_report',
                'fundamentals_capture_status': 'pending',
            },
            {
                'id': 2,
                'rcept_no': '20260407000004',
                'corp_code': 'fail-me',
                'corp_name': '실패회사',
                'stock_code': '000001',
                'report_nm': '반기보고서 (2025.06)',
                'filing_category': 'semiannual_report',
                'fundamentals_capture_status': 'failed',
            },
            {
                'id': 3,
                'rcept_no': '20260407000005',
                'corp_code': 'quarterly-non-calendar',
                'corp_name': '비캘린더법인',
                'stock_code': '000002',
                'report_nm': '분기보고서 (2025.12)',
                'filing_category': 'quarterly_report',
                'fundamentals_capture_status': 'pending',
            },
        ]
        if receipt_date_from is not None or receipt_date_to is not None or event_ids is not None:
            events.extend(
                [
                    {
                        'id': 4,
                        'rcept_no': '20260410000001',
                        'corp_code': 'corp-005930',
                        'corp_name': '삼성전자',
                        'stock_code': '005930',
                        'report_nm': '분기보고서 (2026.03)',
                        'filing_category': 'quarterly_report',
                        'fundamentals_capture_status': 'pending',
                        'receipt_date': '2026-04-10',
                    },
                    {
                        'id': 5,
                        'rcept_no': '20250320000001',
                        'corp_code': 'corp-123456',
                        'corp_name': 'Missing Corp',
                        'stock_code': '123456',
                        'report_nm': '사업보고서 (2024.12)',
                        'filing_category': 'annual_report',
                        'fundamentals_capture_status': 'pending',
                        'receipt_date': '2025-03-20',
                    },
                    {
                        'id': 6,
                        'rcept_no': '20260301000001',
                        'corp_code': 'corp-005930',
                        'corp_name': '삼성전자',
                        'stock_code': '005930',
                        'report_nm': '사업보고서 (2025.12)',
                        'filing_category': 'annual_report',
                        'fundamentals_capture_status': 'failed',
                        'receipt_date': '2026-03-01',
                    },
                    {
                        'id': 7,
                        'rcept_no': '20260412000001',
                        'corp_code': 'corp-222222',
                        'corp_name': 'Retry Corp',
                        'stock_code': '222222',
                        'report_nm': '사업보고서 (2025.12)',
                        'filing_category': 'annual_report',
                        'fundamentals_capture_status': 'failed',
                        'receipt_date': '2026-04-12',
                    },
                    {
                        'id': 8,
                        'rcept_no': '20260413000001',
                        'corp_code': 'no-data',
                        'corp_name': 'No Data Corp',
                        'stock_code': '333333',
                        'report_nm': '사업보고서 (2025.12)',
                        'filing_category': 'annual_report',
                        'fundamentals_capture_status': 'pending',
                        'receipt_date': '2026-04-13',
                    },
                    {
                        'id': 9,
                        'rcept_no': '20260414000001',
                        'corp_code': 'corp-444444',
                        'corp_name': 'Bad Mapping Corp',
                        'stock_code': '444444',
                        'report_nm': 'Unparseable Report',
                        'filing_category': 'annual_report',
                        'fundamentals_capture_status': 'pending',
                        'receipt_date': '2026-04-14',
                    },
                    {
                        'id': 10,
                        'rcept_no': '20260409000001',
                        'corp_code': 'corp-555555',
                        'corp_name': 'Terminal Baseline Corp',
                        'stock_code': '555555',
                        'report_nm': '사업보고서 (2025.12)',
                        'filing_category': 'annual_report',
                        'fundamentals_capture_status': 'failed',
                        'receipt_date': '2026-04-09',
                    },
                    {
                        'id': 11,
                        'rcept_no': '20260412000002',
                        'corp_code': 'corp-555555',
                        'corp_name': 'Terminal Baseline Corp',
                        'stock_code': '555555',
                        'report_nm': '사업보고서 (2025.12)',
                        'filing_category': 'annual_report',
                        'fundamentals_capture_status': 'failed',
                        'receipt_date': '2026-04-12',
                    },
                ]
            )
        if stock_codes:
            events = [event for event in events if event['stock_code'] in stock_codes]
        if receipt_date_from is not None:
            events = [
                event
                for event in events
                if event.get('receipt_date') and date.fromisoformat(event['receipt_date']) >= receipt_date_from
            ]
        if receipt_date_to is not None:
            events = [
                event
                for event in events
                if event.get('receipt_date') and date.fromisoformat(event['receipt_date']) <= receipt_date_to
            ]
        if event_ids is not None:
            events = [event for event in events if event['id'] in event_ids]
        return events[:limit] if limit is not None else events

    def list_legacy_cfs_no_data_recovery_candidates(
        self,
        *,
        stock_codes,
        receipt_date_from,
        receipt_date_to,
        event_ids=None,
    ):
        self.legacy_recovery_call_kwargs.append(
            {
                'stock_codes': stock_codes,
                'receipt_date_from': receipt_date_from,
                'receipt_date_to': receipt_date_to,
                'event_ids': event_ids,
            }
        )
        candidates = [
            {
                'id': 8,
                'rcept_no': '20260413000001',
                'corp_code': 'no-data',
                'corp_name': 'No Data Corp',
                'stock_code': '333333',
                'report_nm': '사업보고서 (2025.12)',
                'filing_category': 'annual_report',
                'fundamentals_capture_status': 'captured',
                'receipt_date': '2026-04-13',
                'legacy_snapshot_id': 108,
                'legacy_source_status': '013',
                'legacy_snapshot_rcept_no': '20260413000001',
                'legacy_snapshot_corp_code': 'no-data',
                'legacy_snapshot_stock_code': '333333',
                'legacy_snapshot_filing_category': 'annual_report',
                'legacy_business_year': 2025,
                'legacy_report_code': '11011',
                'legacy_fs_div': 'CFS',
                'legacy_statement_type': 'consolidated',
                'legacy_period_type': 'annual',
                'legacy_period_end_month': 12,
                'legacy_fallback_from_status': None,
                'legacy_captured_at': '2026-04-13T01:02:03+00:00',
            }
        ]
        if event_ids is not None:
            candidates = [
                candidate
                for candidate in candidates
                if candidate['id'] in event_ids
            ]
        return candidates

    def replace_snapshot_dataset(self, **kwargs):
        self.snapshots.append(kwargs)
        return 101

    def replace_snapshot_dataset_and_mark_event_success(
        self,
        *,
        expected_recovery_candidate=None,
        **kwargs,
    ):
        if expected_recovery_candidate is not None:
            self.validate_legacy_cfs_no_data_recovery_candidate(
                expected_recovery_candidate
            )
        snapshot_id = self.replace_snapshot_dataset(**kwargs)
        self.mark_event_capture_success(kwargs['event_id'])
        return snapshot_id

    def validate_legacy_cfs_no_data_recovery_candidate(self, expected_candidate):
        current = self.list_legacy_cfs_no_data_recovery_candidates(
            stock_codes=[expected_candidate['stock_code']],
            receipt_date_from=date.fromisoformat(
                expected_candidate['receipt_date']
            ),
            receipt_date_to=date.fromisoformat(
                expected_candidate['receipt_date']
            ),
            event_ids=[expected_candidate['id']],
        )
        if (
            legacy_cfs_recovery_candidate_manifest_sha256(current)
            != legacy_cfs_recovery_candidate_manifest_sha256(
                [expected_candidate]
            )
        ):
            raise LegacyCfsRecoveryCandidateDriftError(
                'legacy CFS recovery candidate changed after review'
            )

    def mark_event_capture_success(self, event_id):
        self.successes.append(event_id)

    def mark_event_capture_failed(
        self,
        event_id,
        *,
        error_message,
        expected_event=None,
        expected_recovery_candidate=None,
    ):
        if expected_recovery_candidate is not None:
            self.validate_legacy_cfs_no_data_recovery_candidate(
                expected_recovery_candidate
            )
        self.failures.append((event_id, error_message))
        return True

    def mark_event_capture_terminal(
        self,
        event_id,
        *,
        capture_status,
        error_message,
        expected_event=None,
        expected_recovery_candidate=None,
    ):
        if expected_recovery_candidate is not None:
            self.validate_legacy_cfs_no_data_recovery_candidate(
                expected_recovery_candidate
            )
        self.terminals.append((event_id, capture_status, error_message))
        return True

    def find_committed_snapshot_publication(self, **kwargs):
        return None

    def get_latest_capture_run(self):
        return {'id': 88, 'status': 'completed'}

    def list_capture_runs(self, *, limit=10):
        return [{'id': 88, 'status': 'completed'}][:limit]

    def get_capture_summary(self):
        return {'financial_event_capture_status_counts': {'captured': 1, 'failed': 1}}

    def list_financial_events(self, *, limit=25, capture_status=None):
        events = [
            {'id': 1, 'rcept_no': '20260407000003', 'fundamentals_capture_status': 'captured'},
            {'id': 2, 'rcept_no': '20260407000004', 'fundamentals_capture_status': 'failed'},
        ]
        if capture_status:
            events = [event for event in events if event['fundamentals_capture_status'] == capture_status]
        return events[:limit]


class DartFundamentalsCaptureServiceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.dart_signals_patcher = patch(
            'app.dart.fundamentals_capture_service.dart_signals_service.capture_signals_for_event',
            new_callable=AsyncMock,
            return_value={
                'rcept_no': '20260407000003',
                'audit_signal': {
                    'opinion_code': 'unqualified',
                    'opinion_label': '적정',
                    'has_audit_issue': False,
                    'source_section': '감사보고서 > 감사의견',
                    'evidence_text': '감사의견 | 적정',
                    'payload': {
                        'parser': 'semantic_audit_table_v1',
                        'opinion_cell': '적정',
                        'row_cells': ['당기', '적정'],
                    },
                },
                'dilution_signal': None,
            },
        )
        self.mock_capture_dart_signals = self.dart_signals_patcher.start()
        self.addCleanup(self.dart_signals_patcher.stop)
        self.piotroski_filter_patcher = patch(
            'app.dart.fundamentals_capture_service.daily_piotroski_filter_service.rebuild_for_market_date',
            return_value={
                'market_date': '2026-04-14',
                'source': 'strategy_piotroski_v1',
                'symbols_evaluated': 3,
                'symbols_passed': 1,
                'symbols_not_passed': 2,
                'results_persisted': 3,
                'results_failed': 0,
                'failed_symbols': [],
            },
        )
        self.mock_piotroski_filter = self.piotroski_filter_patcher.start()
        self.addCleanup(self.piotroski_filter_patcher.stop)

    async def test_dated_refresh_cannot_certify_future_receipt_state_as_fresh(self):
        repository = FakeCaptureRepository()
        repository.symbol_states['111111'] = {
            'stock_code': '111111',
            'has_fundamentals': True,
            'latest_fundamentals_receipt_date': '2026-04-15',
            'latest_resolved_fundamentals_receipt_date': '2026-04-15',
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '111111'}],
        )

        result = await service.run_daily_incremental_refresh(
            market_date='2026-04-14',
            symbols=['111111'],
            run_piotroski_followup=False,
            run_feedback_followup=False,
        )

        self.assertEqual(result['successful_stock_codes'], [])
        self.assertEqual(result['retry_debt_stock_codes'], ['111111'])
        self.assertNotEqual(result['status'], 'completed')
        self.assertEqual(repository.completed_refresh_runs[-1][1]['symbols_fresh'], 0)

    async def test_dated_capture_rejects_future_statement_receipt_before_persisting(self):
        class FutureStatementClient(FakeCaptureClient):
            async def fetch_financial_statements(self, **kwargs):
                payload = await super().fetch_financial_statements(**kwargs)
                payload['list'][0]['rcept_no'] = '20260415000001'
                return payload

        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=FutureStatementClient(), repository=repository,
        )

        result = await service.capture_recent_fundamentals(
            limit=1,
            stock_codes=['005930'],
            event_ids=[4],
            receipt_date_to=date(2026, 4, 14),
        )

        self.assertEqual(result['events_failed'], 1)
        self.assertEqual(result['events_captured'], 0)
        self.assertEqual(repository.snapshots, [])
        self.assertEqual(repository.successes, [])

    async def test_non_authoritative_corp_cache_cannot_terminalize_absence(self):
        class NonAuthoritativeClient:
            async def lookup_corp_code(self, *, stock_code):
                raise DartLookupError(f'Unknown stock_code: {stock_code}')

            def corp_code_mapping_authority(self):
                return {
                    'source': 'persistent_fallback',
                    'authoritative': False,
                    'cache_age_seconds': 999999,
                }

        corp, error = await resolve_supported_dart_corp_record(
            NonAuthoritativeClient(),
            stock_code='005930',
        )

        self.assertIsNone(corp)
        self.assertEqual(
            error['error_type'],
            'DartMappingAuthorityUnavailable',
        )
        self.assertFalse(error['terminal'])
        self.assertEqual(
            error['mapping_authority']['source'],
            'persistent_fallback',
        )

    async def test_corp_mapping_canonicalizes_alpha_stock_code(self):
        calls = []

        class AlphaClient:
            async def lookup_corp_code(self, *, stock_code):
                calls.append(('lookup', stock_code))
                return {
                    'corp_code': '00126380',
                    'corp_name': 'Alpha Corp',
                }

        corp, error = await resolve_supported_dart_corp_record(
            AlphaClient(),
            stock_code='00088k',
        )

        self.assertIsNone(error)
        self.assertEqual(corp['stock_code'], '00088K')
        self.assertEqual(
            calls,
            [('lookup', '00088K')],
        )

    async def test_global_activation_failure_stops_before_current_universe_work(self):
        activation_loader = Mock(
            return_value={
                'enabled': False,
                'reasons': ['audit_manifest_hash_mismatch'],
            }
        )
        service = _DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=FakeCaptureRepository(),
            active_symbol_loader=Mock(
                side_effect=AssertionError('must not load active universe')
            ),
            global_share_issuance_enabled=True,
            global_share_issuance_activation_loader=activation_loader,
        )
        service._run_daily_incremental_refresh = AsyncMock()

        result = await service.run_daily_incremental_refresh(
            market_date=date(2026, 10, 30),
        )

        activation_loader.assert_called_once_with()
        service._run_daily_incremental_refresh.assert_not_awaited()
        self.assertEqual(result['status'], 'failed')
        self.assertEqual(
            result['reason'],
            'global_share_issuance_activation_audit_required',
        )

    async def test_global_activation_loader_error_fails_closed(self):
        activation_loader = Mock(
            side_effect=RuntimeError('audit store unavailable')
        )
        service = _DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=FakeCaptureRepository(),
            active_symbol_loader=Mock(
                side_effect=AssertionError('must not load active universe')
            ),
            global_share_issuance_enabled=True,
            global_share_issuance_activation_loader=activation_loader,
        )
        service._run_daily_incremental_refresh = AsyncMock()

        result = await service.run_daily_incremental_refresh(
            market_date=date(2026, 10, 30),
        )

        activation_loader.assert_called_once_with()
        service._run_daily_incremental_refresh.assert_not_awaited()
        self.assertEqual(result['status'], 'failed')
        self.assertIn(
            'activation_audit_read_failed',
            result['activation_audit']['reasons'],
        )

    def test_activation_loader_uses_dedicated_full_universe_trigger(self):
        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.repository.get_latest_sync_run',
            return_value=None,
        ) as get_latest_sync_run:
            result = _load_share_issuance_activation_audit()

        get_latest_sync_run.assert_called_once_with(
            trigger='ops_dart_issuance_activation',
            include_internal_audits=True,
        )
        self.assertFalse(result['enabled'])

    def _build_global_followup_service(
        self,
        stock_codes: list[str] | None = None,
    ):
        stock_codes = list(stock_codes or ['005930'])

        class BulkMappingClient(FakeCaptureClient):
            async def lookup_corp_codes_for_stocks(self, *, stock_codes):
                return {
                    'resolved': [
                        {
                            'stock_code': stock_code,
                            'corp_code': f'corp-{stock_code}',
                        }
                        for stock_code in stock_codes
                    ],
                    'unsupported_stock_codes': [],
                    'conflicting_mappings': [],
                }

        repository = FakeCaptureRepository()
        service = _DartFundamentalsCaptureService(
            client=BulkMappingClient(),
            repository=repository,
            active_symbol_loader=lambda: [
                {'symbol': stock_code} for stock_code in stock_codes
            ],
            global_share_issuance_enabled=True,
            global_share_issuance_activation_loader=lambda **_kwargs: {
                'enabled': True,
            },
        )
        service._run_daily_incremental_refresh = AsyncMock(
            return_value={
                'triggered': True,
                'run_id': 188,
                'status': 'completed',
                **_exact_fundamentals_scope_outcome(stock_codes),
            }
        )
        return service, repository

    async def test_capture_annual_fundamentals_captures_audit_signal_before_marking_success(self):
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = await service.capture_recent_fundamentals(
            limit=1,
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.mock_capture_dart_signals.assert_awaited_once_with(
            rcept_no='20260407000003',
        )
        self.assertEqual(repository.successes, [1])
        self.assertEqual(result['results'][0]['audit_signal_status'], 'captured')

    async def test_capture_annual_fundamentals_accepts_durable_authoritative_absence(self):
        sentinel = build_authoritative_absence_audit_signal(
            {
                'id': 1,
                'rcept_no': '20260407000003',
                'receipt_date': '2026-04-07',
            },
            _complete_negative_audit_diagnostics(),
        )
        self.mock_capture_dart_signals.return_value = {
            'rcept_no': '20260407000003',
            'audit_signal': {
                'opinion_code': sentinel.opinion_code,
                'opinion_label': sentinel.opinion_label,
                'has_audit_issue': sentinel.has_audit_issue,
                'source_section': sentinel.source_section,
                'evidence_text': sentinel.evidence_text,
                'payload': sentinel.payload,
            },
            'audit_signal_evaluated': True,
            'dilution_signal': None,
        }
        repository = FakeCaptureRepository()
        list_candidates = repository.list_capture_candidates
        repository.list_capture_candidates = lambda **kwargs: [
            {**event, 'receipt_date': '2026-04-07'}
            for event in list_candidates(**kwargs)
        ]
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = await service.capture_recent_fundamentals(
            limit=1,
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.assertEqual(repository.successes, [1])
        self.assertEqual(result['events_captured'], 1)
        self.assertEqual(
            result['results'][0]['audit_signal_status'],
            'authoritative_absence',
        )

    async def test_capture_annual_fundamentals_retries_malformed_authoritative_absence(self):
        sentinel = build_authoritative_absence_audit_signal(
            {
                'id': 1,
                'rcept_no': '20260407000003',
                'receipt_date': '2026-04-07',
            },
            _complete_negative_audit_diagnostics(),
        )
        sentinel.payload['receipt_date'] = '2026-04-08'
        self.mock_capture_dart_signals.return_value = {
            'rcept_no': '20260407000003',
            'audit_signal': {
                'opinion_code': sentinel.opinion_code,
                'opinion_label': sentinel.opinion_label,
                'has_audit_issue': sentinel.has_audit_issue,
                'source_section': sentinel.source_section,
                'evidence_text': sentinel.evidence_text,
                'payload': sentinel.payload,
            },
            'audit_signal_evaluated': True,
            'dilution_signal': None,
        }
        repository = FakeCaptureRepository()
        list_candidates = repository.list_capture_candidates
        repository.list_capture_candidates = lambda **kwargs: [
            {**event, 'receipt_date': '2026-04-07'}
            for event in list_candidates(**kwargs)
        ]
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = await service.capture_recent_fundamentals(
            limit=1,
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.assertEqual(result['events_captured'], 0)
        self.assertEqual(result['events_failed'], 1)
        self.assertEqual(repository.successes, [])
        self.assertEqual(repository.snapshots, [])
        self.assertIn('malformed audit evidence', repository.failures[0][1])

    async def test_capture_annual_fundamentals_retries_downgrade_and_opinion_drift(self):
        sentinel = build_authoritative_absence_audit_signal(
            {
                'id': 1,
                'rcept_no': '20260407000003',
                'receipt_date': '2026-04-07',
            },
            _complete_negative_audit_diagnostics(),
        )
        corrupted_payload = dict(sentinel.payload)
        corrupted_payload['schema_version'] = 'tampered'
        corrupted_payload['evidence_semantics'] = 'tampered'
        cases = {
            'corrupted_sentinel_downgrade': {
                'opinion_code': 'unqualified',
                'has_audit_issue': False,
                'payload': corrupted_payload,
            },
            'qualified_marked_clean': {
                'opinion_code': 'qualified',
                'has_audit_issue': False,
                'payload': {'parser': 'semantic_audit_table_v1'},
            },
        }

        for label, audit_signal in cases.items():
            with self.subTest(label=label):
                self.mock_capture_dart_signals.return_value = {
                    'rcept_no': '20260407000003',
                    'audit_signal': audit_signal,
                    'audit_signal_evaluated': True,
                    'dilution_signal': None,
                }
                repository = FakeCaptureRepository()
                list_candidates = repository.list_capture_candidates
                repository.list_capture_candidates = lambda **kwargs: [
                    {**event, 'receipt_date': '2026-04-07'}
                    for event in list_candidates(**kwargs)
                ]
                service = DartFundamentalsCaptureService(
                    client=FakeCaptureClient(),
                    repository=repository,
                )

                result = await service.capture_recent_fundamentals(
                    limit=1,
                    force=False,
                    trigger='test',
                    fs_div='CFS',
                )

                self.assertEqual(result['events_captured'], 0)
                self.assertEqual(result['events_failed'], 1)
                self.assertEqual(repository.successes, [])
                self.assertIn(
                    'malformed audit evidence',
                    repository.failures[0][1],
                )

    async def test_capture_annual_fundamentals_keeps_event_retryable_when_audit_evidence_is_missing(self):
        audit_diagnostics = {
            'version': 'dart_audit_archive_diagnostics_v1',
            'archive_sha256': 'a' * 64,
            'archive_size_bytes': 321,
            'member_count': 2,
            'members': [
                {
                    'name': '20260407000003.xml',
                    'name_truncated': False,
                    'size_bytes': 123,
                    'declared_encoding': 'utf-8',
                    'decode_success': True,
                }
            ],
            'decoded_member_count': 1,
            'aud_opn_table_count': 0,
            'audit_report_label_row_count': 0,
            'known_opinion_token_row_count': 0,
            'truncated': True,
        }
        self.mock_capture_dart_signals.return_value = {
            'rcept_no': '20260407000003',
            'audit_signal': None,
            'audit_diagnostics': audit_diagnostics,
            'dilution_signal': None,
        }
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = await service.capture_recent_fundamentals(
            limit=1,
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.assertEqual(result['events_captured'], 0)
        self.assertEqual(result['events_failed'], 1)
        self.assertEqual(repository.successes, [])
        self.assertEqual(repository.failures[0][0], 1)
        self.assertIn('audit evidence', repository.failures[0][1])
        self.assertEqual(repository.snapshots, [])
        self.assertEqual(result['results'][0]['status'], 'failed')
        self.assertEqual(
            result['results'][0]['audit_diagnostics'],
            audit_diagnostics,
        )
        completed_run_metadata = repository.completed_runs[-1][1]['run_metadata']
        persisted_failure = completed_run_metadata['operator_buckets'][
            'retryable_capture_failures'
        ]['items_sample'][0]
        self.assertEqual(
            persisted_failure['audit_diagnostics'],
            audit_diagnostics,
        )

    async def test_capture_recent_fundamentals_persists_snapshots_and_marks_event_status(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(client=client, repository=repository)

        with patch('app.dart.fundamentals_capture_service.log_fetch_event') as log_fetch_event:
            result = await service.capture_recent_fundamentals(limit=3, force=False, trigger='test', fs_div='CFS')

        self.assertEqual(result['run_id'], 88)
        self.assertEqual(result['events_seen'], 3)
        self.assertEqual(result['events_captured'], 2)
        self.assertEqual(result['events_failed'], 1)
        self.assertEqual(client.calls[0]['reprt_code'], '11011')
        self.assertEqual(client.calls[1]['reprt_code'], '11012')
        self.assertEqual(client.calls[2]['reprt_code'], '11014')
        self.assertEqual(repository.successes, [1, 3])
        self.assertEqual(repository.failures[0][0], 2)
        self.assertEqual(repository.snapshots[0]['snapshot_payload']['business_year'], 2025)
        self.assertEqual(len(repository.snapshots), 2)
        self.assertEqual(repository.snapshots[1]['snapshot_payload']['report_code'], '11014')
        self.mock_capture_dart_signals.assert_awaited_once_with(
            rcept_no='20260407000003',
        )
        self.assertEqual(repository.completed_runs[-1][1]['status'], 'completed')
        self.assertGreaterEqual(len(repository.progress_updates), 4)
        self.assertTrue(
            any(
                call.kwargs.get('operation') == 'capture_fundamentals_event'
                and call.kwargs.get('status') == 'failed'
                and call.kwargs.get('event_id') == 2
                for call in log_fetch_event.call_args_list
            )
        )

    async def test_post_commit_progress_failure_does_not_create_retry_debt(self):
        class TelemetryFailRepository(FakeCaptureRepository):
            def __init__(self):
                super().__init__()
                self.progress_attempts = 0

            def update_capture_run_progress(self, run_id, **kwargs):
                self.progress_attempts += 1
                if self.progress_attempts == 3:
                    raise RuntimeError('telemetry store unavailable')
                return super().update_capture_run_progress(run_id, **kwargs)

        repository = TelemetryFailRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = await service.capture_recent_fundamentals(
            limit=1,
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.assertEqual(result['events_captured'], 1)
        self.assertEqual(result['events_failed'], 0)
        self.assertEqual(result['telemetry_warning_count'], 1)
        self.assertEqual(result['results'][0]['status'], 'captured')
        self.assertIn('telemetry_warning', result['results'][0])
        self.assertEqual(repository.successes, [1])
        self.assertEqual(repository.failures, [])

    async def test_unknown_snapshot_commit_outcome_reconciles_durable_success(
        self,
    ):
        class CommitAckLossRepository(FakeCaptureRepository):
            def replace_snapshot_dataset_and_mark_event_success(
                self,
                **kwargs,
            ):
                super().replace_snapshot_dataset_and_mark_event_success(
                    **kwargs
                )
                raise RuntimeError('connection lost after commit')

            def find_committed_snapshot_publication(self, **kwargs):
                if (
                    self.successes == [kwargs['event_id']]
                    and self.snapshots
                    and self.snapshots[-1]['capture_run_id']
                    == kwargs['capture_run_id']
                ):
                    return 101
                return None

        repository = CommitAckLossRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = await service.capture_recent_fundamentals(
            limit=1,
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.assertEqual(result['events_captured'], 1)
        self.assertEqual(result['events_failed'], 0)
        self.assertEqual(repository.failures, [])
        self.assertEqual(
            result['results'][0]['publication_reconciliation'],
            {
                'status': 'committed_after_unknown_outcome',
                'snapshot_id': 101,
            },
        )

    async def test_pre_event_telemetry_failures_do_not_stop_capture_batch(self):
        class TelemetryFailRepository(FakeCaptureRepository):
            def __init__(self):
                super().__init__()
                self.progress_attempts = 0

            def update_capture_run_progress(self, run_id, **kwargs):
                self.progress_attempts += 1
                if self.progress_attempts in {1, 2}:
                    raise RuntimeError('telemetry store unavailable')
                return super().update_capture_run_progress(run_id, **kwargs)

        repository = TelemetryFailRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = await service.capture_recent_fundamentals(
            limit=3,
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.assertEqual(result['events_seen'], 3)
        self.assertEqual(result['events_captured'], 2)
        self.assertEqual(result['events_failed'], 1)
        self.assertEqual(repository.successes, [1, 3])
        self.assertEqual(repository.failures[0][0], 2)
        self.assertEqual(result['telemetry_warning_count'], 2)
        self.assertEqual(
            [warning['phase'] for warning in result['telemetry_warnings']],
            ['initial_progress', 'event_started'],
        )

    async def test_failure_telemetry_error_does_not_stop_sibling_event(self):
        class FailureTelemetryRepository(FakeCaptureRepository):
            def __init__(self):
                super().__init__()
                self.progress_attempts = 0

            def update_capture_run_progress(self, run_id, **kwargs):
                self.progress_attempts += 1
                if self.progress_attempts == 5:
                    raise RuntimeError('failure telemetry unavailable')
                return super().update_capture_run_progress(run_id, **kwargs)

        repository = FailureTelemetryRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = await service.capture_recent_fundamentals(
            limit=3,
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.assertEqual(result['events_seen'], 3)
        self.assertEqual(repository.successes, [1, 3])
        self.assertEqual(repository.failures[0][0], 2)
        failed_result = next(
            item for item in result['results'] if item['event_id'] == 2
        )
        self.assertEqual(
            failed_result['telemetry_warning']['phase'],
            'event_failed',
        )

    async def test_run_completion_telemetry_error_preserves_durable_results(self):
        class CompletionTelemetryRepository(FakeCaptureRepository):
            def complete_capture_run(self, run_id, **kwargs):
                raise RuntimeError('run telemetry unavailable')

        repository = CompletionTelemetryRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = await service.capture_recent_fundamentals(
            limit=1,
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['events_captured'], 1)
        self.assertEqual(repository.successes, [1])
        self.assertEqual(result['telemetry_warning_count'], 1)
        self.assertEqual(
            result['telemetry_warnings'][0]['phase'],
            'run_completed',
        )

    async def test_capture_recent_fundamentals_filters_to_requested_stock_codes(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(client=client, repository=repository)

        result = await service.capture_recent_fundamentals(limit=None, stock_codes=['005930'], fs_div='CFS')

        self.assertEqual(result['events_seen'], 1)
        self.assertEqual(repository.successes, [1])

    async def test_capture_recent_fundamentals_times_out_event_and_marks_failure(self):
        class SlowCaptureClient(FakeCaptureClient):
            async def fetch_company_overview(self, corp_code):
                await asyncio.sleep(0.02)
                return await super().fetch_company_overview(corp_code)

        client = SlowCaptureClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(client=client, repository=repository)
        service.event_timeout_seconds = 0.001

        result = await service.capture_recent_fundamentals(limit=1, force=False, trigger='test', fs_div='CFS')

        self.assertEqual(result['events_seen'], 1)
        self.assertEqual(result['events_failed'], 1)
        self.assertEqual(repository.failures[0][0], 1)
        self.assertIn('timed out', repository.failures[0][1])

    async def test_annual_report_audit_step_uses_the_longer_annual_timeout(self):
        default_result = self.mock_capture_dart_signals.return_value

        async def slow_signals(**_kwargs):
            await asyncio.sleep(0.2)
            return default_result

        self.mock_capture_dart_signals.side_effect = slow_signals
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )
        # The generic limit would cut this audit step off; the annual one must not.
        service.event_timeout_seconds = 0.05
        service.annual_event_timeout_seconds = 5

        slow_result = await service.capture_recent_fundamentals(
            limit=1, force=False, trigger='test', fs_div='CFS'
        )
        self.assertEqual(slow_result['events_failed'], 0)
        self.assertEqual(slow_result['events_captured'], 1)

        # Same slow step, annual limit too small -> failure that names the
        # limit that was actually applied (not the generic one).
        failing_repository = FakeCaptureRepository()
        failing_service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=failing_repository,
        )
        failing_service.event_timeout_seconds = 5
        failing_service.annual_event_timeout_seconds = 0.001
        failed_result = await failing_service.capture_recent_fundamentals(
            limit=1, force=False, trigger='test', fs_div='CFS'
        )
        self.assertEqual(failed_result['events_failed'], 1)
        self.assertIn('timed out after 0.001s', failing_repository.failures[0][1])

    async def test_missing_provider_document_is_terminal_not_permanent_retry_debt(self):
        self.mock_capture_dart_signals.side_effect = RuntimeError(
            'DART request failed [014]: 파일이 존재하지 않습니다.'
        )
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = await service.capture_recent_fundamentals(
            limit=1, force=False, trigger='test', fs_div='CFS'
        )

        self.assertEqual(result['events_failed'], 0)
        self.assertEqual(result['events_skipped'], 1)
        self.assertEqual(result['results'][0]['status'], 'no_data')
        self.assertEqual(repository.terminals[0][0], 1)
        self.assertEqual(repository.terminals[0][1], 'no_data')
        self.assertIn('[014]', repository.terminals[0][2])
        self.assertEqual(repository.failures, [])

    async def test_other_provider_errors_stay_retryable(self):
        self.mock_capture_dart_signals.side_effect = RuntimeError(
            'DART request failed [020]: 사용한도를 초과하였습니다.'
        )
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = await service.capture_recent_fundamentals(
            limit=1, force=False, trigger='test', fs_div='CFS'
        )

        self.assertEqual(result['events_failed'], 1)
        self.assertEqual(repository.terminals, [])
        self.assertEqual(repository.failures[0][0], 1)

    async def test_capture_recent_fundamentals_marks_dart_no_data_terminal(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(client=client, repository=repository)

        result = await service.capture_recent_fundamentals(
            limit=1,
            event_ids=[8],
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.assertEqual(result['events_seen'], 1)
        self.assertEqual(result['events_captured'], 0)
        self.assertEqual(result['events_failed'], 0)
        self.assertEqual(result['events_skipped'], 1)
        self.assertEqual(result['results'][0]['status'], 'no_data')
        self.assertEqual(repository.terminals[0][0], 8)
        self.assertEqual(repository.terminals[0][1], 'no_data')
        self.assertEqual(repository.failures, [])
        self.assertEqual(repository.snapshots, [])
        self.assertEqual(result['operator_buckets']['terminal_no_data']['event_count'], 1)

    async def test_capture_recent_fundamentals_falls_back_to_ofs_when_cfs_has_no_data(self):
        class StandaloneOnlyClient(FakeCaptureClient):
            async def fetch_financial_statements(self, **kwargs):
                if kwargs['corp_code'] == 'no-data' and kwargs['fs_div'] == 'CFS':
                    self.calls.append(kwargs)
                    return {'status': '013', 'message': 'No consolidated statements', 'list': []}
                if kwargs['corp_code'] == 'no-data' and kwargs['fs_div'] == 'OFS':
                    original_corp_code = kwargs['corp_code']
                    kwargs = {**kwargs, 'corp_code': 'standalone-data'}
                    payload = await super().fetch_financial_statements(**kwargs)
                    self.calls[-1] = {**self.calls[-1], 'corp_code': original_corp_code}
                    return payload
                return await super().fetch_financial_statements(**kwargs)

        client = StandaloneOnlyClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(client=client, repository=repository)

        result = await service.capture_recent_fundamentals(
            limit=1,
            event_ids=[8],
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.assertEqual(result['events_captured'], 1)
        self.assertEqual(result['events_skipped'], 0)
        self.assertEqual(result['results'][0]['status'], 'captured')
        self.assertEqual(result['results'][0]['fs_div'], 'OFS')
        self.assertEqual([call['fs_div'] for call in client.calls], ['CFS', 'OFS'])
        snapshot = repository.snapshots[0]['snapshot_payload']
        self.assertEqual(snapshot['fs_div'], 'OFS')
        self.assertEqual(snapshot['statement_type'], 'separate')
        self.assertEqual(snapshot['source_status'], '000')
        self.assertEqual(snapshot['request_payload']['requested_fs_div'], 'CFS')
        self.assertEqual(snapshot['request_payload']['fallback_from_status'], '013')
        self.assertEqual(
            snapshot['request_payload']['fallback_from_message'],
            'No consolidated statements',
        )
        self.assertEqual(repository.successes, [8])
        self.assertEqual(repository.terminals, [])

    async def test_legacy_cfs_recovery_uses_only_hash_bound_exact_candidates(self):
        class StandaloneOnlyClient(FakeCaptureClient):
            async def fetch_financial_statements(self, **kwargs):
                if kwargs['corp_code'] == 'no-data' and kwargs['fs_div'] == 'CFS':
                    self.calls.append(kwargs)
                    return {
                        'status': '013',
                        'message': 'No consolidated statements',
                        'list': [],
                    }
                if kwargs['corp_code'] == 'no-data' and kwargs['fs_div'] == 'OFS':
                    original_corp_code = kwargs['corp_code']
                    kwargs = {**kwargs, 'corp_code': 'standalone-data'}
                    payload = await super().fetch_financial_statements(**kwargs)
                    self.calls[-1] = {
                        **self.calls[-1],
                        'corp_code': original_corp_code,
                    }
                    return payload
                return await super().fetch_financial_statements(**kwargs)

        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=StandaloneOnlyClient(),
            repository=repository,
        )
        candidates = repository.list_legacy_cfs_no_data_recovery_candidates(
            stock_codes=['333333'],
            receipt_date_from=date(2026, 1, 1),
            receipt_date_to=date(2026, 10, 30),
            event_ids=[8],
        )
        repository.legacy_recovery_call_kwargs.clear()

        result = await service.capture_recent_fundamentals(
            limit=None,
            force=False,
            trigger='legacy_cfs_013_repair',
            fs_div='CFS',
            stock_codes=['333333'],
            receipt_date_from=date(2026, 1, 1),
            receipt_date_to=date(2026, 10, 30),
            event_ids=[8],
            exact_stock_code_manifest=['333333'],
            legacy_cfs_no_data_recovery=True,
            expected_recovery_candidate_manifest_sha256=(
                legacy_cfs_recovery_candidate_manifest_sha256(candidates)
            ),
        )

        self.assertEqual(result['events_captured'], 1)
        self.assertEqual(result['results'][0]['fs_div'], 'OFS')
        self.assertEqual(repository.candidate_call_kwargs, [])
        self.assertEqual(
            repository.legacy_recovery_call_kwargs[0],
            {
                'stock_codes': ['333333'],
                'receipt_date_from': date(2026, 1, 1),
                'receipt_date_to': date(2026, 10, 30),
                'event_ids': [8],
            },
        )
        self.assertEqual(
            repository.legacy_recovery_call_kwargs[1:],
            [
                {
                    'stock_codes': ['333333'],
                    'receipt_date_from': date(2026, 4, 13),
                    'receipt_date_to': date(2026, 4, 13),
                    'event_ids': [8],
                },
                {
                    'stock_codes': ['333333'],
                    'receipt_date_from': date(2026, 4, 13),
                    'receipt_date_to': date(2026, 4, 13),
                    'event_ids': [8],
                },
            ],
        )
        created_metadata = repository.created_runs[0]['run_metadata']
        self.assertEqual(
            created_metadata['recovery_mode'],
            'legacy_cfs_013_to_ofs_v1',
        )

    def test_legacy_recovery_manifest_fingerprints_provider_and_ranking_coordinates(self):
        repository = FakeCaptureRepository()
        candidate = repository.list_legacy_cfs_no_data_recovery_candidates(
            stock_codes=['333333'],
            receipt_date_from=date(2026, 1, 1),
            receipt_date_to=date(2026, 10, 30),
            event_ids=[8],
        )[0]
        baseline_hash = legacy_cfs_recovery_candidate_manifest_sha256(
            [candidate]
        )
        mutations = {
            'rcept_no': '20260413009999',
            'corp_code': 'changed-corp',
            'corp_name': 'Changed Corp',
            'stock_code': '999999',
            'report_nm': '사업보고서 (2024.12)',
            'filing_category': 'semiannual_report',
            'receipt_date': '2026-04-14',
            'legacy_snapshot_id': 109,
            'legacy_snapshot_rcept_no': '20260413009999',
            'legacy_snapshot_corp_code': 'changed-corp',
            'legacy_snapshot_stock_code': '999999',
            'legacy_snapshot_filing_category': 'semiannual_report',
            'legacy_business_year': 2024,
            'legacy_report_code': '11012',
            'legacy_fs_div': 'OFS',
            'legacy_statement_type': 'separate',
            'legacy_period_type': 'semiannual',
            'legacy_period_end_month': 6,
            'legacy_source_status': '000',
            'legacy_fallback_from_status': '013',
            'legacy_captured_at': '2026-04-14T01:02:03+00:00',
        }
        rejected_scope_mutations = {
            'stock_code',
            'legacy_snapshot_stock_code',
            'legacy_fs_div',
            'legacy_period_type',
            'legacy_source_status',
            'legacy_fallback_from_status',
        }

        for field, value in mutations.items():
            with self.subTest(field=field):
                mutated = {**candidate, field: value}
                if field in rejected_scope_mutations:
                    with self.assertRaises(ValueError):
                        legacy_cfs_recovery_candidate_manifest_sha256(
                            [mutated]
                        )
                else:
                    self.assertNotEqual(
                        legacy_cfs_recovery_candidate_manifest_sha256(
                            [mutated]
                        ),
                        baseline_hash,
                    )

    async def test_legacy_recovery_revalidates_each_candidate_before_provider_calls(self):
        original_repository = FakeCaptureRepository()
        candidate = (
            original_repository
            .list_legacy_cfs_no_data_recovery_candidates(
                stock_codes=['333333'],
                receipt_date_from=date(2026, 1, 1),
                receipt_date_to=date(2026, 10, 30),
                event_ids=[8],
            )[0]
        )

        class DriftingRecoveryRepository(FakeCaptureRepository):
            def __init__(self):
                super().__init__()
                self.recovery_queries = 0

            def list_legacy_cfs_no_data_recovery_candidates(self, **kwargs):
                self.recovery_queries += 1
                if self.recovery_queries == 1:
                    return [dict(candidate)]
                return [{**candidate, 'corp_code': 'changed-after-review'}]

        class RecordingClient(FakeCaptureClient):
            def __init__(self):
                super().__init__()
                self.company_overview_calls = []

            async def fetch_company_overview(self, corp_code):
                self.company_overview_calls.append(corp_code)
                return await super().fetch_company_overview(corp_code)

        repository = DriftingRecoveryRepository()
        client = RecordingClient()
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
        )

        result = await service.capture_recent_fundamentals(
            limit=None,
            force=False,
            trigger='legacy_cfs_013_repair',
            fs_div='CFS',
            stock_codes=['333333'],
            receipt_date_from=date(2026, 1, 1),
            receipt_date_to=date(2026, 10, 30),
            event_ids=[8],
            exact_stock_code_manifest=['333333'],
            legacy_cfs_no_data_recovery=True,
            expected_recovery_candidate_manifest_sha256=(
                legacy_cfs_recovery_candidate_manifest_sha256([candidate])
            ),
        )

        self.assertEqual(result['events_captured'], 0)
        self.assertEqual(result['events_failed'], 1)
        self.assertEqual(client.company_overview_calls, [])
        self.assertEqual(repository.snapshots, [])
        self.assertEqual(repository.successes, [])
        self.assertEqual(repository.failures, [])
        self.assertIn('candidate changed', result['results'][0]['error'])

    async def test_legacy_cfs_recovery_rejects_broad_or_unbound_scope(self):
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        invalid_cases = [
            {'force': True},
            {'limit': 20},
            {'fs_div': 'OFS'},
            {'event_ids': None},
            {'expected_recovery_candidate_manifest_sha256': None},
        ]
        base = {
            'limit': None,
            'force': False,
            'fs_div': 'CFS',
            'stock_codes': ['333333'],
            'receipt_date_from': date(2026, 1, 1),
            'receipt_date_to': date(2026, 10, 30),
            'event_ids': [8],
            'exact_stock_code_manifest': ['333333'],
            'legacy_cfs_no_data_recovery': True,
            'expected_recovery_candidate_manifest_sha256': 'a' * 64,
        }
        for override in invalid_cases:
            with self.subTest(override=override):
                with self.assertRaises(ValueError):
                    await service.capture_recent_fundamentals(
                        **{**base, **override}
                    )

        self.assertEqual(repository.created_runs, [])
        self.assertEqual(repository.candidate_call_kwargs, [])
        self.assertEqual(repository.legacy_recovery_call_kwargs, [])

    async def test_capture_recent_fundamentals_keeps_failed_ofs_fallback_retryable(self):
        class FailingStandaloneFallbackClient(FakeCaptureClient):
            async def fetch_financial_statements(self, **kwargs):
                self.calls.append(kwargs)
                if kwargs['fs_div'] == 'CFS':
                    return {'status': '013', 'message': 'No consolidated statements', 'list': []}
                return {'status': '020', 'message': 'Temporary request limit', 'list': []}

        client = FailingStandaloneFallbackClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(client=client, repository=repository)

        result = await service.capture_recent_fundamentals(
            limit=1,
            event_ids=[8],
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.assertEqual(result['events_captured'], 0)
        self.assertEqual(result['events_failed'], 1)
        self.assertEqual(result['events_skipped'], 0)
        self.assertEqual(result['results'][0]['status'], 'failed')
        self.assertEqual([call['fs_div'] for call in client.calls], ['CFS', 'OFS'])
        self.assertEqual(repository.snapshots, [])
        self.assertEqual(repository.successes, [])
        self.assertEqual(repository.terminals, [])
        self.assertEqual(repository.failures[0][0], 8)
        self.assertIn('CFS [013]', repository.failures[0][1])
        self.assertIn('OFS [020]', repository.failures[0][1])

    async def test_capture_recent_fundamentals_does_not_mark_empty_success_payload_captured(self):
        class EmptySuccessClient(FakeCaptureClient):
            async def fetch_financial_statements(self, **kwargs):
                self.calls.append(kwargs)
                return {'status': '000', 'message': 'OK', 'list': []}

        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(client=EmptySuccessClient(), repository=repository)

        result = await service.capture_recent_fundamentals(
            limit=1,
            event_ids=[8],
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.assertEqual(result['events_captured'], 0)
        self.assertEqual(result['events_failed'], 1)
        self.assertEqual(result['results'][0]['status'], 'failed')
        self.assertIn('no statement rows', result['results'][0]['error'])
        self.assertEqual(repository.snapshots, [])
        self.assertEqual(repository.successes, [])
        self.assertEqual(repository.failures[0][0], 8)

    async def test_capture_recent_fundamentals_marks_mapping_failure_terminal(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(client=client, repository=repository)

        result = await service.capture_recent_fundamentals(
            limit=1,
            event_ids=[9],
            force=False,
            trigger='test',
            fs_div='CFS',
        )

        self.assertEqual(result['events_seen'], 1)
        self.assertEqual(result['events_failed'], 0)
        self.assertEqual(result['events_skipped'], 1)
        self.assertEqual(result['results'][0]['status'], 'mapping_failed')
        self.assertEqual(repository.terminals[0][1], 'mapping_failed')
        self.assertIn('Unable to infer report period', repository.terminals[0][2])
        self.assertEqual(repository.failures, [])
        self.assertEqual(result['operator_buckets']['terminal_mapping_failed']['event_count'], 1)

    async def test_capture_recent_fundamentals_fails_stale_runs_before_new_run(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(client=client, repository=repository)

        with patch.object(repository, 'fail_stale_capture_runs', return_value=[41]) as fail_stale_capture_runs:
            await service.capture_recent_fundamentals(limit=1, force=False, trigger='test', fs_div='CFS')

        fail_stale_capture_runs.assert_called_once()

    async def test_inspect_capture_status_returns_repository_views(self):
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=FakeCaptureRepository(),
        )

        result = service.inspect_capture_status(runs_limit=5, events_limit=1, capture_status='failed')

        self.assertEqual(result['latest_run']['id'], 88)
        self.assertEqual(result['summary']['financial_event_capture_status_counts']['captured'], 1)
        self.assertEqual(result['events'][0]['fundamentals_capture_status'], 'failed')

    async def test_inspect_daily_refresh_status_fails_stale_runs_before_returning(self):
        repository = FakeCaptureRepository()
        repository.latest_refresh_run = {
            'id': 144,
            'market_date': '2026-04-14',
            'status': 'failed',
            'error_message': 'Marked failed after exceeding the stale running threshold before a daily refresh status read',
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        with patch.object(repository, 'fail_stale_refresh_runs', return_value=[144]) as fail_stale_refresh_runs:
            result = service.inspect_daily_refresh_status(
                market_date=date(2026, 4, 14),
                fs_div='CFS',
            )

        fail_stale_refresh_runs.assert_called_once()
        self.assertEqual(result['latest_run']['id'], 144)
        self.assertEqual(result['latest_run']['status'], 'failed')

    async def test_inspect_daily_refresh_status_returns_zero_updated_entries_summary(self):
        repository = FakeCaptureRepository()
        repository.latest_refresh_run = {
            'id': 145,
            'market_date': '2026-04-14',
            'status': 'completed',
            'symbols_refreshed': 0,
            'run_metadata': {'updated_entries': []},
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = service.inspect_daily_refresh_status(
            market_date=date(2026, 4, 14),
            fs_div='CFS',
        )

        self.assertEqual(result['latest_run']['updated_entries'], [])
        self.assertEqual(result['latest_run']['updated_entries_preview'], [])
        self.assertEqual(
            result['latest_run']['updated_entries_summary'],
            {
                'updated_count': 0,
                'visible_preview_limit': 3,
                'visible_preview_count': 0,
                'has_more': False,
                'remaining_count': 0,
                'full_list_available': True,
            },
        )

    async def test_inspect_daily_refresh_status_normalizes_single_updated_entry(self):
        repository = FakeCaptureRepository()
        repository.latest_refresh_run = {
            'id': 146,
            'market_date': '2026-04-14',
            'status': 'completed',
            'symbols_refreshed': 1,
            'run_metadata': {
                'updated_entries': [
                    {
                        'symbol': '005930',
                        'company_name': '삼성전자',
                        'update_category': 'financial_statement_refresh',
                    }
                ]
            },
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = service.inspect_daily_refresh_status(
            market_date=date(2026, 4, 14),
            fs_div='CFS',
        )

        self.assertEqual(
            result['latest_run']['updated_entries'][0],
            {
                'symbol': '005930',
                'stock_code': '005930',
                'company_name': '삼성전자',
                'update_category': 'financial_statement_refresh',
                'category_label': 'Financial statement refresh',
            },
        )
        self.assertEqual(result['latest_run']['updated_entries_preview'], result['latest_run']['updated_entries'])
        self.assertEqual(result['latest_run']['updated_entries_summary']['updated_count'], 1)

    async def test_daily_inspection_distinguishes_prior_snapshots_from_retry_debt(self):
        repository = FakeCaptureRepository()
        repository.latest_refresh_run = {
            'id': 146,
            'market_date': '2026-04-14',
            'status': 'partial',
            'symbols_checked': 3,
            'symbols_missing': 1,
            'symbols_refreshed': 0,
            'symbols_failed': 1,
            'run_metadata': {
                'retry_debt_count': 1,
                'retry_debt_stock_codes': ['005930'],
            },
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = service.inspect_daily_refresh_status(
            market_date=date(2026, 4, 14), fs_div='CFS',
        )['latest_run']

        self.assertEqual(result['status'], 'partial')
        self.assertEqual(result['snapshot_availability'], {
            'available_snapshot_count': 2,
            'reused_snapshot_count': 2,
            'refreshed_snapshot_count': 0,
            'unavailable_snapshot_count': 1,
            'retry_debt_count': 1,
        })

    async def test_inspect_daily_refresh_status_exposes_preview_and_more_counts_for_many_entries(self):
        repository = FakeCaptureRepository()
        repository.latest_refresh_run = {
            'id': 147,
            'market_date': '2026-04-14',
            'status': 'completed',
            'symbols_refreshed': 4,
            'run_metadata': {
                'updated_entries': [
                    {
                        'symbol': '005930',
                        'company_name': '삼성전자',
                        'update_category': 'financial_statement_refresh',
                    },
                    {
                        'symbol': '000660',
                        'company_name': 'SK하이닉스',
                        'update_category': 'financial_statement_refresh',
                    },
                    {
                        'symbol': '035420',
                        'company_name': 'NAVER',
                        'update_category': 'initial_fundamentals_capture',
                    },
                    {
                        'symbol': '051910',
                        'company_name': 'LG화학',
                        'update_category': 'financial_statement_refresh',
                    },
                ]
            },
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        result = service.inspect_daily_refresh_status(
            market_date=date(2026, 4, 14),
            fs_div='CFS',
        )

        self.assertEqual(len(result['latest_run']['updated_entries']), 4)
        self.assertEqual(len(result['latest_run']['updated_entries_preview']), 3)
        self.assertTrue(result['latest_run']['updated_entries_summary']['has_more'])
        self.assertEqual(result['latest_run']['updated_entries_summary']['remaining_count'], 1)
        self.assertTrue(result['latest_run']['updated_entries_summary']['full_list_available'])

    async def test_snapshot_availability_stays_unknown_when_legacy_updates_are_truncated(self):
        repository = FakeCaptureRepository()
        repository.latest_refresh_run = {
            'id': 148,
            'market_date': '2026-04-14',
            'status': 'completed',
            'symbols_checked': 3,
            'symbols_missing': 2,
            'symbols_refreshed': 2,
            'run_metadata': {
                'updated_entries': [{
                    'stock_code': '005930',
                    'update_category': 'initial_fundamentals_capture',
                }],
            },
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(), repository=repository,
        )

        run = service.inspect_daily_refresh_status(
            market_date=date(2026, 4, 14), fs_div='CFS',
        )['latest_run']

        self.assertFalse(run['updated_entries_summary']['full_list_available'])
        self.assertEqual(run['snapshot_availability'], {
            'available_snapshot_count': None,
            'reused_snapshot_count': None,
            'refreshed_snapshot_count': 2,
            'unavailable_snapshot_count': None,
            'retry_debt_count': 0,
            'coverage_basis': 'incomplete_legacy_update_manifest',
        })

    async def test_backfill_current_universe_uses_2015_floor_and_selected_active_symbols(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [
                {'symbol': '005930'},
                {'symbol': '000001'},
                {'symbol': '000002'},
            ],
            daily_price_bar_bounds_loader=lambda: (date(2007, 6, 5), date(2026, 4, 7)),
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 77,
                'status': 'completed',
                'financial_report_events': 4,
            },
        ):
            result = await service.backfill_current_universe_fundamentals(
                symbol_limit=2,
                symbol_offset=1,
                capture_limit=10,
                fs_div='CFS',
            )

        self.assertEqual(result['effective_start_date'], '2015-01-01')
        self.assertEqual(result['symbols_selected'], 2)
        self.assertEqual(result['symbols_resolved'], 2)
        self.assertEqual(result['sync']['run_id'], 77)

    async def test_backfill_current_universe_accepts_exact_active_stock_code_manifest(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [
                {'symbol': '005930'},
                {'symbol': '000660'},
                {'symbol': '035420'},
            ],
            daily_price_bar_bounds_loader=lambda: (
                date(2026, 1, 2),
                date(2026, 10, 30),
            ),
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 88,
                'status': 'completed',
                'financial_report_events': 2,
            },
        ) as sync_disclosures:
            result = await service.backfill_current_universe_fundamentals(
                stock_codes=['035420', '000660', '035420'],
                capture_limit=10,
                fs_div='CFS',
                start_date=date(2025, 1, 1),
                end_date=date(2026, 10, 30),
            )

        self.assertEqual(result['scope'], 'targeted_active_universe')
        self.assertEqual(result['requested_stock_codes'], ['035420', '000660'])
        self.assertEqual(
            result['requested_stock_code_manifest_sha256'],
            'e1295df1fe3193c96103e255688328d197c5429ce655daf90010c01e1a0365ad',
        )
        self.assertEqual(result['symbol_offset'], 0)
        self.assertEqual(result['symbol_limit'], 2)
        self.assertEqual(result['symbols_selected'], 2)
        self.assertEqual(result['capture']['scope'], 'targeted_active_universe')
        self.assertEqual(
            result['capture']['stock_code_manifest'],
            ['035420', '000660'],
        )
        self.assertEqual(repository.stale_run_failures, [])
        self.assertEqual(
            repository.created_runs[-1]['trigger'],
            'targeted_active_backfill',
        )
        self.assertEqual(
            repository.created_runs[-1]['run_metadata']['scope'],
            'targeted_active_universe',
        )
        self.assertEqual(
            repository.created_runs[-1]['run_metadata'][
                'root_stock_code_manifest'
            ],
            ['035420', '000660'],
        )
        self.assertEqual(
            repository.created_runs[-1]['run_metadata'][
                'stock_code_manifest'
            ],
            ['035420', '000660'],
        )
        self.assertEqual(
            repository.created_runs[-1]['run_metadata'][
                'stale_run_reconciliation'
            ],
            'skipped_exact_scope',
        )
        self.assertEqual(
            [
                item['stock_code']
                for item in sync_disclosures.call_args.kwargs['corporations']
            ],
            ['035420', '000660'],
        )
        self.assertEqual(
            sync_disclosures.call_args.kwargs['scope'],
            'targeted_active_universe',
        )
        self.assertEqual(
            sync_disclosures.call_args.kwargs['trigger'],
            'targeted_active_backfill',
        )
        self.assertEqual(
            sync_disclosures.call_args.kwargs['root_stock_code_manifest'],
            ['035420', '000660'],
        )

    async def test_targeted_backfill_persists_root_manifest_when_sync_reduces_capture_scope(self):
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [
                {'symbol': '035420'},
                {'symbol': '000660'},
            ],
            daily_price_bar_bounds_loader=lambda: (
                date(2026, 1, 2),
                date(2026, 10, 30),
            ),
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 89,
                'status': 'partial',
                'financial_report_events': 1,
                'failed_stock_codes': ['000660'],
                'unattempted_stock_codes': [],
            },
        ):
            result = await service.backfill_current_universe_fundamentals(
                stock_codes=['035420', '000660'],
                capture_limit=10,
                fs_div='CFS',
                start_date=date(2025, 1, 1),
                end_date=date(2026, 10, 30),
            )

        run_metadata = repository.created_runs[-1]['run_metadata']
        self.assertEqual(result['status'], 'partial')
        self.assertEqual(
            run_metadata['root_stock_code_manifest'],
            ['035420', '000660'],
        )
        self.assertEqual(
            run_metadata['stock_code_manifest'],
            ['035420'],
        )
        self.assertNotEqual(
            run_metadata['root_stock_code_manifest_sha256'],
            run_metadata['stock_code_manifest_sha256'],
        )
        self.assertEqual(
            result['capture']['root_stock_code_manifest'],
            ['035420', '000660'],
        )
        self.assertEqual(
            result['capture']['stock_code_manifest'],
            ['035420'],
        )

    async def test_backfill_current_universe_rejects_blank_exact_manifest_token(self):
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=FakeCaptureRepository(),
            active_symbol_loader=lambda: [
                {'symbol': '005930'},
                {'symbol': '000660'},
            ],
            daily_price_bar_bounds_loader=lambda: (
                date(2026, 1, 2),
                date(2026, 10, 30),
            ),
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
        ) as sync_disclosures:
            with self.assertRaisesRegex(
                ValueError,
                'contains an invalid stock code',
            ):
                await service.backfill_current_universe_fundamentals(
                    stock_codes=['005930', '', '000660'],
                )

        sync_disclosures.assert_not_called()

    async def test_capture_rejects_root_manifest_without_exact_scope_before_stale_reconciliation(self):
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        with self.assertRaisesRegex(
            ValueError,
            'requires an exact capture manifest',
        ):
            await service.capture_recent_fundamentals(
                stock_codes=['005930'],
                root_stock_code_manifest=['005930'],
            )

        self.assertEqual(repository.stale_run_failures, [])
        self.assertEqual(repository.created_runs, [])

    async def test_capture_rejects_non_ascii_exact_stock_code_before_db_work(self):
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
        )

        with self.assertRaisesRegex(
            ValueError,
            'contains an invalid stock code',
        ):
            await service.capture_recent_fundamentals(
                stock_codes=['１２３４５６'],
                exact_stock_code_manifest=['１２３４５６'],
            )

        self.assertEqual(repository.stale_run_failures, [])
        self.assertEqual(repository.created_runs, [])

    async def test_backfill_current_universe_rejects_inactive_target_before_provider_calls(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
            daily_price_bar_bounds_loader=lambda: (
                date(2026, 1, 2),
                date(2026, 10, 30),
            ),
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
        ) as sync_disclosures:
            with self.assertRaisesRegex(
                ValueError,
                'requires active stock codes: 000660',
            ):
                await service.backfill_current_universe_fundamentals(
                    stock_codes=['005930', '000660'],
                    capture_limit=10,
                )

        sync_disclosures.assert_not_called()

    async def test_backfill_current_universe_marks_capture_limit_debt_partial_until_scope_is_drained(self):
        class DrainingCaptureRepository(FakeCaptureRepository):
            def __init__(self):
                super().__init__()
                self.events = [
                    {
                        'id': 101,
                        'rcept_no': '20260406000001',
                        'corp_code': 'corp-005930',
                        'corp_name': '삼성전자',
                        'stock_code': '005930',
                        'report_nm': '사업보고서 (2025.12)',
                        'filing_category': 'annual_report',
                        'fundamentals_capture_status': 'pending',
                        'receipt_date': '2026-04-06',
                    },
                    {
                        'id': 102,
                        'rcept_no': '20260407000001',
                        'corp_code': 'corp-005930',
                        'corp_name': '삼성전자',
                        'stock_code': '005930',
                        'report_nm': '사업보고서 (2025.12)',
                        'filing_category': 'annual_report',
                        'fundamentals_capture_status': 'pending',
                        'receipt_date': '2026-04-07',
                    },
                    {
                        'id': 103,
                        'rcept_no': '20260405000001',
                        'corp_code': 'corp-005930',
                        'corp_name': '삼성전자',
                        'stock_code': '005930',
                        'report_nm': '사업보고서 (2025.12)',
                        'filing_category': 'annual_report',
                        'fundamentals_capture_status': 'no_data',
                        'receipt_date': '2026-04-05',
                    },
                ]

            def list_capture_candidates(
                self,
                *,
                limit=20,
                force=False,
                stock_codes=None,
                receipt_date_from=None,
                receipt_date_to=None,
                event_ids=None,
                oldest_first=False,
            ):
                self.candidate_call_kwargs.append(
                    {
                        'limit': limit,
                        'force': force,
                        'stock_codes': stock_codes,
                        'receipt_date_from': receipt_date_from,
                        'receipt_date_to': receipt_date_to,
                        'event_ids': event_ids,
                        'oldest_first': oldest_first,
                    }
                )
                events = list(self.events)
                if not force:
                    events = [
                        event
                        for event in events
                        if event['fundamentals_capture_status'] in {'pending', 'failed'}
                    ]
                if stock_codes:
                    events = [event for event in events if event['stock_code'] in stock_codes]
                if receipt_date_from is not None:
                    events = [
                        event
                        for event in events
                        if date.fromisoformat(event['receipt_date']) >= receipt_date_from
                    ]
                if receipt_date_to is not None:
                    events = [
                        event
                        for event in events
                        if date.fromisoformat(event['receipt_date']) <= receipt_date_to
                    ]
                if event_ids is not None:
                    events = [event for event in events if event['id'] in event_ids]
                return events if limit is None else events[:limit]

            def mark_event_capture_success(self, event_id):
                super().mark_event_capture_success(event_id)
                next(event for event in self.events if event['id'] == event_id)[
                    'fundamentals_capture_status'
                ] = 'captured'

        repository = DrainingCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
            daily_price_bar_bounds_loader=lambda: (date(2015, 1, 1), date(2026, 4, 7)),
        )
        sync_result = {
            'run_id': 77,
            'status': 'completed',
            'corporations_processed': 1,
            'corporations_failed': 0,
            'failed_stock_codes': [],
            'unattempted_stock_codes': [],
            'financial_report_events': 2,
        }

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value=sync_result,
        ):
            first = await service.backfill_current_universe_fundamentals(
                symbol_limit=1,
                capture_limit=1,
                fs_div='CFS',
            )
            drained = await service.backfill_current_universe_fundamentals(
                symbol_limit=1,
                capture_limit=1,
                fs_div='CFS',
            )

        self.assertEqual(first['status'], 'partial')
        self.assertEqual(first['remaining_retryable_events'], 1)
        self.assertEqual(first['capture']['remaining_retryable_events'], 1)
        self.assertEqual(first['operator_buckets']['remaining_retryable_events']['count'], 1)
        self.assertEqual(drained['status'], 'completed')
        self.assertEqual(drained['remaining_retryable_events'], 0)
        self.assertEqual(drained['capture']['remaining_retryable_events'], 0)
        self.assertEqual(repository.successes, [101, 102])
        self.assertEqual(
            next(event for event in repository.events if event['id'] == 103)[
                'fundamentals_capture_status'
            ],
            'no_data',
        )

    async def test_backfill_current_universe_force_drains_scope_without_repeating_limited_candidate(self):
        class ForceCaptureRepository(FakeCaptureRepository):
            def list_capture_candidates(
                self,
                *,
                limit=20,
                force=False,
                stock_codes=None,
                receipt_date_from=None,
                receipt_date_to=None,
                event_ids=None,
                oldest_first=False,
            ):
                self.candidate_call_kwargs.append(
                    {
                        'limit': limit,
                        'force': force,
                        'stock_codes': stock_codes,
                        'receipt_date_from': receipt_date_from,
                        'receipt_date_to': receipt_date_to,
                        'event_ids': event_ids,
                        'oldest_first': oldest_first,
                    }
                )
                if not force:
                    return []
                events = [
                    {
                        'id': event_id,
                        'rcept_no': f'2026040700000{event_id}',
                        'corp_code': 'corp-005930',
                        'corp_name': '삼성전자',
                        'stock_code': '005930',
                        'report_nm': '사업보고서 (2025.12)',
                        'filing_category': 'annual_report',
                        'fundamentals_capture_status': 'captured',
                        'receipt_date': '2026-04-07',
                    }
                    for event_id in (1, 2)
                ]
                if stock_codes:
                    events = [event for event in events if event['stock_code'] in stock_codes]
                if event_ids is not None:
                    events = [event for event in events if event['id'] in event_ids]
                return events if limit is None else events[:limit]

        repository = ForceCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
            daily_price_bar_bounds_loader=lambda: (date(2015, 1, 1), date(2026, 4, 7)),
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 77,
                'status': 'completed',
                'corporations_processed': 1,
                'corporations_failed': 0,
                'failed_stock_codes': [],
                'unattempted_stock_codes': [],
                'financial_report_events': 2,
            },
        ):
            result = await service.backfill_current_universe_fundamentals(
                symbol_limit=1,
                capture_limit=1,
                force=True,
                fs_div='CFS',
            )

        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['capture']['events_seen'], 2)
        self.assertEqual(result['remaining_retryable_events'], 0)
        self.assertEqual(repository.successes, [1, 2])
        self.assertEqual([call['limit'] for call in repository.candidate_call_kwargs], [None, None])
        self.assertEqual([call['force'] for call in repository.candidate_call_kwargs], [True, False])

    async def test_backfill_current_universe_reports_partial_and_failed_stock_codes_from_child_outcomes(self):
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=FakeCaptureRepository(),
            active_symbol_loader=lambda: [
                {'symbol': '005930'},
                {'symbol': '000660'},
                {'symbol': '035420'},
            ],
            daily_price_bar_bounds_loader=lambda: (date(2015, 1, 1), date(2026, 4, 7)),
        )
        capture_result = {
            'run_id': 88,
            'status': 'completed',
            'events_seen': 2,
            'events_captured': 1,
            'events_failed': 1,
            'events_skipped': 0,
            'results': [
                {'stock_code': '005930', 'status': 'captured'},
                {'stock_code': '000660', 'status': 'failed', 'error': 'temporary failure'},
            ],
        }

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 77,
                'status': 'partial',
                'corporations_processed': 2,
                'corporations_failed': 1,
                'corporations_unattempted': 0,
                'failed_stock_codes': ['035420'],
                'unattempted_stock_codes': [],
                'financial_report_events': 2,
            },
        ), patch.object(
            service,
            'capture_recent_fundamentals',
            return_value=capture_result,
        ):
            result = await service.backfill_current_universe_fundamentals(
                symbol_limit=3,
                capture_limit=10,
                fs_div='CFS',
            )

        self.assertEqual(result['status'], 'partial')
        self.assertEqual(result['failed_stock_codes'], ['000660', '035420'])

    async def test_backfill_current_universe_reports_failed_when_sync_circuit_breaker_leaves_symbols_unattempted(self):
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=FakeCaptureRepository(),
            active_symbol_loader=lambda: [
                {'symbol': '005930'},
                {'symbol': '000660'},
            ],
            daily_price_bar_bounds_loader=lambda: (date(2015, 1, 1), date(2026, 4, 7)),
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 77,
                'status': 'failed',
                'corporations_processed': 0,
                'corporations_failed': 1,
                'corporations_unattempted': 1,
                'failed_stock_codes': ['005930'],
                'unattempted_stock_codes': ['000660'],
                'financial_report_events': 0,
            },
        ), patch.object(
            service,
            'capture_recent_fundamentals',
            return_value={
                'run_id': 88,
                'status': 'completed',
                'events_seen': 0,
                'events_captured': 0,
                'events_failed': 0,
                'events_skipped': 0,
                'results': [],
            },
        ):
            result = await service.backfill_current_universe_fundamentals(
                symbol_limit=2,
                capture_limit=10,
                fs_div='CFS',
            )

        self.assertEqual(result['status'], 'failed')
        self.assertEqual(result['failed_stock_codes'], ['000660', '005930'])

    async def test_backfill_current_universe_rejects_reversed_effective_date_window(self):
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=FakeCaptureRepository(),
            active_symbol_loader=lambda: [{'symbol': '005930'}],
            daily_price_bar_bounds_loader=lambda: (date(2007, 6, 5), date(2014, 12, 31)),
        )

        with self.assertRaisesRegex(ValueError, 'effective_start_date'):
            await service.backfill_current_universe_fundamentals(symbol_limit=1, capture_limit=10, fs_div='CFS')

    async def test_daily_incremental_refresh_syncs_only_missing_or_newer_symbol_windows(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            '005930': {
                'stock_code': '005930',
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-01',
                'latest_snapshot': {'id': 100},
            },
            '000660': {
                'stock_code': '000660',
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-14',
                'latest_snapshot': {'id': 101},
            },
            '123456': {
                'stock_code': '123456',
                'has_fundamentals': False,
                'latest_fundamentals_receipt_date': None,
                'latest_snapshot': None,
            },
        }
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [
                {'symbol': '005930'},
                {'symbol': '000660'},
                {'symbol': '123456'},
            ],
        )

        sync_calls = []

        async def fake_sync(**kwargs):
            sync_calls.append(kwargs)
            return {
                'run_id': len(sync_calls),
                'status': 'completed',
                'financial_report_events': len(kwargs['corporations']),
            }

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            side_effect=fake_sync,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_initial_backfill_enabled',
            True,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_incremental_lookback_days',
            5000,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
            )

        self.assertTrue(result['triggered'])
        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['symbols_selected'], 3)
        self.assertEqual(result['symbols_missing'], 1)
        self.assertEqual(result['symbols_stale'], 1)
        self.assertEqual(result['symbols_fresh'], 1)
        self.assertEqual(result['snapshot_availability'], {
            'available_snapshot_count': 3,
            'reused_snapshot_count': 1,
            'refreshed_snapshot_count': 2,
            'unavailable_snapshot_count': 0,
            'retry_debt_count': 0,
        })
        self.assertEqual(result['events_detected'], 2)
        self.assertEqual(result['events_captured'], 2)
        self.assertEqual(result['piotroski_filter']['symbols_evaluated'], 3)
        self.assertIsNone(result['piotroski_filter_error'])
        self.assertEqual(repository.successes, [4, 5])
        self.assertEqual([call['start_date'] for call in sync_calls], [date(2015, 1, 1), date(2026, 4, 2)])
        self.assertIn(
            [4, 5],
            [
                call['event_ids']
                for call in repository.candidate_call_kwargs
                if call['event_ids'] is not None
            ],
        )
        self.assertEqual(repository.completed_refresh_runs[-1][1]['status'], 'completed')
        self.assertEqual(
            repository.completed_refresh_runs[-1][1]['run_metadata']['updated_entries'],
            [
                {
                    'symbol': '005930',
                    'stock_code': '005930',
                    'company_name': '삼성전자',
                    'update_category': 'financial_statement_refresh',
                    'category_label': 'Financial statement refresh',
                },
                {
                    'symbol': '123456',
                    'stock_code': '123456',
                    'company_name': 'Missing Corp',
                    'update_category': 'initial_fundamentals_capture',
                    'category_label': 'Initial fundamentals capture',
                },
            ],
        )
        self.mock_piotroski_filter.assert_called_once_with(
            market_date=date(2026, 4, 14),
            symbols=['000660', '005930', '123456'],
        )

    async def test_daily_incremental_refresh_boundedly_probes_missing_symbols_in_recent_window(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [
                {'symbol': '111111'},
                {'symbol': '222222'},
                {'symbol': '333333'},
            ],
        )
        sync_calls = []

        async def fake_sync(**kwargs):
            sync_calls.append(kwargs)
            return {
                'run_id': len(sync_calls),
                'status': 'completed',
                'financial_report_events': 0,
                'corporations_processed': len(kwargs['corporations']),
                'corporations_failed': 0,
                'corporation_errors': [],
            }

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            side_effect=fake_sync,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_initial_backfill_enabled',
            False,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_missing_symbol_probe_limit',
            1,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_incremental_lookback_days',
            45,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
            )

        self.assertEqual(sum(len(call['corporations']) for call in sync_calls), 1)
        self.assertEqual(sync_calls[0]['start_date'], date(2026, 2, 28))
        metadata = repository.completed_refresh_runs[-1][1]['run_metadata']
        self.assertEqual(metadata['bounded_missing_symbol_probe_limit'], 1)
        self.assertEqual(metadata['bounded_missing_symbol_probe_count'], 1)
        deferred = [
            item
            for item in metadata['symbol_results_sample']
            if item['state'] == 'missing_recent_probe_deferred'
        ]
        self.assertEqual(len(deferred), 2)
        self.assertEqual(result['status'], 'partial')
        # Weekday-based rotation: 2026-04-14 picks the third symbol.
        self.assertEqual(result['successful_stock_codes'], ['333333'])
        self.assertEqual(
            result['retry_debt_stock_codes'],
            ['111111', '222222'],
        )
        self.assertIn('scope_retry_debt', result['partial_reasons'])
        self.mock_piotroski_filter.assert_called_once_with(
            market_date=date(2026, 4, 14),
            symbols=['333333'],
        )

    async def test_daily_incremental_refresh_drains_a_bounded_number_of_stale_symbols(self):
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            stock_code: {
                'stock_code': stock_code,
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2025-01-01',
                'latest_resolved_fundamentals_receipt_date': '2025-01-01',
                'latest_snapshot': {'id': index},
                'latest_terminal_fundamentals_event': None,
            }
            for index, stock_code in enumerate(('000660', '005930'), start=1)
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}, {'symbol': '000660'}],
        )

        with patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_incremental_lookback_days',
            45,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_stale_drain_limit',
            1,
        ), patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 41,
                'status': 'completed',
                'events_seen': 0,
                'corporations_failed': 0,
                'failed_stock_codes': [],
                'unattempted_stock_codes': [],
                'corporation_errors': [],
            },
        ) as sync_disclosures:
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
                run_piotroski_followup=False,
                run_feedback_followup=False,
            )

        # Exactly one stale symbol is checked, from its real gap start (not the lookback floor).
        sync_disclosures.assert_called_once()
        call = sync_disclosures.call_args.kwargs
        self.assertEqual(len(call['corporations']), 1)
        self.assertEqual(call['start_date'], date(2025, 1, 2))
        drained_code = call['corporations'][0]['stock_code']
        deferred_code = ({'000660', '005930'} - {drained_code}).pop()
        symbol_states = result['state_histogram']
        self.assertEqual(symbol_states.get('stale_incremental_backfill_deferred'), 1)
        self.assertEqual(
            result['maintenance_deferred_stock_codes'],
            [deferred_code],
        )
        metadata = repository.completed_refresh_runs[-1][1]['run_metadata']
        self.assertEqual(metadata['bounded_stale_drain_limit'], 1)
        self.assertEqual(metadata['bounded_stale_drain_candidate_count'], 2)
        self.assertEqual(metadata['bounded_stale_drain_sample'], [drained_code])

    def test_stale_drain_rotates_so_no_symbol_is_starved(self):
        from app.dart.fundamentals_capture_service import _bounded_missing_probe_codes

        candidates = [f'{index:06d}' for index in range(1, 11)]
        seen: set[str] = set()
        for offset in range(10):
            seen |= set(
                _bounded_missing_probe_codes(
                    candidates,
                    probe_limit=3,
                    market_date=date(2026, 4, 1) + timedelta(days=offset),
                )
            )
        self.assertEqual(seen, set(candidates))

    def test_stale_drain_candidate_requires_a_gap_beyond_the_lookback_floor(self):
        from app.dart.fundamentals_capture_service import _daily_stale_drain_candidate

        floor = date(2026, 3, 1)
        self.assertFalse(_daily_stale_drain_candidate(None, min_start_date=floor))
        self.assertFalse(
            _daily_stale_drain_candidate(
                {'latest_resolved_fundamentals_receipt_date': None}, min_start_date=floor
            )
        )
        self.assertFalse(
            _daily_stale_drain_candidate(
                {'latest_resolved_fundamentals_receipt_date': '2026-03-05'}, min_start_date=floor
            )
        )
        self.assertTrue(
            _daily_stale_drain_candidate(
                {'latest_resolved_fundamentals_receipt_date': '2026-01-05'}, min_start_date=floor
            )
        )

    async def test_daily_incremental_refresh_admits_persisted_stale_symbols_without_provider_refresh(self):
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            stock_code: {
                'stock_code': stock_code,
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2025-01-01',
                'latest_resolved_fundamentals_receipt_date': '2025-01-01',
                'latest_snapshot': {'id': index},
                'latest_terminal_fundamentals_event': None,
            }
            for index, stock_code in enumerate(
                ('005930', '000660'),
                start=1,
            )
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [
                {'symbol': '005930'},
                {'symbol': '000660'},
            ],
        )

        with patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_incremental_lookback_days',
            45,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_stale_drain_limit',
            0,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
                run_piotroski_followup=False,
                run_feedback_followup=False,
            )

        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['symbols_failed'], 0)
        self.assertIsNone(result['failure_reason'])
        self.assertEqual(result['successful_stock_codes'], ['000660', '005930'])
        self.assertEqual(result['retry_debt_stock_codes'], [])
        self.assertEqual(result['retry_debt_count'], 0)
        self.assertEqual(result['symbols_fresh'], 0)
        self.assertEqual(result['snapshot_availability'], {
            'available_snapshot_count': 2,
            'reused_snapshot_count': 2,
            'refreshed_snapshot_count': 0,
            'unavailable_snapshot_count': 0,
            'retry_debt_count': 0,
        })
        self.assertEqual(
            result['maintenance_deferred_stock_codes'],
            ['000660', '005930'],
        )
        self.assertEqual(result['maintenance_deferred_count'], 2)
        self.assertNotIn('scope_retry_debt', result['partial_reasons'])
        self.assertEqual(
            result['state_histogram'],
            {'stale_incremental_backfill_deferred': 2},
        )
        completed_run = repository.completed_refresh_runs[-1][1]
        self.assertEqual(completed_run['status'], 'completed')
        self.assertEqual(completed_run['symbols_failed'], 0)
        self.assertIsNone(completed_run['error_message'])
        self.assertIsNone(completed_run['run_metadata']['failure_reason'])
        self.assertEqual(
            completed_run['run_metadata']['retry_debt_count'],
            0,
        )
        self.assertEqual(
            completed_run['run_metadata']['successful_stock_codes'],
            ['000660', '005930'],
        )
        self.assertEqual(
            completed_run['run_metadata'][
                'maintenance_deferred_stock_codes'
            ],
            ['000660', '005930'],
        )
        self.assertEqual(
            completed_run['run_metadata']['state_histogram'],
            {'stale_incremental_backfill_deferred': 2},
        )

    async def test_daily_audit_ambiguity_preserves_debt_without_repeating_a_complete_parse(self):
        complete = {
            **_complete_negative_audit_diagnostics(),
            'positive_authority_evidence_count': 4,
            'negative_authority_evidence_count': 0,
            'ambiguous_authority_evidence_count': 1,
        }
        success = self.mock_capture_dart_signals.return_value
        for override, status_written, attempts in (
            ({}, True, 1),
            ({}, False, 3),
            ({'truncated': True}, True, 3),
            ({'archive_sha256': ''}, True, 3),
            ({'decoded_member_count': 0}, True, 3),
            ({'ambiguous_authority_evidence_count': False}, True, 3),
        ):
            with self.subTest(override=override, status_written=status_written):
                repository = FakeCaptureRepository()
                service = DartFundamentalsCaptureService(
                    client=FakeCaptureClient(), repository=repository,
                    active_symbol_loader=lambda: [{'symbol': '222222'}, {'symbol': '123456'}],
                )
                self.mock_capture_dart_signals.reset_mock()
                failure = {
                    'rcept_no': '20260412000001',
                    'audit_signal': None,
                    'audit_diagnostics': {**complete, **override},
                }
                calls = []

                async def capture(*, rcept_no, calls=calls, failure=failure):
                    calls.append(rcept_no)
                    if rcept_no == '20260412000001':
                        return failure
                    if calls.count(rcept_no) == 1:
                        raise TimeoutError('temporary provider timeout')
                    return success

                self.mock_capture_dart_signals.side_effect = capture
                with patch.object(repository, 'mark_event_capture_failed', return_value=status_written), patch(
                    'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
                    return_value={'run_id': 77, 'status': 'completed', 'financial_report_events': 1},
                ), patch(
                    'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_incremental_lookback_days',
                    5000,
                ):
                    result = await service.run_daily_incremental_refresh(
                        market_date=date(2026, 4, 14), retry_cycles=3,
                        run_piotroski_followup=False, run_feedback_followup=False,
                    )
                self.assertEqual(calls.count('20260412000001'), attempts)
                self.assertEqual(calls.count('20250320000001'), 2)
                self.assertEqual(result['successful_stock_codes'], ['123456'])
                self.assertEqual(result['retry_cycles_completed'], max(2, attempts))
                self.assertEqual(result['status'], 'partial')
                self.assertEqual(result['retry_debt_stock_codes'], ['222222'])
                self.assertEqual(result['remaining_retryable_events'], 1)
                self.assertEqual(result['capture']['remaining_retryable_event_ids_sample'], [7])
                failed = next(row for row in result['capture']['results'] if row['event_id'] == 7)
                self.assertEqual(failed.get('deferred_ambiguous_audit', False), attempts == 1)
                if not status_written:
                    self.assertIn('event status write skipped', failed['error'])
                self.assertEqual(result['events_failed'], 1)

    async def test_daily_incremental_refresh_retries_failed_event_when_baseline_is_missing(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            '222222': {
                'stock_code': '222222',
                'has_fundamentals': False,
                'latest_fundamentals_receipt_date': None,
                'latest_snapshot': None,
            },
        }
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '222222'}],
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 77,
                'status': 'completed',
                'financial_report_events': 1,
            },
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_initial_backfill_enabled',
            True,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_incremental_lookback_days',
            5000,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
            )

        self.assertTrue(result['triggered'])
        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['symbols_missing'], 1)
        self.assertEqual(result['events_detected'], 1)
        self.assertEqual(result['events_captured'], 1)
        self.assertIn(
            [7],
            [
                call['event_ids']
                for call in repository.candidate_call_kwargs
                if call['event_ids'] is not None
            ],
        )
        self.assertEqual(repository.successes, [7])

    async def test_no_new_filing_reuses_prior_snapshot_and_keeps_unknown_financials_nullable(self):
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            '005930': {
                'stock_code': '005930',
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-01',
                'latest_snapshot': {'id': 100},
            },
            '000660': {
                'stock_code': '000660',
                'has_fundamentals': False,
                'latest_fundamentals_receipt_date': None,
                'latest_snapshot': None,
            },
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [
                {'symbol': '005930'}, {'symbol': '000660'},
            ],
        )
        with patch.object(
            repository, 'list_capture_candidates', return_value=[],
        ), patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={'status': 'completed', 'financial_report_events': 0},
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_initial_backfill_enabled',
            True,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_incremental_lookback_days',
            5000,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                run_piotroski_followup=False,
                run_feedback_followup=False,
            )

        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['successful_stock_codes'], ['000660', '005930'])
        self.assertEqual(result['snapshot_availability'], {
            'available_snapshot_count': 1,
            'reused_snapshot_count': 1,
            'refreshed_snapshot_count': 0,
            'unavailable_snapshot_count': 1,
            'retry_debt_count': 0,
        })
        self.assertEqual(repository.snapshots, [])

    async def test_daily_incremental_refresh_propagates_company_sync_failures_as_retryable_partial(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            '005930': {
                'stock_code': '005930',
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-01',
                'latest_snapshot': {'id': 100},
            },
            '000660': {
                'stock_code': '000660',
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-01',
                'latest_snapshot': {'id': 101},
            },
        }
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}, {'symbol': '000660'}],
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 77,
                'status': 'partial',
                'financial_report_events': 1,
                'corporations_processed': 1,
                'corporations_failed': 1,
                'corporation_errors': [],
                'failed_stock_codes': ['000660'],
            },
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
            )

        self.assertEqual(result['status'], 'partial')
        self.assertEqual(result['symbols_failed'], 1)
        self.assertIn('sync_failures', result['partial_reasons'])
        self.assertEqual(result['samples']['failed_symbols'], ['000660'])
        self.assertEqual(repository.completed_refresh_runs[-1][1]['status'], 'partial')
        symbol_results = repository.completed_refresh_runs[-1][1]['run_metadata']['symbol_results_sample']
        failed_symbol = next(item for item in symbol_results if item['stock_code'] == '000660')
        self.assertEqual(failed_symbol['state'], 'sync_failed')
        self.assertTrue(repository.candidate_call_kwargs)
        self.assertNotIn('000660', repository.candidate_call_kwargs[0]['stock_codes'])

    async def test_daily_incremental_refresh_marks_failed_when_all_sync_groups_fail(self):
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            stock_code: {
                'stock_code': stock_code,
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-01',
                'latest_snapshot': {'id': index},
            }
            for index, stock_code in enumerate(('005930', '000660'), start=1)
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}, {'symbol': '000660'}],
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 77,
                'status': 'failed',
                'financial_report_events': 0,
                'corporations_processed': 0,
                'corporations_failed': 2,
                'corporations_unattempted': 0,
                'failed_stock_codes': ['005930', '000660'],
                'unattempted_stock_codes': [],
                'corporation_errors': [],
            },
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
            )

        self.assertEqual(result['status'], 'failed')
        self.assertEqual(result['symbols_failed'], 2)
        self.assertEqual(result['events_captured'], 0)
        self.assertEqual(repository.candidate_call_kwargs, [])
        self.assertEqual(repository.completed_refresh_runs[-1][1]['status'], 'failed')
        states = {
            item['stock_code']: item['state']
            for item in repository.completed_refresh_runs[-1][1]['run_metadata']['symbol_results_sample']
        }
        self.assertEqual(states, {'000660': 'sync_failed', '005930': 'sync_failed'})

    async def test_daily_incremental_refresh_marks_partial_when_piotroski_followup_fails(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            '005930': {
                'stock_code': '005930',
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-01',
                'latest_snapshot': {'id': 100},
            },
        }
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
        )
        self.mock_piotroski_filter.side_effect = RuntimeError('piotroski table unavailable')

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 77,
                'status': 'completed',
                'financial_report_events': 1,
            },
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
            )

        self.assertEqual(result['status'], 'partial')
        self.assertIn('piotroski_filter_followup_failed', result['partial_reasons'])
        self.assertIsNone(result['piotroski_filter'])
        self.assertIn('piotroski table unavailable', result['piotroski_filter_error'])

    async def test_daily_incremental_refresh_skips_feedback_followup_when_piotroski_followup_is_incomplete(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            '005930': {
                'stock_code': '005930',
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-01',
                'latest_snapshot': {'id': 100},
            },
        }
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
        )
        self.mock_piotroski_filter.return_value = {
            'market_date': '2026-04-14',
            'source': 'strategy_piotroski_v1',
            'symbols_evaluated': 1,
            'symbols_passed': 1,
            'symbols_not_passed': 0,
            'results_persisted': 0,
            'results_failed': 1,
            'failed_symbols': ['005930'],
        }

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 77,
                'status': 'completed',
                'financial_report_events': 1,
            },
        ):
            with patch.object(
                __import__('app.dart.fundamentals_capture_service', fromlist=['settings']).settings,
                'openclaw_feedback_trigger_after_fundamentals_refresh',
                True,
            ):
                with patch(
                    'app.dart.fundamentals_capture_service.agent_feedback_retry_service.run_retry_cycles',
                ) as run_retry_cycles:
                    result = await service.run_daily_incremental_refresh(
                        market_date=date(2026, 4, 14),
                        capture_limit=10,
                        fs_div='CFS',
                        trigger='test_daily',
                    )

        run_retry_cycles.assert_not_called()
        self.assertEqual(result['feedback_followup']['reason'], 'piotroski_filter_followup_incomplete')

    async def test_daily_incremental_refresh_triggers_feedback_followup_after_clean_piotroski_followup(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            '005930': {
                'stock_code': '005930',
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-01',
                'latest_snapshot': {'id': 100},
            },
        }
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 77,
                'status': 'completed',
                'financial_report_events': 1,
            },
        ):
            with patch.object(
                __import__('app.dart.fundamentals_capture_service', fromlist=['settings']).settings,
                'openclaw_feedback_trigger_after_fundamentals_refresh',
                True,
            ):
                with (
                    patch(
                        'app.dart.fundamentals_capture_service.agent_feedback_prerequisite_service.inspect_feedback_prerequisites',
                        side_effect=lambda **_: _feedback_prerequisites(),
                    ),
                    patch(
                        'app.dart.fundamentals_capture_service.agent_feedback_retry_service.run_retry_cycles',
                        return_value={'completed': True, 'final_pending': 0},
                    ) as run_retry_cycles,
                ):
                    result = await service.run_daily_incremental_refresh(
                        market_date=date(2026, 4, 14),
                        capture_limit=10,
                        fs_div='CFS',
                        trigger='test_daily',
                    )

        run_retry_cycles.assert_called_once()
        self.assertEqual(run_retry_cycles.call_args.kwargs['config'].market_date, date(2026, 4, 14))
        self.assertEqual(
            run_retry_cycles.call_args.kwargs['config'].roles,
            (
                'eod-summarizer',
                'technical-summarizer',
                'fundamental-summarizer',
                'short-term-decider',
                'signal-decider',
            ),
        )
        self.assertEqual(result['feedback_followup'], {'completed': True, 'final_pending': 0})

    async def test_daily_incremental_refresh_gates_feedback_followup_until_factor_prerequisites_finish(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            '005930': {
                'stock_code': '005930',
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-01',
                'latest_snapshot': {'id': 100},
            },
        }
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
        )

        with (
            patch(
                'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
                return_value={
                    'run_id': 77,
                    'status': 'completed',
                    'financial_report_events': 1,
                },
            ),
            patch.object(
                __import__('app.dart.fundamentals_capture_service', fromlist=['settings']).settings,
                'openclaw_feedback_trigger_after_fundamentals_refresh',
                True,
            ),
            patch(
                'app.dart.fundamentals_capture_service.agent_feedback_prerequisite_service.inspect_feedback_prerequisites',
                side_effect=lambda **_: _feedback_prerequisites(
                    status='waiting',
                    missing_stage_ids=['quality_factors', 'composite_factors'],
                ),
            ),
            patch(
                'app.dart.fundamentals_capture_service.agent_feedback_retry_service.run_retry_cycles',
            ) as run_retry_cycles,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
            )

        run_retry_cycles.assert_not_called()
        self.assertEqual(result['feedback_followup']['reason'], 'feedback_prerequisites_not_ready')
        self.assertEqual(result['feedback_followup']['status'], 'waiting')

    async def test_daily_incremental_refresh_can_disable_hidden_followups_for_stage_orchestration(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            '005930': {
                'stock_code': '005930',
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-01',
                'latest_snapshot': {'id': 100},
            },
        }
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
        )

        with (
            patch(
                'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
                return_value={
                    'run_id': 77,
                    'status': 'completed',
                    'financial_report_events': 1,
                },
            ),
            patch(
                'app.dart.fundamentals_capture_service.daily_piotroski_filter_service.rebuild_for_market_date',
            ) as piotroski_followup,
            patch(
                'app.dart.fundamentals_capture_service.agent_feedback_retry_service.run_retry_cycles',
            ) as feedback_followup,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
                run_piotroski_followup=False,
                run_feedback_followup=False,
            )

        piotroski_followup.assert_not_called()
        feedback_followup.assert_not_called()
        self.assertEqual(result['piotroski_filter']['reason'], 'followup_disabled')
        self.assertEqual(result['feedback_followup']['reason'], 'followup_disabled')

    async def test_daily_incremental_refresh_filters_candidates_by_symbol_resolved_baseline(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            '123456': {
                'stock_code': '123456',
                'has_fundamentals': False,
                'latest_fundamentals_receipt_date': None,
                'latest_resolved_fundamentals_receipt_date': None,
                'latest_snapshot': None,
            },
            '555555': {
                'stock_code': '555555',
                'has_fundamentals': False,
                'latest_fundamentals_receipt_date': None,
                'latest_resolved_fundamentals_receipt_date': '2026-04-10',
                'latest_snapshot': None,
                'latest_terminal_fundamentals_event': {
                    'fundamentals_capture_status': 'no_data',
                    'receipt_date': '2026-04-10',
                },
            },
        }
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [
                {'symbol': '123456'},
                {'symbol': '555555'},
            ],
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 77,
                'status': 'completed',
                'financial_report_events': 2,
            },
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_initial_backfill_enabled',
            True,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_incremental_lookback_days',
            5000,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
            )

        self.assertTrue(result['triggered'])
        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['events_detected'], 2)
        self.assertIn(
            [5, 11],
            [
                call['event_ids']
                for call in repository.candidate_call_kwargs
                if call['event_ids'] is not None
            ],
        )
        self.assertEqual(repository.successes, [5, 11])
        self.assertNotIn(10, repository.successes)

    async def test_daily_incremental_refresh_heartbeats_during_sync_and_capture_work(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            '005930': {
                'stock_code': '005930',
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-01',
                'latest_snapshot': {'id': 100},
            },
        }
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
        )

        sync_active = False
        capture_active = False
        sync_heartbeat_seen = asyncio.Event()
        capture_heartbeat_seen = asyncio.Event()
        original_update_refresh_run_progress = repository.update_refresh_run_progress

        def recording_update_refresh_run_progress(run_id, **kwargs):
            metadata = kwargs.get('run_metadata') or {}
            if sync_active and metadata.get('stage') == 'syncing_disclosures' and metadata.get('last_progress_at'):
                sync_heartbeat_seen.set()
            if capture_active and metadata.get('stage') == 'capturing_fundamentals' and metadata.get('last_progress_at'):
                capture_heartbeat_seen.set()
            original_update_refresh_run_progress(run_id, **kwargs)

        repository.update_refresh_run_progress = recording_update_refresh_run_progress

        async def fake_sync(**kwargs):
            nonlocal sync_active
            sync_active = True
            try:
                await asyncio.wait_for(sync_heartbeat_seen.wait(), timeout=1)
            finally:
                sync_active = False
            return {
                'run_id': 77,
                'status': 'completed',
                'financial_report_events': len(kwargs['corporations']),
            }

        async def fake_capture_recent_fundamentals(**kwargs):
            nonlocal capture_active
            capture_active = True
            try:
                await asyncio.wait_for(capture_heartbeat_seen.wait(), timeout=1)
            finally:
                capture_active = False
            return {
                'run_id': 88,
                'status': 'completed',
                'fs_div': kwargs['fs_div'],
                'events_seen': 1,
                'events_captured': 1,
                'events_failed': 0,
                'events_skipped': 0,
                'results': [
                    {
                        'event_id': 4,
                        'stock_code': '005930',
                        'status': 'captured',
                    }
                ],
            }

        service.capture_recent_fundamentals = fake_capture_recent_fundamentals

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            side_effect=fake_sync,
        ), patch('app.dart.fundamentals_capture_service.DART_FUNDAMENTALS_REFRESH_HEARTBEAT_SECONDS', 0.001):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
            )

        self.assertTrue(result['triggered'])
        self.assertTrue(sync_heartbeat_seen.is_set())
        self.assertTrue(capture_heartbeat_seen.is_set())
        progress_stages = [
            (update[1].get('run_metadata') or {}).get('stage')
            for update in repository.refresh_progress_updates
        ]
        self.assertIn('syncing_disclosures', progress_stages)
        self.assertIn('capturing_fundamentals', progress_stages)

    async def test_daily_incremental_refresh_skips_latest_terminal_no_data_baseline(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            '333333': {
                'stock_code': '333333',
                'has_fundamentals': False,
                'latest_fundamentals_receipt_date': None,
                'latest_resolved_fundamentals_receipt_date': '2026-04-14',
                'latest_snapshot': None,
                'latest_terminal_fundamentals_event': {
                    'fundamentals_capture_status': 'no_data',
                    'receipt_date': '2026-04-14',
                },
            },
        }
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '333333'}],
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            side_effect=AssertionError('terminal no-data symbols should not be synced again'),
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
            )

        self.assertEqual(client.lookup_calls, [])
        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['sync']['run_count'], 0)
        self.assertEqual(result['capture']['reason'], 'no_stale_or_missing_events')
        self.assertEqual(result['operator_buckets']['terminal_no_data']['symbol_count'], 1)
        symbol_sample = repository.completed_refresh_runs[-1][1]['run_metadata']['symbol_results_sample'][0]
        self.assertEqual(symbol_sample['state'], 'terminal_no_data')

    async def test_daily_incremental_refresh_marks_retryable_lookup_failure_as_failed(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '999999'}],
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            side_effect=AssertionError('lookup failures should not reach sync'),
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_initial_backfill_enabled',
            True,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_incremental_lookback_days',
            5000,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
            )

        self.assertEqual(result['status'], 'failed')
        self.assertEqual(result['symbols_failed'], 1)
        self.assertIn('symbol_failures', result['partial_reasons'])
        self.assertEqual(result['operator_buckets']['lookup_or_mapping_errors']['count'], 1)
        self.assertEqual(result['samples']['lookup_errors'][0]['stock_code'], '999999')
        self.assertIn('Unknown stock_code', result['samples']['lookup_errors'][0]['error'])
        completed_run = repository.completed_refresh_runs[-1][1]
        self.assertEqual(completed_run['status'], 'failed')
        self.assertEqual(completed_run['symbols_failed'], 1)

    async def test_daily_incremental_refresh_tolerates_terminal_mapping_failure(self):
        class UnsupportedCaptureClient(FakeCaptureClient):
            async def lookup_corp_code(self, *, stock_code):
                raise DartLookupError(f'Unknown stock_code: {stock_code}')

        client = UnsupportedCaptureClient()
        repository = FakeCaptureRepository()
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '888888'}],
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            side_effect=AssertionError('terminal mapping failures should not reach sync'),
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_initial_backfill_enabled',
            True,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_incremental_lookback_days',
            5000,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
            )

        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['symbols_failed'], 0)
        self.assertEqual(result['partial_reasons'], [])
        self.assertEqual(result['operator_buckets']['lookup_or_mapping_errors']['count'], 0)
        self.assertEqual(result['operator_buckets']['terminal_mapping_failed']['symbol_count'], 1)
        completed_run = repository.completed_refresh_runs[-1][1]
        self.assertEqual(completed_run['status'], 'completed')
        self.assertEqual(completed_run['symbols_failed'], 0)

    async def test_daily_incremental_refresh_is_partial_when_one_lookup_fails(self):
        client = FakeCaptureClient()
        repository = FakeCaptureRepository()
        repository.symbol_states = {
            '005930': {
                'stock_code': '005930',
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-01',
                'latest_snapshot': {'id': 100},
            },
        }
        service = DartFundamentalsCaptureService(
            client=client,
            repository=repository,
            active_symbol_loader=lambda: [
                {'symbol': '005930'},
                {'symbol': '999999'},
            ],
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            return_value={
                'run_id': 77,
                'status': 'completed',
                'financial_report_events': 1,
            },
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_initial_backfill_enabled',
            True,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_incremental_lookback_days',
            5000,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                capture_limit=10,
                fs_div='CFS',
                trigger='test_daily',
            )

        self.assertEqual(result['status'], 'partial')
        self.assertEqual(result['symbols_failed'], 1)
        self.assertIn('symbol_failures', result['partial_reasons'])
        self.assertEqual(result['samples']['failed_symbols'], ['999999'])
        completed_run = repository.completed_refresh_runs[-1][1]
        self.assertEqual(completed_run['status'], 'partial')
        self.assertEqual(completed_run['symbols_failed'], 1)

    async def test_daily_incremental_refresh_skips_completed_market_date_without_force(self):
        repository = FakeCaptureRepository()
        repository.latest_refresh_run = {
            'id': 188,
            'market_date': '2026-04-14',
            'status': 'completed',
            'fs_div': 'CFS',
            'run_metadata': {
                'fundamentals_scope_outcome': (
                    _exact_fundamentals_scope_outcome(['005930'])
                ),
            },
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
        )

        result = await service.run_daily_incremental_refresh(market_date=date(2026, 4, 14), fs_div='CFS')

        self.assertFalse(result['triggered'])
        self.assertEqual(result['reason'], 'already_completed')
        self.assertEqual(repository.created_refresh_runs, [])

    async def test_daily_incremental_refresh_reuses_its_own_persisted_exact_scope_on_second_call(self):
        class PersistingRefreshRepository(FakeCaptureRepository):
            def complete_refresh_run(self, run_id, **kwargs):
                super().complete_refresh_run(run_id, **kwargs)
                self.latest_refresh_run = {
                    'id': run_id,
                    'market_date': '2026-04-14',
                    'status': kwargs['status'],
                    'fs_div': 'CFS',
                    **{
                        key: value
                        for key, value in kwargs.items()
                        if key != 'status'
                    },
                }

        repository = PersistingRefreshRepository()
        repository.symbol_states = {
            '005930': {
                'stock_code': '005930',
                'has_fundamentals': True,
                'latest_fundamentals_receipt_date': '2026-04-14',
                'latest_resolved_fundamentals_receipt_date': '2026-04-14',
                'latest_snapshot': {'id': 1},
                'latest_terminal_fundamentals_event': None,
            },
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
        )

        first = await service.run_daily_incremental_refresh(
            market_date=date(2026, 4, 14),
            fs_div='CFS',
            run_piotroski_followup=False,
            run_feedback_followup=False,
        )
        second = await service.run_daily_incremental_refresh(
            market_date=date(2026, 4, 14),
            fs_div='CFS',
            run_piotroski_followup=False,
            run_feedback_followup=False,
        )

        self.assertEqual(first['status'], 'completed')
        self.assertFalse(second['triggered'])
        self.assertEqual(second['reason'], 'already_completed')
        self.assertEqual(len(repository.created_refresh_runs), 1)

    async def test_daily_incremental_refresh_does_not_reuse_legacy_completed_run_without_exact_scope(self):
        repository = FakeCaptureRepository()
        repository.latest_refresh_run = {
            'id': 188,
            'market_date': '2026-04-14',
            'status': 'completed',
            'fs_div': 'CFS',
            'run_metadata': {'fundamentals_core_status': 'completed'},
        }
        repository.create_refresh_run = Mock(
            side_effect=RuntimeError('new exact scope run reached')
        )
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
        )

        with self.assertRaisesRegex(RuntimeError, 'new exact scope run reached'):
            await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                fs_div='CFS',
            )

        repository.create_refresh_run.assert_called_once()

    async def test_daily_incremental_refresh_does_not_reuse_completed_scope_with_retry_debt(self):
        repository = FakeCaptureRepository()
        repository.latest_refresh_run = {
            'id': 188,
            'market_date': '2026-04-14',
            'status': 'completed',
            'fs_div': 'CFS',
            'run_metadata': {
                'fundamentals_core_status': 'completed',
                'fundamentals_scope_outcome': (
                    _exact_fundamentals_scope_outcome(
                        ['005930'],
                        retry_debt_stock_codes=['005930'],
                    )
                ),
            },
        }
        repository.create_refresh_run = Mock(
            side_effect=RuntimeError('retry debt must be reprocessed')
        )
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
        )

        with self.assertRaisesRegex(
            RuntimeError,
            'retry debt must be reprocessed',
        ):
            await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                fs_div='CFS',
            )

        repository.create_refresh_run.assert_called_once()

    async def test_daily_incremental_refresh_does_not_reuse_completed_run_for_disjoint_scope(self):
        repository = FakeCaptureRepository()
        repository.latest_refresh_run = {
            'id': 188,
            'market_date': '2026-04-14',
            'status': 'completed',
            'fs_div': 'CFS',
            'run_metadata': {
                'fundamentals_core_status': 'completed',
                'fundamentals_scope_outcome': (
                    _exact_fundamentals_scope_outcome(['005930'])
                ),
            },
        }
        repository.create_refresh_run = Mock(
            side_effect=RuntimeError('new exact scope run reached')
        )
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [
                {'symbol': '005930'},
                {'symbol': '000660'},
            ],
        )

        with self.assertRaisesRegex(RuntimeError, 'new exact scope run reached'):
            await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                fs_div='CFS',
                symbols=['000660'],
            )

        repository.create_refresh_run.assert_called_once()

    async def test_daily_incremental_refresh_does_not_reuse_non_exhaustive_scope_manifest(self):
        incomplete_outcome = _exact_fundamentals_scope_outcome(
            ['005930', '000660']
        )
        incomplete_outcome['scope_outcome_manifest'] = [
            incomplete_outcome['scope_outcome_manifest'][0]
        ]
        repository = FakeCaptureRepository()
        repository.latest_refresh_run = {
            'id': 188,
            'market_date': '2026-04-14',
            'status': 'completed',
            'fs_div': 'CFS',
            'run_metadata': {
                'fundamentals_core_status': 'completed',
                'fundamentals_scope_outcome': incomplete_outcome,
            },
        }
        repository.create_refresh_run = Mock(
            side_effect=RuntimeError('new exact scope run reached')
        )
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [
                {'symbol': '005930'},
                {'symbol': '000660'},
            ],
        )

        with self.assertRaisesRegex(RuntimeError, 'new exact scope run reached'):
            await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                fs_div='CFS',
            )

        repository.create_refresh_run.assert_called_once()

    async def test_preferred_only_refresh_records_not_applicable_without_a_provider(self):
        service = _DartFundamentalsCaptureService(
            client=object(),
            repository=object(),
            active_symbol_loader=lambda: [
                {'symbol': '00104K', 'name_ko': 'CJ4우(전환)', 'market': 'KOSPI'},
            ],
            global_share_issuance_enabled=True,
            global_share_issuance_activation_loader=lambda: {'enabled': True},
        )

        result = await service.run_daily_incremental_refresh(
            market_date=date(2026, 11, 9), symbols=['00104K'],
        )

        self.assertEqual(result['status'], 'completed')
        self.assertFalse(result['triggered'])
        self.assertEqual(result['terminal_not_applicable_stock_codes'], ['00104K'])
        self.assertEqual(result['retry_debt_stock_codes'], [])

    async def test_compound_refresh_preserves_core_failure_evidence(self):
        class BulkMappingClient(FakeCaptureClient):
            async def lookup_corp_codes_for_stocks(self, *, stock_codes):
                return {
                    'resolved': [
                        {
                            'stock_code': stock_code,
                            'corp_code': f'corp-{stock_code}',
                        }
                        for stock_code in stock_codes
                    ],
                    'unsupported_stock_codes': [],
                    'conflicting_mappings': [],
                }

        repository = FakeCaptureRepository()
        service = _DartFundamentalsCaptureService(
            client=BulkMappingClient(),
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '005930'}],
            global_share_issuance_enabled=True,
            global_share_issuance_activation_loader=lambda: {
                'enabled': True,
            },
        )
        failure_reason = (
            'all_selected_symbols_stale_incremental_backfill_deferred'
        )
        service._run_daily_incremental_refresh = AsyncMock(
            return_value={
                'triggered': True,
                'run_id': 188,
                'status': 'failed',
                'failure_reason': failure_reason,
                'retry_debt_count': 1,
                'state_histogram': {
                    'stale_incremental_backfill_deferred': 1,
                },
                **_exact_fundamentals_scope_outcome(
                    ['005930'],
                    retry_debt_stock_codes=['005930'],
                ),
            }
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_global_share_issuance_evidence',
            new_callable=AsyncMock,
            return_value={
                'run_id': 901,
                'status': 'failed',
                'scan_status': 'failed',
                'coverage_ready_stock_codes': [],
                'decision_ready_positive_stock_codes': [],
                'retry_debt_stock_codes': ['005930'],
            },
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                fs_div='CFS',
                run_piotroski_followup=False,
                run_feedback_followup=False,
            )

        self.assertEqual(result['status'], 'failed')
        self.assertEqual(result['retry_debt_stock_codes'], ['005930'])
        self.assertEqual(result['retry_debt_count'], 1)
        self.assertGreaterEqual(len(repository.completed_refresh_runs), 3)
        self.assertTrue(
            all(
                completion['error_message'] == failure_reason
                for _, completion in repository.completed_refresh_runs
            )
        )
        self.assertTrue(
            all(
                completion['run_metadata']['fundamentals_failure_reason']
                == failure_reason
                for _, completion in repository.completed_refresh_runs
            )
        )

    async def _compound_partial_reasons(self, *, fundamentals_retry_debt, issuance_ready):
        class BulkMappingClient(FakeCaptureClient):
            async def lookup_corp_codes_for_stocks(self, *, stock_codes):
                return {
                    'resolved': [
                        {'stock_code': stock_code, 'corp_code': f'corp-{stock_code}'}
                        for stock_code in stock_codes
                    ],
                    'unsupported_stock_codes': [],
                    'conflicting_mappings': [],
                }

        service = _DartFundamentalsCaptureService(
            client=BulkMappingClient(),
            repository=FakeCaptureRepository(),
            active_symbol_loader=lambda: [{'symbol': '005930'}, {'symbol': '000660'}],
            global_share_issuance_enabled=True,
            global_share_issuance_activation_loader=lambda: {'enabled': True},
        )
        service._run_daily_incremental_refresh = AsyncMock(
            return_value={
                'triggered': True,
                'run_id': 190,
                'status': 'partial' if fundamentals_retry_debt else 'completed',
                'partial_reasons': ['scope_retry_debt'] if fundamentals_retry_debt else [],
                'retry_debt_count': len(fundamentals_retry_debt),
                **_exact_fundamentals_scope_outcome(
                    ['000660', '005930'],
                    retry_debt_stock_codes=fundamentals_retry_debt,
                ),
            }
        )
        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_global_share_issuance_evidence',
            new_callable=AsyncMock,
            return_value={
                'run_id': 902,
                'status': 'completed',
                'scan_status': 'completed',
                'coverage_ready_stock_codes': issuance_ready,
                'decision_ready_positive_stock_codes': [],
                'retry_debt_stock_codes': [],
            },
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 11, 6),
                fs_div='CFS',
                run_piotroski_followup=False,
                run_feedback_followup=False,
            )
        return result

    async def test_fundamentals_only_retry_debt_is_not_labelled_share_issuance(self):
        result = await self._compound_partial_reasons(
            fundamentals_retry_debt=['000660'],
            issuance_ready=['000660', '005930'],
        )
        self.assertEqual(result['retry_debt_stock_codes'], ['000660'])
        self.assertIn('scope_retry_debt', result['partial_reasons'])
        self.assertNotIn('share_issuance_scope_incomplete', result['partial_reasons'])

    async def test_missing_issuance_evidence_is_labelled_share_issuance(self):
        result = await self._compound_partial_reasons(
            fundamentals_retry_debt=[],
            issuance_ready=['005930'],
        )
        self.assertEqual(result['retry_debt_stock_codes'], ['000660'])
        self.assertIn('share_issuance_scope_incomplete', result['partial_reasons'])

    async def test_compound_refresh_propagates_core_database_failure(self):
        service, _repository = self._build_global_followup_service()
        service._run_daily_incremental_refresh.side_effect = SQLAlchemyError(
            'fundamentals database unavailable'
        )

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_global_share_issuance_evidence',
            new_callable=AsyncMock,
            return_value={
                'run_id': 901,
                'status': 'failed',
                'scan_status': 'failed',
                'coverage_ready_stock_codes': [],
                'decision_ready_positive_stock_codes': [],
                'retry_debt_stock_codes': ['005930'],
            },
        ) as issuance:
            with self.assertRaisesRegex(
                SQLAlchemyError,
                'fundamentals database unavailable',
            ):
                await service.run_daily_incremental_refresh(
                    market_date=date(2026, 4, 14),
                    fs_div='CFS',
                )

        issuance.assert_not_awaited()

    async def test_compound_refresh_propagates_progress_callback_failure(self):
        class BulkMappingClient(FakeCaptureClient):
            async def lookup_corp_codes_for_stocks(self, *, stock_codes):
                return {
                    'resolved': [
                        {
                            'stock_code': stock_code,
                            'corp_code': f'corp-{stock_code}',
                        }
                        for stock_code in stock_codes
                    ],
                    'unsupported_stock_codes': [],
                    'conflicting_mappings': [],
                }

        service = _DartFundamentalsCaptureService(
            client=BulkMappingClient(),
            repository=FakeCaptureRepository(),
            active_symbol_loader=lambda: [{'symbol': '005930'}],
            global_share_issuance_enabled=True,
            global_share_issuance_activation_loader=lambda: {
                'enabled': True,
            },
        )

        def fail_progress(**_payload):
            raise RuntimeError('pipeline tracking write failed')

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_global_share_issuance_evidence',
            new_callable=AsyncMock,
            return_value={
                'run_id': 901,
                'status': 'failed',
                'scan_status': 'failed',
                'coverage_ready_stock_codes': [],
                'decision_ready_positive_stock_codes': [],
                'retry_debt_stock_codes': ['005930'],
            },
        ) as issuance:
            with self.assertRaisesRegex(
                DartFundamentalsProgressCallbackError,
                'pipeline tracking write failed',
            ):
                await service.run_daily_incremental_refresh(
                    market_date=date(2026, 4, 14),
                    fs_div='CFS',
                    progress_callback=fail_progress,
                )

        issuance.assert_not_awaited()

    async def test_compound_refresh_persists_and_advances_baseline_repair_cursor(self):
        stock_codes = ['000001', '000002', '000003']

        class BulkMappingClient(FakeCaptureClient):
            async def lookup_corp_codes_for_stocks(self, *, stock_codes):
                return {
                    'resolved': [
                        {
                            'stock_code': stock_code,
                            'corp_code': f'corp-{stock_code}',
                        }
                        for stock_code in stock_codes
                    ],
                    'unsupported_stock_codes': [],
                    'conflicting_mappings': [],
                }

        class CursorRepository(FakeCaptureRepository):
            def complete_refresh_run(self, run_id, **kwargs):
                super().complete_refresh_run(run_id, **kwargs)
                self.latest_refresh_run = {
                    'id': run_id,
                    'market_date': '2026-04-14',
                    'status': kwargs['status'],
                    'fs_div': 'CFS',
                    **{
                        key: value
                        for key, value in kwargs.items()
                        if key != 'status'
                    },
                }

        repository = CursorRepository()
        service = _DartFundamentalsCaptureService(
            client=BulkMappingClient(),
            repository=repository,
            active_symbol_loader=lambda: [
                {'symbol': stock_code} for stock_code in stock_codes
            ],
            global_share_issuance_enabled=True,
            global_share_issuance_activation_loader=lambda **_kwargs: {
                'enabled': True,
            },
        )
        core_outcome = _exact_fundamentals_scope_outcome(stock_codes)
        service._run_daily_incremental_refresh = AsyncMock(
            return_value={
                'triggered': True,
                'run_id': 188,
                'status': 'completed',
                **core_outcome,
            }
        )

        async def repair(**kwargs):
            requested = [
                item['stock_code'] for item in kwargs['corporations']
            ]
            return {
                'triggered': True,
                'status': 'completed',
                'successful_stock_codes': requested,
                'incomplete_stock_codes': [],
            }

        with (
            patch(
                'app.dart.sync_service.dart_disclosure_sync_service.sync_global_share_issuance_evidence',
                new_callable=AsyncMock,
                return_value={
                    'run_id': 901,
                    'status': 'partial',
                    'scan_status': 'completed',
                    'coverage_ready_stock_codes': [],
                    'decision_ready_positive_stock_codes': [],
                    'retry_debt_stock_codes': stock_codes,
                },
            ),
            patch(
                'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
                new_callable=AsyncMock,
                side_effect=repair,
            ) as repair_mock,
            patch(
                'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_missing_symbol_probe_limit',
                1,
            ),
        ):
            first = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                fs_div='CFS',
            )
            second = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 15),
                fs_div='CFS',
            )

        requested_batches = [
            [
                item['stock_code']
                for item in call.kwargs['corporations']
            ]
            for call in repair_mock.await_args_list
        ]
        self.assertEqual(requested_batches, [['000001'], ['000002']])
        self.assertEqual(
            first['share_issuance_baseline_repair'][
                'cursor_after_stock_code'
            ],
            '000001',
        )
        self.assertEqual(
            second['share_issuance_baseline_repair'][
                'previous_cursor_after_stock_code'
            ],
            '000001',
        )
        self.assertEqual(
            repository.latest_refresh_run['run_metadata'][
                'share_issuance_baseline_repair_cursor_after_stock_code'
            ],
            '000002',
        )

    async def test_compound_refresh_orders_issuance_before_piotroski_and_feedback(self):
        service, repository = self._build_global_followup_service()
        call_order = []
        core_result = dict(
            service._run_daily_incremental_refresh.return_value
        )

        async def run_core(**kwargs):
            call_order.append('fundamentals')
            self.assertFalse(kwargs['run_piotroski_followup'])
            self.assertFalse(kwargs['run_feedback_followup'])
            return core_result

        async def run_global_scan(**_kwargs):
            call_order.append('global_scan')
            return {
                'run_id': 901,
                'status': 'partial',
                'scan_status': 'completed',
                'coverage_ready_stock_codes': [],
                'decision_ready_positive_stock_codes': [],
                'retry_debt_stock_codes': ['005930'],
            }

        async def run_baseline_repair(**_kwargs):
            call_order.append('baseline_repair')
            return {
                'triggered': True,
                'status': 'completed',
                'successful_stock_codes': ['005930'],
                'incomplete_stock_codes': [],
            }

        piotroski_result = {
            'market_date': '2026-04-14',
            'results_persisted': 1,
            'results_failed': 0,
        }

        def run_piotroski(**_kwargs):
            call_order.append('piotroski')
            return piotroski_result

        def inspect_prerequisites(**kwargs):
            call_order.append('feedback_prerequisites')
            self.assertEqual(kwargs['symbols'], ['005930'])
            persisted_scope = repository.completed_refresh_runs[-1][1][
                'run_metadata'
            ]
            self.assertEqual(
                persisted_scope['successful_stock_codes'],
                ['005930'],
            )
            self.assertEqual(
                persisted_scope['retry_debt_stock_codes'],
                [],
            )
            return _feedback_prerequisites()

        feedback_result = {'completed': True, 'final_pending': 0}

        def run_feedback(**kwargs):
            call_order.append('feedback')
            self.assertEqual(kwargs['config'].symbols, ('005930',))
            return feedback_result

        service._run_daily_incremental_refresh.side_effect = run_core
        self.mock_piotroski_filter.side_effect = run_piotroski
        with (
            patch(
                'app.dart.sync_service.dart_disclosure_sync_service.sync_global_share_issuance_evidence',
                new_callable=AsyncMock,
                side_effect=run_global_scan,
            ),
            patch(
                'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
                new_callable=AsyncMock,
                side_effect=run_baseline_repair,
            ),
            patch(
                'app.dart.fundamentals_capture_service.agent_feedback_prerequisite_service.inspect_feedback_prerequisites',
                side_effect=inspect_prerequisites,
            ),
            patch(
                'app.dart.fundamentals_capture_service.agent_feedback_retry_service.run_retry_cycles',
                side_effect=run_feedback,
            ),
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                fs_div='CFS',
                run_feedback_followup=True,
            )

        self.assertEqual(
            call_order,
            [
                'fundamentals',
                'global_scan',
                'baseline_repair',
                'piotroski',
                'feedback_prerequisites',
                'feedback',
            ],
        )
        self.mock_piotroski_filter.assert_called_once_with(
            market_date=date(2026, 4, 14),
            symbols=['005930'],
        )
        self.assertEqual(result['status'], 'completed')
        self.assertEqual(result['piotroski_filter'], piotroski_result)
        self.assertEqual(result['feedback_followup'], feedback_result)
        metadata = repository.completed_refresh_runs[-1][1]['run_metadata']
        self.assertEqual(metadata['piotroski_filter_followup'], piotroski_result)
        self.assertEqual(metadata['feedback_followup'], feedback_result)
        self.assertEqual(metadata['compound_status'], 'completed')

    async def test_compound_refresh_preserves_its_run_metadata_when_a_newer_run_exists(self):
        service, repository = self._build_global_followup_service()
        own_run = {
            'id': 188,
            'symbols_checked': 1,
            'events_captured': 2,
            'run_metadata': {'test_run_identity': 'original'},
        }
        newer_run = {
            'id': 189,
            'symbols_checked': 99,
            'events_captured': 88,
            'run_metadata': {'test_run_identity': 'newer'},
        }
        repository.get_latest_refresh_run = Mock(
            side_effect=lambda **kwargs: (
                own_run if kwargs.get('run_id') == own_run['id'] else newer_run
            ),
        )
        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_global_share_issuance_evidence',
            new_callable=AsyncMock,
            return_value={
                'run_id': 901,
                'status': 'completed',
                'scan_status': 'completed',
                'coverage_ready_stock_codes': ['005930'],
                'decision_ready_positive_stock_codes': [],
                'retry_debt_stock_codes': [],
            },
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                fs_div='CFS',
                run_piotroski_followup=False,
                run_feedback_followup=False,
            )

        self.assertEqual(result['status'], 'completed')
        self.assertTrue(repository.completed_refresh_runs)
        for run_id, values in repository.completed_refresh_runs:
            self.assertEqual(run_id, own_run['id'])
            self.assertEqual(values['symbols_checked'], 1)
            self.assertEqual(values['events_captured'], 2)
            self.assertEqual(values['run_metadata']['test_run_identity'], 'original')

    async def test_compound_refresh_runs_followups_only_for_ready_subset(self):
        service, repository = self._build_global_followup_service(
            ['000660', '005930']
        )

        def run_piotroski(**kwargs):
            self.assertEqual(kwargs['symbols'], ['000660'])
            pre_followup = repository.completed_refresh_runs[-1][1]
            self.assertEqual(pre_followup['status'], 'partial')
            self.assertEqual(
                pre_followup['run_metadata']['successful_stock_codes'],
                ['000660'],
            )
            self.assertEqual(
                pre_followup['run_metadata']['retry_debt_stock_codes'],
                ['005930'],
            )
            self.assertEqual(
                pre_followup['run_metadata'][
                    'piotroski_filter_followup_state'
                ],
                'pending',
            )
            return {'results_persisted': 1, 'results_failed': 0}

        self.mock_piotroski_filter.side_effect = run_piotroski
        with (
            patch(
                'app.dart.sync_service.dart_disclosure_sync_service.sync_global_share_issuance_evidence',
                new_callable=AsyncMock,
                return_value={
                    'run_id': 901,
                    'status': 'partial',
                    'scan_status': 'completed',
                    'coverage_ready_stock_codes': ['000660'],
                    'decision_ready_positive_stock_codes': [],
                    'retry_debt_stock_codes': ['005930'],
                },
            ),
            patch(
                'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
                new_callable=AsyncMock,
                return_value={
                    'triggered': True,
                    'status': 'partial',
                    'successful_stock_codes': [],
                    'incomplete_stock_codes': ['005930'],
                },
            ),
            patch(
                'app.dart.fundamentals_capture_service.agent_feedback_prerequisite_service.inspect_feedback_prerequisites',
                return_value=_feedback_prerequisites(),
            ) as prerequisites,
            patch(
                'app.dart.fundamentals_capture_service.agent_feedback_retry_service.run_retry_cycles',
                return_value={'completed': True},
            ) as feedback,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                fs_div='CFS',
                run_feedback_followup=True,
            )

        self.assertEqual(result['status'], 'partial')
        self.assertEqual(result['successful_stock_codes'], ['000660'])
        self.assertEqual(result['retry_debt_stock_codes'], ['005930'])
        prerequisites.assert_called_once_with(
            market_date=date(2026, 4, 14),
            fs_div='CFS',
            symbols=['000660'],
        )
        self.assertEqual(feedback.call_args.kwargs['config'].symbols, ('000660',))

    async def test_compound_refresh_skips_followups_when_all_symbols_are_debt(self):
        service, repository = self._build_global_followup_service(
            ['000660', '005930']
        )
        with (
            patch(
                'app.dart.sync_service.dart_disclosure_sync_service.sync_global_share_issuance_evidence',
                new_callable=AsyncMock,
                return_value={
                    'run_id': 901,
                    'status': 'partial',
                    'scan_status': 'completed',
                    'coverage_ready_stock_codes': [],
                    'decision_ready_positive_stock_codes': [],
                    'retry_debt_stock_codes': ['000660', '005930'],
                },
            ),
            patch(
                'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
                new_callable=AsyncMock,
                return_value={
                    'triggered': True,
                    'status': 'partial',
                    'successful_stock_codes': [],
                    'incomplete_stock_codes': ['000660', '005930'],
                },
            ),
            patch(
                'app.dart.fundamentals_capture_service.agent_feedback_prerequisite_service.inspect_feedback_prerequisites',
            ) as prerequisites,
            patch(
                'app.dart.fundamentals_capture_service.agent_feedback_retry_service.run_retry_cycles',
            ) as feedback,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                fs_div='CFS',
                run_feedback_followup=True,
            )

        self.mock_piotroski_filter.assert_not_called()
        prerequisites.assert_not_called()
        feedback.assert_not_called()
        self.assertEqual(result['status'], 'failed')
        self.assertEqual(result['successful_stock_codes'], [])
        self.assertEqual(
            result['retry_debt_stock_codes'],
            ['000660', '005930'],
        )
        self.assertEqual(
            result['piotroski_filter']['reason'],
            'no_compound_ready_symbols',
        )
        self.assertEqual(
            result['feedback_followup']['reason'],
            'piotroski_filter_followup_incomplete',
        )
        self.assertEqual(
            repository.completed_refresh_runs[-1][1]['status'],
            'failed',
        )

    async def test_compound_refresh_is_partial_when_piotroski_persistence_is_incomplete(self):
        service, repository = self._build_global_followup_service()
        self.mock_piotroski_filter.return_value = {
            'market_date': '2026-04-14',
            'results_persisted': 0,
            'results_failed': 1,
            'failed_symbols': ['005930'],
        }

        with (
            patch(
                'app.dart.sync_service.dart_disclosure_sync_service.sync_global_share_issuance_evidence',
                new_callable=AsyncMock,
                return_value={
                    'run_id': 901,
                    'status': 'completed',
                    'scan_status': 'completed',
                    'coverage_ready_stock_codes': ['005930'],
                    'decision_ready_positive_stock_codes': [],
                    'retry_debt_stock_codes': [],
                },
            ),
            patch(
                'app.dart.fundamentals_capture_service.agent_feedback_retry_service.run_retry_cycles',
            ) as feedback_followup,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                fs_div='CFS',
                run_feedback_followup=True,
            )

        feedback_followup.assert_not_called()
        self.assertEqual(result['status'], 'partial')
        self.assertIn(
            'piotroski_filter_persistence_incomplete',
            result['partial_reasons'],
        )
        self.assertEqual(
            result['feedback_followup']['reason'],
            'piotroski_filter_followup_incomplete',
        )
        metadata = repository.completed_refresh_runs[-1][1]['run_metadata']
        self.assertEqual(metadata['compound_status'], 'partial')
        self.assertIn(
            'piotroski_filter_persistence_incomplete',
            metadata['partial_reasons'],
        )
        self.assertEqual(
            metadata['piotroski_filter_followup']['failed_symbols'],
            ['005930'],
        )

    async def test_compound_refresh_is_partial_when_piotroski_raises(self):
        service, repository = self._build_global_followup_service()
        self.mock_piotroski_filter.side_effect = RuntimeError(
            'piotroski persistence unavailable'
        )

        with (
            patch(
                'app.dart.sync_service.dart_disclosure_sync_service.sync_global_share_issuance_evidence',
                new_callable=AsyncMock,
                return_value={
                    'run_id': 901,
                    'status': 'completed',
                    'scan_status': 'completed',
                    'coverage_ready_stock_codes': ['005930'],
                    'decision_ready_positive_stock_codes': [],
                    'retry_debt_stock_codes': [],
                },
            ),
            patch(
                'app.dart.fundamentals_capture_service.agent_feedback_retry_service.run_retry_cycles',
            ) as feedback_followup,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14),
                fs_div='CFS',
                run_feedback_followup=True,
            )

        feedback_followup.assert_not_called()
        self.assertEqual(result['status'], 'partial')
        self.assertIn(
            'piotroski_filter_followup_failed',
            result['partial_reasons'],
        )
        self.assertIsNone(result['piotroski_filter'])
        self.assertEqual(
            result['piotroski_filter_error'],
            'piotroski persistence unavailable',
        )
        metadata = repository.completed_refresh_runs[-1][1]['run_metadata']
        self.assertEqual(metadata['compound_status'], 'partial')
        self.assertEqual(
            metadata['piotroski_filter_followup_error'],
            'piotroski persistence unavailable',
        )
        self.assertEqual(
            metadata['feedback_followup']['reason'],
            'piotroski_filter_followup_incomplete',
        )


class InferFundamentalsRequestTests(unittest.TestCase):
    def test_infer_fundamentals_request_maps_annual_and_quarterly_periods(self):
        annual = infer_fundamentals_request(
            {'report_nm': '사업보고서 (2025.12)', 'filing_category': 'annual_report'},
            fs_div='CFS',
        )
        quarter = infer_fundamentals_request(
            {'report_nm': '분기보고서 (2025.09)', 'filing_category': 'quarterly_report'},
            fs_div='OFS',
            fiscal_year_end_month=12,
        )
        non_calendar_quarter = infer_fundamentals_request(
            {'report_nm': '분기보고서 (2025.12)', 'filing_category': 'quarterly_report'},
            fs_div='CFS',
            fiscal_year_end_month=3,
        )
        non_calendar_first_quarter = infer_fundamentals_request(
            {'report_nm': '분기보고서 (2025.06)', 'filing_category': 'quarterly_report'},
            fs_div='CFS',
            fiscal_year_end_month=3,
        )

        self.assertEqual(annual['report_code'], '11011')
        self.assertEqual(annual['business_year'], 2025)
        self.assertEqual(quarter['report_code'], '11014')
        self.assertEqual(quarter['statement_type'], 'separate')
        self.assertEqual(non_calendar_quarter['report_code'], '11014')
        self.assertEqual(non_calendar_first_quarter['report_code'], '11013')

    def test_infer_fundamentals_request_rejects_quarterly_requests_without_fiscal_calendar(self):
        with self.assertRaisesRegex(ValueError, 'requires a fiscal year-end month'):
            infer_fundamentals_request(
                {'report_nm': '분기보고서 (2025.06)', 'filing_category': 'quarterly_report'},
                fs_div='CFS',
            )

    def test_infer_fundamentals_request_uses_fiscal_year_end_for_direct_backfill_period_end(self):
        annual_backfill = infer_fundamentals_request(
            {'report_nm': 'direct_backfill_2025_11011', 'filing_category': 'direct_backfill'},
            fs_div='CFS',
            fiscal_year_end_month=3,
        )
        half_backfill = infer_fundamentals_request(
            {'report_nm': 'direct_backfill_2025_11012', 'filing_category': 'direct_backfill'},
            fs_div='CFS',
            fiscal_year_end_month=3,
        )

        self.assertEqual(annual_backfill['period_end_month'], 3)
        self.assertEqual(half_backfill['period_end_month'], 9)


class BuildRowPayloadsTests(unittest.TestCase):
    def test_build_row_payloads_disambiguates_same_account_rows_with_distinct_details(self):
        items = [
            {
                'statement_type': 'BS',
                'statement_name': '재무상태표',
                'account_id': 'ifrs-full_Assets',
                'account_name': '자산총계',
                'account_detail': '연결재무제표',
                'current_period_name': '당기',
                'prior_period_name': '전기',
                'prior_quarter_name': None,
                'pre_prior_period_name': None,
                'order': 1,
                'receipt_number': '20260407000003',
                'report_code': '11011',
                'business_year': '2025',
                'current_amount': 100,
                'current_cumulative_amount': None,
                'prior_amount': 90,
                'prior_quarter_amount': None,
                'prior_cumulative_amount': None,
                'pre_prior_amount': None,
                'currency': 'KRW',
                'raw': {'ord': '1'},
            },
            {
                'statement_type': 'BS',
                'statement_name': '재무상태표',
                'account_id': 'ifrs-full_Assets',
                'account_name': '자산총계',
                'account_detail': '주석 상세',
                'current_period_name': '당기',
                'prior_period_name': '전기',
                'prior_quarter_name': None,
                'pre_prior_period_name': None,
                'order': 1,
                'receipt_number': '20260407000003',
                'report_code': '11011',
                'business_year': '2025',
                'current_amount': 100,
                'current_cumulative_amount': None,
                'prior_amount': 90,
                'prior_quarter_amount': None,
                'prior_cumulative_amount': None,
                'pre_prior_amount': None,
                'currency': 'KRW',
                'raw': {'ord': '1'},
            },
            {
                'statement_type': 'BS',
                'statement_name': '재무상태표',
                'account_id': 'ifrs-full_Assets',
                'account_name': '자산총계',
                'account_detail': '주석 상세',
                'current_period_name': '당기',
                'prior_period_name': '전기',
                'prior_quarter_name': None,
                'pre_prior_period_name': None,
                'order': 1,
                'receipt_number': '20260407000003',
                'report_code': '11011',
                'business_year': '2025',
                'current_amount': 100,
                'current_cumulative_amount': None,
                'prior_amount': 90,
                'prior_quarter_amount': None,
                'prior_cumulative_amount': None,
                'pre_prior_amount': None,
                'currency': 'KRW',
                'raw': {'ord': '1'},
            },
        ]

        payloads = build_row_payloads(items)

        self.assertEqual(len(payloads), 3)
        self.assertEqual(len({payload['row_key'] for payload in payloads}), 3)
        self.assertNotEqual(payloads[0]['row_key'], payloads[1]['row_key'])
        self.assertTrue(payloads[2]['row_key'].endswith(':2'))


if __name__ == '__main__':
    unittest.main()


class FileNotFoundRecheckDailyPathTests(unittest.IsolatedAsyncioTestCase):
    async def test_daily_refresh_captures_a_due_014_event_outside_the_window(self):
        # Review case: the [014] recheck lived only in the windowed candidate
        # query, which the daily refresh never reaches for a resolved event.
        recheck_event = {
            'id': 77,
            'rcept_no': '20260301000077',
            'corp_code': '00000077',
            'corp_name': '재확인',
            'stock_code': '111111',
            'report_nm': '분기보고서 (2025.09)',
            'filing_category': 'quarterly_report',
            'fundamentals_capture_status': 'no_data',
            'receipt_date': '2026-03-01',
        }

        class RecheckRepository(FakeCaptureRepository):
            def list_capture_candidates(self, **kwargs):
                self.candidate_call_kwargs.append(kwargs)
                if recheck_event['id'] not in (kwargs.get('event_ids') or []):
                    return []
                receipt_date = date.fromisoformat(recheck_event['receipt_date'])
                if kwargs.get('receipt_date_from') and receipt_date < kwargs['receipt_date_from']:
                    return []
                if kwargs.get('receipt_date_to') and receipt_date > kwargs['receipt_date_to']:
                    return []
                return [recheck_event]

            def list_file_not_found_rechecks(self, *, stock_codes, limit=20):
                self.recheck_call = {'stock_codes': list(stock_codes), 'limit': limit}
                return [
                    recheck_event,
                    {
                        **recheck_event,
                        'id': 78,
                        'rcept_no': '20260415000078',
                        'receipt_date': '2026-04-15',
                    },
                ]

        repository = RecheckRepository()
        repository.symbol_states['111111'] = {
            'stock_code': '111111',
            'has_fundamentals': True,
            'latest_fundamentals_receipt_date': '2026-04-01',
            'latest_resolved_fundamentals_receipt_date': '2026-04-01',
        }
        service = DartFundamentalsCaptureService(
            client=FakeCaptureClient(),
            repository=repository,
            active_symbol_loader=lambda: [{'symbol': '111111'}],
        )

        async def fake_sync(**kwargs):
            return {
                'run_id': 1, 'status': 'completed', 'financial_report_events': 0,
                'corporations_processed': len(kwargs['corporations']), 'corporations_failed': 0,
                'corporation_errors': [],
            }

        with patch(
            'app.dart.sync_service.dart_disclosure_sync_service.sync_disclosures_for_corporations',
            side_effect=fake_sync,
        ), patch(
            'app.dart.fundamentals_capture_service.settings.dart_fundamentals_daily_initial_backfill_enabled',
            False,
        ):
            result = await service.run_daily_incremental_refresh(
                market_date=date(2026, 4, 14), capture_limit=10, fs_div='CFS', trigger='test_daily',
                run_piotroski_followup=False, run_feedback_followup=False,
            )

        self.assertEqual(repository.recheck_call, {'stock_codes': ['111111'], 'limit': 10})
        metadata = repository.completed_refresh_runs[-1][1]['run_metadata']
        self.assertEqual(int(metadata.get('events_detected') or repository.completed_refresh_runs[-1][1].get('events_detected') or 0), 1)
        self.assertEqual(result['capture']['events_captured'], 1)
        self.assertEqual(repository.successes, [77])
        self.assertEqual(repository.snapshots[0]['snapshot_payload']['rcept_no'], recheck_event['rcept_no'])
        capture_queries = [call for call in repository.candidate_call_kwargs if call.get('event_ids')]
        self.assertEqual(len(capture_queries), 1)
        self.assertEqual(capture_queries[0]['event_ids'], [77])
        self.assertEqual(capture_queries[0]['receipt_date_to'], date(2026, 4, 14))


def test_bounded_rotation_visits_every_candidate_on_weekday_runs():
    # Review case: with a calendar-day rotation and weekday-only runs, seven
    # windows meant two of them were never reached.
    from datetime import date, timedelta

    from app.dart.fundamentals_capture_service import _bounded_missing_probe_codes

    candidates = [f'{i:06d}' for i in range(70)]
    seen = set()
    day = date(2026, 11, 2)  # Monday
    runs = 0
    while runs < 7:
        if day.weekday() < 5:
            seen.update(_bounded_missing_probe_codes(candidates, probe_limit=10, market_date=day))
            runs += 1
        day += timedelta(days=1)
    assert seen == set(candidates)
