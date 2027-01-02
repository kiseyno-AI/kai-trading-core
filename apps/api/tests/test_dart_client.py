import os
import unittest
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, patch

import httpx

from app.core.settings import settings
from app.integrations.dart.client import DartAPIError, DartClient, DartLookupError


class FakeResponse:
    def __init__(self, payload, *, content=b'', headers=None):
        self._payload = payload
        self.status_code = 200
        self.text = ''
        self.content = content
        self.headers = headers or {}

    def json(self):
        return self._payload


class TestableDartClient(DartClient):
    __test__ = False

    def __init__(self, payload, *, content=b'', headers=None):
        super().__init__()
        self.payload = payload
        self.content = content
        self.headers = headers or {}

    async def _request(self, path, params):
        return FakeResponse(self.payload, content=self.content, headers=self.headers)


class FakeHTTPErrorResponse:
    def __init__(self, status_code=400, text=''):
        self.status_code = status_code
        self.text = text


class FakeAsyncClient:
    def __init__(self, *args, **kwargs):
        pass

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False


class DartClientTests(unittest.IsolatedAsyncioTestCase):
    _CORP_CODE_XML = (
        b'<?xml version="1.0" encoding="UTF-8"?>'
        b'<result><list><corp_code>00126380</corp_code><corp_name>Samsung Electronics</corp_name>'
        b'<stock_code>005930</stock_code><modify_date>20260408</modify_date></list></result>'
    )

    def setUp(self):
        self._cache_setting_patch = patch.object(settings, 'dart_corp_code_cache_file', '')
        self._cache_setting_patch.start()
        self.addCleanup(self._cache_setting_patch.stop)

    async def test_fetch_single_company_financial_statements_returns_empty_list_for_no_data_status(self):
        client = TestableDartClient({'status': '013', 'message': 'No data'})

        result = await client.fetch_single_company_financial_statements(
            corp_code='00126380',
            bsns_year='2025',
            reprt_code='11011',
            fs_div='CFS',
        )

        self.assertEqual(result['status'], '013')
        self.assertEqual(result['list'], [])

    async def test_fetch_filings_returns_empty_list_for_no_data_status(self):
        client = TestableDartClient({'status': '013', 'message': 'No data'})

        result = await client.fetch_filings(
            corp_code='00126380',
            bgn_de='20260101',
            end_de='20260131',
        )

        self.assertEqual(result['status'], '013')
        self.assertEqual(result['total_count'], '0')
        self.assertEqual(result['list'], [])
        self.assertEqual(result['page_no'], '1')

    async def test_fetch_financial_statements_returns_empty_list_for_no_data_status(self):
        client = TestableDartClient({'status': '013', 'message': 'No data'})

        result = await client.fetch_financial_statements(
            corp_code='00126380',
            bsns_year='2025',
            reprt_code='11011',
        )

        self.assertEqual(result['status'], '013')
        self.assertEqual(result['list'], [])

    async def test_fetch_company_overview_still_raises_for_non_success_status(self):
        client = TestableDartClient({'status': '014', 'message': 'File does not exist'})

        with self.assertRaises(DartAPIError):
            await client.fetch_company_overview('00126380')

    async def test_fetch_disclosure_list_uses_requested_page_number_for_no_data_status(self):
        client = TestableDartClient({'status': '013', 'message': 'No data'})

        result = await client.fetch_disclosure_list(
            bgn_de='20260101',
            end_de='20260131',
            page_no=3,
            page_count=100,
        )

        self.assertEqual(result['status'], '013')
        self.assertEqual(result['page_no'], '3')
        self.assertEqual(result['list'], [])

    async def test_download_document_returns_binary_payload_with_header_filename(self):
        client = TestableDartClient(
            {'status': '000'},
            content=b'PK\x03\x04document',
            headers={
                'content-type': 'application/zip',
                'content-disposition': 'attachment; filename="original.zip"',
            },
        )

        result = await client.download_document(rcept_no='20260407000001')

        self.assertEqual(result['filename'], 'original.zip')
        self.assertEqual(result['content_type'], 'application/zip')
        self.assertEqual(result['size_bytes'], len(b'PK\x03\x04document'))

    async def test_download_xbrl_uses_default_filename_when_header_missing(self):
        client = TestableDartClient(
            {'status': '000'},
            content=b'PK\x03\x04xbrl',
            headers={'content-type': 'application/octet-stream'},
        )

        result = await client.download_xbrl(
            rcept_no='20260407000001',
            reprt_code='11011',
        )

        self.assertEqual(result['filename'], 'dart-xbrl-20260407000001-11011.zip')
        self.assertEqual(result['size_bytes'], len(b'PK\x03\x04xbrl'))

    async def test_download_document_raises_for_json_error_envelope(self):
        client = TestableDartClient(
            {'status': '014', 'message': 'File does not exist'},
            content=b'{"status":"014","message":"File does not exist"}',
            headers={'content-type': 'application/json'},
        )

        with self.assertRaisesRegex(DartAPIError, '014'):
            await client.download_document(rcept_no='20260407000001')

    async def test_download_xbrl_raises_for_xml_error_envelope(self):
        client = TestableDartClient(
            {'status': '014', 'message': 'File does not exist'},
            content=b'<result><status>014</status><message>File does not exist</message></result>',
            headers={'content-type': 'application/xml'},
        )

        with self.assertRaisesRegex(DartAPIError, '014'):
            await client.download_xbrl(rcept_no='20260407000001', reprt_code='11011')

    async def test_lookup_corp_code_raises_upstream_xml_error_for_corp_archive(self):
        client = TestableDartClient(
            {'status': '020', 'message': 'Rate limit'},
            content=b'<?xml version="1.0" encoding="UTF-8"?><result><status>020</status><message>Rate limit</message></result>',
            headers={'content-type': 'application/xml'},
        )

        with self.assertRaisesRegex(DartAPIError, '020'):
            await client.lookup_corp_code(stock_code='005930')

    async def test_lookup_corp_code_accepts_direct_xml_without_zip_wrapper(self):
        client = TestableDartClient(
            {'status': '000'},
            content=self._CORP_CODE_XML,
            headers={'content-type': 'application/xml'},
        )

        corp = await client.lookup_corp_code(stock_code='005930')

        self.assertEqual(corp['corp_code'], '00126380')
        self.assertEqual(corp['corp_name'], 'Samsung Electronics')

    async def test_successful_corp_code_fetch_persists_last_known_good_payload(self):
        with TemporaryDirectory() as directory:
            cache_file = Path(directory) / 'dart' / 'corp-codes.xml'
            client = TestableDartClient(
                {'status': '000'},
                content=self._CORP_CODE_XML,
                headers={'content-type': 'application/xml'},
            )

            with patch.object(settings, 'dart_corp_code_cache_file', str(cache_file)):
                corp = await client.lookup_corp_code(stock_code='005930')

            self.assertEqual(corp['corp_code'], '00126380')
            self.assertEqual(cache_file.read_bytes(), self._CORP_CODE_XML)
            self.assertEqual(cache_file.stat().st_mode & 0o777, 0o600)

    async def test_fresh_persisted_corp_codes_skip_upstream_and_are_authoritative(self):
        with TemporaryDirectory() as directory:
            cache_file = Path(directory) / 'corp-codes.xml'
            cache_file.write_bytes(self._CORP_CODE_XML)
            client = TestableDartClient(
                {'status': '800', 'message': 'must not be called'},
            )
            response = FakeResponse(
                {'status': '800'},
                content=(
                    b'<result><status>800</status>'
                    b'<message>must not be called</message></result>'
                ),
                headers={'content-type': 'application/xml'},
            )

            with (
                patch.object(
                    settings,
                    'dart_corp_code_cache_file',
                    str(cache_file),
                ),
                patch.object(
                    client,
                    '_request',
                    new=AsyncMock(return_value=response),
                ) as request,
            ):
                corp = await client.lookup_corp_code(stock_code='005930')

            self.assertEqual(corp['corp_code'], '00126380')
            request.assert_not_awaited()
            authority = client.corp_code_mapping_authority()
            self.assertEqual(authority['source'], 'persistent_cache')
            self.assertTrue(authority['authoritative'])
            self.assertIsNotNone(authority['source_fetched_at'])
            self.assertIsNotNone(authority['cache_age_seconds'])

    async def test_fresh_persisted_corp_codes_expire_from_their_source_mtime(self):
        with TemporaryDirectory() as directory:
            cache_file = Path(directory) / 'corp-codes.xml'
            cache_file.write_bytes(self._CORP_CODE_XML)
            initial_now = datetime.now(timezone.utc)
            source_fetched_at = initial_now - timedelta(seconds=59)
            os.utime(
                cache_file,
                (source_fetched_at.timestamp(), source_fetched_at.timestamp()),
            )
            client = TestableDartClient({'status': '000'})
            response = FakeResponse(
                {'status': '000'},
                content=self._CORP_CODE_XML,
                headers={'content-type': 'application/xml'},
            )

            with (
                patch.object(
                    settings,
                    'dart_corp_code_cache_file',
                    str(cache_file),
                ),
                patch.object(settings, 'dart_corp_code_cache_ttl_seconds', 60),
                patch(
                    'app.integrations.dart.client.datetime',
                    wraps=datetime,
                ) as clock,
                patch.object(
                    client,
                    '_request',
                    new=AsyncMock(return_value=response),
                ) as request,
            ):
                clock.now.return_value = initial_now
                first = await client.lookup_corp_code(stock_code='005930')
                request.assert_not_awaited()

                clock.now.return_value = initial_now + timedelta(seconds=2)
                second = await client.lookup_corp_code(stock_code='005930')

            self.assertEqual(first['corp_code'], '00126380')
            self.assertEqual(second['corp_code'], '00126380')
            request.assert_awaited_once_with('/corpCode.xml', {})
            authority = client.corp_code_mapping_authority()
            self.assertEqual(authority['source'], 'upstream')
            self.assertTrue(authority['authoritative'])

    def test_authoritative_memory_cache_uses_source_ttl_boundary(self):
        now = datetime.now(timezone.utc)
        ttl = timedelta(seconds=60)
        client = TestableDartClient({'status': '000'})
        client._corp_codes = [{'corp_code': '00126380'}]
        client._corp_codes_loaded_at = now
        client._corp_codes_source_fetched_at = now - ttl
        client._corp_codes_authoritative = True

        self.assertTrue(
            client._corp_code_memory_cache_is_fresh(now=now, ttl=ttl)
        )
        self.assertFalse(
            client._corp_code_memory_cache_is_fresh(
                now=now + timedelta(microseconds=1),
                ttl=ttl,
            )
        )

    def test_persisted_cache_snapshot_keeps_mtime_and_bytes_from_same_open_file(self):
        replacement_xml = (
            b'<?xml version="1.0" encoding="UTF-8"?>'
            b'<result><list><corp_code>00999999</corp_code>'
            b'<corp_name>Replacement Corp</corp_name>'
            b'<stock_code>000660</stock_code>'
            b'<modify_date>20260408</modify_date></list></result>'
        )
        with TemporaryDirectory() as directory:
            cache_file = Path(directory) / 'corp-codes.xml'
            replacement_file = Path(directory) / 'replacement.xml'
            cache_file.write_bytes(self._CORP_CODE_XML)
            replacement_file.write_bytes(replacement_xml)
            now = datetime.now(timezone.utc)
            original_mtime = now - timedelta(seconds=10)
            replacement_mtime = now - timedelta(days=2)
            os.utime(
                cache_file,
                (original_mtime.timestamp(), original_mtime.timestamp()),
            )
            os.utime(
                replacement_file,
                (replacement_mtime.timestamp(), replacement_mtime.timestamp()),
            )
            real_fstat = os.fstat

            def replace_path_then_fstat(file_descriptor):
                os.replace(replacement_file, cache_file)
                return real_fstat(file_descriptor)

            client = TestableDartClient({'status': '000'})
            with (
                patch.object(
                    settings,
                    'dart_corp_code_cache_file',
                    str(cache_file),
                ),
                patch(
                    'app.integrations.dart.client.os.fstat',
                    side_effect=replace_path_then_fstat,
                ),
            ):
                snapshot = client._load_persisted_corp_code_snapshot(
                    fresh_as_of=now,
                    ttl=timedelta(minutes=1),
                )

            self.assertIsNotNone(snapshot)
            assert snapshot is not None
            corp_codes, source_fetched_at = snapshot
            self.assertEqual(corp_codes[0]['stock_code'], '005930')
            self.assertAlmostEqual(
                source_fetched_at.timestamp(),
                original_mtime.timestamp(),
                places=5,
            )
            self.assertEqual(cache_file.read_bytes(), replacement_xml)

    def test_persisted_cache_snapshot_opens_path_nonblocking(self):
        with TemporaryDirectory() as directory:
            cache_file = Path(directory) / 'corp-codes.xml'
            cache_file.write_bytes(self._CORP_CODE_XML)
            observed_flags = []
            real_open = os.open

            def record_open_flags(path, flags):
                observed_flags.append(flags)
                return real_open(path, flags)

            client = TestableDartClient({'status': '000'})
            with (
                patch.object(
                    settings,
                    'dart_corp_code_cache_file',
                    str(cache_file),
                ),
                patch(
                    'app.integrations.dart.client.os.open',
                    side_effect=record_open_flags,
                ),
            ):
                snapshot = client._load_persisted_corp_code_snapshot()

            self.assertIsNotNone(snapshot)
            self.assertTrue(observed_flags[0] & os.O_NONBLOCK)

    @unittest.skipUnless(
        hasattr(os, 'mkfifo') and hasattr(os, 'O_NONBLOCK'),
        'FIFO cache safety requires POSIX nonblocking file support',
    )
    def test_persisted_cache_snapshot_rejects_fifo_without_blocking(self):
        with TemporaryDirectory() as directory:
            cache_file = Path(directory) / 'corp-codes.xml'
            os.mkfifo(cache_file)
            client = TestableDartClient({'status': '000'})

            with patch.object(
                settings,
                'dart_corp_code_cache_file',
                str(cache_file),
            ):
                snapshot = client._load_persisted_corp_code_snapshot()

            self.assertIsNone(snapshot)

    async def test_stale_persisted_corp_codes_refresh_from_upstream(self):
        with TemporaryDirectory() as directory:
            cache_file = Path(directory) / 'corp-codes.xml'
            cache_file.write_bytes(self._CORP_CODE_XML)
            stale_at = datetime.now(timezone.utc) - timedelta(
                seconds=settings.dart_corp_code_cache_ttl_seconds + 60
            )
            os.utime(
                cache_file,
                (stale_at.timestamp(), stale_at.timestamp()),
            )
            client = TestableDartClient({'status': '000'})
            response = FakeResponse(
                {'status': '000'},
                content=self._CORP_CODE_XML,
                headers={'content-type': 'application/xml'},
            )

            with (
                patch.object(
                    settings,
                    'dart_corp_code_cache_file',
                    str(cache_file),
                ),
                patch.object(
                    client,
                    '_request',
                    new=AsyncMock(return_value=response),
                ) as request,
            ):
                corp = await client.lookup_corp_code(stock_code='005930')

            self.assertEqual(corp['corp_code'], '00126380')
            request.assert_awaited_once_with('/corpCode.xml', {})
            authority = client.corp_code_mapping_authority()
            self.assertEqual(authority['source'], 'upstream')
            self.assertTrue(authority['authoritative'])

    async def test_invalid_persisted_corp_codes_refresh_from_upstream(self):
        with TemporaryDirectory() as directory:
            cache_file = Path(directory) / 'corp-codes.xml'
            cache_file.write_bytes(b'not-a-valid-corp-code-payload')
            client = TestableDartClient({'status': '000'})
            response = FakeResponse(
                {'status': '000'},
                content=self._CORP_CODE_XML,
                headers={'content-type': 'application/xml'},
            )

            with (
                patch.object(
                    settings,
                    'dart_corp_code_cache_file',
                    str(cache_file),
                ),
                patch.object(
                    client,
                    '_request',
                    new=AsyncMock(return_value=response),
                ) as request,
            ):
                corp = await client.lookup_corp_code(stock_code='005930')

            self.assertEqual(corp['corp_code'], '00126380')
            request.assert_awaited_once_with('/corpCode.xml', {})
            authority = client.corp_code_mapping_authority()
            self.assertEqual(authority['source'], 'upstream')
            self.assertTrue(authority['authoritative'])

    async def test_corp_code_fetch_uses_persisted_payload_when_upstream_is_unavailable(self):
        with TemporaryDirectory() as directory:
            cache_file = Path(directory) / 'corp-codes.xml'
            cache_file.write_bytes(self._CORP_CODE_XML)
            client = TestableDartClient(
                {'status': '800', 'message': 'Maintenance'},
                content=b'<result><status>800</status><message>Maintenance</message></result>',
                headers={'content-type': 'application/xml'},
            )

            with patch.object(settings, 'dart_corp_code_cache_file', str(cache_file)):
                corp = await client.lookup_corp_code(stock_code='005930')

            self.assertEqual(corp['corp_code'], '00126380')

    async def test_fresh_persisted_corp_list_can_prove_missing_mapping(self):
        with TemporaryDirectory() as directory:
            cache_file = Path(directory) / 'corp-codes.xml'
            cache_file.write_bytes(self._CORP_CODE_XML)
            client = TestableDartClient(
                {'status': '800', 'message': 'Maintenance'},
                content=(
                    b'<result><status>800</status>'
                    b'<message>Maintenance</message></result>'
                ),
                headers={'content-type': 'application/xml'},
            )

            with patch.object(
                settings,
                'dart_corp_code_cache_file',
                str(cache_file),
            ):
                result = await client.lookup_corp_codes_for_stocks(
                    stock_codes=['005930', '999999'],
                )

            self.assertEqual(
                [item['stock_code'] for item in result['resolved']],
                ['005930'],
            )
            self.assertEqual(result['unsupported_stock_codes'], ['999999'])
            self.assertEqual(result['conflicting_mappings'], [])
            self.assertTrue(result['mapping_authority']['authoritative'])
            self.assertEqual(
                result['mapping_authority']['source'],
                'persistent_cache',
            )

    async def test_previous_session_miss_waits_for_normal_ttl_refresh(self):
        market_date = date(2026, 12, 15)
        fetched = datetime(2026, 12, 14, 14, 59, 59, tzinfo=UTC)
        updated = self._CORP_CODE_XML.replace(
            b'</result>',
            b'<list><corp_code>02040710</corp_code><corp_name>IPO</corp_name>'
            b'<stock_code>0227D0</stock_code><modify_date>20261215</modify_date></list></result>',
        )
        client = TestableDartClient({'status': '000'}, content=updated)
        client._krx_stock_name_loader = lambda codes: {code: 'IPO' for code in codes if code == '0227D0'}
        with TemporaryDirectory() as directory:
            cache = Path(directory) / 'corp-codes.xml'
            cache.write_bytes(self._CORP_CODE_XML)
            os.utime(cache, (fetched.timestamp(), fetched.timestamp()))
            with (
                patch.object(settings, 'dart_corp_code_cache_file', str(cache)),
                patch.object(settings, 'dart_corp_code_cache_ttl_seconds', 86400),
                patch('app.integrations.dart.client.datetime', wraps=datetime) as clock,
                patch.object(client, '_request', wraps=client._request) as request,
            ):
                clock.now.return_value = fetched + timedelta(seconds=1)  # Midnight in Seoul.
                initial = await client.lookup_corp_codes_for_stocks(
                    stock_codes=['005930', '0227D0'], market_date=market_date,
                )
                self.assertEqual([item['stock_code'] for item in initial['resolved']], ['005930'])
                self.assertEqual(initial['unsupported_stock_codes'], [])
                self.assertEqual(initial['conflicting_mappings'], [{
                    'stock_code': '0227D0', 'corp_codes': [], 'reason': 'corp_list_predates_market_date',
                }])
                with self.assertRaisesRegex(DartLookupError, 'Unverified mapping'):
                    await client.lookup_corp_code(stock_code='0227D0', market_date=market_date)
                prior = await client.lookup_corp_codes_for_stocks(
                    stock_codes=['0227D0'], market_date=date(2026, 12, 14),
                )
                self.assertEqual(prior['unsupported_stock_codes'], ['0227D0'])
                request.assert_not_awaited()

                clock.now.return_value = fetched + timedelta(seconds=86217)
                pending = await client.lookup_corp_codes_for_stocks(
                    stock_codes=['0227D0'], market_date=market_date,
                )
                self.assertEqual(pending['unsupported_stock_codes'], [])
                request.assert_not_awaited()
                clock.now.return_value = fetched + timedelta(seconds=86400, microseconds=1)
                refreshed = await client.lookup_corp_codes_for_stocks(
                    stock_codes=['0227D0', '999999'], market_date=market_date,
                )
                request.assert_awaited_once_with('/corpCode.xml', {})
                self.assertEqual(refreshed['resolved'][0]['corp_code'], '02040710')
                self.assertEqual(refreshed['unsupported_stock_codes'], ['999999'])
                self.assertEqual(refreshed['conflicting_mappings'], [])

    async def test_resolves_missing_master_codes_only_when_company_overview_confirms_them(self):
        names = {
            '0162D0': '동원파츠',
            '123456': 'Another IPO',
            '123457': 'Conflicting IPO',
            '123458': 'Ambiguous IPO',
            '123459': 'Unavailable IPO',
            '123460': 'Unknown issuer',
            '123461': 'Former Listing',
        }
        corp_rows = [
            {'stock_code': '005930', 'corp_code': '00126380', 'corp_name': 'Samsung'},
            {'stock_code': '654321', 'corp_code': '00000006', 'corp_name': 'Current Listing'},
            *[
                {'stock_code': '', 'corp_code': corp, 'corp_name': name}
                for corp, name in (
                    ('00784184', '동원파츠'),
                    ('00000001', 'Another IPO'),
                    ('00000002', 'Conflicting IPO'),
                    ('00000003', 'Ambiguous IPO'),
                    ('00000004', 'Ambiguous IPO'),
                    ('00000005', 'Unavailable IPO'),
                    ('00000006', 'Former Listing'),
                )
            ],
        ]
        client = DartClient(krx_stock_name_loader=lambda codes: {
            code: names[code] for code in codes if code in names
        })
        client._corp_codes_authoritative = True
        overview = AsyncMock(side_effect=[
            {'status': '000', 'stock_code': '0162D0'},
            {'status': '000', 'stock_code': '123456'},
            {'status': '000', 'stock_code': '654321'},
            DartAPIError('temporarily unavailable'),
            {'status': '000', 'stock_code': '0162D0'},
        ])
        with (
            patch.object(client, '_load_corp_codes', return_value=corp_rows),
            patch.object(client, 'fetch_company_overview', overview),
        ):
            batch = await client.lookup_corp_codes_for_stocks(
                stock_codes=['005930', *names],
            )
            client._corp_codes_source_fetched_at = datetime(2026, 12, 14, tzinfo=UTC)
            single = await client.lookup_corp_code(stock_code='0162D0', market_date=date(2026, 12, 15))
            client._corp_codes_authoritative = False
            stale = await client.lookup_corp_codes_for_stocks(stock_codes=['0162D0'])

        self.assertEqual(
            [(row['stock_code'], row['corp_code']) for row in batch['resolved']],
            [('005930', '00126380'), ('0162D0', '00784184'), ('123456', '00000001')],
        )
        self.assertEqual(batch['unsupported_stock_codes'], ['123460'])
        self.assertEqual(
            {row['stock_code']: row['reason'] for row in batch['conflicting_mappings']},
            {
                '123457': 'company_overview_stock_code_unconfirmed',
                '123458': 'ambiguous_company_name',
                '123459': 'company_overview_lookup_failed',
                '123461': 'ambiguous_company_name',
            },
        )
        self.assertEqual((single['stock_code'], single['corp_code']), ('0162D0', '00784184'))
        self.assertEqual(stale['resolved'], [])
        self.assertEqual(stale['unsupported_stock_codes'], [])
        self.assertEqual(
            [call.args[0] for call in overview.await_args_list],
            ['00784184', '00000001', '00000002', '00000005', '00784184'],
        )

    async def test_previous_day_fallback_after_fetch_error_cannot_confirm_absence(self):
        client = DartClient()
        cache = [{'stock_code': '005930', 'corp_code': '00126380', 'corp_name': 'Samsung'}]
        fetched = datetime(2026, 12, 14, 14, 59, 59, tzinfo=UTC)
        with (
            patch('app.integrations.dart.client.datetime', wraps=datetime) as clock,
            patch.object(settings, 'dart_corp_code_cache_ttl_seconds', 86400),
            patch.object(client, '_load_persisted_corp_code_snapshot', side_effect=[None, (cache, fetched)]),
            patch.object(client, '_request', side_effect=DartAPIError('maintenance')) as request,
        ):
            clock.now.return_value = fetched + timedelta(seconds=1)
            result = await client.lookup_corp_codes_for_stocks(
                stock_codes=['005930', '0227D0'], market_date=date(2026, 12, 15),
            )
        request.assert_awaited_once_with('/corpCode.xml', {})
        self.assertEqual(result['mapping_authority']['source'], 'persistent_fallback')
        self.assertEqual([item['stock_code'] for item in result['resolved']], ['005930'])
        self.assertEqual(result['unsupported_stock_codes'], [])
        self.assertEqual([item['stock_code'] for item in result['conflicting_mappings']], ['0227D0'])

    async def test_stale_persisted_corp_list_keeps_all_mappings_retryable(self):
        with TemporaryDirectory() as directory:
            cache_file = Path(directory) / 'corp-codes.xml'
            cache_file.write_bytes(self._CORP_CODE_XML)
            stale_at = datetime.now(timezone.utc) - timedelta(
                seconds=settings.dart_corp_code_cache_ttl_seconds + 60
            )
            os.utime(
                cache_file,
                (stale_at.timestamp(), stale_at.timestamp()),
            )
            client = TestableDartClient(
                {'status': '800', 'message': 'Maintenance'},
                content=(
                    b'<result><status>800</status>'
                    b'<message>Maintenance</message></result>'
                ),
                headers={'content-type': 'application/xml'},
            )

            with patch.object(
                settings,
                'dart_corp_code_cache_file',
                str(cache_file),
            ):
                result = await client.lookup_corp_codes_for_stocks(
                    stock_codes=['005930', '999999'],
                )

            self.assertEqual(result['resolved'], [])
            self.assertEqual(result['unsupported_stock_codes'], [])
            self.assertEqual(
                result['conflicting_mappings'],
                [
                    {
                        'stock_code': '005930',
                        'corp_codes': ['00126380'],
                        'reason': (
                            'stock_mapping_resolved_from_non_authoritative_corp_list'
                        ),
                    },
                    {
                        'stock_code': '999999',
                        'corp_codes': [],
                        'reason': (
                            'stock_mapping_absent_from_non_authoritative_corp_list'
                        ),
                    }
                ],
            )
            self.assertFalse(result['mapping_authority']['authoritative'])

    async def test_invalid_persisted_corp_code_payload_does_not_mask_upstream_error(self):
        with TemporaryDirectory() as directory:
            cache_file = Path(directory) / 'corp-codes.xml'
            cache_file.write_bytes(b'not-a-valid-corp-code-payload')
            client = TestableDartClient(
                {'status': '800', 'message': 'Maintenance'},
                content=b'<result><status>800</status><message>Maintenance</message></result>',
                headers={'content-type': 'application/xml'},
            )

            with patch.object(settings, 'dart_corp_code_cache_file', str(cache_file)):
                with self.assertRaisesRegex(DartAPIError, '800'):
                    await client.lookup_corp_code(stock_code='005930')

    async def test_lookup_corp_code_invalid_payload_reports_diagnostics(self):
        client = TestableDartClient(
            {'status': '000'},
            content=b'not-a-zip-payload',
            headers={'content-type': 'text/plain'},
        )

        with self.assertRaisesRegex(DartAPIError, 'content_type=text/plain'):
            await client.lookup_corp_code(stock_code='005930')

    async def test_request_http_error_logging_omits_raw_response_body(self):
        client = DartClient()
        client.api_key = 'test-secret-key'
        client.base_url = 'https://dart.example.test'
        response = FakeHTTPErrorResponse(
            status_code=400,
            text='echoed crtfc_key=test-secret-key',
        )

        with (
            patch('app.integrations.dart.client.httpx.AsyncClient', FakeAsyncClient),
            patch(
                'app.integrations.dart.client.request_read_with_retry_and_audit',
                return_value=response,
            ),
            patch('app.integrations.dart.client.log_fetch_event') as log_fetch_event,
        ):
            with self.assertRaises(DartAPIError):
                await client._request('/company.json', {'corp_code': '00126380'})

        self.assertEqual(log_fetch_event.call_args.kwargs['operation'], 'request_http')
        self.assertEqual(log_fetch_event.call_args.kwargs['status'], 'failed')
        self.assertNotIn('test-secret-key', log_fetch_event.call_args.kwargs['error_message'])
        self.assertIn('body omitted', log_fetch_event.call_args.kwargs['error_message'])

    async def test_request_retries_transient_transport_failure(self):
        attempts = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise httpx.ReadTimeout('', request=request)
            return httpx.Response(200, json={'status': '000'}, request=request)

        client = DartClient(transport=httpx.MockTransport(handler))
        client.api_key = 'test-secret-key'
        client.base_url = 'https://dart.example.test'

        with patch(
            'app.core.audit_logging.asyncio.sleep',
            new_callable=AsyncMock,
        ):
            response = await client._request(
                '/company.json',
                {'corp_code': '00126380'},
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(attempts, 2)

    async def test_request_retries_transient_http_status(self):
        attempts = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                return httpx.Response(503, request=request)
            return httpx.Response(200, json={'status': '000'}, request=request)

        client = DartClient(transport=httpx.MockTransport(handler))
        client.api_key = 'test-secret-key'
        client.base_url = 'https://dart.example.test'

        with patch(
            'app.core.audit_logging.asyncio.sleep',
            new_callable=AsyncMock,
        ):
            response = await client._request(
                '/company.json',
                {'corp_code': '00126380'},
            )

        self.assertEqual(response.status_code, 200)
        self.assertEqual(attempts, 2)

    async def test_request_stops_after_one_same_call_retry(self):
        attempts = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            raise httpx.ReadTimeout('', request=request)

        client = DartClient(transport=httpx.MockTransport(handler))
        client.api_key = 'test-secret-key'
        client.base_url = 'https://dart.example.test'

        with (
            patch(
                'app.core.audit_logging.asyncio.sleep',
                new_callable=AsyncMock,
            ),
            self.assertRaises(httpx.ReadTimeout),
        ):
            await client._request('/company.json', {'corp_code': '00126380'})

        self.assertEqual(attempts, 2)

    async def test_request_does_not_retry_nontransient_client_error(self):
        attempts = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal attempts
            attempts += 1
            return httpx.Response(400, text='bad request', request=request)

        client = DartClient(transport=httpx.MockTransport(handler))
        client.api_key = 'test-secret-key'
        client.base_url = 'https://dart.example.test'

        with self.assertRaisesRegex(DartAPIError, r'\[400\]'):
            await client._request('/company.json', {'corp_code': '00126380'})

        self.assertEqual(attempts, 1)


if __name__ == '__main__':
    unittest.main()
