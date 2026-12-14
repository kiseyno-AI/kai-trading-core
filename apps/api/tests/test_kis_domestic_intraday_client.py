import unittest
from datetime import UTC, datetime
from unittest.mock import AsyncMock, patch

import httpx

from app.brokers.kis.client import KISClient
from app.core.settings import settings


class KISDomesticIntradayClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_minute_prices_use_official_request_and_existing_shared_gate(self) -> None:
        payload = {
            'rt_cd': '0',
            'output1': {'stck_prdy_clpr': '551000'},
            'output2': [{
                'stck_bsop_date': '20261214',
                'stck_cntg_hour': '135600',
                'stck_prpr': '566000',
            }],
        }
        sent = []
        events = []
        real_http_client = httpx.AsyncClient

        def transport(request):
            events.append('send')
            sent.append(request)
            return httpx.Response(200, json=payload)

        def http_client(*args, **kwargs):
            return real_http_client(*args, transport=httpx.MockTransport(transport), **kwargs)

        fixed_now = datetime(2026, 12, 14, 4, 56, 1, tzinfo=UTC)

        class FixedDateTime(datetime):
            @classmethod
            def now(cls, tz=None):
                return fixed_now.astimezone(tz)

        with patch.dict(settings.__dict__, {
            'kis_app_key': 'test-app-key',
            'kis_app_secret': 'test-app-secret',
            'kis_base_url': 'https://real-kis.example',
        }):
            client = KISClient(use_mock=False)
            with (
                patch('app.brokers.kis.client.datetime', FixedDateTime),
                patch.object(client, 'issue_access_token', AsyncMock(
                    return_value={'access_token': 'test-token'},
                )) as token,
                patch.object(client, '_wait_for_request_slot', AsyncMock(
                    side_effect=lambda: events.append('local_gate'),
                )),
                patch.object(client, '_wait_for_shared_request_slot', AsyncMock(
                    side_effect=lambda: events.append('shared_gate'),
                )),
                patch('app.brokers.kis.client.httpx.AsyncClient', side_effect=http_client),
            ):
                result = await client.fetch_domestic_intraday_prices('005930')

        self.assertEqual(result, payload)
        token.assert_awaited_once_with()
        self.assertEqual(events, ['local_gate', 'shared_gate', 'send'])
        self.assertEqual(len(sent), 1)
        request = sent[0]
        self.assertEqual(request.method, 'GET')
        self.assertEqual(request.url.host, 'real-kis.example')
        self.assertEqual(
            request.url.path,
            '/uapi/domestic-stock/v1/quotations/inquire-time-itemchartprice',
        )
        self.assertEqual(request.headers['tr_id'], 'FHKST03010200')
        self.assertEqual(request.headers['authorization'], 'Bearer test-token')
        self.assertEqual(request.headers['appkey'], 'test-app-key')
        self.assertEqual(dict(request.url.params), {
            'FID_COND_MRKT_DIV_CODE': 'J',
            'FID_INPUT_ISCD': '005930',
            'FID_INPUT_HOUR_1': '135601',
            'FID_PW_DATA_INCU_YN': 'N',
            'FID_ETC_CLS_CODE': '',
        })
