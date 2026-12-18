from __future__ import annotations

import asyncio
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx

from app.brokers.kis import client as kis_client_module
from app.brokers.kis.client import KISClient
from app.core.settings import settings


@contextmanager
def paced_client(*, ledger_interval=1.0, global_interval=0.0, sleeper=None, setup_delays=()):
    client = KISClient(use_mock=True)
    clock = SimpleNamespace(now=100.0)
    requests = []
    sleeps = []
    real_client = httpx.AsyncClient
    setup_delays = iter(setup_delays)

    async def sleep(seconds):
        sleeps.append(seconds)
        clock.now += seconds

    def transport(request):
        requests.append((clock.now, request.method, request.url.path))
        return httpx.Response(200, json={'rt_cd': '0', 'output1': [], 'output2': {}, 'output': {'ODNO': '0000000001'} if request.method == 'POST' else {}})

    def http_client(*args, **kwargs):
        clock.now += next(setup_delays, 0)
        return real_client(*args, transport=httpx.MockTransport(transport), **kwargs)

    with (
        patch.dict(settings.__dict__, {
            'kis_app_key': 'test-key', 'kis_app_secret': 'test-secret',
            'kis_min_request_interval_seconds': global_interval,
            'kis_ledger_read_min_interval_seconds': ledger_interval,
        }),
        patch.object(client, 'issue_access_token', AsyncMock(return_value={'access_token': 'test-token'})),
        patch.object(client, '_issue_hashkey', AsyncMock(return_value='test-hash')),
        patch.object(kis_client_module.httpx, 'AsyncClient', side_effect=http_client),
        patch.object(kis_client_module.time, 'monotonic', lambda: clock.now),
        patch.object(kis_client_module.asyncio, 'sleep', sleeper or sleep),
    ):
        yield client, clock, requests, sleeps


def test_account_gets_are_spaced_across_balance_assets_and_buying_power():
    async def run():
        with paced_client() as (client, _, requests, sleeps):
            await client.fetch_domestic_account_balance(account_number='12345678', account_product_code='01')
            await client.fetch_domestic_account_asset_summary(account_number='12345678', account_product_code='01')
            await client.fetch_domestic_buying_power(
                account_number='12345678', account_product_code='01', symbol='005930',
                order_price='100', order_division_code='00',
            )
            assert [item[0] for item in requests] == [100.0, 101.0, 102.0]
            assert sleeps == [1.0, 1.0]

    asyncio.run(run())


def test_zero_disables_only_the_ledger_interval():
    async def run():
        with paced_client(ledger_interval=0, global_interval=0.25) as (client, _, requests, sleeps):
            for _ in range(3):
                await client.fetch_domestic_account_balance(account_number='12345678', account_product_code='01')
            assert [item[0] for item in requests] == [100.0, 100.25, 100.5]
            assert sleeps == [0.25, 0.25]

    asyncio.run(run())


def test_global_backlog_does_not_compress_the_ledger_send_interval():
    async def run():
        with paced_client(global_interval=0.25) as (client, _, requests, _):
            client._next_request_slot_at = 100.75
            for _ in range(2):
                await client.fetch_domestic_account_balance(account_number='12345678', account_product_code='01')
            assert [item[0] for item in requests] == [100.75, 101.75]

    asyncio.run(run())


def test_global_pacing_still_applies_to_quotes_between_ledger_reads():
    async def run():
        with paced_client(global_interval=0.25) as (client, _, requests, _):
            await client.fetch_domestic_account_balance(account_number='12345678', account_product_code='01')
            await client.fetch_domestic_quote('005930')
            await client.fetch_domestic_account_balance(account_number='12345678', account_product_code='01')
            await client.fetch_domestic_quote('005930')
            assert [item[0] for item in requests] == [100.0, 100.25, 101.0, 101.25]

    asyncio.run(run())


def test_client_setup_does_not_compress_the_ledger_send_interval():
    async def run():
        with paced_client(setup_delays=(0.75, 0)) as (client, _, requests, _):
            for _ in range(2):
                await client.fetch_domestic_account_balance(account_number='12345678', account_product_code='01')
            assert [item[0] for item in requests] == [100.75, 101.75]

    asyncio.run(run())


def test_new_quote_reservations_cannot_starve_a_waiting_ledger_read():
    async def run():
        real_sleep = asyncio.sleep
        waiters = []
        tasks = []

        async def sleep(seconds):
            release = asyncio.Event()
            waiters.append((asyncio.current_task(), seconds, release))
            await release.wait()

        with paced_client(global_interval=0.25, sleeper=sleep) as (client, clock, requests, _):
            try:
                client._next_request_slot_at = 100.75
                ledger = asyncio.create_task(client.fetch_domestic_account_balance(
                    account_number='12345678', account_product_code='01',
                ))
                tasks.append(ledger)
                for _ in range(5):
                    await real_sleep(0)
                assert len(waiters) == 1
                assert waiters[0][0] is ledger
                for _ in range(3):
                    tasks.append(asyncio.create_task(client.fetch_domestic_quote('005930')))
                for _ in range(5):
                    await real_sleep(0)
                assert len(waiters) == 4
                clock.now = 100.75
                waiters[0][2].set()
                for _ in range(5):
                    await real_sleep(0)
                assert ledger.done()
                assert requests[0] == (100.75, 'GET', '/uapi/domestic-stock/v1/trading/inquire-balance')
            finally:
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    asyncio.run(run())


def test_ledger_pacing_is_shared_across_event_loops():
    with paced_client() as (client, _, requests, _):
        for _ in range(2):
            asyncio.run(client.fetch_domestic_account_balance(account_number='12345678', account_product_code='01'))
        assert [item[0] for item in requests] == [100.0, 101.0]


def test_waiting_ledger_read_does_not_reserve_global_capacity_for_quotes_or_orders():
    async def run():
        real_sleep = asyncio.sleep
        waiting = asyncio.Event()
        release = asyncio.Event()
        tasks = []

        async def sleep(seconds):
            if seconds >= 1:
                waiting.set()
                await release.wait()
            else:
                clock.now += seconds

        with paced_client(global_interval=0.25, sleeper=sleep) as (client, clock, requests, _):
            try:
                await client.fetch_domestic_account_balance(account_number='12345678', account_product_code='01')
                second = asyncio.create_task(client.fetch_domestic_account_balance(
                    account_number='12345678', account_product_code='01',
                ))
                tasks.append(second)
                for _ in range(5):
                    await real_sleep(0)
                assert waiting.is_set()
                clock.now = 100.25
                quote = asyncio.create_task(client.fetch_domestic_quote('005930'))
                tasks.append(quote)
                for _ in range(5):
                    await real_sleep(0)
                assert quote.done()
                clock.now = 100.5
                order = asyncio.create_task(client.submit_domestic_cash_order(
                    order_side='buy', account_number='12345678', account_product_code='01',
                    symbol='005930', order_division_code='00', order_quantity='1', order_price='100',
                ))
                tasks.append(order)
                for _ in range(5):
                    await real_sleep(0)
                assert order.done()
                assert not second.done()
                assert requests[-1] == (100.75, 'POST', '/uapi/domestic-stock/v1/trading/order-cash')
                clock.now = 101.0
                release.set()
                await asyncio.gather(*tasks)
                assert requests[-1] == (101.0, 'GET', '/uapi/domestic-stock/v1/trading/inquire-balance')
            finally:
                release.set()
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    asyncio.run(run())
