from __future__ import annotations

import asyncio
from pathlib import Path
import time
from unittest.mock import AsyncMock, patch

import httpx
import pytest

from app.brokers.kis import client as kis_module
from app.brokers.kis.client import KISClient
from app.core.settings import settings


from app.brokers.kis import request_rate_limit as rate_module

pytestmark = pytest.mark.shared_kis_rest_rate_limit


def test_real_http_sends_share_one_budget_across_core_client_instances(tmp_path: Path):
    cache = tmp_path / 'kis'
    cache.mkdir(mode=0o700)
    sent: list[float] = []
    real_http_client = httpx.AsyncClient

    def transport(request: httpx.Request) -> httpx.Response:
        sent.append(time.monotonic())
        return httpx.Response(200, json={'rt_cd': '0', 'output': {}})

    def http_client(*args, **kwargs):
        return real_http_client(*args, transport=httpx.MockTransport(transport), **kwargs)

    async def run():
        clients = [KISClient(use_mock=False) for _ in range(4)]
        with (
            patch.dict(settings.__dict__, {
                'kis_app_key': 'same-test-application',
                'kis_app_secret': 'test-secret',
                'kis_token_cache_directory': str(cache),
                'kis_min_request_interval_seconds': 0.0,
            }),
            patch.object(KISClient, 'issue_access_token', AsyncMock(return_value={'access_token': 'fake-token'})),
            patch.object(kis_module.httpx, 'AsyncClient', side_effect=http_client),
        ):
            await asyncio.gather(*(client.fetch_domestic_quote('005930') for client in clients))

    asyncio.run(run())
    sent.sort()
    assert len(sent) == 4
    assert min(b - a for a, b in zip(sent, sent[1:])) >= 0.09


def test_shared_budget_aggregates_real_processes(tmp_path: Path):
    import json
    import os
    import subprocess
    import sys
    cache = tmp_path / 'process-budget'
    cache.mkdir(mode=0o700)
    worker = """
import json,runpy,sys,time
module=runpy.run_path(sys.argv[1])
limiter=module['KISRequestRateLimiter'](directory=sys.argv[2],environment='real',app_key='shared-process-key',interval_seconds=.1)
print('ready',flush=True)
sys.stdin.readline()
starts=[]
for _ in range(6):
    limiter.wait()
    starts.append(time.monotonic())
print(json.dumps(starts),flush=True)
"""
    processes = [subprocess.Popen(
        [sys.executable, '-c', worker, rate_module.__file__, str(cache)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    ) for _ in range(2)]
    try:
        for process in processes:
            assert process.stdout.readline().strip() == 'ready'
        for process in processes:
            process.stdin.write('go\n')
            process.stdin.flush()
        starts = []
        for process in processes:
            stdout, stderr = process.communicate(timeout=10)
            assert process.returncode == 0, stderr
            starts.extend(json.loads(stdout))
        starts.sort()
        assert len(starts) == 12
        assert min(b - a for a, b in zip(starts, starts[1:])) >= .08
        assert max(sum(start <= t < start + .99 for t in starts) for start in starts) <= 10
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=3)


def _limiter(cache: Path, *, key='test-app', environment='real', interval=.1):
    return rate_module.KISRequestRateLimiter(
        directory=str(cache), app_key=key, environment=environment, interval_seconds=interval,
    )


def test_ledger_window_accepts_legacy_state_and_rejects_invalid_clock(monkeypatch, tmp_path):
    import hashlib
    import json

    now = [10_000_000_000]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'boot')
    limiter = _limiter(tmp_path)
    assert limiter.try_acquire() == 0
    path = tmp_path / limiter.filename
    record = json.loads(path.read_text())
    record.pop('ledger_valid_until_ns')

    def write_record():
        record.pop('checksum')
        encoded = json.dumps(record, sort_keys=True, separators=(',', ':')).encode()
        record['checksum'] = hashlib.sha256(encoded).hexdigest()
        path.write_text(json.dumps(record))

    write_record()
    now[0] += 120_000_000
    assert limiter.try_acquire_lease(ledger_read=True).delay_seconds == pytest.approx(.99)
    record['ledger_valid_until_ns'] = record['valid_until_ns'] + 1
    write_record()
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.try_acquire()


def test_ledger_window_survives_other_traffic_without_reserving_quote_slots(monkeypatch, tmp_path):
    now = [10_000_000_000]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'boot')
    core, execution = _limiter(tmp_path), _limiter(tmp_path)
    assert core.try_acquire_lease(ledger_read=True).delay_seconds == 0
    now[0] += 110_000_000
    assert execution.try_acquire_lease(ledger_read=True).delay_seconds == pytest.approx(1.00)
    assert execution.try_acquire() == 0
    now[0] += 110_000_000
    assert core.try_acquire() == 0
    assert execution.try_acquire_lease(ledger_read=True).delay_seconds == pytest.approx(.89)
    now[0] += 890_000_000
    assert execution.try_acquire_lease(ledger_read=True).delay_seconds == 0
    assert core.try_acquire() == pytest.approx(.11)
    assert _limiter(tmp_path, key='independent').try_acquire_lease(ledger_read=True).delay_seconds == 0


def test_ledger_window_spans_core_clients_even_with_local_pacing_disabled(monkeypatch, core_http_boundary):
    _, starts = core_http_boundary
    monkeypatch.setattr(settings, 'kis_ledger_read_min_interval_seconds', 0)

    async def run():
        first = KISClient(use_mock=False)
        second = KISClient(use_mock=False)
        await first.fetch_domestic_account_balance(account_number='test', account_product_code='01')
        await second.fetch_domestic_quote('005930')
        await second.fetch_domestic_account_asset_summary(account_number='test', account_product_code='01')

    asyncio.run(run())
    assert len(starts) == 3
    assert starts[2][0] - starts[0][0] >= 1


def test_real_demo_keys_and_stricter_limits_have_explicit_scopes(monkeypatch, tmp_path: Path):
    now = [10_000_000_000]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')
    real = _limiter(tmp_path, key='private-app-key', interval=0)
    demo = _limiter(tmp_path, key='private-app-key', environment='demo', interval=0)
    other = _limiter(tmp_path, key='another-app-key')
    assert real.try_acquire() == 0
    assert real.try_acquire() == pytest.approx(.11)
    assert demo.try_acquire() == 0
    assert demo.try_acquire() == pytest.approx(1.01)
    assert other.try_acquire() == 0
    assert all('private-app-key' not in path.name for path in tmp_path.iterdir())
    assert all(path.stat().st_mode & 0o777 == 0o600 for path in tmp_path.iterdir())
    now[0] += 200_000_000
    stricter = _limiter(tmp_path, key='private-app-key', interval=.4)
    assert stricter.try_acquire() == pytest.approx(.21)
    now[0] += 210_000_000
    assert stricter.try_acquire() == 0
    assert real.try_acquire() == pytest.approx(.41)


def test_waiters_do_not_reserve_future_slots_or_burst_after_late_wakeup(monkeypatch, tmp_path: Path):
    now = [10_000_000_000]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')
    first, second = _limiter(tmp_path), _limiter(tmp_path)
    assert first.try_acquire() == 0
    before = (tmp_path / first.filename).read_bytes()
    for _ in range(4):
        assert second.try_acquire() == pytest.approx(.11)
    assert (tmp_path / first.filename).read_bytes() == before
    now[0] += 5_000_000_000
    assert first.try_acquire() == 0
    assert second.try_acquire() == pytest.approx(.11)


def test_reboot_cools_down_once_without_trusting_old_monotonic_time(monkeypatch, tmp_path: Path):
    now, boot = [90_000_000_000], ['old-boot']
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: boot[0])
    limiter = _limiter(tmp_path)
    assert limiter.try_acquire() == 0
    now[0], boot[0] = 1_000_000_000, 'new-boot'
    assert limiter.try_acquire() == pytest.approx(.11)
    now[0] += 110_000_000
    assert limiter.try_acquire() == 0
    now[0] -= 1
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.try_acquire()


@pytest.mark.parametrize('unsafe', ['directory_mode', 'symlink', 'file_mode', 'hardlink', 'corrupt'])
def test_unsafe_or_unreadable_budget_state_fails_closed(tmp_path: Path, unsafe):
    import os
    cache = tmp_path / 'cache'
    cache.mkdir(mode=0o700)
    limiter = _limiter(cache)
    path = cache / limiter.filename
    if unsafe == 'directory_mode':
        cache.chmod(0o755)
    elif unsafe == 'symlink':
        target = tmp_path / 'outside'
        target.write_text('preserve')
        path.symlink_to(target)
    elif unsafe == 'file_mode':
        path.write_text('')
        path.chmod(0o644)
    elif unsafe == 'hardlink':
        target = tmp_path / 'outside'
        target.write_text('preserve')
        target.chmod(0o600)
        os.link(target, path)
    else:
        path.write_text('{broken')
        path.chmod(0o600)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.try_acquire()
    if unsafe in {'symlink', 'hardlink'}:
        assert target.read_text() == 'preserve'


def test_another_process_lock_is_retried_without_claiming_capacity(tmp_path: Path):
    import fcntl
    limiter = _limiter(tmp_path)
    assert limiter.try_acquire() == 0
    with (tmp_path / limiter.filename).open('r+b') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            assert limiter.try_acquire() == pytest.approx(.01)
        finally:
            fcntl.flock(lock, fcntl.LOCK_UN)


@pytest.fixture
def core_http_boundary(monkeypatch, tmp_path: Path):
    cache = tmp_path / 'http-budget'
    cache.mkdir(mode=0o700)
    starts = []
    real_client = httpx.AsyncClient

    def transport(request):
        starts.append((time.monotonic(), request.method, request.url.path))
        return httpx.Response(200, json={'rt_cd': '0', 'output': {'ODNO': '0000000001'}, 'output1': [], 'output2': {}, 'HASH': 'fake-hash', 'approval_key': 'fake-approval'})

    def client(*args, **kwargs):
        return real_client(*args, transport=httpx.MockTransport(transport), **kwargs)

    for name, value in {'kis_app_key': 'http-test-key', 'kis_app_secret': 'test-secret',
                        'kis_token_cache_directory': str(cache), 'kis_min_request_interval_seconds': 0.0}.items():
        monkeypatch.setattr(settings, name, value)
    monkeypatch.setattr(KISClient, 'issue_access_token', AsyncMock(return_value={'access_token': 'fake-token'}))
    monkeypatch.setattr(kis_module.httpx, 'AsyncClient', client)
    return cache, starts


def test_order_hash_and_approval_posts_share_the_quote_budget(core_http_boundary):
    _, starts = core_http_boundary

    async def run():
        client = KISClient(use_mock=False)
        await client.fetch_domestic_quote('005930')
        await client.submit_domestic_cash_order(
            order_side='buy', account_number='fake-account', account_product_code='01',
            symbol='005930', order_division_code='00', order_quantity='1', order_price='100',
        )
        await client.issue_approval_key()

    asyncio.run(run())
    assert [row[2] for row in starts] == [
        '/uapi/domestic-stock/v1/quotations/inquire-price', '/uapi/hashkey',
        '/uapi/domestic-stock/v1/trading/order-cash', '/oauth2/Approval',
    ]
    assert min(b[0] - a[0] for a, b in zip(starts, starts[1:])) >= .09


def test_core_sends_nothing_when_shared_budget_is_unsafe(core_http_boundary):
    cache, starts = core_http_boundary
    cache.chmod(0o755)
    with pytest.raises(kis_module.KISClientError, match='request budget') as exc:
        asyncio.run(KISClient(use_mock=False).fetch_domestic_quote('005930'))
    assert exc.value.retryable
    assert starts == []


def test_async_admission_does_not_block_loop_or_send_cancelled_request(monkeypatch, core_http_boundary):
    import threading
    _, starts = core_http_boundary
    entered, release = threading.Event(), threading.Event()
    original = rate_module.KISRequestRateLimiter.try_acquire_lease

    def delayed(self, **kwargs):
        entered.set()
        assert release.wait(2)
        return original(self, **kwargs)

    monkeypatch.setattr(rate_module.KISRequestRateLimiter, 'try_acquire_lease', delayed)

    async def run():
        client = KISClient(use_mock=False)
        task = asyncio.create_task(client.fetch_domestic_quote('005930'))
        try:
            assert await asyncio.wait_for(asyncio.to_thread(entered.wait, 1), 1.5)
            task.cancel()
            await asyncio.sleep(0)
            assert not task.done()
            assert starts == []
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
            await client.fetch_domestic_quote('005930')
            assert len(starts) == 1
        finally:
            release.set()
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


@pytest.mark.parametrize('previous_admission', [False, True])
def test_existing_empty_budget_never_resets_admission(tmp_path: Path, previous_admission):
    limiter = _limiter(tmp_path, environment='demo', interval=1)
    path = tmp_path / limiter.filename
    if previous_admission:
        assert limiter.try_acquire() == 0
    path.write_bytes(b'')
    path.chmod(0o600)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.try_acquire()


def test_slow_storage_does_not_compress_actual_core_http_starts(monkeypatch, core_http_boundary):
    import threading
    _, starts = core_http_boundary
    fsync, first, lock = rate_module.os.fsync, [True], threading.Lock()

    def slow_fsync(fd):
        with lock:
            delay = first[0]
            first[0] = False
        if delay:
            time.sleep(.3)
        return fsync(fd)

    monkeypatch.setattr(rate_module.os, 'fsync', slow_fsync)

    async def run():
        await asyncio.gather(*(KISClient(use_mock=False).fetch_domestic_quote('005930') for _ in range(2)))

    asyncio.run(run())
    assert len(starts) == 2
    assert starts[1][0] - starts[0][0] >= .09


def test_later_admission_cannot_revive_an_older_callers_lease(monkeypatch, tmp_path: Path):
    now = [10_000_000_000]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')
    limiter = _limiter(tmp_path)
    old = limiter.try_acquire_lease()
    assert old.delay_seconds == 0 and old.is_current()
    now[0] += 110_000_000
    new = limiter.try_acquire_lease()
    assert new.delay_seconds == 0 and new.is_current()
    assert not old.is_current()


def test_persistently_slow_storage_never_authorizes_a_request(monkeypatch, tmp_path: Path):
    now, writes = [10_000_000_000], []
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')

    def slow_fsync(fd):
        writes.append(fd)
        now[0] += 20_000_000

    monkeypatch.setattr(rate_module.os, 'fsync', slow_fsync)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        _limiter(tmp_path).try_acquire_lease()
    assert len(writes) == 3


def test_delayed_async_delivery_rechecks_its_own_admission_before_sending(monkeypatch, core_http_boundary):
    _, starts = core_http_boundary
    original, delayed = kis_module.run_token_cache_io, [False]

    async def delayed_delivery(operation, *args, **kwargs):
        result = await original(operation, *args, **kwargs)
        if isinstance(result, rate_module.KISRequestAdmission) and result.delay_seconds == 0 and not delayed[0]:
            delayed[0] = True
            await asyncio.sleep(.115)
        return result

    monkeypatch.setattr(kis_module, 'run_token_cache_io', delayed_delivery)

    async def run():
        await asyncio.gather(*(KISClient(use_mock=False).fetch_domestic_quote('005930') for _ in range(2)))

    asyncio.run(run())
    starts.sort()
    assert len(starts) == 2
    assert starts[1][0] - starts[0][0] >= .09


def test_future_admission_wait_has_an_overall_deadline_and_capped_sleep(monkeypatch, tmp_path: Path):
    now, sleeps = [10_000_000_000], []
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')

    def sleep(seconds):
        sleeps.append(seconds)
        now[0] += round(seconds * 1_000_000_000)

    monkeypatch.setattr(rate_module.time, 'sleep', sleep)
    limiter = _limiter(tmp_path, environment='demo', interval=1)
    assert limiter.try_acquire() == 0
    before = (tmp_path / limiter.filename).read_bytes()
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.wait(timeout_seconds=.03)
    assert sleeps == [pytest.approx(.03)]
    assert now[0] == 10_030_000_000
    assert (tmp_path / limiter.filename).read_bytes() == before


def test_held_cross_process_lock_cannot_wait_forever(tmp_path: Path):
    import subprocess
    import sys
    limiter = _limiter(tmp_path)
    assert limiter.try_acquire() == 0
    worker = """
import fcntl,sys
with open(sys.argv[1],'r+b') as lock:
    fcntl.flock(lock,fcntl.LOCK_EX)
    print('ready',flush=True)
    sys.stdin.readline()
"""
    process = subprocess.Popen(
        [sys.executable, '-c', worker, str(tmp_path / limiter.filename)],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        assert process.stdout.readline().strip() == 'ready'
        started = time.monotonic()
        with pytest.raises(rate_module.KISRequestRateLimitError):
            limiter.wait(timeout_seconds=.03)
        assert time.monotonic() - started < .5
    finally:
        process.communicate('release\n', timeout=3)
    # Exhaustion did not break or reset the held file's budget.
    assert (tmp_path / limiter.filename).stat().st_size > 0


def test_slow_storage_past_admission_deadline_returns_no_grant(monkeypatch, tmp_path: Path):
    now, writes = [10_000_000_000], []
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')

    def slow_fsync(fd):
        writes.append(fd)
        now[0] += 100_000_000

    monkeypatch.setattr(rate_module.os, 'fsync', slow_fsync)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        _limiter(tmp_path).wait(timeout_seconds=.03)
    assert len(writes) == 1


def test_expired_grants_cannot_spin_beyond_overall_deadline(monkeypatch, tmp_path: Path):
    now, attempts = [10_000_000_000], []

    def clock():
        now[0] += 1_000_000
        return now[0]

    def expired(_self, **_kwargs):
        attempts.append(True)
        return rate_module.KISRequestAdmission(0, now[0] - 1)

    monkeypatch.setattr(rate_module.time, 'monotonic_ns', clock)
    monkeypatch.setattr(rate_module.KISRequestRateLimiter, 'try_acquire_lease', expired)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        _limiter(tmp_path).wait(timeout_seconds=.03)
    assert 1 <= len(attempts) <= 10


@pytest.mark.parametrize('phase', ['contention', 'delayed_delivery'])
def test_core_admission_timeout_is_retryable_and_sends_no_http(monkeypatch, core_http_boundary, phase):
    _, starts = core_http_boundary
    original_wait = KISClient._wait_for_shared_request_slot

    async def bounded_wait(self):
        return await original_wait(self, timeout_seconds=.03)

    monkeypatch.setattr(KISClient, '_wait_for_shared_request_slot', bounded_wait)
    if phase == 'contention':
        monkeypatch.setattr(rate_module.KISRequestRateLimiter, 'try_acquire_lease',
                            lambda _self, **_kwargs: rate_module.KISRequestAdmission(60))
    else:
        original_io = kis_module.run_token_cache_io

        async def delayed_io(operation, *args, **kwargs):
            result = await original_io(operation, *args, **kwargs)
            await asyncio.sleep(.06)
            return result

        monkeypatch.setattr(kis_module, 'run_token_cache_io', delayed_io)
    started = time.monotonic()
    with pytest.raises(kis_module.KISClientError, match='request budget') as exc:
        asyncio.run(KISClient(use_mock=False).fetch_domestic_quote('005930'))
    assert exc.value.retryable
    assert starts == []
    assert time.monotonic() - started < .5


@pytest.mark.parametrize('payload', [b'null', b'false', b'true', b'0', b'1', b'"text"', b'[]'])
def test_existing_nonobject_json_never_initializes_a_fresh_budget(tmp_path: Path, payload):
    limiter = _limiter(tmp_path, environment='demo', interval=1)
    assert limiter.try_acquire() == 0
    path = tmp_path / limiter.filename
    path.write_bytes(payload)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.try_acquire()
    assert path.read_bytes() == payload


@pytest.mark.parametrize('phase', ['boot', 'directory', 'create', 'read', 'write'])
def test_first_initialization_timeout_allows_a_healthy_retry_without_resetting_written_state(monkeypatch, tmp_path: Path, phase):
    import os
    now, delayed = [10_000_000_000], [False]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')
    limiter = _limiter(tmp_path)
    path = tmp_path / limiter.filename

    def delay_once():
        if not delayed[0]:
            delayed[0] = True
            now[0] += 60_000_000

    if phase == 'boot':
        def boot():
            delay_once()
            return 'test-boot'
        monkeypatch.setattr(rate_module, '_boot_identity', boot)
    elif phase == 'directory':
        original = rate_module._open_private_directory
        def directory(value):
            result = original(value)
            delay_once()
            return result
        monkeypatch.setattr(rate_module, '_open_private_directory', directory)
    elif phase == 'create':
        original = rate_module.os.open
        def create(name, flags, *args, **kwargs):
            result = original(name, flags, *args, **kwargs)
            if str(name) == limiter.filename and flags & os.O_CREAT:
                delay_once()
            return result
        monkeypatch.setattr(rate_module.os, 'open', create)
    elif phase == 'read':
        original = rate_module.os.pread
        def read(*args):
            result = original(*args)
            delay_once()
            return result
        monkeypatch.setattr(rate_module.os, 'pread', read)
    else:
        original = rate_module.os.pwrite
        def write(*args):
            delay_once()
            return original(*args)
        monkeypatch.setattr(rate_module.os, 'pwrite', write)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.wait(timeout_seconds=.03)
    if phase == 'write':
        assert path.exists() and path.stat().st_size > 0
    else:
        assert not path.exists()
    now[0] += 2_000_000_000
    limiter.wait(timeout_seconds=.03)
    assert path.stat().st_size > 0


@pytest.mark.parametrize('payload', [b'', b'null', b'{broken', None])
def test_initialization_deadline_never_deletes_or_resets_preexisting_state(monkeypatch, tmp_path: Path, payload):
    now, delayed = [10_000_000_000], [False]
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'test-boot')
    limiter = _limiter(tmp_path)
    assert limiter.try_acquire() == 0
    path = tmp_path / limiter.filename
    if payload is not None:
        path.write_bytes(payload)
    before = path.read_bytes()
    inode = path.stat().st_ino

    def boot():
        if not delayed[0]:
            now[0] += 60_000_000
            delayed[0] = True
        return 'test-boot'

    monkeypatch.setattr(rate_module, '_boot_identity', boot)
    with pytest.raises(rate_module.KISRequestRateLimitError):
        limiter.wait(timeout_seconds=.03)
    assert path.read_bytes() == before and path.stat().st_ino == inode
    now[0] += 2_000_000_000
    if payload is None:
        limiter.wait(timeout_seconds=.03)
    else:
        with pytest.raises(rate_module.KISRequestRateLimitError):
            limiter.wait(timeout_seconds=.03)
        assert path.read_bytes() == before and path.stat().st_ino == inode


@pytest.mark.parametrize("slow_writes", [3, 6])
def test_wait_rechecks_one_expired_write_batch_with_original_deadline(monkeypatch, tmp_path, slow_writes):
    now, writes = [10_000_000_000], []
    monkeypatch.setattr(rate_module.time, 'monotonic_ns', lambda: now[0])
    monkeypatch.setattr(rate_module, '_boot_identity', lambda: 'boot')

    def sleep(seconds):
        now[0] += round(seconds * 1_000_000_000)

    def fsync(fd):
        writes.append(now[0])
        if len(writes) <= slow_writes:
            sleep(.02)

    monkeypatch.setattr(rate_module.os, 'fsync', fsync)
    monkeypatch.setattr(rate_module.time, 'sleep', sleep)
    limiter = _limiter(tmp_path)
    if slow_writes == 3:
        limiter.wait(timeout_seconds=2, ledger_read=True)
        assert len(writes) == 4
    else:
        with pytest.raises(rate_module.KISRequestRateLimitError):
            limiter.wait(timeout_seconds=2, ledger_read=True)
        assert len(writes) == 6
    assert writes[3] - writes[2] >= 1_110_000_000
    assert limiter.try_acquire() > 0


@pytest.mark.parametrize('persistent', [False, True])
def test_core_rechecks_only_one_expired_write_batch_before_http(monkeypatch, core_http_boundary, persistent):
    _, starts = core_http_boundary
    original, writes = rate_module.os.fsync, []

    def fsync(fd):
        writes.append(time.monotonic())
        if persistent or len(writes) <= 3:
            time.sleep(.02)
        return original(fd)

    monkeypatch.setattr(rate_module.os, 'fsync', fsync)
    request = KISClient(use_mock=False).fetch_domestic_quote('005930')
    if persistent:
        with pytest.raises(kis_module.KISClientError, match='expired'):
            asyncio.run(request)
        assert not starts
        assert len(writes) == 6
    else:
        asyncio.run(request)
        assert len(starts) == 1
        assert len(writes) >= 4


def test_quote_audit_measures_shared_admission_including_failed_wait(monkeypatch, core_http_boundary):
    from app.core import audit_logging

    events = []
    monkeypatch.setattr(audit_logging, 'log_upstream_event', events.append)
    client = KISClient(use_mock=False)
    asyncio.run(client.fetch_domestic_quote('005930'))
    core_http_boundary[0].chmod(0o755)
    with pytest.raises(kis_module.KISClientError):
        asyncio.run(client.fetch_domestic_quote('005930'))
    assert len(events) == 2
    assert [event['status_code'] for event in events] == [200, None]
    for event in events:
        assert 0 <= event['kis_shared_admission_ms'] <= event['duration_ms']
