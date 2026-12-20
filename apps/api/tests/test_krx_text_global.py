from datetime import datetime, timedelta
from io import BytesIO

import pandas as pd
import pytest

from app.krx_archive import access, text_global

NOW = datetime(2026, 12, 20, 3, tzinfo=access.KST)


def _stata(**changes):
    dates = pd.date_range('1985-01-01', '2026-12-14')
    table = pd.DataFrame({
        'DAY': dates.strftime('%Y%m%d'), 'date': dates,
        'GPRD': 101.0, 'GPRD_ACT': 17.1, 'GPRD_THREAT': 12.5,
    })
    for column, value in changes.items():
        table.at[0, column] = value
    with BytesIO() as stream:
        table.to_stata(stream, version=118, write_index=False, convert_dates={'date': 'td'})
        return stream.getvalue()


def test_revision_keeps_both_versions_and_strict_observation_cutoff(monkeypatch, tmp_path):
    root = tmp_path.resolve() / 'study'
    monkeypatch.setattr(access, 'now', lambda: NOW)
    assert text_global.refresh_gpr(root) is None
    cached = text_global.refresh_gpr(root, source=_stata())
    assert cached.stat().st_mode & 0o077 == 0
    assert text_global.read_gpr(root, before=NOW) is None
    assert text_global.refresh_gpr(root, online=True) == cached
    next_week = NOW + timedelta(days=7)
    monkeypatch.setattr(access, 'now', lambda: next_week)
    later = text_global.refresh_gpr(root, source=_stata(GPRD=204.0))
    assert later != cached
    assert text_global.read_gpr(root, before=next_week)['rows'][0]['GPRD'] == 101.0
    latest = text_global.read_gpr(root, before=next_week + timedelta(seconds=1))
    assert latest['rows'][0] == {
        'day': '1985-01-01', 'GPRD': 204.0, 'GPRD_ACT': 17.1, 'GPRD_THREAT': 12.5,
    }


def test_only_one_request_after_monday_release_even_when_interrupted(tmp_path, monkeypatch):
    import httpx

    calls = []

    def fail(method, url, **kwargs):
        assert method == 'GET' and url == text_global.URL
        assert not kwargs['trust_env'] and not kwargs['follow_redirects']
        calls.append(url)
        raise httpx.ReadTimeout('interrupted')

    monkeypatch.setattr(httpx, 'stream', fail)
    root = tmp_path.resolve() / 'study'
    monkeypatch.setattr(access, 'now', lambda: NOW - timedelta(days=6))
    assert text_global.refresh_gpr(root, online=True) is None
    monkeypatch.setattr(access, 'now', lambda: NOW)
    assert text_global.refresh_gpr(root) is None
    with pytest.raises(httpx.ReadTimeout):
        text_global.refresh_gpr(root, online=True)
    assert text_global.refresh_gpr(root, online=True) is None
    assert len(calls) == 1
    assert text_global.read_gpr(root, before=NOW) is None
    assert text_global.refresh_gpr(root, source=_stata()).is_file()


@pytest.mark.parametrize('change', [{'DAY': '19850102'}, {'GPRD': -1.0}, {'GPRD_ACT': float('nan')}])
def test_reject_invalid_source_without_partial_publication(monkeypatch, tmp_path, change):
    monkeypatch.setattr(access, 'now', lambda: NOW)
    with pytest.raises(ValueError):
        text_global.refresh_gpr(tmp_path.resolve(), source=_stata(**change))
    assert not list(tmp_path.iterdir())


def test_reject_shared_folders_and_linked_roots(tmp_path):
    tmp = tmp_path.resolve()
    link = tmp / 'link'
    link.symlink_to(tmp, target_is_directory=True)
    with pytest.raises(ValueError):
        text_global.refresh_gpr(link, source=b'x')
    shared = tmp / 'shared'
    shared.mkdir()
    shared.chmod(0o755)
    with pytest.raises(ValueError):
        text_global.refresh_gpr(shared, source=b'x')


@pytest.mark.parametrize('problem', ['oversize', 'timeout', 'stale', 'complete'])
def test_response_limits_and_freshness(monkeypatch, tmp_path, problem):
    from contextlib import closing, contextmanager

    import httpx

    @contextmanager
    def reply(*args, **kwargs):
        source = _stata()
        if problem == 'oversize':
            source += bytes(4 * 1024 * 1024)
        request = httpx.Request('GET', text_global.URL)
        with closing(httpx.Response(200, request=request, stream=httpx.ByteStream(source))) as response:
            yield response

    root = tmp_path.resolve()
    monkeypatch.setattr(httpx, 'stream', reply)
    monkeypatch.setattr(access, 'now', lambda: NOW + timedelta(weeks=2 if problem == 'stale' else 0))
    if problem == 'timeout':
        clock = iter((1, 30))
        monkeypatch.setattr(text_global, 'monotonic', lambda: next(clock))
    if problem == 'complete':
        assert text_global.refresh_gpr(root, online=True).is_file()
        return
    with pytest.raises(ValueError):
        text_global.refresh_gpr(root, online=True)
    assert text_global.refresh_gpr(root, online=True) is None
    assert not list(root.glob('*.json'))
