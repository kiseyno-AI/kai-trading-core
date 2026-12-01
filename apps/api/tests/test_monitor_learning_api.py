from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.agent_context.wait_paper_ledger import WaitPaperLedger
from app.agent_context.wait_price_observations import WaitPriceObservations
from app.core.settings import settings
from app.main import app
from app.side_agents.store import SideAgentStore


@pytest.fixture
def monitor_api(tmp_path, monkeypatch):
    store = SideAgentStore(tmp_path / 'reports')
    monkeypatch.setattr(settings, 'side_agents_output_dir', str(store.root))
    monkeypatch.setattr(settings, 'upstream_bearer_token', '')
    return TestClient(app), store


def test_monitor_learning_read_does_not_generate_a_missing_report(monitor_api):
    api, store = monitor_api

    response = api.get('/agent-context/monitor-learning?week_start=2026-11-23')

    assert response.status_code == 200
    assert response.json() == {'market': 'KRX', 'reports': []}
    assert not store.root.exists()


@pytest.mark.parametrize('query', [
    'week_start=invalid', 'week_start=2026-02-30',
    'limit=0', 'limit=13', 'limit=1.5',
])
def test_monitor_learning_validates_query_inputs_before_reading(monitor_api, query):
    api, store = monitor_api

    response = api.get(f'/agent-context/monitor-learning?{query}')

    assert response.status_code == 422
    assert not store.root.exists()


def test_monitor_learning_preserves_core_bearer_authentication(monitor_api, monkeypatch):
    api, store = monitor_api
    monkeypatch.setattr(settings, 'upstream_bearer_token', 'monitor-learning-test-token')

    assert api.get('/agent-context/monitor-learning').status_code == 401
    assert api.get('/agent-context/monitor-learning', headers={
        'Authorization': 'Bearer incorrect-test-token',
    }).status_code == 401
    response = api.get('/agent-context/monitor-learning', headers={
        'Authorization': 'Bearer monitor-learning-test-token',
    })

    assert response.status_code == 200
    assert response.json() == {'market': 'KRX', 'reports': []}
    assert not store.root.exists()


@pytest.mark.parametrize('content', ['{invalid', '[]', '{"status":"completed"}'])
def test_monitor_learning_treats_corrupt_saved_reports_as_unavailable(monitor_api, content):
    api, store = monitor_api
    path = store.result_path('monitor-learning', '2026-11-23')
    path.parent.mkdir(parents=True)
    path.write_text(content, encoding='utf-8')

    response = api.get('/agent-context/monitor-learning?week_start=2026-11-23')

    assert response.status_code == 200
    assert response.json() == {'market': 'KRX', 'reports': []}
    assert path.read_text(encoding='utf-8') == content


@pytest.fixture
def saved_reports(monitor_api, tmp_path):
    from app.analytics.monitor_learning import build_weekly_report

    api, store = monitor_api
    ledger = WaitPaperLedger(tmp_path / 'paper-ledger')
    observations = WaitPriceObservations(tmp_path / 'observations', paper_ledger=ledger)
    weeks = [date(2026, 11, 23) - timedelta(weeks=offset) for offset in range(9)]
    for week_start in reversed(weeks):
        build_weekly_report(
            week_start=week_start,
            now=datetime.combine(week_start + timedelta(days=5), time(12), timezone.utc),
            observations=observations,
            ledger=ledger,
            store=store,
        )
    return api, store, weeks


@pytest.mark.parametrize(('query', 'count'), [('', 8), ('?limit=1', 1), ('?limit=12', 9)])
def test_monitor_learning_lists_recent_persisted_reports_with_bounded_limits(saved_reports, query, count):
    api, store, weeks = saved_reports
    before = {path: path.read_bytes() for path in store.root.rglob('*') if path.is_file()}

    response = api.get(f'/agent-context/monitor-learning{query}')

    assert response.status_code == 200
    assert response.json()['market'] == 'KRX'
    reports = response.json()['reports']
    assert [report['week_start'] for report in reports] == [week.isoformat() for week in weeks[:count]]
    assert all(report['status'] == 'completed_no_observations' for report in reports)
    assert before == {path: path.read_bytes() for path in store.root.rglob('*') if path.is_file()}


def test_monitor_learning_filters_the_requested_saved_week(saved_reports):
    api, _, weeks = saved_reports

    response = api.get(f'/agent-context/monitor-learning?week_start={weeks[-1]}')

    assert response.status_code == 200
    assert [report['week_start'] for report in response.json()['reports']] == ['2026-09-28']


def test_monitor_learning_reads_a_historical_backfill_after_its_advisory_window(monitor_api, tmp_path):
    from app.analytics.monitor_learning import build_weekly_report

    api, store = monitor_api
    ledger = WaitPaperLedger(tmp_path / 'paper-ledger')
    build_weekly_report(
        week_start=date(2026, 9, 28),
        now=datetime(2026, 12, 1, 12, tzinfo=timezone.utc),
        observations=WaitPriceObservations(tmp_path / 'observations', paper_ledger=ledger),
        ledger=ledger,
        store=store,
    )

    response = api.get('/agent-context/monitor-learning?week_start=2026-09-28')

    assert response.status_code == 200
    assert [report['week_start'] for report in response.json()['reports']] == ['2026-09-28']


def test_monitor_learning_treats_an_unreadable_saved_report_as_unavailable(saved_reports, monkeypatch):
    api, store, weeks = saved_reports
    path = store.result_path('monitor-learning', weeks[0].isoformat())
    read_text = Path.read_text

    def read_readable_file(candidate, *args, **kwargs):
        if candidate == path:
            raise PermissionError('saved monitor-learning report is unreadable')
        return read_text(candidate, *args, **kwargs)

    monkeypatch.setattr(Path, 'read_text', read_readable_file)

    response = api.get(f'/agent-context/monitor-learning?week_start={weeks[0]}')

    assert response.status_code == 200
    assert response.json() == {'market': 'KRX', 'reports': []}
