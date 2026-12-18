from fastapi.testclient import TestClient

from kis_mock.server import create_app


def test_local_server_issues_only_synthetic_credentials_and_limits_universe():
    with TestClient(create_app()) as client:
        symbols = client.get('/__lab/symbols').json()['symbols']
        assert len(set(symbols)) == len(symbols) == 100
        assert '005930' in symbols
        assert all(len(s) == 6 and s.isdigit() for s in symbols)
        response = client.post('/oauth2/tokenP', json={
            'grant_type': 'client_credentials', 'appkey': 'fixture', 'appsecret': 'unused',
        })
        assert response.status_code == 200
        assert response.json()['access_token'].startswith('kis-lab-')
        assert response.json()['expires_in'] == 86400
        stats = client.get('/__lab/stats').json()
        assert stats['total'] == 1
        assert 'unused' not in str(stats)


def test_ordered_response_injection_and_credential_free_counters():
    with TestClient(create_app(latency=False)) as client:
        path = '/oauth2/Approval'
        response = client.post('/__lab/scenarios', json={'rules': [
            {'path': path, 'outcome': 'throttle'},
            {'path': path, 'outcome': 'malformed'},
            {'path': path, 'payload': {'approval_key': 'alternate'}},
        ]})
        assert response.status_code == 200
        assert client.post(path).json()['msg_cd'] == 'EGW00201'
        assert client.post(path).text == '{'
        assert client.post(path).json()['approval_key'] == 'alternate'
        assert client.post(path).json()['approval_key'] == 'kis-lab-approval'
        stats = client.get('/__lab/stats').json()
        assert stats['by_path'] == {path: 4}
        assert sum(stats['hourly_rest'].values()) == stats['peak_rest_per_second'] == 4
        assert stats['remaining_rules'] == 0
        assert client.post('/__lab/reset').json()['reset']
        assert client.get('/__lab/stats').json()['total'] == 0


def test_quota_includes_failures_and_separates_daily_and_rolling_limits(monkeypatch):
    from datetime import datetime, timedelta
    from kis_mock import server

    instant = datetime(2026, 12, 18, 23, 59, 55, tzinfo=server.KST)
    app = create_app(latency=False, rest_limit=2, daily_limit=3)
    lab = app.state.lab
    monkeypatch.setattr(lab, 'now', lambda: instant)
    with TestClient(app) as client:
        path = '/oauth2/Approval'
        client.post('/__lab/scenarios', json={'rules': [{'path': path, 'outcome': 'http500'}]})
        assert client.post(path).status_code == 500
        assert client.post(path).status_code == 200
        assert client.post(path).json()['msg_cd'] == 'EGW00201'
        lab.recent.clear()
        assert client.post(path).json()['msg_cd'] == 'EGW00201'
        instant += timedelta(seconds=6)
        assert client.post(path).status_code == 200
        stats = client.get('/__lab/stats').json()
        assert list(stats['daily_rest'].values()) == [4, 1]
        assert stats['quota_exceeded'] == {'second': 1, 'day': 1}
        assert stats['http_status'] == {'500': 3, '200': 2}
