from fastapi.testclient import TestClient

from kis_mock.server import create_app


def test_etf_benchmark_and_nav_follow_the_domestic_tape():
    path = '/uapi/etfetn/v1/quotations/inquire-price'
    headers = {'tr_id': 'FHPST02400000'}
    with TestClient(create_app(latency=False)) as client:
        for symbol, code, name in (
            ('069500', '2001', 'KOSPI200'), ('122630', '2001', 'KOSPI200'),
            ('114260', '9201', 'MKF 국고채지수(총수익)'),
        ):
            params = {'FID_INPUT_ISCD': symbol, 'FID_COND_MRKT_DIV_CODE': 'J'}
            response = client.get(path, params=params, headers=headers)
            assert response.status_code == 200 and response.json()['rt_cd'] == '0'
            row = response.json()['output']
            assert row['etf_trgt_nmix_bstp_code'] == code
            assert row['etf_rprs_bstp_kor_isnm'] == name
            assert row['bstp_kor_isnm'] == 'ETF(실물복제/수익증권)'
            risk = client.get('/uapi/domestic-stock/v1/quotations/inquire-price-2',
                              params=params, headers={'tr_id': 'FHPST01010000'}).json()['output']
            assert row['stck_prpr'] == risk['stck_prpr']
            assert row['stck_prdy_clpr'] == risk['stck_prdy_clpr']
            assert row['nav'] == risk['stck_prpr'] + '.00'
            assert row['prdy_last_nav'] == risk['stck_prdy_clpr'] + '.00'
            assert row['nav_prdy_ctrt'] == row['prdy_ctrt'] == risk['prdy_ctrt']
        assert client.get(path, params=params, headers={'tr_id': 'FHKST01010100'}).status_code == 400
        for invalid in ({'FID_INPUT_ISCD': '069500'}, {'FID_COND_MRKT_DIV_CODE': 'J'},
                        dict(params, FID_INPUT_ISCD='005930'), dict(params, FID_COND_MRKT_DIV_CODE='U')):
            assert client.get(path, params=invalid, headers=headers).json()['rt_cd'] == '1'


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


def test_lab_clock_advances_broker_dates_without_losing_positions():
    path = '/uapi/domestic-stock/v1/trading/'
    account = {'CANO': '12345678', 'ACNT_PRDT_CD': '01'}
    order = dict(account, PDNO='069500', ORD_UNPR='10005', ORD_QTY='2', ORD_DVSN='00')
    app = create_app(latency=False)
    with TestClient(app) as client:
        assert client.post('/__lab/clock', json={'as_of': '2027-01-04T10:00:00'}).status_code == 422
        for day, tr_id in [('04', 'TTTC0012U'), ('11', 'TTTC0011U')]:
            as_of = f'2027-01-{day}T10:15:32+09:00'
            assert client.post('/__lab/clock', json={'as_of': as_of}).json() == {'as_of': as_of}
            placed = client.post(path + 'order-cash', headers={'tr_id': tr_id}, json=order).json()
            assert placed['output']['ORD_TMD'] == '101532'
            query = dict(account, ODNO=placed['output']['ODNO'])
            page = client.get(path + 'inquire-daily-ccld', headers={'tr_id': 'TTTC0081R'}, params=query)
            row, = page.json()['output1']
            assert row['ord_dt'] == '202701' + day
            assert row['tot_ccld_qty'] == '2'
        back = {'as_of': '2027-01-04T10:00:00+09:00'}
        assert client.post('/__lab/clock', json=back).status_code == 409
        client.post('/__lab/reset')
        assert app.state.lab.fixed_time is None
        assert client.post('/__lab/clock', json=back).status_code == 200
