import json
from datetime import date
from unittest.mock import Mock

import pytest

from app.krx_archive.daily_fsc import collect_fsc


def envelope(rows, *, page=1, total=None, size=10000):
    body = {
        'pageNo': page,
        'numOfRows': size,
        'totalCount': len(rows) if total is None else total,
        'items': {'item': rows},
    }
    return json.dumps({'response': {'header': {'resultCode': '00'}, 'body': body}}).encode()


@pytest.fixture
def key_file(tmp_path):
    path = tmp_path / 'fsc.env'
    path.write_text('FSC_SERVICE_KEY=private-test-access')
    path.chmod(0o600)
    return path


RIGHT = {
    'basDt': '20261218',
    'issuCmpyKsdCustNo': '23',
    'crno': '0000000000000',
    'stckIssuCmpyNm': 'A',
    'stckIssuRcd': '002',
    'rgtExertRcd': '01',
    'rgtExertSttgDt': '20270111',
    'rgtExertEdDt': '',
}
MONDAY = date(2026, 12, 21)


def test_monday_collects_friday_reference_date_and_preserves_future_schedule(tmp_path, key_file):
    fetch = Mock(return_value=envelope([RIGHT]))
    result = collect_fsc(tmp_path, MONDAY, name='rights', credentials=key_file, fetch=fetch)
    assert result['source_day'] == '2026-12-18'
    assert result['rows'] == 1
    assert json.loads((tmp_path / 'rows.json').read_bytes()) == [RIGHT]
    url, params = fetch.call_args.args
    assert url == 'https://apis.data.go.kr/1160100/GetStocRighScheService_V2/getRighExerReasSche_V2'
    assert params['basDt'] == '20261218' and params['serviceKey'] == 'private-test-access'
    assert 'private-test-access' not in str(result)


BASIC = {
    'basDt': '20261218',
    'isinCd': 'KR7005930003',
    'itmsShrtnCd': '005930',
    'stckIssuCmpyNm': 'A',
    'lstgDt': '20100802',
    'lstgAbolDt': '',
    'issuStckCnt': '100',
}
ETF = {
    'basDt': '20261218',
    'isinCd': 'KR70000D0009',
    'srtnCd': '0000D0',
    'nav': '10000.00',
    'clpr': '10500',
    'mkp': '10200',
    'lopr': '10200',
    'hipr': '10600',
    'trqu': '22',
    'trPrc': '226500',
    'vs': '500',
    'fltRt': '5',
}
SECOND = dict(BASIC, isinCd='KR7000660001', itmsShrtnCd='000660')


def test_pages_are_matched_and_negative_stock_totals_are_isolated(tmp_path, key_file):
    fetch = Mock(
        side_effect=[
            envelope([BASIC], total=2, size=1),
            envelope([dict(SECOND, issuStckCnt='-3471')], total=2, page=2, size=1),
        ]
    )
    result = collect_fsc(tmp_path, MONDAY, name='basic', credentials=key_file, fetch=fetch)
    assert [c.args[1]['pageNo'] for c in fetch.call_args_list] == [1, 2]
    assert (result['rows'], result['review']) == (1, 1)
    assert json.loads((tmp_path / 'rows.json').read_bytes()) == [BASIC]
    assert json.loads((tmp_path / 'review.json').read_bytes())[0]['issuStckCnt'] == '-3471'


@pytest.mark.parametrize(
    'second',
    [
        envelope([SECOND], total=3, size=1, page=2),
        envelope([SECOND], total=2, size=1),
        envelope([BASIC], total=2, size=1, page=2),
        envelope([], total=2, size=1, page=2),
    ],
)
def test_no_publication_on_drift_repeat_or_missing_page(tmp_path, key_file, second):
    fetch = Mock(side_effect=[envelope([BASIC], total=2, size=1), second])
    with pytest.raises(ValueError):
        collect_fsc(tmp_path, MONDAY, name='basic', credentials=key_file, fetch=fetch)
    assert not (tmp_path / 'rows.json').exists()


@pytest.mark.parametrize(
    'raw',
    [
        envelope([dict(RIGHT, basDt='20261217')]),
        envelope([BASIC]),
        envelope([dict(RIGHT, issuCmpyKsdCustNo='private-test-access')]),
        b'{"response":{"body":{"totalCount":0}}}',
        b'{}',
    ],
)
def test_rejects_stale_malformed_and_echoed_credentials(tmp_path, key_file, raw):
    with pytest.raises(ValueError):
        collect_fsc(tmp_path, MONDAY, name='rights', credentials=key_file, fetch=lambda *_: raw)
    assert not (tmp_path / 'rows.json').exists()


def test_valid_empty_event_list_is_distinct_from_an_unavailable_snapshot(tmp_path, key_file):
    raw = envelope([])
    fetch = Mock(return_value=raw)
    result = collect_fsc(tmp_path, MONDAY, name='release', credentials=key_file, fetch=fetch)
    assert result['rows'] == 0
    with pytest.raises(ValueError):
        collect_fsc(tmp_path, MONDAY, name='etf', credentials=key_file, fetch=fetch)


@pytest.mark.parametrize(
    'raw', [b'<OpenAPI_ServiceResponse/>', b'{"response":{"header":{"resultCode":"22"}}}']
)
def test_quota_and_auth_failures_pause_the_portal(tmp_path, key_file, raw):
    with pytest.raises(RuntimeError):
        collect_fsc(tmp_path, MONDAY, name='rights', credentials=key_file, fetch=lambda *_: raw)


def test_etf_inactive_and_invalid_bars_cannot_look_like_trades(tmp_path, key_file):
    rows = [
        ETF,
        dict(ETF, srtnCd='069500', isinCd='KR7069500007', trqu='0', mkp='0', lopr='0', hipr='0'),
        dict(ETF, srtnCd='229200', isinCd='KR7229200001', clpr='40000'),
    ]
    result = collect_fsc(
        tmp_path, MONDAY, name='etf', credentials=key_file, fetch=Mock(return_value=envelope(rows))
    )
    assert (result['rows'], result['review']) == (1, 2)
    assert json.loads((tmp_path / 'rows.json').read_bytes())[0]['premium_pct'] == '5.000000'


def test_unsafe_key_file_never_reaches_provider(tmp_path, key_file):
    key_file.chmod(0o644)
    fetch = Mock()
    with pytest.raises(RuntimeError):
        collect_fsc(tmp_path, MONDAY, name='rights', credentials=key_file, fetch=fetch)
    fetch.assert_not_called()


def test_negative_balance_preserve_observation_for_review(tmp_path, key_file):
    release = {
        'basDt': '20261218',
        'isinCd': 'KR7005930003',
        'stckIssuCmpyNm': 'A',
        'rsrnDt': '20261218',
        'rsrnStckCnt': '10',
        'afrsRsqtCnt': '-10',
    }
    result = collect_fsc(
        tmp_path, MONDAY, name='release', credentials=key_file, fetch=Mock(return_value=envelope([release]))
    )
    assert result['review'] == 1 and result['rows'] == 0
    assert json.loads((tmp_path / 'review.json').read_bytes()) == [release]


def test_repeated_event_page_is_rejected_even_when_page_number_changes(tmp_path, key_file):
    fetch = Mock(side_effect=[envelope([RIGHT], total=2, size=1), envelope([RIGHT], total=2, size=1, page=2)])
    with pytest.raises(ValueError):
        collect_fsc(tmp_path, MONDAY, name='rights', credentials=key_file, fetch=fetch)


def test_first_session_after_korean_holiday_uses_prior_open_day(tmp_path, key_file):
    row = dict(RIGHT, basDt='20261224')
    result = collect_fsc(
        tmp_path,
        date(2026, 12, 28),
        name='rights',
        credentials=key_file,
        fetch=Mock(return_value=envelope([row])),
    )
    assert result['source_day'] == '2026-12-24'


def test_service_specific_error_does_not_pause_other_services(tmp_path, key_file):
    raw = b'{"response":{"header":{"resultCode":"10"}}}'
    with pytest.raises(ValueError):
        collect_fsc(tmp_path, MONDAY, name='rights', credentials=key_file, fetch=lambda *_: raw)


def test_empty_list_requests_recheck_but_quarantined_observations_do_not(tmp_path, key_file):
    result = collect_fsc(tmp_path, MONDAY, name='rights', credentials=key_file, fetch=Mock(return_value=envelope([])))
    assert result['confirm_empty'] is True


def test_linked_credentials_are_refused(tmp_path, key_file):
    link = tmp_path / 'link'
    link.symlink_to(key_file)
    fetch = Mock()
    with pytest.raises(RuntimeError):
        collect_fsc(tmp_path, MONDAY, name='stat', credentials=link, fetch=fetch)
    fetch.assert_not_called()


def test_etf_preserves_exchange_basis_and_full_day_value(tmp_path, key_file):
    # KODEX 200 on 2025-04-29. The preceding close was 34,200, not this day's base.
    row = dict(ETF, srtnCd='069500', isinCd='KR7069500007', basDt='20250429', mkp='33870', nav='34046.06',
               hipr='34185', lopr='33755', clpr='34005', vs='230', fltRt='.68',
               trqu='7061405', trPrc='240278893081')
    collect_fsc(tmp_path, date(2025, 4, 30), name='etf', credentials=key_file,
                fetch=Mock(return_value=envelope([row])))
    actual, = json.loads((tmp_path / 'rows.json').read_bytes())
    assert actual['base_price_krw'] == 33775
    assert actual['trPrc'] == '240278893081'


@pytest.mark.parametrize('change', [
    {'trPrc': '0'}, {'trPrc': '-1'}, {'vs': '10500'}, {'vs': '0'}, {'fltRt': '5.01'},
    {'fltRt': 'NaN'}, {'srtnCd': '229200'},
])
def test_invalid_exchange_evidence_is_quarantined_independently(tmp_path, key_file, change):
    bad = dict(ETF, srtnCd='069500', isinCd='KR7069500007') | change
    result = collect_fsc(tmp_path, MONDAY, name='etf', credentials=key_file,
                         fetch=Mock(return_value=envelope([ETF, bad])))
    assert (result['rows'], result['review']) == (1, 1)
    assert json.loads((tmp_path / 'review.json').read_bytes()) == [bad]


def test_verified_flat_quote_uses_own_close_as_reference(tmp_path, key_file):
    row = dict(ETF, vs='0', fltRt='0.00')
    collect_fsc(tmp_path, MONDAY, name='etf', credentials=key_file,
                fetch=Mock(return_value=envelope([row])))
    actual, = json.loads((tmp_path / 'rows.json').read_bytes())
    assert actual['base_price_krw'] == 10500
