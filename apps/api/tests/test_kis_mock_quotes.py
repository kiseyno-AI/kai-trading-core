"""Contract checks at the synthetic KIS market-data boundary."""
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from kis_mock.quotes import QUOTE_ROUTES, price_for, quote_payload
from kis_mock.server import SYMBOLS


KR = '/uapi/domestic-stock/v1/quotations/'
US = '/uapi/overseas-price/v1/quotations/'
NOW = datetime(2026, 12, 18, 10, 15, 32, tzinfo=ZoneInfo('Asia/Seoul'))


def fetch(path: str, **params: str) -> dict:
    return quote_payload(path, params, SYMBOLS, NOW)


def test_quote_uses_kis_units_and_differentiates_risk_endpoint():
    price = fetch(KR + 'inquire-price', FID_INPUT_ISCD='000008')['output']
    risk = fetch(KR + 'inquire-price-2', FID_INPUT_ISCD='000008')['output']
    assert price_for('000008') == 10080
    assert price['stck_prpr'] == risk['stck_prpr'] == '10080'
    assert price['stck_shrn_iscd'] == '000008'
    assert price['stck_lwpr'] == risk['stck_lwpr'] == '9880'
    assert price['stck_hgpr'] == '10280'
    assert price['prdy_vrss'] == '100'
    assert risk['stck_prdy_clpr'] == '9980'
    assert risk['low_current_yn'] == risk['sltr_yn'] == risk['short_over_yn'] == 'N'
    assert 'low_current_yn' not in price


@pytest.mark.parametrize("path", QUOTE_ROUTES)
def test_every_registered_route_builds_an_isolated_body(path):
    params = {'FID_INPUT_ISCD': '069500', 'FID_COND_MRKT_DIV_CODE': 'J'} if '/etfetn/' in path else {}
    body = fetch(path, **params)
    assert body.get('output') or body.get('output1') or body.get('output2')
    assert body == fetch(path, **params)
    assert 'rt_cd' not in body


def test_unknown_routes_never_fall_back_to_a_success():
    with pytest.raises(KeyError):
        fetch('/uapi/domestic-stock/v1/quotations/not-real')


def test_batch_book_and_minute_bind_to_price():
    symbol = SYMBOLS[-1]
    quote = fetch(KR + 'inquire-price', FID_INPUT_ISCD=symbol)['output']
    book = fetch(KR + 'inquire-asking-price-exp-ccn', FID_INPUT_ISCD=symbol)['output1']
    minute = fetch(KR + 'inquire-time-itemchartprice', FID_INPUT_ISCD=symbol)
    batch = fetch(KR + 'intstock-multprice', FID_INPUT_ISCD_1=symbol, FID_INPUT_ISCD_2=SYMBOLS[0])['output']
    assert [x['inter_shrn_iscd'] for x in batch] == [symbol, SYMBOLS[0]]
    assert batch[0]['inter2_prpr'] == quote['stck_prpr'] == minute['output2'][0]['stck_prpr']
    assert batch[0]['inter2_askp'] == book['askp1']
    assert batch[0]['inter2_bidp'] == book['bidp1']
    assert int(book['askp10']) > int(book['askp1']) > int(book['bidp1']) > int(book['bidp10'])
    assert sum(int(book[f'askp_rsqn{i}']) for i in range(1, 11)) == int(book['total_askp_rsqn'])
    assert minute['output1']['acml_vol'] == quote['acml_vol']
    assert 'stck_lwpr' not in minute['output1']
    assert minute['output2'][0]['acml_tr_pbmn'] == quote['acml_tr_pbmn']
    assert minute['output2'][0]['stck_cntg_hour'] == '101500'


def test_market_snapshot_and_bar_bracket_agree():
    for code in ('0001', '1001'):
        index = fetch(KR + 'inquire-index-price', FID_INPUT_ISCD=code)['output']
        bar = fetch(KR + 'inquire-time-indexchartprice', FID_INPUT_ISCD=code)['output2'][0]
        assert bar['stck_bsop_date'] == '20261218'
        assert bar['bstp_nmix_prpr'] == index['bstp_nmix_prpr']
        assert bar['acml_tr_pbmn'] == index['acml_tr_pbmn']
        assert int(index['ascn_issu_cnt']) > int(index['down_issu_cnt'])


def test_history_respects_query_window_and_weekends():
    args = {'FID_INPUT_DATE_1': '20261211', 'FID_INPUT_DATE_2': '20261214'}
    bars = fetch(KR + 'inquire-daily-itemchartprice', **args)['output2']
    assert [row['stck_bsop_date'] for row in bars] == ['20261214', '20261211']
    holiday = fetch(KR + 'chk-holiday', BASS_DT='20261211')['output']
    assert [row['opnd_yn'] for row in holiday[:4]] == ['Y', 'N', 'N', 'Y']


def test_us_identity_and_minute_cross_midnight():
    params = {'EXCD': 'NAS', 'SYMB': 'AAPL'}
    quote = fetch(US + 'price', **params)['output']
    minute = fetch(US + 'inquire-time-itemchartprice', **params)
    book = fetch(US + 'inquire-asking-price', **params)
    assert minute['output1']['rsym'] == quote['rsym'] == book['output1']['rsym'] == 'DNASAAPL'
    row = minute['output2'][0]
    assert row['xymd'] == '20261217' and row['kymd'] == '20261218'
    assert row['last'] == quote['last']
    assert float(book['output2']['pbid1']) < float(quote['last']) < float(book['output2']['pask1'])


def test_intraday_bar_window_supports_exec_turnover_anchors():
    rows = fetch(KR + 'inquire-time-itemchartprice')['output2']
    assert [row['stck_cntg_hour'] for row in rows[:11]] == [f'10{m:02}00' for m in range(15, 4, -1)]
    assert int(rows[0]['acml_tr_pbmn']) - int(rows[10]['acml_tr_pbmn']) == 10000 * price_for(SYMBOLS[0])
    opening = NOW.replace(hour=9, minute=1)
    rows = quote_payload(KR + 'inquire-time-itemchartprice', {}, SYMBOLS, opening)['output2']
    assert [row['stck_cntg_hour'] for row in rows] == ['090100', '090000']


def test_only_lab_symbols_supported_including_us_aliases():
    assert len(set(SYMBOLS)) == 100
    for symbol in SYMBOLS:
        assert fetch(KR + 'inquire-price', FID_INPUT_ISCD=symbol)['output']['stck_shrn_iscd'] == symbol
    with pytest.raises(ValueError):
        fetch(KR + 'inquire-price', FID_INPUT_ISCD='999999')
    with pytest.raises(ValueError):
        fetch(KR + 'intstock-multprice', FID_INPUT_ISCD_1='999999')
    with pytest.raises(ValueError):
        fetch(US + 'price', SYMB='FAKE')
    assert price_for('AAPL') == price_for(SYMBOLS[0])
    assert price_for('MSFT') == price_for(SYMBOLS[1])


def test_daily_closes_match_previous_reference_even_for_historical_slice():
    bars = fetch(KR + 'inquire-daily-itemchartprice', FID_INPUT_DATE_1='20261217')
    last_only = fetch(KR + 'inquire-daily-itemchartprice', FID_INPUT_DATE_2='20261217')
    previous = fetch(KR + 'inquire-price-2')['output']['stck_prdy_clpr']
    assert bars['output2'][0]['stck_clpr'] == bars['output1']['stck_prpr']
    assert bars['output2'][1]['stck_clpr'] == last_only['output2'][0]['stck_clpr'] == previous
    assert fetch(US + 'dailyprice')['output2'][1]['clos'] == fetch(US + 'price')['output']['base']


def test_book_and_program_trade_normalization_inputs():
    book = fetch(KR + 'inquire-asking-price-exp-ccn')
    assert book['output1']['ntby_aspr_rsqn'] == '0'
    assert book['output2']['antc_cnpr'] == fetch(KR + 'inquire-price')['output']['stck_prpr']
    program = fetch(KR + 'program-trade-by-stock')['output'][0]
    assert int(program['whol_smtn_shnu_tr_pbmn']) - int(program['whol_smtn_seln_tr_pbmn']) == int(
        program['whol_smtn_ntby_tr_pbmn']
    )


def test_us_detail_and_ranking_use_documented_fields():
    detail = fetch(US + 'price-detail')['output']
    assert detail['perx'] and detail['pbrx'] and detail['epsx'] and detail['bpsx']
    assert detail['e_ordyn'] == 'Y' and 'ordy' not in detail
    base = '/uapi/overseas-stock/v1/ranking/'
    caps = fetch(base + 'market-cap')['output2']
    amounts = fetch(base + 'trade-pbmn')['output2']
    assert len(caps) == len(amounts) == 100
    assert caps[0]['mcap'] and amounts[0]['a_tamt']
    assert float(amounts[0]['pbid']) < float(amounts[0]['pask'])


@pytest.mark.parametrize('symbol', ['069500', '114260', '122630'])
def test_etf_cash_quotes_expose_five_won_ticks(symbol):
    price = fetch(KR + 'inquire-price', FID_INPUT_ISCD=symbol)['output']
    book = fetch(KR + 'inquire-asking-price-exp-ccn', FID_INPUT_ISCD=symbol)['output1']
    batch = fetch(KR + 'intstock-multprice', FID_INPUT_ISCD_1=symbol)['output'][0]
    assert price['aspr_unit'] == '5'
    assert book['askp1'] == batch['inter2_askp'] == str(int(price['stck_prpr']) + 5)
    assert book['bidp1'] == batch['inter2_bidp'] == str(int(price['stck_prpr']) - 5)


@pytest.mark.parametrize('symbol,mark,ask,bid', [
    ('005930', 2000, 2005, 1999), ('005930', 5000, 5010, 4995),
    ('005930', 20000, 20050, 19990), ('005930', 50000, 50100, 49950),
    ('005930', 200000, 200500, 199900), ('005930', 500000, 501000, 499500),
    ('069500', 2000, 2005, 1999),
])
def test_orderbook_walks_each_price_band(monkeypatch, symbol, mark, ask, bid):
    monkeypatch.setattr('kis_mock.quotes.price_for', lambda _: mark)
    book = fetch(KR + 'inquire-asking-price-exp-ccn', FID_INPUT_ISCD=symbol)['output1']
    batch = fetch(KR + 'intstock-multprice', FID_INPUT_ISCD_1=symbol)['output'][0]
    assert book['askp1'] == batch['inter2_askp'] == str(ask)
    assert book['bidp1'] == batch['inter2_bidp'] == str(bid)
    monkeypatch.setattr('kis_mock.quotes.price_for', lambda _: bid)
    lower = fetch(KR + 'inquire-asking-price-exp-ccn', FID_INPUT_ISCD=symbol)['output1']
    assert lower['askp2'] == str(ask)
