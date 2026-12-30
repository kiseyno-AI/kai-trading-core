from datetime import datetime
from zoneinfo import ZoneInfo

from kis_mock.server import SYMBOLS
from kis_mock.trading import Ledger

KR = "/uapi/domestic-stock/v1/trading/"
US = "/uapi/overseas-stock/v1/trading/"
NOW = datetime(2026, 12, 18, 10, 15, 32, tzinfo=ZoneInfo("Asia/Seoul"))
ACCOUNT = {"CANO": "12345678", "ACNT_PRDT_CD": "01"}
BUY = {**ACCOUNT, "PDNO": "000001", "ORD_DVSN": "00", "ORD_QTY": "8", "ORD_UNPR": "10000"}


def test_buy_and_sell_are_visible_in_holdings_and_cash():
    ledger = Ledger(SYMBOLS)
    order = ledger.request(KR + "order-cash", "TTTC0012U", BUY, NOW)
    assert order["output"]["ORD_TMD"] == "101532"
    ledger.request(KR + "order-cash", "TTTC0011U", {**BUY, "ORD_QTY": "2"}, NOW)
    result = ledger.request(KR + "inquire-balance", "TTTC8434R", ACCOUNT, NOW)
    assert result["output1"][0]["hldg_qty"] == "6"
    assert result["output2"][0]["dnca_tot_amt"] == "99940000"


def test_open_buy_reserves_cash_and_partial_cancel_and_revise_release_it():
    ledger = Ledger(SYMBOLS)
    placed = ledger.request(KR + "order-cash", "TTTC0012U", BUY, NOW, fill="partial")
    odno = placed["output"]["ODNO"]
    query = {**ACCOUNT, "ODNO": odno}
    cancel = {**ACCOUNT, "KRX_FWDG_ORD_ORGNO": "00001", "ORGN_ODNO": odno, "ORD_DVSN": "00",
              "RVSE_CNCL_DVSN_CD": "02", "ORD_QTY": "1", "ORD_UNPR": "0", "QTY_ALL_ORD_YN": "N"}
    capacity = ledger.request(KR + "inquire-psbl-order", "TTTC8908R", BUY, NOW)["output"]
    assert capacity["max_buy_qty"] == "9992"
    ledger.request(KR + "order-rvsecncl", "TTTC0013U", cancel, NOW)
    pending = ledger.request(KR + "inquire-psbl-rvsecncl", "TTTC0084R", query, NOW)
    assert pending["output"][0]["psbl_qty"] == "3"
    amend = {**cancel, "RVSE_CNCL_DVSN_CD": "01", "ORD_UNPR": "9900", "QTY_ALL_ORD_YN": "Y"}
    failed = ledger.request(KR + "order-rvsecncl", "TTTC0013U", {**amend, "ORD_UNPR": "99999999"}, NOW)
    assert failed["rt_cd"] == "1"
    changed = ledger.request(KR + "order-rvsecncl", "TTTC0013U", amend, NOW)
    assert changed["output"]["odno"] != odno
    assert ledger.request(KR + "order-rvsecncl", "TTTC0013U", cancel, NOW)["rt_cd"] == "1"
    original = ledger.request(KR + "inquire-daily-ccld", "TTTC0081R", query, NOW)["output1"][0]
    assert (original["tot_ccld_qty"], original["rmn_qty"], original["cncl_yn"]) == ("4", "0", "Y")
    result = ledger.request(KR + "inquire-account-balance", "CTRP6548R", ACCOUNT, NOW)
    assert result["output2"]["dncl_amt"] == "99930300"


def test_rejections_reservations_ioc_and_account_isolation():
    ledger = Ledger(SYMBOLS)
    for bad in [{"ORD_QTY": "-1"}, {"ORD_QTY": "0"}, {"ORD_UNPR": "nan"}, {"PDNO": "999999"}]:
        assert ledger.request(KR + "order-cash", "TTTC0012U", {**BUY, **bad}, NOW)["rt_cd"] == "1"
    assert ledger.request(KR + "order-cash", "TTTC0012U", BUY, NOW, fill="reject")["rt_cd"] == "1"
    assert ledger.request(KR + "order-cash", "TTTC0011U", BUY, NOW)["rt_cd"] == "1"
    ledger.request(KR + "order-cash", "TTTC0012U", {**BUY, "ORD_DVSN": "11"}, NOW, fill="partial")
    assert not ledger.request(KR + "inquire-psbl-rvsecncl", "TTTC0084R", ACCOUNT, NOW)["output"]
    sale = {**BUY, "ORD_QTY": "3"}
    ledger.request(KR + "order-cash", "TTTC0011U", sale, NOW, fill="open")
    assert ledger.request(KR + "order-cash", "TTTC0011U", sale, NOW)["rt_cd"] == "1"
    balance = ledger.request(KR + "inquire-balance", "TTTC8434R", ACCOUNT, NOW)
    assert balance["output1"][0]["ord_psbl_qty"] == "1"
    other = {**ACCOUNT, "ACNT_PRDT_CD": "02"}
    assert not ledger.request(KR + "inquire-balance", "TTTC8434R", other, NOW)["output1"]


def test_overseas_partial_buy_order_search_and_sale():
    ledger = Ledger(SYMBOLS)
    order = {**BUY, "OVRS_EXCG_CD": "NASD", "OVRS_ORD_UNPR": "12.35"}
    ledger.request(US + "order", "TTTT1002U", order, NOW, fill="partial")
    pending = ledger.request(US + "inquire-nccs", "TTTS3018R", ACCOUNT, NOW)
    assert pending["output"][0]["nccs_qty"] == "4"
    capacity = ledger.request(US + "inquire-psamount", "TTTS3007R", {**order, "ITEM_CD": BUY["PDNO"]}, NOW)
    assert capacity["output"]["ovrs_ord_psbl_amt"] == "99901.20"
    ledger.request(US + "order", "TTTT1006U", {**order, "ORD_QTY": "2"}, NOW)
    filled = ledger.request(US + "inquire-ccnl", "TTTS3035R", {**ACCOUNT, "SLL_BUY_DVSN": "01"}, NOW)
    assert [row["ft_ccld_qty"] for row in filled["output"]] == ["2"]
    balance = ledger.request(US + "inquire-balance", "TTTS3012R", {**ACCOUNT, "OVRS_EXCG_CD": "NAS"}, NOW)
    assert balance["output1"][0]["ovrs_cblc_qty"] == "2"


def test_paper_fills_paginate_and_filter_by_date():
    ledger = Ledger(SYMBOLS)
    for symbol in SYMBOLS[:21]:
        ledger.request(KR + "order-cash", "VTTC0012U", {**BUY, "PDNO": symbol}, NOW)
    first = ledger.request(KR + "inquire-daily-ccld", "VTTC0081R", ACCOUNT, NOW)
    assert len(first["output1"]) == 15 and first["tr_cont"] == "M"
    query = {**ACCOUNT, "CTX_AREA_NK100": first["ctx_area_nk100"]}
    last = ledger.request(KR + "inquire-daily-ccld", "VTTC0081R", query, NOW)
    assert len(last["output1"]) == 6
    assert not {row["odno"] for row in first["output1"]} & {row["odno"] for row in last["output1"]}
    query = {**ACCOUNT, "INQR_STRT_DT": "20261219"}
    assert not ledger.request(KR + "inquire-daily-ccld", "VTTC0081R", query, NOW)["output1"]
    balance = ledger.request(KR + "inquire-balance", "VTTC8434R", ACCOUNT, NOW)
    assert len(balance["output1"]) == 20
    assert balance["output2"][0]["pchs_amt_smtl_amt"] == str(21 * 80000)


def test_venue_specific_orders_share_domestic_inventory():
    ledger = Ledger(SYMBOLS)
    ledger.request(KR + "order-cash", "TTTC0012U", BUY, NOW)
    nxt = {**BUY, "EXCG_ID_DVSN_CD": "NXT", "ORD_QTY": "3"}
    ledger.request(KR + "order-cash", "TTTC0011U", nxt, NOW)
    ledger.request(KR + "order-cash", "TTTC0011U", nxt, NOW, fill="open")
    assert ledger.request(KR + "order-cash", "TTTC0011U", {**BUY, "ORD_QTY": "3"}, NOW)["rt_cd"] == "1"
    inventory = ledger.request(KR + "inquire-balance", "TTTC8434R", ACCOUNT, NOW)
    row, = inventory["output1"]
    assert (row["hldg_qty"], row["ord_psbl_qty"]) == ("5", "2")
    assert (row["thdt_buyqty"], row["thdt_sll_qty"]) == ("8", "3")
    assert inventory["output2"][0]["thdt_sll_amt"] == "30000"
    venue = ledger.request(KR + "inquire-daily-ccld", "TTTC0081R", nxt, NOW)
    assert {row["excg_id_dvsn_cd"] for row in venue["output1"]} == {"NXT"}


def test_overnight_unfilled_day_orders_expire_and_free_reserved_cash():
    ledger = Ledger(SYMBOLS)
    ledger.request(KR + "order-cash", "TTTC0012U", BUY, NOW, fill="open")
    next_session = NOW.replace(day=21)
    pending = ledger.request(KR + "inquire-psbl-rvsecncl", "TTTC0084R", ACCOUNT, next_session)
    assert not pending["output"]
    capacity = ledger.request(KR + "inquire-psbl-order", "TTTC8908R", BUY, next_session)
    assert capacity["output"]["ord_psbl_cash"] == "100000000"


def test_market_price_and_oversubscription_race():
    from concurrent.futures import ThreadPoolExecutor

    ledger = Ledger(SYMBOLS)
    market = {**BUY, "ORD_DVSN": "01", "ORD_UNPR": "0", "ORD_QTY": "7000"}

    def submit(_):
        return ledger.request(KR + "order-cash", "TTTC0012U", market, NOW)

    with ThreadPoolExecutor(max_workers=2) as executor:
        results = list(executor.map(submit, range(2)))
    assert sorted(result.get("rt_cd", "0") for result in results) == ["0", "1"]
    fills = ledger.request(KR + "inquire-daily-ccld", "TTTC0081R", ACCOUNT, NOW)
    assert fills["output1"][0]["avg_prvs"] == "10010"


def test_best_and_after_hours_divisions_match_quote_prices():
    ledger = Ledger(SYMBOLS)
    for division, expected in (("03", "10020"), ("05", "9910"), ("06", "10010"), ("07", "10030")):
        order = {**BUY, "ORD_DVSN": division, "ORD_UNPR": "10030" if division == "07" else "0"}
        response = ledger.request(KR + "order-cash", "TTTC0012U", order, NOW)
        query = {**ACCOUNT, "ODNO": response["output"]["ODNO"]}
        row = ledger.request(KR + "inquire-daily-ccld", "TTTC0081R", query, NOW)["output1"][0]
        assert row["avg_prvs"] == expected
    for division in ("99", "00", "07"):
        bad = {**BUY, "ORD_DVSN": division, "ORD_UNPR": "0"}
        assert ledger.request(KR + "order-cash", "TTTC0012U", bad, NOW)["rt_cd"] == "1"


def test_four_model_roundtrips_keep_distinct_receipts_and_requested_limit_prices():
    ledger = Ledger(SYMBOLS)
    assert len(set(SYMBOLS)) == len(SYMBOLS) == 100
    numbers = set()
    for symbol, price in (("069500", 10005), ("114260", 12605), ("122630", 11305),
                          ("005930", 10000), ("000660", 10000)):
        for tr_id in ("TTTC0012U", "TTTC0011U"):
            params = {**BUY, "PDNO": symbol, "ORD_UNPR": str(price)}
            number = ledger.request(KR + "order-cash", tr_id, params, NOW)["output"]["ODNO"]
            assert number not in numbers
            numbers.add(number)
            query = {**ACCOUNT, "ODNO": number}
            row, = ledger.request(KR + "inquire-daily-ccld", "TTTC0081R", query, NOW)["output1"]
            assert (row["pdno"], row["tot_ccld_qty"], row["tot_ccld_amt"]) == (symbol, "8", str(8 * price))
    balance = ledger.request(KR + "inquire-balance", "TTTC8434R", ACCOUNT, NOW)
    assert not balance["output1"]
    assert balance["output2"][0]["dnca_tot_amt"] == "100000000"


def test_domestic_off_tick_orders_are_rejected_before_reserving_cash():
    ledger = Ledger(SYMBOLS)
    for symbol, price in (("005930", "10005"), ("069500", "10001"), ("000660", "20010")):
        order = {**BUY, "PDNO": symbol, "ORD_UNPR": price}
        assert ledger.request(KR + "order-cash", "TTTC0012U", order, NOW, fill="open")["rt_cd"] == "1"
    assert ledger.request(KR + "inquire-psbl-order", "TTTC8908R", BUY, NOW)["output"]["max_buy_qty"] == "10000"


def test_preopen_and_best_sell_share_valid_bids_at_band_boundary(monkeypatch):
    monkeypatch.setattr("kis_mock.trading.price_for", lambda _: 500000)
    ledger = Ledger(SYMBOLS)
    for tr_id, division, expected in (("TTTC0012U", "05", "499500"), ("TTTC0011U", "03", "499500")):
        order = {**BUY, "ORD_DVSN": division, "ORD_UNPR": "0"}
        response = ledger.request(KR + "order-cash", tr_id, order, NOW)
        query = {**ACCOUNT, "ODNO": response["output"]["ODNO"]}
        row, = ledger.request(KR + "inquire-daily-ccld", "TTTC0081R", query, NOW)["output1"]
        assert row["avg_prvs"] == expected
