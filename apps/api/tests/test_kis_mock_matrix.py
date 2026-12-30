"""Exercise the wire contract and fault injector on each supported REST path/TR pair."""

from time import monotonic

import pytest
from fastapi.testclient import TestClient

from kis_mock.quotes import QUOTE_ROUTES
from kis_mock.server import AUTH, SYMBOLS, create_app
from kis_mock.trading import KR, TRADING_ROUTES, US

ACCOUNT = {"CANO": "00000001", "ACNT_PRDT_CD": "01"}
KR_ORDER = {**ACCOUNT, "PDNO": SYMBOLS[0], "ORD_QTY": "4", "ORD_DVSN": "00",
            "ORD_UNPR": "14300", "EXCG_ID_DVSN_CD": "KRX"}
US_ORDER = {**ACCOUNT, "PDNO": "AAPL", "ORD_QTY": "4", "ORD_DVSN": "00",
            "OVRS_ORD_UNPR": "143.00", "OVRS_EXCG_CD": "NASD", "ORD_SVR_DVSN_CD": "0"}
ROUTES = {**dict.fromkeys(AUTH, ("",)), **TRADING_ROUTES, **QUOTE_ROUTES}
CASES = [(path, tr_id) for path, variants in ROUTES.items() for tr_id in variants]
AUTH_RESULT = {
    "/oauth2/Approval": "approval_key", "/oauth2/tokenP": "access_token",
    "/oauth2/revokeP": "code", "/uapi/hashkey": "HASH",
}


def _quote(path):
    action = path.rsplit("/", 1)[-1]
    if path == "/uapi/etfetn/v1/quotations/inquire-price":
        return {"FID_INPUT_ISCD": "069500", "FID_COND_MRKT_DIV_CODE": "J"}
    dates = {"FID_INPUT_DATE_1": "20261201", "FID_INPUT_DATE_2": "20261215", "FID_PERIOD_DIV_CODE": "D"}
    if action == "inquire-daily-chartprice":
        return {**dates, "FID_INPUT_ISCD": "SPX", "FID_COND_MRKT_DIV_CODE": "N"}
    if "/overseas-" in path:
        return {"AUTH": "", "EXCD": "NAS", "SYMB": "AAPL", "BYMD": "20261215", "GUBN": "0"}
    if action == "investor-trend-estimate":
        return {"MKSC_SHRN_ISCD": SYMBOLS[0]}
    if action == "inquire-investor-time-by-market":
        return {"FID_INPUT_ISCD": "KSP", "FID_INPUT_ISCD_2": "0001"}
    if action == "chk-holiday":
        return {"BASS_DT": "20261215", "CTX_AREA_NK": "", "CTX_AREA_FK": ""}
    if action.startswith("search-"):
        return {"PDNO": SYMBOLS[0], "PRDT_TYPE_CD": "300"}
    if action == "intstock-multprice":
        return {"FID_INPUT_ISCD_1": SYMBOLS[0], "FID_COND_MRKT_DIV_CODE_1": "J"}
    if "/ranking/" in path or action == "volume-rank":
        return {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": "0000"}
    if "index" in action:
        return {**dates, "FID_COND_MRKT_DIV_CODE": "U", "FID_INPUT_ISCD": "0001"}
    return {**dates, "FID_INPUT_ISCD": SYMBOLS[0], "FID_COND_MRKT_DIV_CODE": "J",
            "FID_INPUT_HOUR_1": "103000", "FID_ORG_ADJ_PRC": "0"}


def _params(client, path, tr_id):
    if path in QUOTE_ROUTES:
        return _quote(path)
    if path == "/uapi/hashkey":
        return KR_ORDER
    if path in AUTH:
        if path == "/oauth2/Approval":
            return {"grant_type": "client_credentials", "appkey": "fixture", "secretkey": "fixture"}
        if path == "/oauth2/revokeP":
            return {"appkey": "fixture", "appsecret": "fixture", "token": "fixture"}
        return {"grant_type": "client_credentials", "appkey": "fixture", "appsecret": "fixture"}
    us = path.startswith(US)
    if path in (US + "order", KR + "order-cash", KR + "order-rvsecncl"):
        order = US_ORDER if us else KR_ORDER
        if tr_id.endswith(("0012U", "1002U")):
            return order
        buy_path = US + "order" if us else KR + "order-cash"
        buy_tr = tr_id[0] + ("TTT1002U" if us else "TTC0012U")
        cancel = path.endswith("rvsecncl")
        if cancel:
            response = client.post("/__lab/scenarios", json={"rules": [{"path": buy_path, "fill": "open"}]})
            assert response.status_code == 200
        placed = client.post(buy_path, json=order, headers={"tr_id": buy_tr}).json()["output"]
        if cancel:
            return {**ACCOUNT, "KRX_FWDG_ORD_ORGNO": placed["KRX_FWDG_ORD_ORGNO"], "ORGN_ODNO": placed["ODNO"],
                    "ORD_DVSN": "00", "RVSE_CNCL_DVSN_CD": "02", "QTY_ALL_ORD_YN": "Y",
                    "ORD_QTY": "4", "ORD_UNPR": "0", "EXCG_ID_DVSN_CD": "KRX"}
        return order
    if us:
        return {**ACCOUNT, "OVRS_EXCG_CD": "NASD", "ITEM_CD": "AAPL", "OVRS_ORD_UNPR": "143.00",
                "TR_CRCY_CD": "USD", "SORT_SQN": "DS", "SLL_BUY_DVSN": "00", "CCLD_NCCS_DVSN": "00",
                "ORD_STRT_DT": "20261201", "ORD_END_DT": "20261215", "CTX_AREA_FK200": "", "CTX_AREA_NK200": ""}
    return {**ACCOUNT, "PDNO": SYMBOLS[0], "ORD_UNPR": "14300", "ORD_DVSN": "00", "INQR_DVSN": "02",
            "SLL_BUY_DVSN_CD": "00", "CCLD_DVSN": "00", "INQR_STRT_DT": "20261201", "INQR_END_DT": "20261215",
            "CTX_AREA_FK100": "", "CTX_AREA_NK100": ""}


@pytest.mark.parametrize("path,tr_id", CASES)
def test_every_rest_variant_with_injected_failures_then_success(path, tr_id):
    with TestClient(create_app(latency=False)) as client:
        values = _params(client, path, tr_id)

        def send():
            if path in AUTH or path in (KR + "order-cash", US + "order", KR + "order-rvsecncl"):
                return client.post(path, headers={"tr_id": tr_id}, json=values)
            return client.get(path, headers={"tr_id": tr_id}, params=values)

        errors = {"business": 200, "throttle": 500, "http500": 500, "http429": 429, "unauthorized": 401}
        rules = [{"outcome": outcome} for outcome in (*errors, "empty", "malformed", "disconnect")]
        rules += [
            {"payload": {"custom": tr_id}},
            {"outcome": "timeout", "delay_ms": 1, "payload": {"late": True}},
            {"delay_ms": 1},
        ]
        loaded = client.post("/__lab/scenarios", json={
            "rules": [{"path": path, "tr_id": tr_id, **rule} for rule in rules]
        })
        assert loaded.status_code == 200, loaded.text
        for outcome, status in errors.items():
            response = send()
            assert response.status_code == status, outcome
            body = response.json()
            assert body["rt_cd"] == "1" and body["msg_cd"] and body["msg1"]
        assert send().json() == {}
        with pytest.raises(ValueError):
            send().json()
        # TestClient preserves the broken length but does not implement TCP disconnects.
        truncated = send()
        assert len(truncated.content) < int(truncated.headers["content-length"])
        assert send().json() == {"custom": tr_id}
        start = monotonic()
        assert send().json() == {"late": True}
        assert monotonic() - start >= 0.0009
        start = monotonic()
        response = send()
        assert monotonic() - start >= 0.0009
        assert response.status_code == 200
        body = response.json()
        if path in AUTH:
            assert body[AUTH_RESULT[path]]
        else:
            assert response.headers["tr_id"] == tr_id
            assert body["rt_cd"] == "0", body
            if path.endswith("/investor-trend-estimate"):
                assert body["output2"]
            else:
                assert "output" in body or "output1" in body
        assert client.get("/__lab/stats").json()["remaining_rules"] == 0


@pytest.mark.parametrize("path,tr_id", [
    (path, tr) for path, tr in CASES if path in (KR + "order-cash", KR + "order-rvsecncl", US + "order")
])
def test_lost_acknowledgement_still_has_a_single_reconcilable_order(path, tr_id):
    with TestClient(create_app(latency=False)) as client:
        values = _params(client, path, tr_id)
        us = path.startswith(US)
        cancel = path == KR + "order-rvsecncl"
        sell = tr_id.endswith(("0011U", "1001U", "1006U"))
        query = US + "inquire-ccnl" if us else KR + "inquire-daily-ccld"
        query_tr = tr_id[0] + ("TTS3035R" if us else "TTC0081R")

        def history():
            body = client.get(query, headers={"tr_id": query_tr}, params=ACCOUNT).json()
            return body["output" if us else "output1"]

        prior = history()
        assert len(prior) == int(sell or cancel)
        rules = [{"path": path, "tr_id": tr_id, "outcome": mode}
                 for mode in ("disconnect", "accepted_disconnect")]
        assert client.post("/__lab/scenarios", json={"rules": rules}).status_code == 200
        # Lost connection before broker acceptance must not create an order.
        assert client.post(path, headers={"tr_id": tr_id}, json=values).text == "{"
        assert history() == prior
        # An identical broken wire response after acceptance has a different ledger state.
        assert client.post(path, headers={"tr_id": tr_id}, json=values).text == "{"
        rows = history()
        if cancel:
            assert len(rows) == 1 and rows[0]["cncl_yn"] == "Y" and rows[0]["rmn_qty"] == "0"
        else:
            assert len(rows) == len(prior) + 1
            assert rows[0]["sll_buy_dvsn_cd"] == ("01" if sell else "02")
            assert rows[0]["ft_ccld_qty" if us else "tot_ccld_qty"] == values["ORD_QTY"]
