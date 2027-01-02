import asyncio
from datetime import datetime, timedelta
from unittest.mock import ANY, Mock

import pytest

from app.core.settings import settings
from app.krx_archive import daily_broker, forward_book

NOW = datetime.fromisoformat("2027-01-04T10:00:08.500+09:00")
START, END = NOW - timedelta(seconds=8), NOW + timedelta(seconds=45)
SYMBOLS = ("069500", "122630", "114260")


def response(symbol):
    return {
        "rt_cd": "0",
        "output1": {
            "aspr_acpt_hour": "100008",
            "askp1": "50005",
            "bidp1": "50000",
            "askp_rsqn1": "0",
            "bidp_rsqn1": "17",
        },
        "output2": {"stck_shrn_iscd": symbol, "new_mkop_cls_code": "20"},
    }


@pytest.fixture
def quotes(monkeypatch):
    monkeypatch.setattr(settings, "kis_use_mock", False)
    monkeypatch.setattr(settings, "kis_app_key", "dummy")
    monkeypatch.setattr(settings, "kis_app_secret", "dummy")
    monkeypatch.setattr(forward_book, "now", lambda: NOW)
    fetch = Mock(side_effect=lambda api, params, guard, before_send: (response(params["FID_INPUT_ISCD"]), {}))
    monkeypatch.setattr(daily_broker, "_get", fetch)
    return fetch


def test_order_book_records_zero_size_without_fabricating_liquidity(quotes):
    result = asyncio.run(forward_book.sample(START, END))
    assert result == {
        symbol: {
            "bid": 50000,
            "ask": 50005,
            "bid_size": 17,
            "ask_size": 0,
            "observed": "2027-01-04T10:00:08+09:00",
            "received": NOW.isoformat(),
        }
        for symbol in SYMBOLS
    }
    assert quotes.call_count == 3
    for symbol in SYMBOLS:
        quotes.assert_any_call(
            "inquire-asking-price-exp-ccn",
            {"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": symbol},
            ANY,
            before_send=ANY,
        )


def test_only_valid_current_books_are_reported(quotes):
    stale, future, halted = map(response, SYMBOLS)
    stale["output1"]["aspr_acpt_hour"] = "100003"
    future["output1"]["aspr_acpt_hour"] = "100009"
    halted["output2"]["temp_stop_yn"] = "Y"
    quotes.side_effect = [(v, {}) for v in (stale, future, halted)]
    result = asyncio.run(forward_book.sample(START, END))
    assert [result[s]["error"] for s in SYMBOLS] == ["stale", "stale", "suspended"]


def test_bad_payloads_are_isolated_and_not_copied(quotes):
    wrong, crossed, invalid = map(response, SYMBOLS)
    wrong["output2"]["stck_shrn_iscd"] = "005930"
    crossed["output1"]["bidp1"] = "50010"
    invalid["output1"]["askp_rsqn1"] = "-10"
    quotes.side_effect = [(v, {}) for v in (wrong, crossed, invalid)]
    assert asyncio.run(forward_book.sample(START, END)) == {
        symbol: {"error": "malformed"} for symbol in SYMBOLS
    }


def test_errors_and_timeouts_do_not_erase_other_observations(quotes):
    def fetch(api, params, guard, before_send):
        symbol = params["FID_INPUT_ISCD"]
        guard()
        before_send()
        if symbol == "069500":
            raise ValueError("sensitive data")
        if symbol == "122630":
            raise TimeoutError()
        return response(symbol), {}

    quotes.side_effect = fetch
    result = asyncio.run(forward_book.sample(START, NOW + timedelta(seconds=1)))
    assert result["069500"] == {"error": "unavailable"}
    assert result["122630"] == {"error": "timeout"}
    assert result["114260"]["bid"] == 50000
    assert quotes.call_count == 3


def test_no_fetch_outside_window_or_on_unexpected_host(quotes, monkeypatch):
    for bounds in ((START, NOW), (END, END + timedelta(minutes=1))):
        result = asyncio.run(forward_book.sample(*bounds))
        assert all(row == {"error": "outside_window"} for row in result.values())
    monkeypatch.setattr(settings, "kis_base_url", "https://example.invalid")
    assert all(
        row == {"error": "unconfigured"} for row in asyncio.run(forward_book.sample(START, END)).values()
    )
    quotes.assert_not_called()


def test_off_tick_prices_vi_and_auction_are_not_immediate_liquidity(quotes):
    off_tick, vi, auction = map(response, SYMBOLS)
    off_tick["output1"]["askp1"] = "50001"
    vi["output2"]["vi_cls_code"] = "Y"
    auction["output1"]["antc_mkop_cls_code"] = "311"
    quotes.side_effect = [(v, {}) for v in (off_tick, vi, auction)]
    result = asyncio.run(forward_book.sample(START, END))
    assert [result[s]["error"] for s in SYMBOLS] == ["malformed", "suspended", "suspended"]
