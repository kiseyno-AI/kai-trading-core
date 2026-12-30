import hashlib
import json
from datetime import date, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest

from app.krx_archive import dual_prices, forward_prices, guard_features
from app.krx_archive.access import KST
from app.krx_archive.dual_prices import read_flows, read_fund
from app.krx_archive.guard_features import session_timing

DAY = date(2026, 12, 24)


def test_fund_only_uses_matching_leverage_quote(monkeypatch):
    row = {
        "localTradedAt": DAY.isoformat(), "openPrice": "30,000", "highPrice": "33,000",
        "lowPrice": "29,000", "closePrice": "31,000", "compareToPreviousClosePrice": "1,000",
        "accumulatedTradingVolume": "50,000", "compareToPreviousPrice": {"code": "2"},
    }

    def fund(client, code):
        assert code == "122630"
        return [row]

    monkeypatch.setattr(forward_prices, "_fund", fund)
    assert read_fund(DAY) == (30000, 31000)
    row["localTradedAt"] = "2026-12-23"
    with pytest.raises(ValueError):
        read_fund(DAY)


@pytest.fixture
def market(monkeypatch):
    stamp = datetime(2026, 12, 24, 20, 12, tzinfo=KST)
    monkeypatch.setattr(guard_features, "MIN_BREADTH", 2)
    monkeypatch.setattr(guard_features, "now", lambda: stamp.replace(hour=22))
    closes = {"KOSPI-005930": 1000, "KOSPI-000660": 2000, "KOSPI-005935": 1500}
    rows = []
    for name, close in closes.items():
        value = SimpleNamespace(
            market_date=DAY, scope_key=name[6:], captured_at=stamp, created_at=stamp, updated_at=stamp,
            payload={"close_price": close, "market_cap": close * 100, "listed_shares": 100, "volume": 3},
        )
        bar = SimpleNamespace(
            captured_at=stamp, low_price=close - 5, high_price=close + 5, open_price=close - 5,
            close_price=close, volume=3, turnover=close * 3,
        )
        rows.append((value, bar, None))
    monkeypatch.setattr(guard_features, "_read", lambda *_: rows)
    return closes, rows


def test_only_opted_in_timing_reports_verified_common_turnover(market):
    closes, rows = market
    assert "turnover" not in session_timing(DAY, closes)
    assert session_timing(DAY, closes, include_turnover=True)["turnover"] == 9000
    rows[0][1].turnover = 10**9
    assert session_timing(DAY, closes, include_turnover=True)["turnover"] is None


@pytest.fixture
def feeds(monkeypatch, market):
    monkeypatch.setattr(dual_prices, "now", lambda: datetime(2026, 12, 29, 7, tzinfo=KST))
    stamp = datetime(2026, 12, 24, 20, 31, tzinfo=KST)
    row = SimpleNamespace(
        captured_at=stamp, created_at=stamp, updated_at=stamp,
        payload={
            "market": "KOSPI", "window_start_date": DAY.isoformat(), "window_end_date": DAY.isoformat(),
            "investor_groups": [
                {"investor_type": "외국인", "net_value": -300, "buy_value": 100, "sell_value": 400},
                {"investor_type": "기타외국인", "net_value": 10, "buy_value": 30, "sell_value": 20},
            ],
        },
    )
    db = MagicMock()
    db.scalar.return_value = "on"
    db.execute.return_value.all.return_value = [(row,)]
    session = MagicMock()
    session.return_value.__enter__.return_value = db
    monkeypatch.setattr("app.db.IsolatedSessionLocal", session)
    data = {
        "dates": ["2026-12-23", "2026-12-24", "2026-12-28"],
        "series": {"fut_foreign": [-2547, 637.0, -200]},
        "asof": {"futures": {"date": "2026-12-28", "fetched_at": "2026-12-28T21:04:01+09:00", "prov": []}},
        "futures_mismatch_days": 0,
    }
    calls = []

    def response(_self, request):
        calls.append(str(request.url))
        return httpx.Response(200, content=json.dumps(data).encode())

    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", response)
    return market[0], row, data, calls


def test_read_flows_pairs_verified_turnover_with_exact_session(feeds):
    closes, _, data, calls = feeds
    assert read_flows(DAY, closes) == {
        "futures_sha256": hashlib.sha256(json.dumps(data).encode()).hexdigest(),
        "date": "2026-12-24", "turnover": 9000, "foreign_spot": -290, "foreign_futures": 637,
        "source_fetched_at": "2026-12-28T21:04:01+09:00",
    }
    assert calls == ["https://raw.githubusercontent.com/Jaey27/kr-flow-dashboard/main/data/flows.json"]


@pytest.mark.parametrize("bad", ["incomplete", "mismatch", "premature", "duplicate", "wrong_day", "invalid"])
def test_rejects_unconfirmed_spot_before_any_http(feeds, bad):
    closes, row, _, calls = feeds
    groups = row.payload["investor_groups"]
    if bad == "incomplete":
        groups.pop()
    elif bad == "mismatch":
        groups[0]["net_value"] += 1
    elif bad == "premature":
        row.captured_at = row.captured_at.replace(hour=19)
    elif bad == "duplicate":
        groups.append(groups[0])
    elif bad == "wrong_day":
        row.payload["window_start_date"] = "2026-12-23"
    else:
        groups[0]["net_value"] = None
    with pytest.raises(ValueError):
        read_flows(DAY, closes)
    assert not calls


@pytest.mark.parametrize(
    "bad", [
        {"prov": ["2026-12-24"]}, {"prov": [{}]}, {"date": "2026-12-23"},
        {"date": "2026-12-27"}, {"fetched_at": "2026-12-29T08:00:00+09:00"},
        {"fetched_at": "2026-12-28T20:30:01"},
    ]
)
def test_rejects_unconfirmed_futures_metadata(feeds, bad):
    closes, _, data, _ = feeds
    data["asof"]["futures"].update(bad)
    with pytest.raises(ValueError):
        read_flows(DAY, closes)


@pytest.mark.parametrize("bad", [None, 52.5, True, float("inf"), "0"])
def test_rejects_absent_or_malformed_contracts(feeds, bad):
    closes, _, data, _ = feeds
    data["series"]["fut_foreign"][1] = bad
    with pytest.raises(ValueError):
        read_flows(DAY, closes)


def test_accepts_real_zero_and_rejects_conflicting_or_duplicate_days(feeds):
    closes, _, data, _ = feeds
    data["series"]["fut_foreign"][1] = 0
    assert read_flows(DAY, closes)["foreign_futures"] == 0
    data["futures_mismatch_days"] = 1
    with pytest.raises(ValueError):
        read_flows(DAY, closes)
    data["futures_mismatch_days"] = 0
    data["dates"][0] = DAY.isoformat()
    with pytest.raises(ValueError):
        read_flows(DAY, closes)


def test_rejects_oversize_body_and_propagates_http_error(feeds, monkeypatch):
    closes, _, data, _ = feeds
    data["oversize"] = " " * 6_000_000
    with pytest.raises(ValueError, match="oversize"):
        read_flows(DAY, closes)
    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", lambda *_: httpx.Response(503))
    with pytest.raises(httpx.HTTPStatusError):
        read_flows(DAY, closes)


def test_no_external_request_when_read_only_not_confirmed(feeds, monkeypatch):
    closes, _, _, calls = feeds
    session = MagicMock()
    session.return_value.__enter__.return_value.scalar.return_value = "off"
    monkeypatch.setattr("app.db.IsolatedSessionLocal", session)
    with pytest.raises(ValueError, match="read-only"):
        read_flows(DAY, closes)
    assert not calls


def test_no_external_request_without_verified_common_turnover(feeds, market):
    closes, _, _, calls = feeds
    market[1][0][1].turnover = 10**9
    with pytest.raises(ValueError, match="turnover"):
        read_flows(DAY, closes)
    assert not calls
