"""Virtual-only close to next-session transition. No data provider or broker required."""

import hashlib
import json
from datetime import datetime

import pytest

from app.krx_archive import dual_job as job
from app.krx_archive.access import KST


def save(path, value):
    data = json.dumps(value).encode()
    path.write_bytes(data)
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def env(tmp_path, monkeypatch):
    root, upstream = tmp_path / "dual", tmp_path / "guard"
    root.mkdir()
    upstream.mkdir()
    guard = save(upstream / "seed.json", {"history": [], "models": {}})
    prior = dict(latch=False, shield=True, relief=True, blocked=False)
    seed = dict(day="2026-12-24", guard_sha=guard, prior=prior, fit={}, flows=[{"date": "2026-12-24"}],
                fund=[65000, 64000])
    digest = save(root / "seed.json", seed)
    row = dict(date=seed["day"], stock_open=80000, stock_close=81495, bond_open=61500, bond_close=61580)
    pending = {"day": "2026-12-28", "signal_day": seed["day"], "captured": "2026-12-26T06:44:58+09:00"}
    source = dict(version=2, seed=guard, last=seed["day"], observations=[row], pending=pending, stocks=[{}])
    save(upstream / "ledger.json", source)
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 27, 6, tzinfo=KST))
    monkeypatch.setattr(job, "idle_snapshot", lambda path: {})
    monkeypatch.setattr(job, "baseline", lambda *a: {})
    monkeypatch.setattr(job, "signal", lambda *a: dict(
        broad=.186759, guard=True, day1=.07, leveraged_fraction=0., emergency=False, state=prior, reason=None,
    ))
    return dict(root=root, upstream=upstream, seed_sha=digest, live=tmp_path / "live")


def test_two_independent_paper_books_freeze_once(env):
    path = env["root"] / "ledger.json"
    assert job.run(**env) == "planned"
    raw = path.read_bytes()
    book = json.loads(raw)
    assert book["pending"]["day"] == "2026-12-28"
    assert set(book["accounts"]) == {"plain", "leveraged"}
    for name in book["accounts"]:
        assert book["accounts"][name]["start"] == 5_000_000
        assert book["pending"]["orders"][name][0]["shares"] == [1, 0, 14]
    assert job.run(**env) == "current"
    assert path.read_bytes() == raw


def next_close(env, monkeypatch):
    from app.krx_archive import dual_prices

    path = env["upstream"] / "ledger.json"
    src = json.loads(path.read_bytes())
    src["observations"].append(dict(src["observations"][0], date="2026-12-28"))
    src["last"] = "2026-12-28"
    src["pending"] = dict(day="2026-12-29", signal_day=src["last"], captured="2026-12-28T22:05:00+09:00")
    save(path, src)
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 28, 23, tzinfo=KST))
    monkeypatch.setattr(dual_prices, "read_fund", lambda day: (65000, 64000))
    monkeypatch.setattr(dual_prices, "read_flows", lambda day, closes, **kwargs: {"date": day.isoformat()})


def test_settle_once_after_close_preserves_both_sleeves(env, monkeypatch):
    assert job.run(**env) == "planned"
    next_close(env, monkeypatch)
    assert job.run(**env) == "planned"
    assert job.run(**env) == "current"
    book = json.loads((env["root"] / "ledger.json").read_bytes())
    assert len(book["records"]) == 1
    assert book["records"][0]["day"] == "2026-12-28"
    assert book["pending"]["slot"] == 1
    assert book["pending"]["day"] == "2026-12-29"
    for acct in book["accounts"].values():
        assert acct["lots"][0][1:4] == [1, 0, 14]
        assert acct["lots"][1][0] == 1_000_000


def test_expired_seed_never_retroactively_trades(env, monkeypatch):
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 28, 8, tzinfo=KST))
    assert job.run(**env) == "expired"
    next_close(env, monkeypatch)
    assert job.run(**env) == "planned"
    row = json.loads((env["root"] / "ledger.json").read_bytes())["records"][0]
    assert row["pending"] is None
    assert row["marks"]["combined"]["nav"] == 10_000_000


def test_missing_flow_preserves_fill_and_never_replays(env, monkeypatch):
    from app.krx_archive import dual_prices

    assert job.run(**env) == "planned"
    next_close(env, monkeypatch)

    def missing(*args, **kwargs):
        raise ValueError("missing data")

    monkeypatch.setattr(dual_prices, "read_flows", missing)
    assert job.run(**env) == "waiting_flow"
    path = env["root"] / "ledger.json"
    before = path.read_bytes()
    assert job.run(**env) == "waiting_flow"
    assert path.read_bytes() == before
    assert json.loads(before)["records"][0]["pending"]["slot"] == 0


def test_new_data_reads_yield_to_core(env, monkeypatch):
    assert job.run(**env) == "planned"
    next_close(env, monkeypatch)
    monkeypatch.setattr(job, "idle_snapshot", lambda path: None)
    assert job.run(**env) == "core_busy"
    assert not (env["root"] / "price-attempts.json").exists()


def test_changed_seed_or_reused_upstream_fails_closed(env):
    with pytest.raises(ValueError, match="separate"):
        job.run(**dict(env, root=env["upstream"]))
    with pytest.raises(ValueError, match="seed"):
        job.run(**dict(env, seed_sha="bad"))
    assert not (env["root"] / "ledger.json").exists()


def test_overnight_retries_cannot_exhaust_final_morning_read(env, monkeypatch):
    from app.krx_archive import dual_prices

    job.run(**env)
    next_close(env, monkeypatch)
    calls = []

    def delayed(day, closes, **kwargs):
        calls.append(job.now().hour)
        if job.now().hour != 7:
            raise ValueError("not published")
        return {"date": day.isoformat()}

    monkeypatch.setattr(dual_prices, "read_flows", delayed)
    for hour in range(7):
        monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 29, hour, tzinfo=KST))
        assert job.run(**env) == "waiting_flow"
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 29, 7, 35, tzinfo=KST))
    assert job.run(**env) == "planned"
    assert calls[-1] == 7


def test_missing_older_flow_does_not_starve_today(env, monkeypatch):

    job.run(**env)
    next_close(env, monkeypatch)
    path = env["root"] / "ledger.json"
    book = json.loads(path.read_bytes())
    book["flows"] = [{"date": "2026-12-23"}]
    save(path, book)
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 29, 7, 35, tzinfo=KST))
    assert job.run(**env) == "planned"
    assert json.loads(path.read_bytes())["flows"][-1]["date"] == "2026-12-28"


@pytest.mark.parametrize("prior_result", ["provisional", "mismatched", "ready"])
def test_latest_arrival_waits_for_the_prior_session_before_freezing(env, monkeypatch, prior_result):
    from app.krx_archive import dual_prices

    job.run(**env)
    next_close(env, monkeypatch)
    path = env["root"] / "ledger.json"
    save(path, dict(json.loads(path.read_bytes()), flows=[{"date": "2026-12-23"}]))
    upstream = env["upstream"] / "ledger.json"
    save(upstream, dict(json.loads(upstream.read_bytes()), stocks=[{"A": 1}, {"A": 2}]))
    prior_ready = prior_result == "ready"
    calls = []
    downloads = []

    def fetch(day, closes, *, archive):
        archive()
        calls.append((day.isoformat(), closes["A"]))
        if closes["A"] == 1 and not prior_ready and job.now().hour != 2:
            if prior_result == "mismatched":
                return {"date": "2026-12-28"}
            raise ValueError("prior day still provisional")
        return {"date": day.isoformat()}

    monkeypatch.setattr(dual_prices, "read_flows", fetch)
    monkeypatch.setattr(dual_prices, "read_futures_archive", lambda: downloads.append(1))
    assert job.run(**env) == ("planned" if prior_ready else "waiting_flow")
    assert calls == [("2026-12-28", 2), ("2026-12-24", 1)]
    assert len(downloads) == 1
    if not prior_ready:
        assert json.loads(path.read_bytes())["pending"] is None
        assert job.run(**env) == "waiting_flow"
        assert len(downloads) == 1
        monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 29, 2, 10, tzinfo=KST))
        monkeypatch.setattr(job, "idle_snapshot", lambda path: None)
        assert job.run(**env) == "core_busy"
        monkeypatch.setattr(job, "idle_snapshot", lambda path: {})
        assert job.run(**env) == "planned"
        assert calls[-1] == ("2026-12-24", 1)
    result = json.loads(path.read_bytes())
    assert result["pending"]["flow"] == {"date": "2026-12-28"}
    assert [row["date"] for row in result["flows"]] == ["2026-12-23", "2026-12-24", "2026-12-28"]
    assert job.run(**env) == "current"
    assert len(downloads) == (1 if prior_ready else 2)


@pytest.fixture
def prior_gap(env, monkeypatch):
    job.run(**env)
    next_close(env, monkeypatch)
    path = env["root"] / "ledger.json"
    book = json.loads(path.read_bytes())
    book.update(pending=None, last="2026-12-28", flows=[{"date": "2026-12-23"}, {"date": "2026-12-28"}])
    save(path, book)
    upstream = env["upstream"] / "ledger.json"
    save(upstream, dict(json.loads(upstream.read_bytes()), stocks=[{}, {}]))
    return path, book


def test_unpublished_prior_never_replaces_latest_or_delays_morning_fallback(env, monkeypatch, prior_gap):
    from app.krx_archive import dual_prices

    path, book = prior_gap
    attempts = []

    def unavailable(day, closes, **kwargs):
        attempts.append(day.isoformat())
        raise ValueError("not yet confirmed")

    monkeypatch.setattr(dual_prices, "read_flows", unavailable)
    for minute, expected in [(1, "waiting_flow"), (31, "planned")]:
        monkeypatch.setattr(job, "now", lambda m=minute: datetime(2026, 12, 29, 7, m, tzinfo=KST))
        assert job.run(**env) == expected
    assert attempts == ["2026-12-24", "2026-12-24"]
    assert json.loads(path.read_bytes())["flows"] == book["flows"]


def test_busy_core_at_final_deadline_uses_only_stored_inputs(env, monkeypatch, prior_gap):
    from app.krx_archive import dual_prices

    path, _ = prior_gap
    monkeypatch.setattr(job, "idle_snapshot", lambda path: None)
    monkeypatch.setattr(dual_prices, "read_flows", lambda *a, **kw: pytest.fail("unexpected lookup"))
    decide = job.signal
    monkeypatch.setattr(job, "signal", lambda *a: dict(decide(*a), reason="flow_unavailable", emergency=True))
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 29, 7, 40, tzinfo=KST))
    assert job.run(**env) == "core_busy"
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 29, 7, 46, tzinfo=KST))
    assert job.run(**env) == "planned_without_flow"
    assert json.loads(path.read_bytes())["pending"]["decision"]["leveraged_fraction"] == 0
    assert not (env["root"] / "flow-attempts.json").exists()


def test_only_gap_before_latest_is_healed_without_rewriting_frozen_order(env, monkeypatch):

    job.run(**env)
    next_close(env, monkeypatch)
    path = env["root"] / "ledger.json"
    book = json.loads(path.read_bytes())
    book["flows"] = [{"date": "2026-12-23"}]
    save(path, book)
    # The gap is outside the available stocks when frozen. It becomes repairable later.
    assert job.run(**env) == "planned"
    plan = json.loads(path.read_bytes())["pending"]
    upstream = env["upstream"] / "ledger.json"
    save(upstream, dict(json.loads(upstream.read_bytes()), stocks=[{}, {}]))
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 29, 2, 10, tzinfo=KST))
    assert job.run(**env) == "current"
    repaired = json.loads(path.read_bytes())
    assert repaired["pending"] == plan
    assert repaired["flow_repairs"] == [{"date": "2026-12-24"}]
    assert repaired["flows"][-2]["date"] == "2026-12-23"
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 29, 23, tzinfo=KST))
    row = {"date": "2026-12-29", "stock_open": 81000, "stock_close": 81495, "bond_open": 61500, "bond_close": 61580}
    assert job._marks(env["root"], path, repaired, row, env["upstream"].parent / "daily") is None
    settled = json.loads(path.read_bytes())
    assert "flow_repairs" not in settled
    assert settled["flows"][-2]["date"] == "2026-12-24"


def test_future_market_capture_cannot_freeze(env):
    path = env["upstream"] / "ledger.json"
    market = json.loads(path.read_bytes())
    market["pending"]["captured"] = "2026-12-28T07:59:00+09:00"
    save(path, market)
    assert job.run(**env) == "waiting_guard"
    assert not (env["root"] / "ledger.json").exists()


def test_slightly_early_retry_does_not_forfeit_last_read(env, monkeypatch):
    from app.krx_archive import dual_prices

    job.run(**env)
    next_close(env, monkeypatch)
    calls = []

    def morning(day, closes, **kwargs):
        calls.append(job.now().minute)
        if len(calls) == 1:
            raise ValueError("not ready")
        return {"date": day.isoformat()}

    monkeypatch.setattr(dual_prices, "read_flows", morning)
    for minute, second in [(0, 8), (30, 2)]:
        monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 29, 7, minute, second, tzinfo=KST))
        assert job.run(**env) == "waiting_flow"
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 29, 7, 40, tzinfo=KST))
    assert job.run(**env) == "planned"
    assert calls == [0, 40]


def test_no_catch_up_or_old_bull_latch_after_skipping_a_session(env, monkeypatch):
    job.run(**env)
    next_close(env, monkeypatch)
    path = env["root"] / "ledger.json"
    book = json.loads(path.read_bytes())
    book["pending"] = None
    book["state"].update(latch=True, blocked=False)
    save(path, book)
    src = env["upstream"] / "ledger.json"
    save(src, dict(json.loads(src.read_bytes()), pending=None))
    assert job.run(**env) == "waiting_guard"
    saved = json.loads(path.read_bytes())
    assert not saved["state"]["latch"] and saved["state"]["blocked"]
    assert saved["records"][0]["marks"]["combined"]["return_pct"] == 0


@pytest.mark.parametrize("duplicates", [0, 2])
def test_unconfirmed_observation_does_not_consume_quota(env, monkeypatch, duplicates):
    assert job.run(**env) == "planned"
    next_close(env, monkeypatch)
    path = env["upstream"] / "ledger.json"
    data = json.loads(path.read_bytes())
    data["observations"] = data["observations"][:-1] + data["observations"][-1:] * duplicates
    save(path, data)
    ledger = env["root"] / "ledger.json"
    before = ledger.read_bytes()
    assert job.run(**env) == ("ambiguous_observations" if duplicates else "waiting_observations")
    assert not (env["root"] / "price-attempts.json").exists()
    assert ledger.read_bytes() == before


@pytest.mark.parametrize("malformed", [False, True])
def test_quote_failure_preserves_ledger_until_next_budgeted_retry(env, monkeypatch, malformed):
    import httpx

    from app.krx_archive import dual_prices

    assert job.run(**env) == "planned"
    next_close(env, monkeypatch)
    ledger = env["root"] / "ledger.json"
    before = ledger.read_bytes()
    calls = []

    def fail(day):
        calls.append(day)
        if malformed:
            raise ValueError("invalid quote")
        raise httpx.ReadTimeout("unavailable")

    with monkeypatch.context() as patch:
        patch.setattr(dual_prices, "read_fund", fail)
        patch.setattr(job, "write_checkpoint", lambda *_: pytest.fail("unexpected ledger mutation"))
        assert job.run(**env) == "waiting_price"
        assert job.run(**env) == "price_backoff"
        assert len(calls) == 1
        assert before == ledger.read_bytes()
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 28, 23, 39, tzinfo=KST))
    assert job.run(**env) == "planned"
    assert len(json.loads(ledger.read_bytes())["records"]) == 1


def test_unchanged_upstream_cannot_hide_an_overdue_close(env, monkeypatch):
    assert job.run(**env) == "planned"
    path = env["root"] / "ledger.json"
    frozen = path.read_bytes()
    for day, hour, expected in ((28, 18, "current"), (28, 19, "waiting_upstream"), (29, 2, "waiting_upstream")):
        monkeypatch.setattr(job, "now", lambda d=day, h=hour: datetime(2026, 12, d, h, tzinfo=KST))
        assert job.run(**env) == expected
        assert path.read_bytes() == frozen


@pytest.fixture
def delayed_close(env, monkeypatch):
    from app.krx_archive.daily_fsc import OPERATIONS

    assert job.run(**env) == "planned"
    next_close(env, monkeypatch)
    assert job.run(**env) == "planned"
    upstream = env["upstream"] / "ledger.json"
    source = json.loads(upstream.read_bytes())
    for day in ("2026-12-29", "2026-12-30"):
        source["observations"].append(dict(source["observations"][-1], date=day))
        source["stocks"].append({})
    source.update(last="2026-12-30", pending={
        "day": "2027-01-04", "signal_day": "2026-12-30", "captured": "2026-12-30T22:05:00+09:00",
    })
    save(upstream, source)
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 30, 23, tzinfo=KST))
    folder = upstream.parent.parent / "daily/2026-12-30/fsc-etf"
    folder.mkdir(parents=True)
    save(folder / "receipt.json", {
        "operation": OPERATIONS["etf"], "session": "2026-12-30", "source_day": "2026-12-29",
        "observed_at": "2026-12-30T22:00:00+09:00", "rows": 1,
    })
    save(folder / "rows.json", [{
        "isinCd": "KR7122630007", "srtnCd": "122630", "basDt": "20261229", "mkp": "30000",
        "hipr": "31500", "lopr": "29500", "clpr": "31000", "vs": "1000", "fltRt": "3.33",
        "trqu": "200", "trPrc": "6200000", "nav": "31005",
    }])
    return folder


def test_dated_archive_recovers_frozen_session_and_skips_missed_plan(env, delayed_close, monkeypatch):
    usage = env["root"] / "price-attempts.json"
    exhausted = {"day": "2026-12-30", "count": 4, "at": "2026-12-30T04:10:00+09:00"}
    save(usage, exhausted)
    path = env["root"] / "ledger.json"
    frozen = json.loads(path.read_bytes())["pending"]
    assert job.run(**env) == "marked"
    record = json.loads(path.read_bytes())["records"][-1]
    assert record["day"] == "2026-12-29" and record["pending"] == frozen
    assert record["fund_source"] == "fsc"
    assert (record["opens"][1], record["closes"][1]) == (30000, 31000)
    assert job.run(**env) == "price_backoff"
    assert json.loads(usage.read_bytes()) == exhausted
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 31, 2, tzinfo=KST))
    assert job.run(**env) == "waiting_flow"
    monkeypatch.setattr(job, "now", lambda: datetime(2026, 12, 31, 22, tzinfo=KST))
    assert job.run(**env) == "planned"
    book = json.loads(path.read_bytes())
    assert [r["day"] for r in book["records"]] == ["2026-12-28", "2026-12-29", "2026-12-30"]
    assert book["records"][-1]["pending"] is None
    assert book["records"][-1]["fund_source"] == "naver"
    assert book["pending"]["day"] == "2027-01-04"
    assert json.loads(usage.read_bytes())["count"] == 1


@pytest.mark.parametrize("key,value", [
    ("source_day", "2026-12-28"), ("session", "2026-12-29"), ("observed_at", "2026-12-31T01:00:00+09:00"),
    ("operation", "other"), ("rows", 2), ("basDt", "20261228"), ("isinCd", "KR7069500007"),
    ("srtnCd", "069500"), ("trqu", "0"), ("fltRt", "-3.33"), ("duplicate", True),
])
def test_conflicting_archive_defers_mark_without_spending_public_budget(env, delayed_close, key, value):
    receipt = json.loads((delayed_close / "receipt.json").read_bytes())
    rows = json.loads((delayed_close / "rows.json").read_bytes())
    if key == "duplicate":
        rows *= 2
        receipt["rows"] = 2
    elif key in receipt:
        receipt[key] = value
    else:
        rows[0][key] = value
    save(delayed_close / "receipt.json", receipt)
    save(delayed_close / "rows.json", rows)
    before = {path: path.read_bytes() for path in env["root"].glob("*.json")}
    assert job.run(**env) == "waiting_fsc_price"
    assert all(path.read_bytes() == data for path, data in before.items())
