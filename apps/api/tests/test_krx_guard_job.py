import hashlib
import json
from datetime import datetime

import pytest


@pytest.fixture
def lab(tmp_path, monkeypatch):
    from app.krx_archive import guard_job as job

    root, source = tmp_path / "guard", tmp_path / "upstream"
    root.mkdir()
    source.mkdir()
    stamp = [datetime(2026, 12, 21, 22, tzinfo=job.KST)]
    monkeypatch.setattr(job, "now", lambda: stamp[0])
    monkeypatch.setattr(job, "idle_snapshot", lambda _: {})
    last = {"date": "2026-12-18", "ic": 300.0, "stock_close": 30000.0, "bond_close": 60000.0}
    seed = {
        "source_seed": "fixed",
        "history": [last],
        "models": {},
        "caps": {},
        "stocks": [{"KOSPI-005930": 50000}] * 60,
    }
    raw = json.dumps(seed).encode()
    (root / "seed.json").write_bytes(raw)
    args = {
        "root": root,
        "live": tmp_path / "progress",
        "upstream": source,
        "seed_sha": hashlib.sha256(raw).hexdigest(),
    }
    upstream = {
        "seed": "fixed",
        "version": 1,
        "last": "2026-12-21",
        "next": "2026-12-22",
        "timely": True,
        "index": [300.0] * 200,
        "stocks": seed["stocks"],
        "records": [{"day": "2026-12-21", "signal_day": last["date"], "open": 30100.0, "close": 30200.0}],
    }
    monkeypatch.setattr(job, "features", lambda day, closes, **kw: {"count": len(closes), "oc_adv": 0.5})
    monkeypatch.setattr(
        job,
        "signal",
        lambda rows, models: {"guard": True, "broad": 0.8, "day1": 0.1, "reference_day": "2026-11-30"},
    )
    monkeypatch.setattr(job, "_bond", lambda *args: (60000.0, 60010.0))

    def run():
        (source / "ledger.json").write_text(json.dumps(upstream))
        return job.run(**args)

    return job, args, run, upstream, stamp


def test_freezes_before_cutoff_then_marks_once(lab):
    job, args, run, source, stamp = lab
    assert run() == "planned"
    path = args["root"] / "ledger.json"
    first = json.loads(path.read_bytes())
    assert not first["records"]
    assert first["pending"]["day"] == "2026-12-22"
    assert first["pending"]["orders"]["guarded"]["weight"] == 0.4
    stamp[0] = datetime(2026, 12, 22, 22, tzinfo=job.KST)
    source.update(last="2026-12-22", next="2026-12-23")
    source["records"].append({"day": "2026-12-22", "signal_day": "2026-12-21", "open": 30300.0, "close": 30400.0})
    assert run() == "marked"
    raw = path.read_bytes()
    book = json.loads(raw)
    assert book["records"][0]["plan"] == first["pending"]
    assert book["records"][0]["accounts"]["guarded"]["stock_pct"] < 10.0
    assert book["pending"]["slot"] == 1
    assert run() == "current" and path.read_bytes() == raw


def test_no_retrospective_trading_even_with_old_timely_flag(lab):
    job, args, run, _source, stamp = lab
    stamp[0] = datetime(2026, 12, 22, 8, tzinfo=job.KST)
    assert run() == "warmup"
    book = json.loads((args["root"] / "ledger.json").read_bytes())
    assert not book["records"] and not book["pending"]
    assert book["last"] == "2026-12-21"


def test_busy_or_missing_evidence_never_replaces_plan(lab, monkeypatch):
    job, args, run, source, stamp = lab
    assert run() == "planned"
    path = args["root"] / "ledger.json"
    saved = path.read_bytes()
    stamp[0] = datetime(2026, 12, 22, 22, tzinfo=job.KST)
    assert run() == "waiting_upstream"
    source.update(last="2026-12-22", next="2026-12-23")
    with monkeypatch.context() as ctx:
        ctx.setattr(job, "idle_snapshot", lambda _: None)
        assert run() == "core_busy"
    with pytest.raises(ValueError):
        run()
    source["records"].append({"day": "2026-12-22", "signal_day": "2026-12-21", "open": 30000.0, "close": 30000.0})
    with monkeypatch.context() as ctx:
        ctx.setattr(job, "_bond", lambda *args: None)
        assert run() == "backoff"
    assert path.read_bytes() == saved
    assert run() == "marked"


def test_wrong_seed_is_rejected_before_reads(lab):
    _, args, run, _, _ = lab
    args["seed_sha"] = "bad"
    with pytest.raises(ValueError, match="seed"):
        run()
    assert not (args["root"] / "ledger.json").exists()


def test_archive_has_priority_over_public_quote(tmp_path):
    from app.krx_archive import guard_job as job

    folder = tmp_path / "2026-12-22/fsc-etf"
    folder.mkdir(parents=True)
    (folder / "receipt.json").write_text('{"source_day":"2026-12-21"}')
    row = {
        "srtnCd": "114260",
        "basDt": "20261221",
        "mkp": "60000",
        "hipr": "60030",
        "lopr": "60000",
        "clpr": "60010",
        "vs": "10",
        "trqu": "100",
    }
    (folder / "rows.json").write_text(json.dumps([row]))
    assert job._bond(tmp_path, tmp_path, datetime(2026, 12, 21).date()) == (60000.0, 60010.0)
    assert not (tmp_path / "attempts.json").exists()


def test_missing_features_hold_next_plan_without_blocking_marks(lab, monkeypatch):
    job, args, run, source, stamp = lab
    assert run() == "planned"
    stamp[0] = datetime(2026, 12, 22, 22, tzinfo=job.KST)
    source.update(last="2026-12-22", next="2026-12-23")
    source["records"].append({"day": "2026-12-22", "signal_day": "2026-12-21", "open": 30000.0, "close": 30000.0})
    path = args["root"] / "ledger.json"

    def incomplete(*args, **kwargs):
        raise ValueError("incomplete KOSPI session")

    with monkeypatch.context() as ctx:
        ctx.setattr(job, "features", incomplete)
        assert run() == "waiting_features_2026-12-22"
        saved = json.loads(path.read_bytes())
        assert len(saved["records"]) == 1 and saved["pending"] is None
        assert saved["records"][0]["accounts"]["guarded"]["cost"] > 0
    assert run() == "planned"
    book = json.loads(path.read_bytes())
    assert book["records"] == saved["records"]
    assert book["pending"]["day"] == "2026-12-23"


def test_turnover_retry_cannot_cause_a_retroactive_order(lab, monkeypatch):
    job, args, run, source, stamp = lab
    monkeypatch.setattr(job, "features", lambda *a, **kw: {"oc_adv": None})
    assert run() == "waiting_turnover_2026-12-21"
    stamp[0] = datetime(2026, 12, 22, 22, tzinfo=job.KST)
    source.update(last="2026-12-22", next="2026-12-23")
    source["records"].append({"day": "2026-12-22", "signal_day": "2026-12-21", "open": 30300.0, "close": 30400.0})
    monkeypatch.setattr(job, "features", lambda d, *a, **kw: {"oc_adv": None if d.day == 21 else 0.5})
    assert run() == "waiting_timing_window_2026-12-21"
    book = json.loads((args["root"] / "ledger.json").read_bytes())
    assert book["last"] == "2026-12-22"
    assert not book["records"] and book["pending"] is None


def test_recheck_only_missing_timing_for_future_plan_after_holiday(lab, monkeypatch):
    job, args, run, source, stamp = lab
    path = args["root"] / "ledger.json"
    missing = {
        "oc_count": 112,
        "universe_count": 802,
        "top2_weight": 0.4,
        "oc_adv": None,
        "oc_up_value": None,
        "oc_clv": None,
    }
    complete = dict(missing, oc_count=781, oc_adv=0.55, oc_up_value=0.61, oc_clv=0.53)
    monkeypatch.setattr(job, "features", lambda *a, **kw: dict(missing))
    assert run() == "waiting_turnover_2026-12-21"
    stamp[0] = datetime(2026, 12, 22, 8, tzinfo=job.KST)
    assert run() == "warmup"
    stale = json.loads(path.read_bytes())
    assert stale["observations"][0]["oc_adv"] is None and stale["pending"] is None
    for day in [22, 23, 24]:
        source["records"].append(
            {
                "day": f"2026-12-{day}",
                "signal_day": source["last"],
                "open": 30200,
                "close": 30100,
            }
        )
        source.update(last=f"2026-12-{day}", next=f"2026-12-{day + 1 if day != 24 else 28}")
        source["stocks"] = source["stocks"][1:] + [{"KOSPI-005930": 50000 + day}]
        stamp[0] = datetime(2026, 12, day + 1, 8, tzinfo=job.KST)
        if day == 24:
            break
        assert run() == "warmup"
    monkeypatch.setattr(job, "features", lambda *a, **kw: dict(complete))
    checked = []

    def repair(day, closes):
        checked.append((day.day, closes["KOSPI-005930"]))
        return complete

    # A changed peer set on the second day must not persist a partial repair.
    monkeypatch.setattr(
        job, "session_timing", lambda d, _: complete if d.day != 22 else dict(complete, universe_count=801)
    )
    assert run() == "waiting_timing_window_2026-12-22"
    waiting = json.loads(path.read_bytes())
    assert waiting["pending"] is None and waiting["observations"][0]["oc_adv"] is None
    assert waiting["last"] == "2026-12-24"

    monkeypatch.setattr(job, "session_timing", repair)
    assert run() == "planned"
    book = json.loads(path.read_bytes())
    assert checked == [(21, 50000), (22, 50022), (23, 50023)]
    assert not book["records"] and book["accounts"] == stale["accounts"]
    assert book["pending"]["day"] == "2026-12-28" and book["pending"]["signal_day"] == "2026-12-24"
    assert set(book["pending"]["orders"]) == {"asymmetric", "baseline", "guarded"}
    before = path.read_bytes()
    assert run() == "current" and path.read_bytes() == before


def test_database_failure_preserves_observation_until_next_read(lab, monkeypatch):
    job, _args, run, _source, _stamp = lab

    def offline(*args, **kwargs):
        raise job.SQLAlchemyError("sensitive detail")

    with monkeypatch.context() as ctx:
        ctx.setattr(job, "features", offline)
        assert run() == "waiting_database_2026-12-21"
    assert run() == "planned"


@pytest.mark.parametrize("pending", [False, True])
def test_legacy_ledger_starts_new_account_only_on_unfrozen_plan(lab, pending):
    job, args, run, source, stamp = lab
    assert run() == "planned"
    path = args["root"] / "ledger.json"
    book = json.loads(path.read_bytes())
    book["version"] = 1
    del book["accounts"]["asymmetric"]
    del book["pending"]["orders"]["asymmetric"]
    if not pending:
        book["pending"] = None
    path.write_text(json.dumps(book))
    if pending:
        saved = path.read_bytes()
        assert run() == "current" and path.read_bytes() == saved
        stamp[0] = datetime(2026, 12, 22, 22, tzinfo=job.KST)
        source.update(last="2026-12-22", next="2026-12-23")
        source["records"].append({"day": "2026-12-22", "signal_day": "2026-12-21", "open": 30300, "close": 30400})
        assert run() == "marked"
    else:
        assert run() == "planned"
    raw = path.read_bytes()
    live = json.loads(raw)
    assert live["version"] == 2
    if pending:
        assert live["records"][0]["plan"] == book["pending"]
        assert set(live["records"][0]["accounts"]) == {"baseline", "guarded"}
        assert live["accounts"]["guarded"]["lots"][0][1] > 0
    else:
        assert not live["records"]
    assert live["accounts"]["asymmetric"]["lots"] == [[2_000_000, 0, 0]] * 5
    assert live["pending"]["slot"] == int(pending)
    assert set(live["pending"]["orders"]) == {"baseline", "guarded", "asymmetric"}
    assert run() == "current" and path.read_bytes() == raw


def test_incomplete_current_ledger_cannot_reseed_account(lab):
    _, args, run, _, _ = lab
    assert run() == "planned"
    path = args["root"] / "ledger.json"
    saved = json.loads(path.read_bytes())
    del saved["accounts"]["asymmetric"]
    del saved["pending"]["orders"]["asymmetric"]
    path.write_text(json.dumps(saved))
    with pytest.raises(ValueError, match="incompatible"):
        run()
    assert json.loads(path.read_bytes()) == saved


def test_observations_only_keeps_market_inputs_without_running_legacy_orders(lab):
    job, args, run, source, stamp = lab
    args["observations_only"] = True
    assert run() == "planned"
    path = args["root"] / "ledger.json"
    first = json.loads(path.read_bytes())
    assert first["accounts"] == first["pending"]["orders"] == {}
    assert first["observations"][-1]["stock_close"] == 30200.0
    stamp[0] = datetime(2026, 12, 22, 22, tzinfo=job.KST)
    source.update(last="2026-12-22", next="2026-12-23")
    source["records"].append({"day": "2026-12-22", "signal_day": "2026-12-21", "open": 30300.0, "close": 30400.0})
    assert run() == "marked"
    assert json.loads(path.read_bytes())["records"][-1]["accounts"] == {}
    args["observations_only"] = False
    with pytest.raises(ValueError, match="incompatible"):
        run()
