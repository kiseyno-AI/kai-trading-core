"""Preview from recorded observations without trusting simulated fills or broker state."""

import hashlib
import json
from datetime import datetime

import pytest

from app.krx_archive import dual_targets
from app.krx_archive.access import KST
from app.krx_archive.dual_signal import signal
from app.krx_archive.guard_signal import signal as baseline
from tests.test_krx_dual_signal import _inputs
from tests.test_krx_guard_signal import _history, _models


def save(path, obj):
    raw = json.dumps(obj, allow_nan=False).encode()
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


@pytest.fixture
def env(tmp_path, monkeypatch, request):
    root, upstream = tmp_path / "dual", tmp_path / "inputs"
    root.mkdir()
    upstream.mkdir()
    rows, models = _history(), _models()
    models["day1"]["rate"] = getattr(request, "param", 0.3)
    for age, row in enumerate(reversed(rows)):
        row.update(
            stock_close=100_000 - age * 10,
            stock_open=100_000 - age * 10,
            bond_open=60_000,
            bond_close=60_000,
        )
    guard_sha = save(upstream / "seed.json", {"history": rows[:-1], "models": models})
    _, _, fit, prior, _ = _inputs()
    fit = {k: v.tolist() if hasattr(v, "tolist") else v for k, v in fit.items()}
    flows = [
        {
            "date": row["date"],
            "foreign_spot": i % 5 - 2,
            "foreign_futures": i % 3 - 1,
            "turnover": 1_000,
        }
        for i, row in enumerate(rows[-83:])
    ]
    seed = {
        "day": "2024-01-05",
        "guard_sha": guard_sha,
        "fit": fit,
        "prior": prior,
        "fund": [49_000, 50_000],
        "flows": flows,
    }
    digest = save(root / "seed.json", seed)
    base = baseline(rows, models)
    decision = signal(rows, base, fit, prior, flows)
    timing = {"signal_day": seed["day"], "day": "2024-01-08"}
    guard = dict(**timing, decision=base, captured="2024-01-05T22:00:00+09:00")
    save(
        upstream / "ledger.json",
        {
            "version": 2,
            "seed": guard_sha,
            "last": seed["day"],
            "observations": rows[-1:],
            "pending": guard,
        },
    )
    pending = dict(
        **timing,
        captured="2024-01-05T22:20:00+09:00",
        decision=decision,
        slot=0,
        flow=flows[-1],
        prices=[100_000, 50_000, 60_000],
        orders={"plain": [], "leveraged": []},
    )
    save(
        root / "ledger.json",
        {
            "version": 1,
            "seed": digest,
            "last": seed["day"],
            "records": [],
            "flows": flows,
            "state": decision["state"],
            "pending": pending,
            "fund": seed["fund"],
            "accounts": {"plain": {"lots": [[0, 200, 0, 0, 0]]}},
        },
    )
    monkeypatch.setattr(dual_targets, "now", lambda: datetime(2024, 1, 8, 7, tzinfo=KST))
    return root, upstream, digest


def test_new_budgets_always_start_empty_and_never_copy_paper_positions(env):
    before = {p: p.read_bytes() for d in env[:2] for p in d.iterdir()}
    result = dual_targets.preview(*env)
    assert result["executable"] is False
    assert result["session"] == "2024-01-08"
    assert result["signal_day"] == "2024-01-05"
    assert result["signal"]["leveraged_fraction"] == 0.75
    assert result["reference_closes_krw"] == {
        "069500": 100_000,
        "122630": 50_000,
        "114260": 60_000,
    }
    for name, expected in (("plain", [9, 0, 0]), ("leveraged", [3, 12, 0])):
        model = result["models"][name]
        assert model["initial_krw"] == 5_000_000
        assert model["first_lot_krw"] == 1_000_000
        assert model["window"] == "open" and model["elapsed"] is False
        assert (
            model["target_shares"] == model["indicative_delta"] == dict(zip(result["reference_closes_krw"], expected))
        )
    assert before == {p: p.read_bytes() for d in env[:2] for p in d.iterdir()}


@pytest.mark.parametrize("stamp", ["2024-01-05T22:15", "2024-01-09T07:00"])
def test_no_future_capture_or_prior_session(env, monkeypatch, stamp):
    monkeypatch.setattr(dual_targets, "now", lambda: datetime.fromisoformat(stamp).replace(tzinfo=KST))
    with pytest.raises(ValueError):
        dual_targets.preview(*env)


@pytest.mark.parametrize(
    "key, bad",
    [
        ("day", "2024-01-09"),
        ("signal_day", "2024-01-04"),
        ("slot", 2),
        ("captured", "2024-01-08T08:00:00+09:00"),
        ("captured", "2024-01-05T21:59:00+09:00"),
        ("captured", "2024-01-05T22:20:00"),
        ("prices", [100_000, 50_005, 60_000]),
        ("decision", {}),
        ("flow", None),
    ],
)
def test_refuse_inconsistent_pending(env, key, bad):
    path = env[0] / "ledger.json"
    obj = json.loads(path.read_bytes())
    obj["pending"][key] = bad
    save(path, obj)
    with pytest.raises(ValueError):
        dual_targets.preview(*env)


@pytest.mark.parametrize(
    "index, key, bad",
    [
        (0, "seed", "wrong"),
        (1, "seed", "wrong"),
        (0, "state", {}),
        (1, "last", "2024-01-04"),
        (0, "pending", None),
        (1, "pending", None),
        (1, "version", 1),
        (0, "flows", []),
    ],
)
def test_refuse_incomplete_or_mixed_ledgers(env, index, key, bad):
    path = env[index] / "ledger.json"
    obj = json.loads(path.read_bytes())
    obj[key] = bad
    save(path, obj)
    with pytest.raises(ValueError):
        dual_targets.preview(*env)


def test_elapsed_open_remains_visible_but_cannot_be_caught_up(env, monkeypatch):
    monkeypatch.setattr(dual_targets, "now", lambda: datetime(2024, 1, 8, 9, tzinfo=KST))
    result = dual_targets.preview(*env)
    assert result["executable"] is False
    assert result["elapsed_windows"] == ["open"]
    assert result["models"]["plain"]["elapsed"]
    assert "no_catch_up" in result["warnings"]
    assert "funding_unverified" in result["warnings"]
    assert "leverage_eligibility_unverified" in result["warnings"]


def test_cli_has_no_time_override_and_reports_no_authority(env, capsys):
    args = ["--root", str(env[0]), "--upstream", str(env[1]), "--seed-sha", env[2]]
    dual_targets.main(args)
    output = json.loads(capsys.readouterr().out)
    assert not output["executable"]
    assert output["basis"] == "fresh_funding_only"
    assert output["captured"] == "2024-01-05T22:20:00+09:00"
    with pytest.raises(SystemExit):
        dual_targets.main([*args, "--as-of", "2024-01-08"])
    with pytest.raises(SystemExit) as exc:
        dual_targets.main([*args[:-1], "wrong"])
    assert exc.value.code and str(env[0]) not in str(exc.value)
    assert not capsys.readouterr().out


@pytest.mark.parametrize("env", [0.7], indirect=True)
def test_close_window_is_independent_of_open(env, monkeypatch):
    monkeypatch.setattr(dual_targets, "now", lambda: datetime(2024, 1, 8, 10, tzinfo=KST))
    result = dual_targets.preview(*env)
    assert result["models"]["plain"]["window"] == "close"
    assert not result["models"]["plain"]["elapsed"]
    monkeypatch.setattr(dual_targets, "now", lambda: datetime(2024, 1, 8, 15, 30, tzinfo=KST))
    result = dual_targets.preview(*env)
    assert result["elapsed_windows"] == ["open", "close"]
    assert result["models"]["leveraged"]["elapsed"]


def test_refuse_changed_fund_close_even_if_pending_was_also_changed(env):
    path = env[0] / "ledger.json"
    obj = json.loads(path.read_bytes())
    obj["fund"][1] = obj["pending"]["prices"][1] = 55_000
    save(path, obj)
    with pytest.raises(ValueError):
        dual_targets.preview(*env)


@pytest.mark.parametrize("case", ["duplicate_day", "bool_state", "future_flow"])
def test_refuse_ambiguous_or_late_evidence(env, case):
    path = env[0] / "ledger.json"
    obj = json.loads(path.read_bytes())
    if case == "duplicate_day":
        path.write_text(path.read_text().replace('"day":', '"day": "2024-01-09", "day":', 1))
    elif case == "bool_state":
        obj["pending"]["decision"]["guard"] = 0
        save(path, obj)
    else:
        for flow in (obj["pending"]["flow"], obj["flows"][-1]):
            flow["source_fetched_at"] = "2024-01-06T18:35:00+09:00"
        save(path, obj)
    with pytest.raises(ValueError):
        dual_targets.preview(*env)


@pytest.mark.parametrize("status", ["missing_source_receipt", "missing_scheduled_slot", "late_previous"])
def test_next_cycle_requires_actual_flow_timestamp_and_matching_prior_slot(env, status):
    root, _, _ = env
    obj = json.loads((root / "ledger.json").read_bytes())
    seed = json.loads((root / "seed.json").read_bytes())
    seed.update(day="2024-01-04", flows=seed["flows"][:-1])
    digest = save(root / "seed.json", seed)
    obj["seed"] = digest
    obj["records"] = [
        {
            "day": "2024-01-05",
            "pending": {
                "day": "2024-01-05",
                "signal_day": seed["day"],
                "slot": 0,
                "captured": "2024-01-04T22:00:00+09:00",
                "decision": {"state": seed["prior"]},
            },
            "closes": obj["pending"]["prices"],
        }
    ]
    obj["pending"]["slot"] = 1
    if status == "missing_scheduled_slot":
        obj["records"][0]["pending"]["slot"] = 1
    if status == "late_previous":
        obj["records"][0]["pending"]["captured"] = "2024-01-05T08:00:00+09:00"
    if status != "missing_source_receipt":
        for flow in (obj["pending"]["flow"], obj["flows"][-1]):
            flow["source_fetched_at"] = "2024-01-05T18:35:00+09:00"
    save(root / "ledger.json", obj)
    with pytest.raises(ValueError):
        dual_targets.preview(root, env[1], digest)


def test_no_session_flow_can_only_show_a_reproduced_defensive_fallback(env, monkeypatch):
    root, upstream, _ = env
    obj = json.loads((root / "ledger.json").read_bytes())
    source = json.loads((upstream / "ledger.json").read_bytes())
    market = json.loads((upstream / "seed.json").read_bytes())
    seed = json.loads((root / "seed.json").read_bytes())
    seed["flows"].pop()
    digest = save(root / "seed.json", seed)
    obj["seed"] = digest
    obj["flows"] = seed["flows"]
    obj["pending"]["flow"] = None
    obj["pending"]["captured"] = "2024-01-08T07:35:00+09:00"
    rows = market["history"] + source["observations"]
    decision = signal(rows, source["pending"]["decision"], seed["fit"], seed["prior"], obj["flows"])
    obj["pending"]["decision"] = decision
    obj["state"] = decision["state"]
    save(root / "ledger.json", obj)
    monkeypatch.setattr(dual_targets, "now", lambda: datetime(2024, 1, 8, 7, 50, tzinfo=KST))
    result = dual_targets.preview(root, upstream, digest)
    assert "flow_unavailable" in result["warnings"]
    assert result["models"]["leveraged"]["target_shares"]["122630"] == 0
    obj["pending"]["captured"] = "2024-01-05T23:00:00+09:00"
    save(root / "ledger.json", obj)
    with pytest.raises(ValueError):
        dual_targets.preview(root, upstream, digest)


def test_morning_capture_cannot_overwrite_or_backfill_after_open(env, tmp_path, monkeypatch):
    destination = tmp_path / "targets"
    destination.mkdir(mode=0o700)
    monkeypatch.setattr(dual_targets, "now", lambda: datetime(2024, 1, 8, 8, 6, tzinfo=KST))
    assert dual_targets.capture(*env, destination) == "saved"
    path = destination / "2024-01-08.json"
    content = path.read_bytes()
    assert json.loads(content)["executable"] is False
    assert dual_targets.capture(*env, destination) == "already_saved"
    assert path.read_bytes() == content
    monkeypatch.setattr(dual_targets, "now", lambda: datetime(2024, 1, 8, 9, tzinfo=KST))
    path.unlink()
    assert dual_targets.capture(*env, destination) == "outside_slot"
    assert not path.exists()


def test_corrupt_prior_capture_is_reported_and_preserved(env, tmp_path, monkeypatch):
    destination = tmp_path / "targets"
    destination.mkdir(mode=0o700)
    monkeypatch.setattr(dual_targets, "now", lambda: datetime(2024, 1, 8, 8, 6, tzinfo=KST))
    path = destination / "2024-01-08.json"
    path.write_bytes(b'{"session":"2024-01-08"}')
    path.chmod(0o644)
    with pytest.raises(ValueError, match="private storage"):
        dual_targets.capture(*env, destination)
    path.chmod(0o600)
    with pytest.raises(TypeError, match="invalid target capture"):
        dual_targets.capture(*env, destination)
    assert path.read_bytes() == b'{"session":"2024-01-08"}'


def test_capture_cli_must_not_write_to_the_source_ledgers(env, monkeypatch, capsys):
    root, upstream, seed = env
    monkeypatch.setattr(dual_targets, "now", lambda: datetime(2024, 1, 8, 8, 6, tzinfo=KST))
    for directory in (root, upstream):
        directory.chmod(0o700)
        with pytest.raises(SystemExit) as exc:
            dual_targets.main([
                "--root", str(root), "--upstream", str(upstream), "--seed-sha", seed,
                "--destination", str(directory),
            ])
        assert "ValueError" in str(exc.value) and str(directory) not in str(exc.value)
        assert not (directory / "2024-01-08.json").exists()
    assert not capsys.readouterr().out


def test_overnight_flow_repair_cannot_reprice_a_frozen_preview(env, monkeypatch):
    from app.krx_archive import dual_job, dual_prices

    root, upstream, _ = env
    path = root / "ledger.json"
    obj = json.loads(path.read_bytes())
    source = json.loads((upstream / "ledger.json").read_bytes())
    market = json.loads((upstream / "seed.json").read_bytes())
    seed = json.loads((root / "seed.json").read_bytes())
    missing = seed["flows"].pop(-2)
    digest = save(root / "seed.json", seed)
    obj["seed"] = digest
    obj["flows"] = seed["flows"]
    rows = market["history"] + source["observations"]
    decision = signal(rows, source["pending"]["decision"], seed["fit"], seed["prior"], obj["flows"])
    assert decision["reason"] == "flow_unavailable"
    obj["pending"]["decision"] = decision
    obj["state"] = decision["state"]
    save(path, obj)
    before = dual_targets.preview(root, upstream, digest)
    monkeypatch.setattr(dual_job, "now", lambda: datetime(2024, 1, 8, 2, tzinfo=KST))
    monkeypatch.setattr(dual_prices, "read_flows", lambda *args, **kwargs: missing)
    monkeypatch.setattr(dual_job, "idle_snapshot", lambda path: {})
    dual_job._refresh(root, path, obj, {"stocks": [{}, {}]}, dual_job._opening(obj["last"]), root / "live")
    assert dual_targets.preview(root, upstream, digest) == before
