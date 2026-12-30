"""Use a real verified morning capture with a simulated isolated ledger."""

import hashlib
import json
from datetime import datetime

import pytest

from app.krx_archive import dual_handoff, dual_targets
from app.krx_archive.access import KST
from tests import test_krx_dual_targets
from tests.test_krx_dual_rebalance import inventory

source_ledgers = test_krx_dual_targets.env


def _save(path, value):
    path.write_text(json.dumps(value))
    path.chmod(0o600)


@pytest.fixture
def bridge(source_ledgers, tmp_path, monkeypatch, capsys):
    root, upstream, digest = source_ledgers
    targets = tmp_path / "targets"
    state = tmp_path / "state"
    for folder in (root, upstream, targets, state):
        folder.mkdir(mode=0o700, exist_ok=True)
        folder.chmod(0o700)
        for f in folder.iterdir():
            f.chmod(0o600)
    plan = state / "frozen.json"
    stock = state / "inventory.json"
    quotes = state / "quotes.json"
    day = "2024-01-08"

    def clock(t):
        stamp = datetime.fromisoformat(f"{day}T{t}").replace(tzinfo=KST)
        monkeypatch.setattr(dual_targets, "now", lambda: stamp)
        monkeypatch.setattr(dual_handoff, "now", lambda: stamp)
        return stamp.isoformat()

    checked = clock("08:05:00")
    assert dual_targets.capture(*source_ledgers, targets) == "saved"
    _save(stock, {"session": day, "first_session": day, "as_of": checked, "inventory": inventory()})
    common = ["--targets", str(targets), "--inventory", str(stock), "--frozen", str(plan)]
    freeze = ["freeze", *common, "--root", str(root), "--upstream", str(upstream), "--seed-sha", digest]

    def advance():
        # Only the caller owns the immutable file and its separately retained digest.
        dual_handoff.main(freeze)
        raw = capsys.readouterr().out.encode()
        plan.write_bytes(raw)
        plan.chmod(0o600)
        stamp = clock("09:00:01")
        _save(stock, {**json.loads(stock.read_bytes()), "as_of": stamp})
        prices = {"069500": 100_000, "122630": 50_000, "114260": 60_000}
        _save(quotes, {symbol: {"bid": p, "ask": p, "as_of": stamp} for symbol, p in prices.items()})
        return ["deltas", *common, "--window", "open", "--quotes", str(quotes),
                "--frozen-sha", hashlib.sha256(raw).hexdigest()]

    return freeze, advance, stock, quotes, plan, targets / f"{day}.json", clock


def test_frozen_half_plan_reads_actual_capture_and_never_writes_a_file(bridge, capsys):
    freeze, _, stock, _, plan, capture, _ = bridge
    before = stock.read_bytes(), capture.read_bytes()
    dual_handoff.main(freeze)
    frozen = json.loads(capsys.readouterr().out)
    assert not plan.exists()
    assert before == (stock.read_bytes(), capture.read_bytes())
    assert frozen["executable"] is False and frozen["leverage_cap"] == 0.5
    assert frozen["targets"]["plain"][0]["shares"] == [9, 0, 0]
    assert frozen["targets"]["leveraged"][0]["shares"] == [5, 8, 0]
    assert frozen["capture_sha256"] == hashlib.sha256(capture.read_bytes()).hexdigest()
    assert frozen["inventory_sha256"] == hashlib.sha256(stock.read_bytes()).hexdigest()


def test_deltas_only_reduce_the_original_quantities_after_fills(bridge, capsys, monkeypatch):
    _, advance, stock, quotes, plan, capture, _ = bridge
    command = advance()
    before = [p.read_bytes() for p in (plan, capture, quotes)]
    monkeypatch.setattr(dual_handoff.dual_rebalance, "freeze_half", None)
    dual_handoff.main(command)
    initial = json.loads(capsys.readouterr().out)
    assert initial["session"] == "2024-01-08" and initial["window"] == "open" and initial["executable"] is False
    assert [(r["strategy"], r["symbol"], r["quantity"]) for r in initial["orders"]] == [
        ("plain", "069500", 9), ("leveraged", "069500", 5)
    ]
    data = json.loads(stock.read_bytes())
    for row in initial["orders"]:
        lot = data["inventory"][row["strategy"]][0]
        lot["cash"] -= row["limit_price"] * row["quantity"]
        lot["available"] = lot["cash"]
        lot["holdings"][row["symbol"]] = row["quantity"]
    _save(stock, data)
    dual_handoff.main(command)
    result = json.loads(capsys.readouterr().out)
    assert [(r["strategy"], r["symbol"], r["quantity"]) for r in result["orders"]] == [
        ("leveraged", "122630", 8)
    ]
    assert before == [p.read_bytes() for p in (plan, capture, quotes)]


def _rejected(command, capsys):
    with pytest.raises(SystemExit) as error:
        dual_handoff.main(command)
    assert str(error.value).startswith("ETF handoff unavailable")
    assert "private-test" not in str(error.value) and "/" not in str(error.value)
    assert not capsys.readouterr().out


def test_existing_freeze_is_never_replaced_after_inventory_changes(bridge, capsys):
    freeze, _, stock, _, plan, _, _ = bridge
    dual_handoff.main(freeze)
    raw = capsys.readouterr().out.encode()
    plan.write_bytes(raw)
    plan.chmod(0o600)
    data = json.loads(stock.read_bytes())
    data["inventory"]["leveraged"][0].update(cash=900_000, available=900_000)
    _save(stock, data)
    _rejected(freeze, capsys)
    assert plan.read_bytes() == raw


@pytest.mark.parametrize("fault", [
    "duplicate", "writable", "symlink", "symlink_output", "changed_source", "before_capture",
    "wrong_session", "future", "stale", "past_open", "seed", "bad_directory", "oversize",
])
def test_freeze_rejects_changed_evidence_and_untrusted_storage(fault, bridge, capsys):
    freeze, _, stock, _, plan, capture, clock = bridge
    if fault == "duplicate":
        stock.write_bytes(b'{"as_of":"private-test",' + stock.read_bytes()[1:])
    elif fault == "writable":
        stock.chmod(0o640)
    elif fault == "symlink":
        alternate = stock.rename(stock.with_name("other.json"))
        stock.symlink_to(alternate)
    elif fault == "symlink_output":
        plan.symlink_to(plan.with_name("missing.json"))
    elif fault == "changed_source":
        body = json.loads(capture.read_bytes())
        body["signal"]["broad"] = 0.3
        _save(capture, body)
    elif fault == "before_capture":
        _save(capture, {**json.loads(capture.read_bytes()), "checked_at": "2024-01-08T07:59:59+09:00"})
    elif fault == "wrong_session":
        _save(stock, {**json.loads(stock.read_bytes()), "session": "2024-01-05"})
    elif fault == "future":
        _save(stock, {**json.loads(stock.read_bytes()), "as_of": "2024-01-08T08:05:01+09:00"})
    elif fault == "stale":
        clock("08:05:06")
    elif fault == "past_open":
        _save(stock, {**json.loads(stock.read_bytes()), "as_of": clock("09:00:00")})
    elif fault == "seed":
        freeze[-1] = "wrong-digest"
    elif fault == "bad_directory":
        stock.parent.chmod(0o750)
    else:
        stock.write_bytes(stock.read_bytes() + 65_536 * b" ")
    _rejected(freeze, capsys)


@pytest.mark.parametrize("fault", [
    "frozen", "capture", "digest", "clock", "quotes", "cash", "funding", "stale_ledger", "stale_quote",
])
def test_untrusted_changes_cannot_resize_frozen_targets(fault, bridge, capsys):
    _, advance, stock, quotes, plan, capture, clock = bridge
    command = advance()
    if fault == "frozen":
        plan.write_bytes(plan.read_bytes() + b" ")
    elif fault == "capture":
        capture.write_bytes(capture.read_bytes() + b" ")
    elif fault == "digest":
        command[-1] = "0" * 64
    elif fault == "clock":
        clock("09:01:00")
    elif fault == "quotes":
        quotes.chmod(0o644)
    elif fault == "cash":
        body = json.loads(stock.read_bytes())
        body["inventory"]["plain"][0]["reserved"] = 2
        _save(stock, body)
    elif fault == "funding":
        _save(stock, {**json.loads(stock.read_bytes()), "first_session": "2024-01-05"})
    elif fault == "stale_ledger":
        _save(stock, {**json.loads(stock.read_bytes()), "as_of": "2024-01-08T08:59:59+09:00"})
    else:
        body = json.loads(quotes.read_bytes())
        body["069500"]["as_of"] = "2024-01-08T08:59:59+09:00"
        _save(quotes, body)
    _rejected(command, capsys)


def test_slow_snapshot_read_cannot_hide_a_stale_quote(bridge, capsys, monkeypatch):
    _, advance, stock, _, _, _, clock = bridge
    command = advance()
    read = dual_handoff._load

    def slow_read(path):
        result = read(path)
        if path == stock:
            clock("09:00:07")
        return result

    monkeypatch.setattr(dual_handoff, "_load", slow_read)
    _rejected(command, capsys)


@pytest.mark.parametrize("flag", ["--root", "--upstream", "--targets"])
def test_frozen_path_cannot_escape_into_a_private_source_subdirectory(bridge, capsys, flag):
    from pathlib import Path

    freeze = bridge[0]
    nested = Path(freeze[freeze.index(flag) + 1]) / "nested"
    nested.mkdir(mode=0o700)
    freeze[freeze.index("--frozen") + 1] = str(nested / "plan.json")
    _rejected(freeze, capsys)


@pytest.mark.parametrize("stamp,ok", [
    ("08:59:59.999999", False), ("09:00:00", True), ("09:00:05", True), ("09:00:05.000001", False)
])
def test_open_and_five_second_boundaries_use_the_same_clock(bridge, capsys, stamp, ok):
    _, advance, stock, quotes, _, _, clock = bridge
    command = advance()
    at = clock("09:00:00")
    _save(stock, {**json.loads(stock.read_bytes()), "as_of": at})
    _save(quotes, {symbol: {**row, "as_of": at} for symbol, row in json.loads(quotes.read_bytes()).items()})
    clock(stamp)
    if ok:
        dual_handoff.main(command)
        assert json.loads(capsys.readouterr().out)["orders"]
    else:
        _rejected(command, capsys)
