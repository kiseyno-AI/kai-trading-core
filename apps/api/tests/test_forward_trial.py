import asyncio
import json
from datetime import datetime, timedelta

import pytest

from app.krx_archive import forward_trial as trial


def at(hour, minute=0, day=4):
    return datetime(2027, 1, day, hour, minute, tzinfo=trial.KST)


def inputs():
    return {
        "session": "2027-01-04",
        "signal_day": "2026-12-30",
        "captured": at(7).isoformat(),
        "checked_at": at(8).isoformat(),
        "signal": {
            "broad": 0.8,
            "guard": False,
            "day1": 0.1,
            "emergency": False,
            "state": {"shield": False, "relief": False},
            "leveraged_fraction": 0.75,
        },
        "reference_closes_krw": dict(zip(trial.SYMBOLS, (100000, 50000, 100000))),
    }


def test_early_open_freeze_replay_and_mark(tmp_path, monkeypatch):
    state = trial.initial("sha")
    monkeypatch.setattr(trial, "now", lambda: at(9))
    trial.freeze(state, inputs(), [100] * 11)
    day = state["current"]
    assert day["signal"]["leveraged_fraction"] == 0.5
    assert day["slot"] == 0
    calls = []

    async def fake(start, end):
        calls.append(start)
        stamp = (start + timedelta(seconds=6 * len(calls))).isoformat()
        return {
            s: {"bid": 99995, "ask": 100000, "bid_size": 5, "ask_size": 5, "received": stamp, "observed": stamp}
            for s in trial.SYMBOLS
        }

    async def immediate(seconds):
        pass

    path = tmp_path / "trial.json"
    monkeypatch.setattr(trial.asyncio, "sleep", immediate)
    monkeypatch.setattr(trial.forward_book, "sample", fake)
    asyncio.run(trial.observe(state, path))
    assert not calls
    monkeypatch.setattr(trial, "now", lambda: at(10))
    asyncio.run(trial.observe(state, path))
    saved = json.loads(path.read_bytes())
    assert len(calls) == 3
    assert saved["arms"]["base"]["book"]["plain"]["lots"][0][1] == 5
    assert saved["current"]["windows"]["open"]["status"] == "complete"
    asyncio.run(trial.observe(saved, path))
    assert len(calls) == 3
    assert saved == json.loads(path.read_bytes())
    monkeypatch.setattr(trial, "now", lambda: at(22))
    trial.mark(saved, [{"day": "2027-01-04", "closes": [90000, 50000, 100000]}])
    assert saved["current"] is None
    record = saved["history"][0]
    assert record["marks"]["base"]["combined"]["mdd_pct"] < 0
    assert record["complete"]


def test_missed_open_cannot_be_filled_later_or_hidden(tmp_path, monkeypatch):
    state = trial.initial("sha")
    monkeypatch.setattr(trial, "now", lambda: at(8))
    trial.freeze(state, inputs(), [100] * 11)
    monkeypatch.setattr(trial, "now", lambda: at(11))
    asyncio.run(trial.observe(state, tmp_path / "trial.json"))
    assert state["current"]["windows"]["open"]["status"] == "missed"
    assert state["arms"]["base"]["book"] == trial.dual_account.accounts()
    monkeypatch.setattr(trial, "now", lambda: at(22))
    trial.mark(state, [{"day": "2027-01-04", "closes": [90000, 50000, 100000]}])
    assert not state["history"][0]["complete"]


def test_never_freeze_after_open(monkeypatch):
    monkeypatch.setattr(trial, "now", lambda: at(10))
    with pytest.raises(ValueError):
        trial.freeze(trial.initial("sha"), inputs(), [100] * 11)


def test_no_backfill_after_interruption_and_gap_invalidates_cumulative_results(tmp_path, monkeypatch):
    state = trial.initial("sha")
    monkeypatch.setattr(trial, "now", lambda: at(8))
    trial.freeze(state, inputs(), [100] * 11)
    state["current"]["windows"]["open"] = {"status": "sampling", "tape": []}
    monkeypatch.setattr(trial, "now", lambda: at(10))
    asyncio.run(trial.observe(state, tmp_path / "trial.json"))
    assert state["current"]["windows"]["open"]["status"] == "interrupted"
    monkeypatch.setattr(trial, "now", lambda: at(22, day=5))
    trial.mark(
        state,
        [
            {"day": "2027-01-04", "closes": [90000, 50000, 100000]},
            {"day": "2027-01-05", "closes": [94000, 50000, 99000]},
        ],
    )
    first, second = state["history"]
    assert not first["cumulative_complete"] and not second["cumulative_complete"]
    assert second["reason"] == "no_frozen_plan"


def test_close_only_plain_buys_use_two_samples_before_auction(tmp_path, monkeypatch):
    state = trial.initial("sha")
    observation = inputs()
    observation["signal"].update(day1=-0.1, leveraged_fraction=0)
    monkeypatch.setattr(trial, "now", lambda: at(8))
    trial.freeze(state, observation, [100] * 11)
    monkeypatch.setattr(trial, "now", lambda: at(15, 19))
    calls = []

    async def fake(start, end):
        assert end == at(15, 20)
        calls.append(start)
        stamp = (start + timedelta(seconds=6 * len(calls))).isoformat()
        return {
            s: {
                "bid": 99995,
                "ask": 100000,
                "bid_size": 50,
                "ask_size": 50,
                "received": stamp,
                "observed": stamp,
            }
            for s in trial.SYMBOLS
        }

    async def immediate(seconds):
        pass

    monkeypatch.setattr(trial.asyncio, "sleep", immediate)
    monkeypatch.setattr(trial.forward_book, "sample", fake)
    asyncio.run(trial.observe(state, tmp_path / "trial.json"))
    assert len(calls) == 2
    monkeypatch.setattr(trial, "now", lambda: at(22))
    trial.mark(state, [{"day": "2027-01-04", "closes": [90000, 50000, 100000]}])
    (record,) = state["history"]
    assert record["marks"]["base"]["combined"]["cost"] > 0
    assert record["marks"]["base"]["combined"]["cost"] == pytest.approx(
        record["windows"]["close"]["results"]["base"]["fees"]
    )
