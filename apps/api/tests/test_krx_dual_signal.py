import json
from math import sin

import numpy as np
import pytest

from app.krx_archive.dual_signal import signal
from app.krx_archive.sessions import xkrx


def _inputs():
    days = xkrx().sessions_in_range("2023-01-02", "2023-12-28")
    rows = [
        {
            "date": str(day.date()),
            "stock_close": 100 + i * 0.2 + sin(i),
            "k_above20": 0.45,
            "k_above60": 0.6,
            "k_nhnl60": 0.2,
            "oc_adv": 0.4,
            "oc_up_value": 0.6,
            "top2_weight": 0.2,
            "small_above20": 0.4,
            "mid_above20": 0.6,
            "large_above20": 0.7,
        }
        for i, day in enumerate(days)
    ]
    flows = [
        {"date": row["date"], "foreign_spot": i % 5 - 2, "foreign_futures": i % 3 - 1, "turnover": 1_000}
        for i, row in enumerate(rows)
    ]
    fit = {
        "xavg": np.zeros(4), "xsd": np.ones(4), "cavg": np.zeros(11), "csd": np.ones(11),
        "residual": np.zeros((12, 4)), "sd": np.ones(4), "beta": np.array([1, 0, 0, 0]), "norm": 1.0,
    }
    prior = {"latch": False, "shield": False, "relief": False, "blocked": False}
    return rows, {"broad": 0.6, "guard": False, "day1": 0.2}, fit, prior, flows


def test_residual_adjustment_and_independent_leverage_in_a_rising_market():
    history, base, fit, prior, flows = _inputs()
    fit["residual"][0, 0] = 0.1
    result = signal(history, base, fit, prior, flows)
    # Price leadership of 0.20 minus a 0.10 intercept, at a 10% step.
    assert result["broad"] == pytest.approx(0.61)
    assert result["leveraged_fraction"] == 0.75
    assert result["state"] == prior
    assert not result["emergency"]
    assert result["day1"] == 0.2
    json.dumps(result, allow_nan=False)


def test_latch_exits_below_40_percent_or_on_monthly_guard():
    rows, base, fit, prior, flows = _inputs()
    rows[-1]["k_above20"] = 0.51
    active = signal(rows, base, fit, prior, flows)
    assert active["broad"] == 1.0
    rows[-1]["k_above20"] = 0.40
    assert signal(rows, base, fit, active["state"], flows)["broad"] == 1.0
    rows[-1]["k_above20"] = 0.39
    assert signal(rows, base, fit, active["state"], flows)["broad"] == pytest.approx(0.62)
    rows[-1]["k_above20"] = 0.7
    guarded = signal(rows, dict(base, guard=True), fit, active["state"], flows)
    assert guarded["broad"] == 0.6
    assert guarded["leveraged_fraction"] == 0.0
    assert not guarded["state"]["latch"]


def test_long_defense_preserves_only_the_allowed_positive_adjustment():
    rows, base, fit, prior, flows = _inputs()
    base["broad"] = 0.24
    rows[-1]["stock_close"] = 80
    reduced = signal(rows, base, fit, prior, flows)
    assert reduced["state"]["shield"] and not reduced["state"]["relief"]
    assert reduced["broad"] == pytest.approx(0.25)
    for row in rows[-21:-1]:
        row["stock_close"] = 80
    rows[-1].update(k_above20=0.6, stock_close=84)
    relief = signal(rows, base, fit, reduced["state"], flows)
    assert relief["state"]["relief"]
    assert relief["broad"] == pytest.approx(0.26)
    assert relief["leveraged_fraction"] == 0.0


def test_joint_selloff_blocks_only_the_leveraged_sleeve_until_ma10_recovers():
    rows, base, fit, prior, flows = _inputs()
    for i, row in enumerate(rows[-21:]):
        row["stock_close"] = 145 + (-1) ** i * 4
    rows[-1]["stock_close"] = 141
    for row in flows[-3:]:
        row.update(foreign_spot=-10, foreign_futures=-10)
    selloff = signal(rows, base, fit, prior, flows)
    assert selloff["reason"] == "joint_selloff"
    assert selloff["emergency"] and not selloff["leveraged_fraction"]
    for row in flows[-3:]:
        row["foreign_futures"] = 10
    waiting = signal(rows, base, fit, selloff["state"], flows)
    assert waiting["reason"] == "awaiting_recovery" and waiting["emergency"]
    rows[-1]["stock_close"] = 152
    recovered = signal(rows, base, fit, waiting["state"], flows)
    assert recovered["reason"] is None and recovered["leveraged_fraction"] == 0.75
    assert selloff["broad"] == waiting["broad"] == recovered["broad"]


def test_missing_stale_future_or_invalid_flow_never_unblocks_leverage():
    rows, base, fit, prior, flows = _inputs()
    expected = signal(rows, base, fit, prior, flows)
    for invalid in (
        None, [], flows[:-1], flows[-10:], flows[:-2] + flows[-1:],
        flows + [dict(flows[-1], date="2024-01-02")],
        flows[:-1] + [dict(flows[-1], turnover=0)],
        flows[:-1] + [dict(flows[-1], foreign_spot=np.nan)],
        flows[:-1] + [dict(flows[-1], foreign_futures=10**36)],
        [dict(row, foreign_spot=0) for row in flows],
        [dict(row, turnover=1e-300, foreign_spot=1e65) for row in flows],
    ):
        result = signal(rows, base, fit, prior, invalid)
        assert result["broad"] == expected["broad"]
        assert result["emergency"] and result["state"]["blocked"] and not result["leveraged_fraction"]
        assert result["reason"] == "flow_unavailable"


def test_broken_history_model_state_or_baseline_rejected_even_when_latched():
    rows, base, fit, prior, flows = _inputs()
    rows[-1]["k_above20"] = 0.7
    for history, decision, model, state in (
        (rows[:-2] + rows[-1:], base, fit, prior),
        (rows[-199:], base, fit, prior),
        (rows, dict(base, guard=1), fit, prior),
        (rows, dict(base, day1=np.nan), fit, prior),
        (rows, dict(base, broad=2), fit, prior),
        (rows, base, dict(fit, xsd=np.zeros(4)), prior),
        (rows, base, dict(fit, sd=np.ones(1)), prior),
        (rows, base, dict(fit, residual=np.zeros((11, 4))), prior),
        (rows, base, dict(fit, norm=0), prior),
        (rows, base, fit, dict(prior, blocked="false")),
    ):
        with pytest.raises(ValueError):
            signal(history, decision, model, state, flows)
    rows[-5]["oc_up_value"] = None
    with pytest.raises(ValueError):
        signal(rows, base, fit, prior, flows)


@pytest.mark.parametrize(("offset", "field"), [(-20, "oc_adv"), (-6, "oc_up_value")])
def test_optional_timing_gap_preserves_the_baseline_latch_and_stops(offset, field):
    rows, base, fit, prior, flows = _inputs()
    rows[offset][field] = None
    result = signal(rows, base, fit, prior, flows)
    assert result["forecast"] is None and result["broad"] == base["broad"]
    assert result["leveraged_fraction"] == 0.75
    rows[-1]["k_above20"] = 0.7
    latched = signal(rows, base, fit, prior, flows)
    assert latched["state"]["latch"] and latched["broad"] == 1.0
    guarded = signal(rows, dict(base, guard=True), fit, latched["state"], [])
    assert guarded["guard"] and guarded["broad"] == base["broad"]
    assert guarded["emergency"] and guarded["leveraged_fraction"] == 0.0
    rows[-12]["oc_adv"] = 1.1
    with pytest.raises(ValueError, match="market"):
        signal(rows, base, fit, prior, flows)


def test_older_absence_can_restart_only_on_a_valid_contiguous_48_session_suffix():
    rows, base, fit, prior, flows = _inputs()
    recent = flows[-83:]
    suffix = recent[-48:]
    # Break the variance estimate of the prefix. No samples before a gap may
    # influence the leverage test, and no prices/flows may bridge the gap.
    for row in recent[:-49]:
        row.update(foreign_spot=1_000_000, foreign_futures=10_000)
    for i, row in enumerate(rows[-21:]):
        row["stock_close"] = 145 + (-1) ** i * 4
    for row in suffix[-3:]:
        row.update(foreign_spot=-10, foreign_futures=-10)
    shorter = signal(rows, base, fit, prior, suffix)
    assert shorter["reason"] == "joint_selloff"
    gapped = recent[:-49] + suffix
    assert signal(rows, base, fit, prior, gapped) == shorter
    for invalid in (
        recent[:-48] + recent[-47:],
        [gapped[0], *gapped],
        [gapped[1], gapped[0], *gapped[2:]],
        [dict(gapped[0], turnover=0), *gapped[1:]],
        [dict(gapped[0], date="2023-01-01"), *gapped[1:]],
        [dict(gapped[0], date="2024-01-02"), *gapped[1:]],
        gapped[:-1],
    ):
        assert signal(rows, base, fit, prior, invalid)["reason"] == "flow_unavailable"


def test_skipped_plan_still_activates_defense_before_partial_recovery():
    rows, base, fit, stale, flows = _inputs()
    base["broad"] = 0.24
    # The narrow selloff has a close, but no persisted plan or state update.
    rows[-2].update(stock_close=110, k_above20=0.3)
    previous = np.mean([row["stock_close"] for row in rows[-200:-1]])
    rows[-1].update(stock_close=float(1.01 * previous), k_above20=0.6)
    result = signal(rows, base, fit, stale, flows)
    assert result["state"]["shield"] and not result["state"]["relief"]
    assert result["broad"] == pytest.approx(0.25)
    assert not result["state"]["latch"] and not result["leveraged_fraction"]
    rows[-1]["stock_close"] = float(1.03 * previous)
    released = signal(rows, base, fit, result["state"], flows)
    assert not released["state"]["shield"]
    assert released["broad"] == 1.0 and released["leveraged_fraction"] == 0.75
