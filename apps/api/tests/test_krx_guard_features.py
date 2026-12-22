from datetime import date

import pytest

from app.krx_archive import guard_features as guard

TODAY = date(2026, 12, 21)
RANK_DATE = date(2026, 11, 23)


@pytest.fixture
def market(monkeypatch):
    closes = [{"KOSDAQ-005930": 100, "KOSPI-005935": 100} for _ in range(61)]
    rows = []
    for i in range(360):
        code = f"{i:05d}0" if i else "0000A0"
        rising = i < 120 or 240 <= i < 300
        for t, row in enumerate(closes):
            row[f"KOSPI-{code}"] = 1000 + (t - 40) * (1 if rising else -1)
        # The large cohort at T-20 all rise, middle all fall, small are split evenly.
        shares = 360 - i
        rows.append(
            (
                RANK_DATE,
                code,
                "1000",
                "1",
                str(shares),
                str(1000 * shares),
                None,
                None,
                None,
                None,
                None,
                None,
                None,
            )
        )
        price, volume = (1020, 2) if rising else (980, 1)
        rows.append(
            (
                TODAY,
                code,
                str(price),
                str(volume),
                "1",
                str(price),
                str(price * volume),
                1000,
                1020,
                980,
                price,
                volume,
                0,
            )
        )

    def read(day, rank_day):
        assert (day, rank_day) == (TODAY, RANK_DATE)
        return rows

    monkeypatch.setattr(guard, "_read", read)
    return closes, rows


def test_daily_features_use_prior_sizes_and_verified_turnover(market):
    closes, _ = market
    assert guard.features(TODAY, closes) == pytest.approx(
        {
            "k_above20": 0.5,
            "k_above60": 0.5,
            "k_nhnl60": 0.0,
            "large_above20": 1.0,
            "mid_above20": 0.0,
            "small_above20": 0.5,
            "oc_count": 360,
            "universe_count": 360,
            "top2_weight": 2040 / 360000,
            "oc_adv": 0.5,
            "oc_up_value": 2040 / 3020,
            "oc_clv": 0.5,
        }
    )


def test_missing_days_and_jumps_do_not_change_the_ranking_universe(market):
    closes, _ = market
    del closes[-11]["KOSPI-0000A0"]  # large, rising
    closes[-45]["KOSPI-001200"] *= 3  # mid, falling
    output = guard.features(TODAY, closes)
    assert output["k_above20"] == pytest.approx(179 / 359)
    assert output["k_above60"] == 0.5
    assert output["large_above20"] == 1.0
    assert output["mid_above20"] == 0.0
    assert output["small_above20"] == 0.5


def test_malformed_identity_is_rejected(market):
    closes, rows = market
    closes[-1]["KOSPI-XX0"] = closes[-1].pop("KOSPI-0000A0")
    rows[1] = (TODAY, "XX0", *rows[1][2:])
    with pytest.raises(ValueError, match="identity"):
        guard.features(TODAY, closes)


def test_seeded_ranks_must_match_the_old_universe(market, monkeypatch):
    closes, rows = market
    snapshot = {f"KOSPI-{row[1]}": int(row[5]) for row in rows[::2]}

    def today_only(day, rank_day):
        assert day == TODAY and rank_day is None
        return rows[1::2]

    monkeypatch.setattr(guard, "_read", today_only)
    assert guard.features(TODAY, closes, rank_caps=snapshot)["small_above20"] == 0.5
    snapshot.pop("KOSPI-0000A0")
    with pytest.raises(ValueError, match="capitalization"):
        guard.features(TODAY, closes, rank_caps=snapshot)


def test_reject_inconsistent_values_and_insufficient_turnover(market):
    closes, rows = market
    with pytest.raises(ValueError, match="61 trading"):
        guard.features(TODAY, closes[1:])
    rows[1] = (*rows[1][:5], "1", *rows[1][6:])
    with pytest.raises(ValueError, match="valuation"):
        guard.features(TODAY, closes)
    for index in range(1, 40, 2):
        rows[index] = (*rows[index][:5], "1020", "999999", *rows[index][7:])
    partial = guard.features(TODAY, closes)
    assert partial["oc_adv"] is partial["oc_up_value"] is partial["oc_clv"] is None
    assert partial["oc_count"] == 340 and partial["k_above20"] == 0.5


def test_reject_booleans_and_nonpositive_historical_prices(market):
    closes, _ = market
    closes[1]["KOSPI-0000A0"] = False
    with pytest.raises(ValueError, match="price"):
        guard.features(TODAY, closes)


def test_turnover_without_matching_volume_is_not_invented_for_price_signals(market):
    closes, rows = market
    # First rising stock has volume 2 in the snapshot and 3 in the bar.
    rows[1] = (*rows[1][:11], 3, 0)
    result = guard.features(TODAY, closes)
    assert result["oc_count"] == 359 and result["universe_count"] == 360
    assert result["oc_adv"] == result["oc_clv"] == pytest.approx(179 / 359)
    assert result["oc_up_value"] == pytest.approx(179 * 2040 / (179 * 2040 + 180 * 980))

    # A genuinely flat market bar has no range and is omitted only from CLV.
    rows[1] = (*rows[1][:7], 1020, 1020, 1020, 1020, 2, 2040)
    result = guard.features(TODAY, closes)
    assert result["oc_adv"] == pytest.approx(179 / 360)
    assert result["oc_clv"] == pytest.approx(179 / 359)
    assert result["oc_up_value"] == pytest.approx(179 * 2040 / (180 * 3020))
