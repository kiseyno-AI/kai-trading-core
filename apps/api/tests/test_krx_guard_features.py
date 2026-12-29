from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace

import pytest

from app.krx_archive import guard_features as guard

TODAY = date(2026, 12, 21)
RANK_DATE = date(2026, 11, 23)


def _observations(rows):
    for (
        day,
        code,
        price,
        qty,
        shares,
        cap,
        value,
        op,
        hi,
        lo,
        close,
        volume,
        amount,
    ) in rows:
        stamp = datetime.combine(day, datetime.min.time(), UTC) + timedelta(hours=8)
        v = SimpleNamespace(
            market_date=day,
            market="KOSPI",
            symbol_id=7,
            scope_key=code,
            captured_at=stamp,
            created_at=stamp,
            updated_at=stamp,
            payload={
                "market": "KOSPI",
                "close_price": price,
                "volume": qty,
                "listed_shares": shares,
                "market_cap": cap,
                "trading_value": value,
            },
        )
        b = (
            None
            if op is None
            else SimpleNamespace(
                trade_date=day,
                symbol_id=7,
                repair_origin_eod_run_id=None,
                captured_at=stamp,
                open_price=op,
                high_price=hi,
                low_price=lo,
                close_price=close,
                volume=volume,
                turnover=amount,
                source="pykrx",
            )
        )
        yield v, b, None


@pytest.fixture
def market(monkeypatch):
    monkeypatch.setattr(guard, "now", lambda: datetime(2026, 12, 24, 20, tzinfo=UTC))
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
        return list(_observations(rows))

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
    with pytest.raises(ValueError, match="identity"):
        guard.session_timing(TODAY, closes[-1])


def test_seeded_ranks_must_match_the_old_universe(market, monkeypatch):
    closes, rows = market
    snapshot = {f"KOSPI-{row[1]}": int(row[5]) for row in rows[::2]}

    def today_only(day, rank_day):
        assert day == TODAY and rank_day is None
        return list(_observations(rows[1::2]))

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


def test_distinct_valuation_close_requires_confirmed_daily_bar_and_cash(market, monkeypatch):
    closes, rows = market
    evidence = list(_observations(rows))
    monkeypatch.setattr(guard, "_read", lambda *_: evidence)
    for i in range(1, 41, 2):
        value, bar, _ = evidence[i]
        bar.close_price = 990
        # The KIS J quote was taken before the 16:00 KRX after-market open.
        stamp = datetime(2026, 12, 21, 6, 35, tzinfo=UTC)
        payload = {
            "feature_version": "kis_quote2_snapshot_v1",
            "source_endpoint": "inquire-price-2",
            "market_code": "J",
            "raw": {
                "stck_shrn_iscd": value.scope_key,
                "stck_bsop_date": "20261221",
                "trht_yn": "N",
                "stck_oprc": "1000",
                "stck_hgpr": "1020",
                "stck_lwpr": "980",
                "stck_prpr": "990",
                "acml_vol": "2",
                "acml_tr_pbmn": "2040",
            },
        }
        risk = SimpleNamespace(
            market_date=TODAY,
            source=payload["feature_version"],
            source_endpoint=payload["source_endpoint"],
            market_code="J",
            is_trade_halted=False,
            snapshot_payload=payload,
            captured_at=stamp,
            created_at=stamp,
            updated_at=stamp,
        )
        evidence[i] = value, bar, risk
    result = guard.features(TODAY, closes)
    assert result["oc_count"] == 360
    assert result["oc_adv"] == pytest.approx(160 / 360)
    assert result["oc_clv"] == pytest.approx(165 / 360)
    assert result["oc_up_value"] == pytest.approx(160 * 2040 / (180 * 3020))
    assert result["k_above20"] == 0.5
    # A late J quote can match the chart on every field but still reflect 20:00.
    risk = evidence[13][2]
    risk.captured_at = risk.created_at = risk.updated_at = datetime(2026, 12, 21, 12, tzinfo=UTC)
    assert guard.features(TODAY, closes)["oc_count"] == 359
    evidence[1][2].snapshot_payload["raw"]["acml_vol"] = "3"
    evidence[3][2].snapshot_payload["raw"]["acml_tr_pbmn"] = "2039"
    evidence[5][2].snapshot_payload["raw"]["stck_bsop_date"] = "20261218"
    evidence[7][2].updated_at += timedelta(days=1)
    evidence[9][1].turnover = 2000
    evidence[11][2].snapshot_payload["raw"]["stck_hgpr"] = "1030"
    assert guard.features(TODAY, closes)["oc_count"] == 353
    for i in range(1, 41, 2):
        evidence[i][2].is_trade_halted = True
    assert guard.features(TODAY, closes)["oc_adv"] is None


def test_prior_timing_rejects_late_observations_and_invalid_json(market, monkeypatch):
    closes, rows = market
    evidence = list(_observations(rows[1::2]))
    monkeypatch.setattr(guard, "_read", lambda *_: evidence)
    evidence[0][0].updated_at += timedelta(days=1)
    evidence[1][1].captured_at -= timedelta(hours=2)
    assert guard.session_timing(TODAY, closes[-1])["oc_count"] == 358
    evidence[2][0].payload = []
    with pytest.raises(ValueError, match="valuation"):
        guard.session_timing(TODAY, closes[-1])


def test_transient_database_startup_retries_one_read_only(market, monkeypatch):
    from sqlalchemy.exc import OperationalError

    closes, _ = market
    read = guard._read
    attempts = []

    def starting(*args):
        attempts.append(args)
        if len(attempts) == 1:
            raise OperationalError(None, None, OSError("DB starting"))
        return read(*args)

    monkeypatch.setattr(guard, "_read", starting)
    monkeypatch.setattr("time.sleep", lambda _: None)
    assert guard.features(TODAY, closes)["oc_count"] == 360
    assert attempts == [(TODAY, RANK_DATE)] * 2

    def offline(*args):
        attempts.append(args)
        raise OperationalError(None, None, OSError("DB offline"))

    monkeypatch.setattr(guard, "_read", offline)
    with pytest.raises(OperationalError):
        guard.features(TODAY, closes)
    assert len(attempts) == 4


def test_cap_confirmed_regular_closes_for_current_and_rank_day(market, monkeypatch):
    closes, rows = market
    evidence = list(_observations(rows))
    monkeypatch.setattr(guard, "_read", lambda *_: evidence)
    for i, price in enumerate((1000, 1020)):
        value, _, _ = evidence[i]
        value.payload.update(close_price="1050", volume="4", trading_value="4200")
        bar = SimpleNamespace(
            symbol_id=7, repair_origin_eod_run_id=None, trade_date=value.market_date, captured_at=value.captured_at,
            open_price=1000, low_price=980, high_price=1020, close_price=price,
            volume=2, turnover=0, source="pykrx",
        )
        evidence[i] = value, bar, None
    # The regular close agrees with capitalization. The other session's cash does not.
    result = guard.features(TODAY, closes)
    assert result["oc_count"] == 359 and result["k_above20"] == 0.5
    assert evidence[1][0].payload["close_price"] == "1050"
    # Even matching volume and an in-range total cannot bind cash from a conflicting mark.
    evidence[1][0].payload.update(volume="2", trading_value="2000")
    assert guard.features(TODAY, closes)["oc_count"] == 359
    evidence[1][1].turnover = 2040
    assert guard.features(TODAY, closes)["oc_count"] == 360
    evidence[0][1].captured_at += timedelta(days=1)
    with pytest.raises(ValueError, match="valuation"):
        guard.features(TODAY, closes)
