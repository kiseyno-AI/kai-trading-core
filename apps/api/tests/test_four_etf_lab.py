"""Deterministic ETF rebalance cases for the isolated four-strategy simulator."""

from copy import deepcopy

import pytest

from tests.four_etf_lab import exercise


@pytest.mark.parametrize("half,ordinary,leverage", [(False, 25, 65), (True, 50, 43)])
def test_lab_enters_and_exits_both_models_from_separate_settled_lots(half, ordinary, leverage):
    funds: dict[str, list[dict]] = {
        name: [
            {"cash": 1_000_000, "reserved": 0, "available": 1_000_000, "holdings": {}, "reserved_sales": {}}
            for _ in range(5)
        ]
        for name in ("plain", "leveraged")
    }
    original = deepcopy(funds)

    def settle(stage):
        before = deepcopy(funds)
        result = exercise(funds, stage, half=True) if half else exercise(funds, stage)
        assert funds == before
        assert result["session"] == ("2027-01-04" if stage == "open" else "2027-01-11")
        legs = set()
        for row in result["orders"]:
            name, code = row["strategy"], row["symbol"]
            assert row["lot"] == 0 and result["quotes"][code]["as_of"] == result["now"]
            qty = row["quantity"] * (1 if row["side"] == "buy" else -1)
            slot = funds[name][0]
            held = slot["holdings"]
            held[code] = held.get(code, 0) + qty
            slot["cash"] -= qty * row["limit_price"]
            slot["available"] = slot["cash"]
            assert slot["cash"] >= 0 and held[code] >= 0
            legs.add((name, code, qty))
        return legs

    assert settle("open") == {("plain", "069500", 99), ("leveraged", "069500", ordinary)}
    assert settle("open") == {("leveraged", "122630", leverage)}
    assert not settle("open")
    assert settle("close") == {("plain", "069500", -99), ("leveraged", "122630", -leverage)}
    assert ("leveraged", "069500", -ordinary) in settle("close")
    assert any(code == "114260" for _, code, _ in settle("close"))
    assert not settle("close")
    for name in funds:
        assert funds[name][1:] == original[name][1:]
        assert funds[name][0]["holdings"]["069500"] == 0
        assert not funds[name][0]["holdings"].get("122630")
