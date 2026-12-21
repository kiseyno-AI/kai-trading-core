from copy import deepcopy
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock

import pytest

from app.agent_context.orchestrator_helpers import (
    build_decider_source_context_generation,
    build_durable_decider_input_generation,
    durable_decider_source_context_fingerprint_matches,
)
from app.core.settings import settings
from app.macro_context.service import DEFAULT_FRED_SERIES, MacroContextService
from app.macro_context.store import MacroContextObservationRecord


@pytest.fixture
def weekend(monkeypatch):
    friday = datetime(2026, 12, 18, 12, tzinfo=UTC)
    store = Mock()
    configs = list(DEFAULT_FRED_SERIES.values())
    store.load_latest_by_series.return_value = {
        (cfg.source, cfg.series_id): MacroContextObservationRecord(
            id=None,
            source=cfg.source,
            series_id=cfg.series_id,
            series_name=None,
            country_code=None,
            observation_period="2026-12-17",
            observation_date=friday.date() - timedelta(days=1),
            value=12.0 if cfg.series_id == "VIXCLS" else 3.0,
            unit=cfg.unit,
            frequency=cfg.frequency,
            fetched_at=friday,
            source_status="ok",
            status_detail=None,
            payload=None,
            created_at=None,
            updated_at=None,
        )
        for cfg in configs
    }
    service = MacroContextService(store=store)
    monkeypatch.setattr(service, "_context_series", lambda: configs)
    monkeypatch.setattr(settings, "macro_context_stale_after_hours", 48)
    return tuple(
        service.get_context(as_of_date=friday.date(), now=friday + timedelta(hours=age))
        for age in (1, 60)
    )


def _matches(original, refreshed):
    def fingerprint(macro):
        return build_durable_decider_input_generation(
            source_context={"macro_context": macro}
        )["source_context_fingerprint"]

    return durable_decider_source_context_fingerprint_matches(
        expected_fingerprint=fingerprint(original),
        observed_fingerprint=fingerprint(refreshed),
        refreshed_source_context={"macro_context": refreshed},
        expected_source_context={"macro_context": original},
    )


def test_friday_fred_evidence_survives_weekend_without_reviving_live_labels(weekend):
    original, refreshed = weekend
    assert original["macro_regime_summary"]["global_risk_label"] == "global_risk_on"
    assert (
        refreshed["macro_regime_summary"]["global_risk_label"] == "global_risk_unknown"
    )
    before = deepcopy(refreshed)
    assert _matches(original, refreshed)
    assert refreshed == before


@pytest.mark.parametrize(
    "key, value",
    [
        ("latest_value", 12.1),
        ("observation_date", "2026-12-16"),
        ("source", "another_provider"),
        ("status", "missing"),
        ("source_status", "unavailable"),
    ],
)
def test_weekend_cannot_hide_changed_fred_inputs(weekend, key, value):
    original, refreshed = weekend
    row = next(r for r in refreshed["series"] if r["series_id"] == "VIXCLS")
    row[key] = value
    assert not _matches(original, refreshed)


@pytest.mark.parametrize("side", [0, 1])
def test_inconsistent_risk_label_invalidates_decision(weekend, side):
    weekend[side]["macro_regime_summary"]["risk_label"] = "risk_stress"
    assert not _matches(*weekend)


def test_legacy_fred_fingerprint_keeps_cutoff_compatibility(weekend):
    original, refreshed = weekend
    original.pop("generated_at")
    original["freshness"].pop("knowledge_cutoff_applied")
    for row in original["series"]:
        row["freshness"].pop("age_hours")
    old = {"macro_context": original}
    new = {"macro_context": refreshed}
    assert durable_decider_source_context_fingerprint_matches(
        expected_fingerprint=build_decider_source_context_generation(old)[
            "fingerprint"
        ],
        observed_fingerprint=build_durable_decider_input_generation(source_context=new)[
            "source_context_fingerprint"
        ],
        refreshed_source_context=new,
        expected_source_context={'symbol_day_context': old},
    )


@pytest.mark.parametrize("age", [None, 47, 48])
def test_stale_flag_alone_cannot_prove_expiry(weekend, age):
    original, refreshed = weekend
    row = next(r for r in refreshed["series"] if r["series_id"] == "VIXCLS")
    row["freshness"]["age_hours"] = age
    assert not _matches(original, refreshed)


@pytest.mark.parametrize(
    "field,value", [("fetched_at", "2026-12-18T15:00:00+00:00"), ("stale_after_hours", 36)]
)
def test_weekend_cannot_hide_a_refetch_or_a_different_expiry_limit(weekend, field, value):
    original, refreshed = weekend
    row = next(r for r in refreshed["series"] if r["series_id"] == "VIXCLS")
    row["freshness"][field] = value
    assert not _matches(original, refreshed)


def test_missing_projected_macro_summary_fails_closed(weekend, monkeypatch):
    from app.agent_context import orchestrator_helpers as helpers

    original, refreshed = weekend
    old = build_durable_decider_input_generation(source_context={"macro_context": original})
    new = build_durable_decider_input_generation(source_context={"macro_context": refreshed})
    monkeypatch.setattr(helpers, "_durable_decider_source_context", lambda _: {})
    assert not durable_decider_source_context_fingerprint_matches(
        expected_fingerprint=old["source_context_fingerprint"],
        observed_fingerprint=new["source_context_fingerprint"],
        refreshed_source_context={"macro_context": refreshed},
        expected_source_context={"macro_context": original},
    )
