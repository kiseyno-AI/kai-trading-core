# GET /market/snapshot

## Summary
Returns a compact market-condition payload for the dashboard card from Core’s persisted market snapshot cache, aggregating:
- KOSPI/KOSDAQ current snapshot from KIS
- market-level foreign/institutional flow from KIS
- USD/KRW from the existing Korea Exim service
- explicit degradation metadata when the USD/KRW leg is stale or unavailable
- explicit cache freshness metadata for the current persisted read model
- explicit HTTP proof fields: `legs`, per-market limit counts, `breadth_raw_buckets`, `breadth_completeness` with master evidence, provider date/time, and `index_leg`

These fields are whitelisted by optional typed response models. Missing legacy
proof remains null, numeric/boolean proof is not coerced from other types, and
unknown internal fields are excluded. Serving proof does not grant live BUY
authority: consumers still validate its status, counts, date and freshness.

Runtime requirements:
- KIS reads resolve to the real domain by default through `MARKET_SNAPSHOT_KIS_USE_REAL=true`, because the selected KIS index and investor-flow APIs are real-domain only
- required secrets: `KIS_APP_KEY`, `KIS_APP_SECRET`, `KOREAEXIM_API_KEY`
- the normal full-snapshot and FX cadence is controlled by `MARKET_SNAPSHOT_REFRESH_INTERVAL_SECONDS` (default `3600`)
- on a KRX trading day, the half-open `08:50:00`–`15:31:00` KST open-drive window refreshes indices every `MARKET_SNAPSHOT_OPEN_DRIVE_REFRESH_INTERVAL_SECONDS` (default `15`) and investor flow every `MARKET_SNAPSHOT_INVESTOR_FLOW_REFRESH_INTERVAL_SECONDS` (default `300`). FX retains its normal cadence
- `MARKET_SNAPSHOT_OPEN_DRIVE_MAX_AGE_SECONDS` (default `360`) is the maximum provider-observation age accepted by the open-drive decision path; the refresh interval cannot exceed it
- a timed-out background refresh remains single-flight and shielded from cancellation. A later successful completion clears its timeout cooldown instead of allowing a duplicate provider request
- `GET /broker/kis/health` exposes `market_snapshot_runtime` for readiness/debugging

Degradation behavior:
- A missing market in a partial refresh has `index_leg.status=unavailable`, a diagnostic error and null price and provider time. The other market can have valid evidence. Check each row independently. The internal ordering timestamp is excluded.
- request-time reads do not call KIS or Korea Exim directly; Core serves the last persisted snapshot
- the KIS index time-series request includes prior-session rows so a pre-open refresh can retain the latest provider business-date/time proof instead of relying on the collection clock
- Core never persists or serves a newly built snapshot without a timezone-aware provider `as_of`. A failed refresh preserves a valid last-good snapshot as stale; without one, the route returns `503` until provider evidence is available
- legacy cache rows with `as_of: null` are treated as immediately due and do not use `collected_at` as an ordering substitute, allowing a valid prior-session observation to repair the cache
- if Korea Exim returns `result=4` or another USD/KRW-only failure during a background refresh, the endpoint still returns `200` with preserved KIS market rows
- top-level `status`, `missing_fields`, and `stale_reason` describe whether the snapshot is `ready`, `stale`, or `partial`
- `usd_krw.status` is `ready`, `stale`, or `missing`; `usd_krw.source` is `live`, `cache`, or `unavailable`
- when a prior USD/KRW fetch succeeded, Core reuses the latest durable USD/KRW snapshot from `current_fx_rate_snapshots` and marks the FX leg stale instead of failing the whole snapshot
- when no cached USD/KRW value exists, the snapshot becomes partial and `missing_fields` includes the missing FX fields
- `freshness` reports the current cache cadence, last refresh attempt/success timestamps, next due time, and whether the last refresh was `success`, `degraded`, or `error`
- each market row binds its value to `provider_business_date`, `provider_session_time`, and timezone-aware `provider_observed_at`; `index_leg.status: "ready"` also requires a matching KIS intraday-bar observation and receipt-time freshness proof
- the 08:50 PREOPEN refresh may retain prior-session evidence, but `flow_leg.current_session` remains false and live KRX BUY stays fail-closed until the first same-day regular-session provider proof at or after 09:00
- during OPEN, `flow_leg.status: "ready"` requires same-day regular-session provenance and observation age no greater than `MARKET_SNAPSHOT_OPEN_DRIVE_MAX_AGE_SECONDS`
- after close, an unavailable or unverified flow refresh preserves the last trusted same-date closing flow as `flow_leg.status: "cached"` with its original provider timestamp. That evidence is valid only for same-market-date EOD context; live execution still fails the freshness gate, and a next-day PREOPEN date mismatch cannot revive it
- `trading_value` keeps KIS `acml_tr_pbmn` semantics and is paired with `trading_value_unit: "million_krw"`
- `foreign_net_value` and `institution_net_value` are normalized from KIS `*_tr_pbmn` fields into raw KRW and are paired with `investor_flow_value_unit: "krw"`

## Example request

A completed same-date KIS master supplies an upper bound for each market.
`bounded` retains valid partial counts and their proof. `verified` means the
observed count equals that upper bound. Missing or invalid proof remains
`unverified`. Live consumers independently validate proof and calculate
breadth from observed advances, unchanged issues and declines.

This row has 1,746 observed issues, including 985 advances, 93 unchanged and
668 declines. The gap of 92 affects coverage only. The decline ratio is 668 / 1,746.

```json
{
  "advancers": 985,
  "unchanged": 93,
  "decliners": 668,
  "upper_limit_count": 5,
  "lower_limit_count": 1,
  "breadth_raw_buckets": {
    "upper_limit_count": 5,
    "advancers": 985,
    "unchanged": 93,
    "decliners": 668,
    "lower_limit_count": 1
  },
  "breadth_completeness": {
    "status": "bounded",
    "expected_symbol_count": 1838,
    "observed_symbol_count": 1746,
    "unobserved_symbol_count": 92,
    "coverage_ratio": 0.949946,
    "risk_count_basis": "observed_only",
    "limit_bucket_semantics": "included_in_direction_counts",
    "verification_basis": "kis_directional_buckets_with_same_date_completed_master_upper_bound",
    "master_count_relation": "upper_bound",
    "expected_universe": {
      "provider": "kis_master",
      "market_date": "2026-12-08",
      "completed_at": "2026-12-08T08:00:00+09:00",
      "symbol_count": 1838,
      "relation_to_observed_count": "upper_bound",
      "membership_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    }
  }
}
```

```http
GET /market/snapshot
```

## Example response

Each market row may also carry `intraday_context`. The existing cache JSON retains
at most 12 same-session observations from the last 1,200 seconds, with the exact
KOSPI/KOSDAQ index identity and completed-master membership hash. `ready` means
at least three distinct provider timestamps spanning 600 seconds; it describes
available history, not a recovery judgment. Unverified/current-stale data is
`unavailable`; insufficient history is `warming`. These states do not block the
ordinary snapshot or daily/handoff paths. Reading adds no provider calls.

With `risk_count_basis="observed_only"`, both `up_ratio` and the v1 compatibility
field `up_ratio_upper` equal advances divided by observed issues. `up_ratio_delta`
subtracts the first observed ratio from the latest. Legacy cache rows retain the
raw counts. Their old trend history is omitted until a new window starts.

```json
{
  "intraday_context": {
    "schema_version": "krx_market_intraday_v1",
    "risk_count_basis": "observed_only",
    "source": "kis_index_intraday_bar",
    "market": "KOSPI",
    "index_code": "0001",
    "session_date": "2026-12-08",
    "observed_at": "2026-12-08T10:15:00+09:00",
    "status": "ready",
    "reason": null,
    "membership_sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "window_seconds": 600,
    "index_change_delta_pp": 0.18,
    "up_ratio_delta": 0.04,
    "observations": [
      {"observed_at": "2026-12-08T10:05:00+09:00", "value": 2700.0, "change_percent": 0.0, "up_ratio": 0.40, "up_ratio_upper": 0.40},
      {"observed_at": "2026-12-08T10:10:00+09:00", "value": 2702.0, "change_percent": 0.07, "up_ratio": 0.42, "up_ratio_upper": 0.42},
      {"observed_at": "2026-12-08T10:15:00+09:00", "value": 2705.0, "change_percent": 0.18, "up_ratio": 0.44, "up_ratio_upper": 0.44}
    ]
  }
}
```

```json
{
  "as_of": "2026-04-30T13:15:00+09:00",
  "status": "stale",
  "missing_fields": [],
  "stale_reason": "koreaexim_quota_exhausted",
  "legs": {
    "index": {"status": "ready"},
    "flow": {"status": "ready"},
    "fx": {"status": "cached"}
  },
  "markets": {
    "kospi": {
      "label": "KOSPI",
      "index_code": "0001",
      "value": 2642.07,
      "change": 2.78,
      "change_percent": 0.11,
      "open": 2651.63,
      "high": 2653.87,
      "low": 2634.29,
      "volume": 305715,
      "trading_value": 4736153,
      "trading_value_unit": "million_krw",
      "prior_trading_value": 18944612,
      "prior_trading_value_unit": "million_krw",
      "advancers": 512,
      "unchanged": 94,
      "decliners": 330,
      "foreign_net_quantity": -5290,
      "foreign_net_value": -1455933000000,
      "institution_net_quantity": 720,
      "institution_net_value": 283792000000,
      "investor_flow_value_unit": "krw",
      "provider_business_date": "2026-04-30",
      "provider_session_time": "13:15:00",
      "provider_observed_at": "2026-04-30T13:15:00+09:00",
      "index_leg": {
        "status": "ready",
        "observation_source": "kis_index_intraday_bar",
        "collected_at": "2026-04-30T13:15:02+09:00",
        "current_before_collected_at": "2026-04-30T13:15:01+09:00",
        "current_after_collected_at": "2026-04-30T13:15:02+09:00",
        "provider_observed_at": "2026-04-30T13:15:00+09:00",
        "observation_age_seconds": 2.0,
        "observation_payload_match": true,
        "error": null
      },
      "flow_leg": {
        "status": "ready",
        "source": "kis_investor_time_by_market",
        "observation_source": "current_session_index_anchor",
        "collected_at": "2026-04-30T13:15:02+09:00",
        "provider_observed_at": "2026-04-30T13:15:00+09:00",
        "provider_business_date": "2026-04-30",
        "provider_session_time": "13:15:00",
        "observation_age_seconds": 2.0,
        "current_session": true,
        "max_age_seconds": 360,
        "error": null
      }
    },
    "kosdaq": {
      "label": "KOSDAQ",
      "index_code": "1001",
      "value": 857.6,
      "change": -1.61,
      "change_percent": -0.19,
      "open": 863.69,
      "high": 864.24,
      "low": 854.72,
      "volume": 1312496,
      "trading_value": 11507962,
      "trading_value_unit": "million_krw",
      "prior_trading_value": 10372910,
      "prior_trading_value_unit": "million_krw",
      "advancers": 828,
      "unchanged": 94,
      "decliners": 716,
      "foreign_net_quantity": -18565,
      "foreign_net_value": -211205000000,
      "institution_net_quantity": -4738,
      "institution_net_value": -304502000000,
      "investor_flow_value_unit": "krw",
      "provider_business_date": "2026-04-30",
      "provider_session_time": "13:15:00",
      "provider_observed_at": "2026-04-30T13:15:00+09:00",
      "index_leg": {
        "status": "ready",
        "observation_source": "kis_index_intraday_bar",
        "collected_at": "2026-04-30T13:15:03+09:00",
        "current_before_collected_at": "2026-04-30T13:15:02+09:00",
        "current_after_collected_at": "2026-04-30T13:15:03+09:00",
        "provider_observed_at": "2026-04-30T13:15:00+09:00",
        "observation_age_seconds": 3.0,
        "observation_payload_match": true,
        "error": null
      },
      "flow_leg": {
        "status": "ready",
        "source": "kis_investor_time_by_market",
        "observation_source": "current_session_index_anchor",
        "collected_at": "2026-04-30T13:15:03+09:00",
        "provider_observed_at": "2026-04-30T13:15:00+09:00",
        "provider_business_date": "2026-04-30",
        "provider_session_time": "13:15:00",
        "observation_age_seconds": 3.0,
        "current_session": true,
        "max_age_seconds": 360,
        "error": null
      }
    }
  },
  "usd_krw": {
    "pair": "USD/KRW",
    "rate": 1444.5,
    "effective_date": "2026-04-29",
    "fallback_applied": false,
    "status": "stale",
    "source": "cache",
    "stale_reason": "koreaexim_quota_exhausted",
    "detail": "Korea Exim returned result=4",
    "captured_at": "2026-04-30T09:02:11+09:00"
  },
  "freshness": {
    "served_from_cache": true,
    "refresh_interval_seconds": 3600,
    "last_refresh_attempted_at": "2026-04-30T13:15:00+09:00",
    "last_refresh_succeeded_at": "2026-04-30T13:15:00+09:00",
    "next_refresh_due_at": "2026-04-30T14:15:00+09:00",
    "last_refresh_status": "degraded",
    "last_refresh_error": "Korea Exim returned result=4"
  }
}
```

When no cached USD/KRW value exists, the response keeps the same market rows but shifts to:
- `status: "partial"`
- `missing_fields: ["usd_krw.rate", "usd_krw.effective_date"]`
- `usd_krw.status: "missing"`
- `usd_krw.source: "unavailable"`
