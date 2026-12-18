# GET /market/live-sector-projection

## Summary
Returns a conservative current-session sector proxy for one KRX symbol without treating stored EOD performance as live authority.

The endpoint:
- resolves sector identity from the exact requested PyKRX mapping date;
- requires complete market-wide PyKRX membership count and SHA-256 proof;
- starts with up to eight top-market-cap members and expands the deterministic prefix only until 60% market-cap coverage, with a default hard cap of 33 members;
- uses fresh same-session KIS websocket ticks or provider-dated real-domain KIS stock minute bars for member returns;
- uses the fresh same-session KIS index leg from the Core market snapshot as the market benchmark; and
- publishes the oldest contributing provider observation as `observed_at`.

`status` is:
- `ready` only when selected and live quote market-cap coverage are each at least 60%;
- `pending_current_session` before the regular session has produced live evidence; or
- `unavailable` for closed sessions, stale/wrong-date evidence, incomplete mapping proof, or insufficient coverage.

Stored PyKRX `change_pct`, close, and other EOD performance fields are never used to calculate the live return.

The cohort stays at the initial size when it already covers 60%; an explicitly
smaller `max_cohort_symbols` remains a hard cap. If the bounded cohort or its
fresh live quotes still cover less than 60%, the projection remains unavailable.
Quote concurrency stays at four, all REST calls share the existing Core/Exec
KIS budget, and per-sector cache/single-flight reuse prevents duplicate builds.

The REST fallback reads `inquire-time-itemchartprice` (`FHKST03010200`). It
calculates each return from the dated minute price and `stck_prdy_clpr` in that
same response. Ordinary `inquire-price` responses without provider date/time do
not establish freshness; server receipt time never replaces the observation.

Each Core process starts sector-only minute reads at least 0.5 seconds apart across sectors, with four concurrent reads and at most 64 reads queued or running. Every send also requires the existing shared KIS budget. A disconnected caller does not discard the build. A full queue gives the affected member `missing_reason=kis_quote_queue_full`. After five seconds a caller can retry incomplete coverage, including a ready projection above the minimum that still lacks members. Fresh same-session websocket evidence takes priority over individual minute results cached for up to 60 seconds independently of the 30-second complete projection lifetime. Disabling caching turns off both. Core rechecks the benchmark and all contributing provider timestamps at completion.

## Example request
```http
GET /market/live-sector-projection?symbol=005930&source_market_date=2026-11-04
```

## Account classification

```http
GET /market/live-sector-projection?symbol=005930&source_market_date=2026-11-04&identity_only=true
```

The optional flag defaults to false. With the flag enabled, Core verifies the
same date, market and PyKRX membership proof, then skips live quote and
benchmark reads. This response can classify existing exposure. Entry checks
still require a separate full projection. Missing proof returns `unavailable`.

Example response excerpt

```json
{
  "schema_version": "live_sector_projection_v1",
  "status": "identity_only",
  "reason": "current_session_sector_performance_not_requested",
  "source": "core_verified_pykrx_sector_identity",
  "symbol": "005930",
  "market": "KOSPI",
  "market_date": "2026-11-05",
  "source_market_date": "2026-11-04",
  "sector_identity": {"status": "available", "sector_name": "전기전자"},
  "cohort": {},
  "benchmark": null,
  "observed_at": null,
  "projection": {"status": "unavailable", "relative_return_pct": null},
  "missing_fields": [],
  "served_from_cache": false
}
```

## Example ready response
```json
{
  "schema_version": "live_sector_projection_v1",
  "status": "ready",
  "reason": null,
  "symbol": "005930",
  "market": "KOSPI",
  "market_date": "2026-11-05",
  "source_market_date": "2026-11-04",
  "observed_at": "2026-11-05T09:57:42+09:00",
  "source": "core_verified_pykrx_sector_plus_kis_current_session",
  "sector_identity": {
    "status": "available",
    "sector_name": "전기전자",
    "mapping_date": "2026-11-04",
    "mapping_source": "pykrx"
  },
  "cohort": {
    "basis": "prior_session_market_cap_top_cohort",
    "selected_symbol_count": 8,
    "market_cap_coverage_ratio": 0.74,
    "live_symbol_count": 7,
    "live_market_cap_coverage_ratio": 0.68,
    "symbols": []
  },
  "benchmark": {
    "market": "KOSPI",
    "source": "kis_market_snapshot_index",
    "observed_at": "2026-11-05T09:58:00+09:00",
    "change_percent": -0.21
  },
  "projection": {
    "status": "ready",
    "basis": "prior_session_market_cap_weighted_live_quote_proxy_vs_live_market_index",
    "sector_return_pct": -0.05,
    "benchmark_return_pct": -0.21,
    "relative_return_pct": 0.16,
    "live_market_cap_coverage_ratio": 0.68
  },
  "missing_fields": [],
  "served_from_cache": false
}
```

## Example pending response
```json
{
  "schema_version": "live_sector_projection_v1",
  "status": "pending_current_session",
  "reason": "current_session_sector_performance_pending_market_open",
  "symbol": "005930",
  "market": "KOSPI",
  "market_date": "2026-11-05",
  "source_market_date": "2026-11-04",
  "observed_at": null,
  "source": "core_verified_pykrx_sector_plus_kis_current_session",
  "sector_identity": {"status": "available", "sector_name": "전기전자"},
  "cohort": {"market_cap_coverage_ratio": 0.74, "symbols": []},
  "benchmark": null,
  "projection": {
    "status": "pending_current_session",
    "sector_return_pct": null,
    "benchmark_return_pct": null,
    "relative_return_pct": null
  },
  "missing_fields": ["current_session_quotes", "current_session_benchmark"],
  "served_from_cache": false
}
```
