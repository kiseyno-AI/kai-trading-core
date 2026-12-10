# GET /macro/context and POST /macro/context/refresh

## Summary
Reads and refreshes persisted slow-moving macro context for agent and decider inputs.

The MVP uses no-key World Bank indicators by default for Korea GDP growth, CPI inflation, and unemployment. Optional FRED series are only fetched when `FRED_API_KEY` is configured; otherwise FRED is reported with `disabled_missing_api_key`.

Macro context is contextual input only. It is not a direct buy/sell signal, position-sizing signal, or live-trading trigger. `macro_regime_summary` labels are deterministic threshold labels and are not LLM-generated.

## Example read request
```http
GET /macro/context?as_of_date=2026-06-20
```

## Example refresh request
```http
POST /macro/context/refresh?force=true
```

## Example response
```json
{
  "schema_version": "macro_context_v1",
  "status": "available",
  "as_of_date": "2026-06-20",
  "latest_fetched_at": "2026-06-20T06:00:00+00:00",
  "freshness": {
    "stale_after_hours": 72,
    "status": "fresh"
  },
  "source_statuses": {
    "world_bank": {
      "status": "available",
      "series_count": 3,
      "available_count": 3
    },
    "fred": {
      "status": "disabled_missing_api_key",
      "reason": "FRED_API_KEY is not configured"
    }
  },
  "series": [
    {
      "source": "world_bank",
      "series_id": "NY.GDP.MKTP.KD.ZG",
      "series_name": "Korea real GDP growth",
      "status": "available",
      "source_status": "available",
      "latest_value": 2.6,
      "latest_period": "2024",
      "observation_date": "2024-12-31",
      "unit": "percent",
      "frequency": "annual"
    }
  ],
  "macro_regime_summary": {
    "schema_version": "macro_regime_summary_v1",
    "method": "deterministic_threshold_labels",
    "growth_label": "growth_expansion",
    "inflation_label": "inflation_stable",
    "labor_label": "labor_tight",
    "composite_label": "macro_growth_supportive",
    "freshness_label": "macro_context_fresh",
    "llm_generated": false
  },
  "usage_policy": {
    "contextual_input_only": true,
    "direct_buy_sell_signal": false,
    "llm_generated": false
  }
}
```

## Notes
- Stored rows live in `macro_context_observations` and include `source`, `series_id`, `observation_period`, `observation_date`, `value`, `fetched_at`, and `source_status`.
- Refreshes return partial/unavailable source statuses for upstream failures instead of failing the whole daily pipeline.
- `macro_context_refresh` is the daily pipeline stage that refreshes this context before agent feedback.
- CPI YoY pairs exact calendar months one year apart. FRED's `"."` denotes a legitimately missing observation. Core selects the latest calculable pair, keeps its actual `latest_period`, and adds `availability` to the persisted/read series and refresh series status when falling back. Malformed dates/values, missing base rows in an incomplete response, transport and database errors remain failures.
- A valid response without any calculable pair returns `observations_unavailable: 1`, `observations_failed: 0`, and a per-series `status: "unavailable"`, `retryable: false`, `action_required: "await_new_observation"`. It writes no artificial numeric observation. Existing stored observations retain their original value/period/freshness and gain persisted `availability.status: "cached_previous_period"`, the actual `selected_period`, and `checked_at`; this successful read clears a prior fetch-failure marker and respects the per-series cooldown. Historical reads exclude availability checks made after their knowledge cutoff. Absent a stored value, `latest_value` remains null. The refresh operation may be `completed` while `context.status` still describes partial/unavailable data quality. Scheduled and explicit/recovery counts include valid no-result reads in processed/succeeded counts.
- A series with no stored numeric row has no durable availability receipt; a later explicit refresh can query it again. A provider-reported missing observation does not trigger same-run transport retries.

Example CPI fallback within a read response (October's previous-year base is missing):

```json
{
  "series_id": "CPIAUCSL",
  "latest_value": 3.717,
  "latest_period": "2026-09-01",
  "availability": {
    "status": "fallback_previous_period",
    "latest_provider_period": "2026-10-01",
    "selected_period": "2026-09-01",
    "unavailable_periods": [
      {
        "period": "2026-10-01",
        "base_period": "2025-10-01",
        "reason": "base_observation_missing"
      }
    ]
  }
}
```
