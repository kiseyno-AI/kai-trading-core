# GET /trading/orders/next-open-execution/overview

## Summary
Read the compact persisted next-open plan for web cards and monitoring price levels. Optional `target_trade_date` uses the same KRX session resolution as the full inspection endpoint. No refresh, execution, broker lookup, or plan mutation occurs.

The response excludes internal traceability, validation, submission, account identifiers, and linked orders. Prices and raw action are extracted as JSON scalar fields in the database; the full evidence blobs are not loaded. Missing stored prices remain null. `planned_count` counts eligible rows with status `planned`; `awaiting_trigger_count` counts all rows with that execution status. The result has one item per persisted account/strategy plan, so a symbol can appear more than once.

Each item includes its stored `eligibility_status` and `execution_status` without an additional query. Conditional-monitor candidates have `monitor_candidate` and `awaiting_trigger`; `entry_selection.status=matched` alone is insufficient because other checks can still block the row. Consumers must preserve the action/decider distinction, including short-term `watch_for_trigger`, and must not treat `reject` or `avoid_chase` as WAIT. The status fields describe persisted plans and grant no execution authority.

Items separately expose `model_confidence_score_10`, `entry_score_10`, and the
persisted `entry_selection` projection. Valid trigger-WAITs from
2026-12-18 use individual model confidence as the live entry score.
`entry_selection.status=scored` includes diagnostic `pattern_matched` and
`shadow_score_10`. Neither changes the live floor. Missing or invalid evidence
gives `unavailable` and no score. Source dates 2026-12-04 through 2026-12-17
retain historical pattern scores and the `not_matched` exclusion.
`model_only` outside this policy retains the existing model-score path.
The projection grants no order authority and does not refresh decisions.
See [policy and in-sample limits](../../../../../docs/ENTRY_PATTERN_PLANNING.md).

Authentication uses the existing `Authorization: Bearer` requirement when `UPSTREAM_BEARER_TOKEN` is configured. Hypothetical return calculation belongs to `/execution/runtime/monitoring-session-results`, not this endpoint or its web consumer.

## Example request
```http
GET /trading/orders/next-open-execution/overview?target_trade_date=2026-12-07
Authorization: Bearer <token>
```

## Example response
```json
{
  "summary": {
    "target_trade_date": "2026-12-07",
    "source_market_date": "2026-12-04",
    "items_total": 1,
    "planned_count": 0,
    "blocked_count": 0,
    "awaiting_trigger_count": 1
  },
  "items": [{
    "symbol": "016090",
    "decision_agent_name": "signal-decider",
    "eligibility_status": "monitor_candidate",
    "execution_status": "awaiting_trigger",
    "raw_action": "wait",
    "trigger_price": 1610,
    "chase_limit_price": 1620,
    "target_price": 1750,
    "stop_loss_price": 1576,
    "model_confidence_score_10": 4.6,
    "entry_score_10": 7.024378913613376,
    "entry_selection": {
      "schema_version": "entry_selection_v1",
      "policy_version": "entry_pattern_selection_20261206_v1",
      "applied": true,
      "status": "matched",
      "pattern_id": "scp0171",
      "score_basis": "stressed_closed_cash_profit_share",
      "model_confidence_score_10": 4.6,
      "entry_score_10": 7.024378913613376,
      "trigger_direction": "at_or_below",
      "evidence": {
        "research_cutoff_date": "2026-12-04",
        "round_trip_cost_bps": 200,
        "closed_trades": 10,
        "is_in_sample": true,
        "calibrated_probability": false
      }
    }
  }]
}
```

Invalid date query parameters return 422; invalid resolved dates return 400. Read failures return 500 with a generic detail and no internal diagnostic payload. Consumers should mark the plan unavailable while retaining independently available monitoring data; they should not fall back to the heavy inspection endpoint.
