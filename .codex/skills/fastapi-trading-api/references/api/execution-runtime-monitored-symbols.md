# GET /execution/runtime/monitored-symbols

## Summary
Read the current symbol-level exec monitoring view from core. The route is dashboard-safe and cache-first: it groups the local daily-board read model by symbol and returns immediately, including an empty item list when no symbols are monitored. `refresh=true` schedules a bounded, debounced background exec refresh instead of making the request wait on exec/KIS readback.

`freshness.overview_item_count` includes all Core plan rows. Only rows with a nonblank Exec plan ID contribute to `readback_synced_count`, `readback_missing_count` and the last sync timestamp. A pre-dispatch block creates no sync gap. A later block keeps an existing Exec plan in scope.

Each item includes explicit exec-runtime ownership fields so dashboard clients do not infer behavior from labels. Use `exec_runtime_showable=true` for the exec-owned card. Rows are showable when an exec-agent approved watch candidate has active monitoring or when an account/exec position is currently held. Accepted or active same-day entry links from exec count as approval evidence for this read model unless the persisted exec-agent payload explicitly rejects or marks approval false. Core-only, rejected, expired, failed, cancelled, or stale rows carry `exec_runtime_exclusion_reason` when present in the broader monitored read model. Symbol groups expose `tactical_actions` and `handoff_intents` when short-term decider candidates are part of the active watch set.

If a short-term watch is active or pending in Exec while the original core row still carries blocked/planned gate state, the grouped item exposes `core_state_divergence_count` and `core_state_divergence_warnings`. The original validation evidence remains attached to the underlying plan item; the monitored-symbol read model uses Exec watch truth only for display and realtime subscription priority.

Price fields are display-oriented: realtime websocket prices are preferred, then local current-quote/cache fallback, then recent daily close. Fallback prices are labeled with `price_source`, `price_status`, `display_price_available`, and realtime subscription metadata so capacity-limited symbols do not look like true data gaps.

For after-hours changes and hypothetical performance for a recorded session, use [monitoring session results](execution-runtime-monitoring-session-results.md).

Core prepares the session's passive WAIT list in the background. It checks for changes about once per minute and reuses the stored list after restart. Requests for older sessions queue a background revision check, including previously prepared sessions. Each requested date has a 60-second cooldown after success or failure. An unverified view may return previous rows with `freshness.is_partial=true` and `source_coverage.membership_complete=false`. Do not treat partial coverage as permission to remove subscriptions. A validated empty session may return an empty list. The display table excludes account data, quantities and prices from the live stream. A list build batches local quote and close lookups when needed.

Validated prior-session WAIT decisions from either decider may appear as passive price observations. Each `wait_observations` entry contains the `decision_agent_name` and its numeric `trigger_price` when assigned. The Exec trigger and order authority remain separate. Observation-only symbols are listed in `realtime_subscription.observation_only_symbols` and carry `monitoring_statuses=["signal_wait_observation_only"]`. Existing holdings and live Exec membership keep their runtime classification. Core stops observing a decision after the linked actual execution confirms the buy was fully sold. The existing observation history is retained.

Either lane's WAIT can supply the subscription, including when its `wait_observations.trigger_price` is null. A price-less WAIT receives quotes without trigger-touch tracking. When displaying decider prices for these symbols, request `/agent-context/feedback/payloads` with `watch_only=true` to get each WAIT lane independently. A sibling lane's `REJECT` or `AVOID_CHASE` does not appear in that response.

## Contract source
The monitored-symbol item keys, monitoring states, exec-card flags, freshness, and price fields are validated by `apps/api/app/orders/execution_handoff_contract.py`. Core owns this symbol-level read model, Exec owns runtime/order/position truth, and Web consumes it for display-only monitored cards.

## Example request
```http
GET /execution/runtime/monitored-symbols?market_date=2026-04-30&refresh=true
```

## Example response
```json
{
  "market_date": "2026-04-30",
  "runtime": {
    "status": "ready",
    "mode": "mock"
  },
  "freshness": {
    "schema_version": "execution_runtime_dashboard_read_model_v1",
    "endpoint": "monitored_symbols",
    "market_date": "2026-04-30",
    "status": "refreshing",
    "served_from_cache": false,
    "read_model_source": "persisted_exec_read_model",
    "generated_at": "2026-04-30T00:15:35+00:00",
    "cached_at": "2026-04-30T00:15:35+00:00",
    "cache_age_seconds": 0,
    "cache_ttl_seconds": 5,
    "is_stale": true,
    "is_partial": false,
    "refreshing": true,
    "last_readback_synced_at": "2026-04-30T00:07:00+00:00",
    "readback_age_seconds": 515,
    "readback_synced_count": 1,
    "readback_missing_count": 0,
    "overview_item_count": 1,
    "output_item_count": 1
  },
  "refresh": {
    "requested": true,
    "status": "scheduled",
    "background": true,
    "in_flight": true,
    "timeout_seconds": 2.0,
    "debounce_seconds": 15.0,
    "last_error": null
  },
  "summary": {
    "items_total": 1,
    "watching_target_stop": 1,
    "watching_fill": 0,
    "reconciling": 0,
    "idle": 0,
    "desired_symbol_count": 1,
    "realtime_subscribed_count": 0,
    "capacity_limited_count": 1,
    "cached_fallback_covered_count": 1,
    "truly_unavailable_count": 0,
    "display_price_available_count": 1,
    "price_status_counts": {
      "fallback": 1
    },
    "price_source_counts": {
      "cached_quote": 1
    },
    "core_state_divergence_count": 1
  },
  "realtime_subscription": {
    "desired_symbols": [
      "005930"
    ],
    "desired_symbol_count": 1,
    "observation_only_symbols": [],
    "max_subscriptions": 40
  },
  "items": [
    {
      "symbol": "005930",
      "name": "Samsung Electronics",
      "market": "KOSPI",
      "current_price": 71500,
      "price_as_of": "2026-04-30T00:10:00+00:00",
      "price_received_at": "2026-04-30T00:10:01+00:00",
      "price_source": "cached_quote",
      "price_status": "fallback",
      "display_price_available": true,
      "display_price_fallback_reason": "current_quote_cache",
      "realtime_subscribed": false,
      "realtime_subscription_reason": "capacity_limited",
      "monitoring_state": "watching_target_stop",
      "exec_monitoring_active": true,
      "exec_runtime_showable": true,
      "exec_runtime_state": "held_position",
      "exec_runtime_exclusion_reason": null,
      "exec_runtime_exclusion_reasons": [],
      "core_state_divergence_count": 1,
      "core_state_divergence_warnings": [
        {
          "code": "exec_watch_state_divergence",
          "exec_statuses": [
            "watch_monitoring_active"
          ]
        }
      ],
      "exec_agent_approved": false,
      "exec_agent_action": null,
      "exec_agent_reason_code": null,
      "exec_agent_target_profile": null,
      "exec_agent_target_tag": null,
      "exec_agent_special_tactical_scalp": null,
      "held_position": true,
      "position_quantity": 5,
      "position_average_price": 70100,
      "approved_quantity": null,
      "approved_notional": null,
      "monitoring_statuses": [
        "stop_sell_monitoring",
        "target_sell_monitoring"
      ],
      "position_side": "long",
      "planned_intents": [
        "stop_sell",
        "target_sell"
      ],
      "tactical_actions": [
        "watch_for_trigger"
      ],
      "handoff_intents": [
        "intraday_watch_buy"
      ],
      "target_price": "73500",
      "stop_loss_price": "69000",
      "trigger_price": null,
      "chase_limit_price": null,
      "expected_holding_period": "3-10 trading days",
      "decision_agent_names": [
        "short-term-decider",
        "signal-decider"
      ],
      "last_event_at": "2026-04-30T00:07:00+00:00",
      "account_references": [
        "KIS:12345678-01"
      ],
      "status_counts": {
        "filled": 1,
        "submitted": 1
      }
    }
  ]
}
```
