# GET /execution/runtime/symbols/{symbol}

## Summary
Read the per-symbol execution detail from core for dashboard/operator pages. The route preserves the normalized daily-board status while adding account-scoped dispatch/readback detail and the planning context needed for debugging, including one-or-many decider provenance when the same symbol is active from multiple deciders. Like the board routes, `refresh=true` is cache-first and schedules a bounded background refresh rather than blocking on exec readback. Row items share the daily-board `today_activity` contract for side-aware selected-date buy/sell facts.

`freshness.overview_item_count` includes all Core plan rows. Only rows with a nonblank Exec plan ID contribute to `readback_synced_count`, `readback_missing_count` and the last sync timestamp. A pre-dispatch block creates no sync gap. A later block keeps an existing Exec plan in scope.

Top-level and row price fields use the dashboard display price read model: realtime websocket first, then local current-quote/cache, then recent daily close, with explicit fallback and realtime subscription metadata.

## Contract source
The symbol-detail top-level shape, planning/monitoring summaries, daily-board-compatible row items, freshness, and `today_activity` schema are validated by `apps/api/app/orders/execution_handoff_contract.py`. Core owns the strategy/read-model projection, Exec owns execution truth, and Web renders the result without calling Exec directly.

## Example request
```http
GET /execution/runtime/symbols/005930?market_date=2026-04-30&refresh=true
```

## Example response
```json
{
  "market_date": "2026-04-30",
  "symbol": "005930",
  "name": "Samsung Electronics",
  "market": "KOSPI",
  "current_price": 71500,
  "price_as_of": "2026-04-30T00:15:30+00:00",
  "price_received_at": "2026-04-30T00:15:31+00:00",
  "price_source": "kis_realtime_ws",
  "price_status": "available",
  "display_price_available": true,
  "display_price_fallback_reason": null,
  "realtime_subscribed": true,
  "realtime_subscription_reason": "subscribed",
  "runtime": {
    "status": "ready",
    "mode": "mock"
  },
  "freshness": {
    "schema_version": "execution_runtime_dashboard_read_model_v1",
    "endpoint": "symbol_detail",
    "market_date": "2026-04-30",
    "status": "refreshing",
    "served_from_cache": false,
    "read_model_source": "persisted_exec_read_model",
    "refreshing": true,
    "last_readback_synced_at": "2026-04-30T00:07:00+00:00"
  },
  "refresh": {
    "requested": true,
    "status": "scheduled",
    "background": true,
    "in_flight": true
  },
  "planning": {
    "decision_source": "multiple",
    "decision_agent_names": [
      "short-term-decider",
      "signal-decider"
    ],
    "decision_snapshot_ids": [
      144,
      145
    ],
    "decision_run_ids": [
      "short-run-145",
      "signal-run-144"
    ],
    "source_feedback_ids": [
      701,
      702
    ],
    "policy_versions": [
      "short_term_decider_contract_v1",
      "signal_decider_policy_v1"
    ],
    "account_references": [
      "KIS:12345678-01"
    ]
  },
  "monitoring": {
    "state": "watching_target_stop",
    "position_side": "long",
    "planned_intents": [
      "stop_sell",
      "target_sell"
    ],
    "last_event_at": "2026-04-30T00:07:00+00:00",
    "runtime_status": "ready"
  },
  "summary": {
    "items_total": 2,
    "account_count": 1,
    "decision_agent_counts": {
      "short-term-decider": 1,
      "signal-decider": 1
    },
    "status_counts": {
      "filled": 1,
      "submitted": 1
    },
    "planned_quantity_total": 10,
    "filled_quantity_total": 5,
    "open_quantity_total": 5,
    "last_updated_at": "2026-04-30T00:07:00+00:00"
  },
  "items": [
    {
      "plan_item_id": 81,
      "account_reference": "KIS:12345678-01",
      "symbol": "005930",
      "agent_name": "signal-decider",
      "decision_agent_name": "signal-decider",
      "status": "filled",
      "filled_quantity": 5,
      "exit_filled_quantity": 0,
      "open_quantity": 5,
      "today_activity": {
        "schema_version": "execution_runtime_today_activity_v1",
        "market_date": "2026-04-30",
        "buy_activity_status": "available",
        "buy_filled_quantity_today": 5,
        "buy_avg_fill_price_today": 50600,
        "buy_last_filled_at": "2026-04-30T00:07:00+00:00",
        "buy_broker_order_ids": [
          "order-1"
        ],
        "sell_activity_status": "none",
        "sell_filled_quantity_today": 0,
        "sell_avg_fill_price_today": null,
        "sell_last_filled_at": null,
        "sell_broker_order_ids": [],
        "net_open_quantity": 5
      },
      "current_price": 71500,
      "price_as_of": "2026-04-30T00:15:30+00:00",
      "price_received_at": "2026-04-30T00:15:31+00:00",
      "price_source": "kis_realtime_ws",
      "price_status": "available",
      "display_price_available": true,
      "display_price_fallback_reason": null,
      "realtime_subscribed": true,
      "realtime_subscription_reason": "subscribed",
      "monitoring_state": "watching_target_stop",
      "dispatch": {
        "status": "accepted",
        "plan_id": "core-signal-decider-20260430-KIS_12345678_01"
      },
      "remote_state": {
        "derived_status": "open",
        "last_synced_at": "2026-04-30T00:07:00+00:00"
      },
      "orders": [
        {
          "id": "order-1",
          "status": "submitted"
        }
      ],
      "executions": [
        {
          "broker_order_id": "order-1",
          "side": "buy",
          "quantity": "5"
        }
      ],
      "positions": [
        {
          "symbol": "005930",
          "quantity": "5"
        }
      ]
    },
    {
      "plan_item_id": 82,
      "account_reference": "KIS:12345678-01",
      "symbol": "005930",
      "agent_name": "short-term-decider",
      "decision_agent_name": "short-term-decider",
      "status": "submitted",
      "monitoring_state": "watching_fill",
      "dispatch": {
        "status": "accepted",
        "plan_id": "core-short_term_decider-20260430-KIS_12345678_01"
      },
      "remote_state": {
        "derived_status": "open",
        "last_synced_at": "2026-04-30T00:07:00+00:00"
      },
      "validation": {
        "short_term": {
          "tactical_action": "watch_for_trigger",
          "trigger_price": 50500,
          "chase_limit_price": 51500
        }
      },
      "traceability": {
        "decision_run_id": "short-run-145",
        "source_feedback_id": 702
      },
      "orders": [
        {
          "id": "order-2",
          "status": "submitted"
        }
      ],
      "executions": [],
      "positions": []
    }
  ]
}
```
