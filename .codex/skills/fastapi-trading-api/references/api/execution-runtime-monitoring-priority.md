# GET /execution/runtime/monitoring-priority

## Summary
Exec reads monitoring order and passive observation evidence from today's
published KST cache. The request uses the standard bearer policy and takes
no parameters. An empty cache or a prior session returns HTTP 204 with no
body. The normal Core refresh loop publishes the first snapshot.

This read cannot start a dashboard build, publish websocket membership or
call Exec or KIS. Cached ranks only sort existing work. Exec independently
checks source completeness, day, original generation time, subscription
limit and every observation item before admitting passive quote work.
Duplicate or conflicting rows are retained for validation. The response
grants no order authority.

## Example request
```http
GET /execution/runtime/monitoring-priority
Authorization: Bearer <token>
```

## Example response
```json
{
  "market_date": "2026-12-16",
  "freshness": {"market_date": "2026-12-16", "generated_at": "2026-12-16T01:20:00+00:00"},
  "source_coverage": {"membership_complete": true},
  "realtime_subscription": {
    "desired_symbols": ["005930", "000660"],
    "observation_only_symbols": ["000660"],
    "max_subscriptions": 40
  },
  "items": [{
    "symbol": "000660",
    "monitoring_statuses": ["signal_wait_observation_only"],
    "exec_monitoring_active": false,
    "exec_agent_approved": false,
    "planned_intents": [],
    "tactical_actions": [],
    "handoff_intents": [],
    "trigger_price": null,
    "chase_limit_price": null,
    "exec_runtime_exclusion_reason": "observation_only_no_order_authority"
  }]
}
```
