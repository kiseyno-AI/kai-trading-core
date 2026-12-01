# GET /agent-context/monitor-learning

Read sanitized persisted KRX weekly monitor-learning reports. The normal Core
`Authorization: Bearer …` header is required when configured. This GET only reads
saved artifacts: it does not build or refresh reports, run agents, call providers,
or change monitoring, policies, or orders.
Historical reports remain readable after their advisory-use window expires.

| Parameter | Meaning |
| --- | --- |
| `week_start` | Optional Monday date in `YYYY-MM-DD` format; omitted to list recent saved weeks |
| `limit` | Maximum reports, default 8, range 1–12 |

Malformed dates and out-of-range limits return `422`. Missing, unreadable, or
corrupt artifacts are unavailable and return no matching report, without starting
work to replace them.

```http
GET /agent-context/monitor-learning?week_start=2026-11-23&limit=8
```

Compact response example (per-role details omitted):

```json
{
  "market": "KRX",
  "reports": [{
    "week_start": "2026-11-23",
    "status": "completed_no_observations",
    "roles": {
      "signal-decider": {},
      "short-term-decider": {}
    }
  }]
}
```

`completed` and `completed_no_observations` describe report completion. They do
not establish statistical sufficiency or imply trades occurred. Per-role details
include evidence coverage, score buckets, shadow comparison, and advisory
recommendations. Account identifiers, quantities, capital amounts, order
instructions, and private draft text are excluded.

When no valid saved report matches, the response is `200` with
`{"market":"KRX","reports":[]}`.
