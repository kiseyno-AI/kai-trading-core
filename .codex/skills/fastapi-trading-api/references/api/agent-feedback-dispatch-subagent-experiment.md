# Agent feedback subagent experiment

## POST /agent-context/feedback/dispatch/subagent-experiment

This experimental route dispatches per-symbol summarizers through OpenClaw.
When `KRX_DAILY_CODEX_ENABLED=true`, both synchronous and background requests
return HTTP 409 before eligibility checks or queueing. `force=true` does not
override the backend selection. For Codex, use the
[standard symbol dispatch route](agent-feedback-dispatch-symbols.md).

### Example request
```http
POST /agent-context/feedback/dispatch/subagent-experiment
Content-Type: application/json

{
  "market_date": "2026-12-18",
  "symbols": ["005930"],
  "roles": ["technical-summarizer"],
  "wait_for_completion": false
}
```

### Example response in Codex mode (HTTP 409)
```json
{
  "detail": "The subagent experiment requires OpenClaw. Use /agent-context/feedback/dispatch/symbols for Codex."
}
```
