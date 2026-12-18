# Agent Feedback Session Cleanup API

## Summary
Immediate-delete plus failed-only retry cleanup for OpenClaw feedback sessions after Core has already stored normalized feedback rows.

## Routes
- `POST /agent-context/feedback/session-cleanup/run`
- `GET /agent-context/feedback/session-cleanup`

## POST /agent-context/feedback/session-cleanup/run
With `KRX_DAILY_CODEX_ENABLED=true`, this returns HTTP 200 without reading the retry queue or contacting OpenClaw. Failure history remains available via GET.

In OpenClaw mode this retries only previously failed session deletions with `openclaw gateway call sessions.delete`. Normal successful deletions happen immediately after feedback storage and are not persisted.

### Example request
```http
POST /agent-context/feedback/session-cleanup/run
Content-Type: application/json

{
  "limit": 100
}
```

### Example response in Codex mode
```json
{
  "ok": true,
  "status": "skipped",
  "reason": "codex_cli",
  "summary": {
    "selected": 0,
    "attempted": 0,
    "deleted": 0,
    "failed": 0,
    "deferred_for_budget": 0,
    "budget_exhausted": false,
    "selection_deferred_for_budget": false
  },
  "items": []
}
```

## GET /agent-context/feedback/session-cleanup
Lists only retained failed session-deletion rows and their latest retry state.

### Example request
```http
GET /agent-context/feedback/session-cleanup?market_date=2026-04-19&agent_name=technical-summarizer&limit=50
```

### Example response
```json
{
  "items": [
    {
      "id": 52,
      "market_date": "2026-04-19",
      "symbol": "000660",
      "agent_name": "technical-summarizer",
      "run_id": "symbol-run-2026-04-19-abcd1234",
      "session_key": "feedback/technical-summarizer/slot-03",
      "cleanup_attempts": 2,
      "last_attempt_at": "2026-04-19T04:35:00.000000+00:00",
      "next_attempt_at": "2026-04-19T04:37:00.000000+00:00",
      "last_error": "session delete failed"
    }
  ]
}
```
