# POST /disclosures/dart/fundamentals/daily/run-if-due

## Summary

With `KRX_DAILY_CODEX_ENABLED=true` an admitted feedback follow-up runs through Codex. The feedback trigger and prerequisite checks still apply.

Runs the daily incremental DART fundamentals refresh for the requested market date, and can continue retryable capture events for multiple in-run cycles. When `retry_cycles` is omitted, the service uses the configured daily automatic retry count. A successful run also rebuilds persisted daily Piotroski filter rows for the same market date and returns that follow-up summary.

When an annual archive decodes fully but its audit evidence is ambiguous, the refresh saves the failure and skips that event for the remaining cycles. The event still counts toward `remaining_retryable_events`. Incomplete archives, rejected status writes and transient failures remain eligible for retries in this run.

When `OPENCLAW_FEEDBACK_TRIGGER_AFTER_FUNDAMENTALS_REFRESH=true`, the service can then trigger the bounded agent-feedback retry workflow, but only after the Piotroski follow-up completes without persistence failures and the same-day feedback prerequisites are ready: fundamentals refresh, market-risk filter, Piotroski filter, and all factor/scoring stages must be terminal and successful enough for agent context. If those prerequisites are still pending or blocked, `feedback_followup` returns `triggered=false`, `reason=feedback_prerequisites_not_ready`, and a `prerequisites` block instead of dispatching feedback.

## Example request
`POST /disclosures/dart/fundamentals/daily/run-if-due?market_date=2026-04-16&capture_limit=500&force=false&fs_div=CFS`

## Example response
```json
{
  "triggered": true,
  "run_id": 13,
  "status": "partial",
  "market_date": "2026-04-16",
  "fs_div": "CFS",
  "events_detected": 13738,
  "events_captured": 120,
  "events_failed": 0,
  "retry_cycles_requested": 3,
  "retry_cycles_completed": 3,
  "remaining_retryable_events": 620,
  "capture": {
    "run_id": 266,
    "status": "completed",
    "events_seen": 1500,
    "events_captured": 120,
    "events_failed": 0,
    "events_skipped": 1380,
    "retry_cycles_requested": 3,
    "retry_cycles_completed": 3,
    "runs": []
  },
  "piotroski_filter": {
    "market_date": "2026-04-16",
    "source": "strategy_piotroski_v1",
    "symbols_evaluated": 3512,
    "symbols_passed": 84,
    "symbols_not_passed": 3428,
    "results_persisted": 3512,
    "results_failed": 0,
    "failed_symbols": []
  },
  "piotroski_filter_error": null,
  "feedback_followup": {
    "market_date": "2026-04-16",
    "roles": ["eod-summarizer", "technical-summarizer", "fundamental-summarizer", "short-term-decider", "signal-decider"],
    "completed": false,
    "final_pending": 12
  },
  "feedback_followup_error": null,
  "partial_reasons": ["remaining_retryable_events"]
}
```

A deferred filing in `capture.results` includes these fields.

```json
{
  "event_id": 7,
  "rcept_no": "20260412000001",
  "stock_code": "222222",
  "status": "failed",
  "deferred_ambiguous_audit": true
}
```
