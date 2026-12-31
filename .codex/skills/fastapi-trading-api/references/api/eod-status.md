# GET /eod/status

## Summary
Returns the current in-process EOD scheduler snapshots plus current market/session metadata used by the EOD routes.

## Example request
```http
GET /eod/status
```

## Example response
```json
{
  "job": {
    "running": true,
    "market": "KRX",
    "label": "Legacy/manual EOD capture",
    "scope": "legacy_manual_capture"
  },
  "master": {
    "last_attempt_at": "2026-04-15T06:00:00+09:00"
  },
  "pykrx_auto": {
    "enabled": true,
    "label": "Current daily pipeline",
    "scope": "automatic_daily_pipeline",
    "last_status": "skipped",
    "last_reason": "followup_recovery_dart_audit_ambiguous",
    "last_result": {
      "triggered": false,
      "reason": "followup_recovery_dart_audit_ambiguous",
      "market_date": "2026-04-14",
      "followup_recovery": {
        "status": "blocked",
        "retry_scheduled": false,
        "resume_from_stage": "fundamentals_daily_refresh",
        "symbols": ["222222"],
        "blocker": "unchanged_ambiguous_audit",
        "stage_debt_preserved": true,
        "attempt_started": false,
        "consumes_retry_budget": false
      }
    }
  },
  "background_runner": {
    "enabled": true,
    "status": "running",
    "running": true,
    "task_alive": true,
    "interval_seconds": 60,
    "market_authority": {
      "enabled": true,
      "task_alive": true,
      "interval_seconds": 15,
      "last_tick": {
        "started_at": "2026-04-15T00:31:00+00:00",
        "completed_at": "2026-04-15T00:31:01+00:00",
        "status": "completed",
        "action": "allow",
        "source_observed_at": "2026-04-15T09:31:00+09:00",
        "collection_seconds": 0.4,
        "delivery_seconds": 0.6,
        "acknowledged": true,
        "error": null
      }
    },
    "heartbeat_at": "2026-04-15T00:31:01+00:00",
    "last_tick": {
      "count": 42,
      "started_at": "2026-04-15T00:31:00+00:00",
      "completed_at": "2026-04-15T00:31:01+00:00",
      "succeeded_at": "2026-04-15T00:31:01+00:00",
      "error": null
    },
    "staleness": {
      "age_seconds": 11,
      "stale_after_seconds": 180,
      "is_stale": false
    },
    "daily_bar_reconciliation": {
      "market_date": "2026-04-14",
      "checked_at": "2026-04-15T08:01:00+09:00",
      "status": "ok",
      "reference": "krx_historical_market_ohlcv_by_ticker",
      "warnings": [],
      "sample_count": 200,
      "compared_count": 200,
      "price_mismatch_count": 0,
      "volume_only_mismatch_count": 0,
      "mismatch_by_field": {"open": 0, "high": 0, "low": 0, "close": 0, "volume": 0},
      "mismatch_symbols": [],
      "reference_error_count": 0,
      "attempt": 1
    },
    "label": "Background orchestration runner",
    "scope": "runtime_background_orchestration"
  },
  "market": {
    "market": "KRX",
    "state": "OPEN",
    "is_trading_day": true,
    "is_open": true,
    "server_time": "2026-04-15T09:31:12+09:00",
    "session_open_at": "2026-04-15T09:00:00+09:00",
    "session_close_at": "2026-04-15T15:30:00+09:00",
    "reason": null,
    "current_calendar_date": "2026-04-15",
    "latest_valid_trading_date": "2026-04-15",
    "market_session": "open"
  },
  "market_session": {
    "requested_date": "2026-04-15",
    "current_calendar_date": "2026-04-15",
    "latest_valid_trading_date": "2026-04-15",
    "status": "open",
    "is_trading_day": true,
    "intraday_data_expected": true,
    "quote_data_expected": true,
    "recommendation_basis": "live_intraday"
  }
}
```

`job` is the legacy/manual capture state and must not be used as the health
signal for the current automatic daily pipeline. Use `pykrx_auto` for the
daily-pipeline scheduler and `background_runner` for process-local orchestration
health. A runner with `status="stale"`, `staleness.is_stale=true`, or
`task_alive=false` while enabled needs operator investigation.

The example shows a separate recheck confirming the same ambiguous DART
filing, archive and statement basis for the session's sole remaining numeric
gap. The symbol stays unresolved. Off-hours maintenance may repair other dates
while the scheduler preserves this result.

`background_runner.daily_bar_reconciliation` is the next-day comparison of a
up to 3,000 stored bars by default against KRX historical KOSPI and KOSDAQ
frames for a past KST session. OHLC covers regular trading and volume includes
all trades. The field is `null` until the first check in this process.
`status` is `ok`, `mismatch` (a stored price differs) or `reference_unavailable`.
`warnings` may include `stored_prices_differ_from_reference` and
`stored_volume_differs_from_reference` (volume only; status stays `ok`).

`background_runner.market_authority` reports the independent KRX index collection
and Core-to-Exec market-fence task. Its 15-second target does not accelerate daily
or plan refresh work. During OPEN it sends only the validated scoped market
observation, never an execution plan or an order. Last action `block_new_buy` is
a valid market outcome; it is distinct from collection/delivery failure. A null
`last_tick` means this process has not completed its first fast cycle. Provider
and shared-budget delays may exceed the target. No account identifiers, cash or
quantities are included in this block.
