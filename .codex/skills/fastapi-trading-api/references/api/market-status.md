# GET /market/status

## Summary
Returns the current KRX market clock state used by web and operators, including the latest valid trading date, KIS-backed calendar source metadata, and explicit weekend or holiday session semantics.

`next_session_open_at` is the next KRX session open strictly after `server_time`, read from the `exchange_calendars` XKRX schedule, so special late opens (for example 10:00 on the first trading day of the year) are exact. On a KIS-confirmed closure it skips the current day. It is null only when the calendar cannot answer. `session_open_at` remains the current day's regular-hours clock.

When the primary market-state lookup times out or fails, the route serves a fast local fallback from `exchange_calendars`; `calendar_source_status` is `fallback` and `calendar_source_error` records the failed market-state lookup.

## Example request
```http
GET /market/status
```

## Example response
```json
{
  "market": "KRX",
  "state": "OPEN",
  "is_trading_day": true,
  "is_open": true,
  "server_time": "2026-04-16T09:31:12+09:00",
  "session_open_at": "2026-04-16T09:00:00+09:00",
  "session_close_at": "2026-04-16T15:30:00+09:00",
  "reason": null,
  "current_calendar_date": "2026-04-16",
  "latest_valid_trading_date": "2026-04-16",
  "market_session": "open",
  "calendar_source": "kis_chk_holiday",
  "calendar_source_status": "ok",
  "calendar_source_error": null,
  "next_session_open_at": "2026-04-17T09:00:00+09:00"
}
```
