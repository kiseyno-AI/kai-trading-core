# POST /__lab/clock

## Summary

The standalone loopback KIS lab fixes its broker clock at the supplied instant.
Pass a timezone-aware ISO 8601 timestamp. The response uses Seoul local time.
Only the test server exposes this route.

## Example request

```http
POST /__lab/clock HTTP/1.1
Host: 127.0.0.1:18765
Content-Type: application/json

{"as_of":"2027-01-04T01:15:32+00:00"}
```

## Example response

```json
{"as_of":"2027-01-04T10:15:32+09:00"}
```

Advance the clock with a second POST to retain holdings across sessions. Wait
for pending requests first. A delayed request spanning the change receives
409 before it can modify the ledger. The lab rejects a missing timezone with
422 and a rewind of a fixed clock or active ledger with 409. To rewind, call
`POST /__lab/reset`, which also clears positions, orders, counters and scenarios
and restores the system clock. Then set the new time.
