# Independent KRX research archive

Run these commands from `apps/api` with a private directory on a research volume.
There is no service registration, migration, scheduler, agent request, broker session,
database URL, or loader from these files into live plans. Never put output under
the repository, a PostgreSQL data directory or the quote recorder directory.
Use immutable backups and the matching or a newer version of pg_restore.

## Replay a local backup

Set `ROOT` to an existing absolute directory, `DUMP` and `OLD` to local
PostgreSQL custom-format backups. One CLI process per step is sufficient.

```sh
umask 077
python -m app.krx_archive.history bars --dump "$DUMP" --archive "$ROOT"
mkdir -p "$ROOT/earlier"
python -m app.krx_archive.history bars --dump "$OLD" --archive "$ROOT/earlier"
python -m app.krx_archive.gaps --earlier "$ROOT/earlier" --archive "$ROOT"
python -m app.krx_archive.history risk --dump "$DUMP" --archive "$ROOT"
python -m app.krx_archive.history flow --dump "$DUMP" --archive "$ROOT"
python -m app.krx_archive.history filings --dump "$DUMP" --archive "$ROOT"
python -m app.krx_archive.validation --archive "$ROOT"
```

The importer extracts allowlisted COPY rows as text. It never executes dump SQL.
Only the named backslash escapes emitted by pg_restore are decoded. Do not
use hand-edited COPY text containing numeric escape sequences. After a forced
termination, inspect hidden .part files and their journals with the writer
stopped. Never promote an abandoned file to a published snapshot.
The CLI lowers scheduling priority and paces extraction at roughly 30,000 rows/s.
A nonblocking archive lock, a 4 GiB free-space preflight, an integrity check and
a no-overwrite link keep incomplete stages private. A failed stage can be retried
alone. Use a new root when changing inputs or projection code. The backup fingerprint
uses name, size and nanosecond modification time. Use independently verified
immutable files. Retain separate storage headroom for the full job.

- Each file has an `archive_metadata` row. Bars retain source and capture time.
  Filter on `usable=1` for positive volume and consistent OHLC. The locally
  disputed 2026-07-23 session remains quarantined. A valid bar alone cannot
  establish tradability, dividend adjustments or exchange session coverage.
- `prefix.sqlite3` contains only earlier usable records. It requires a unique
  symbol, matching market, instrument type and ISIN, at least 30 overlapping
  usable sessions and identical OHLC on every shared usable date. Keep the
  original capture time. Never overwrite an overlapping price or infer missing
  delisting proceeds. These are research observations, with possible adjustments.
- `risk_snapshots` has nullable flags. Use `available_at` in KST.
  `flow_*` tables preserve source units and distinguish reference and availability
  dates. A missing balance reference date is counted separately. Missing provider
  payloads, mismatched identities and unsupported observations are excluded.
- Read DART revisions via `filing_metrics_as_of`. Filing dates without a reliable
  publication time count from the next day. Snapshot and highlight capture or
  update times can delay them further. A notice does not establish an action's
  effective date. Periodic reports alone do not cover all events.
- Validation uses two sealed files from the same backup. Compare the top fifth by
  price, foreign net volume share and equal-weight ranks using the same eligible
  panel. Score the direction between the following two archived opens. Missing or
  potentially locked opens remain unresolved. Report monthly counts. Fewer than
  252 eligible sessions is flagged as sparse. Neither passing this count nor an
  increase in up-share is evidence of net profit. No allocation changes are made.

## Supplemental inputs

Use a separate absolute directory with one or more authorized UTF-8 files.
Include an ISO 8601 offset for the time that particular revision became known.
If historical publication cannot be established, use the time of collection.
Use stable IDs for revisions and preserve unknown values as empty fields.

| File | Header |
| --- | --- |
| actions.csv | event_id,symbol,event,effective_date,index_code,value,known_at,source |
| industry.csv | industry,series,observation_date,value,unit,known_at,source |
| consensus.csv | symbol,metric,period_end,value,unit,known_at,source |

```sh
python -m app.krx_archive.history supplements --input-dir "$INPUTS" --archive "$ROOT"
```

See `supplements.py` for the action vocabulary and units. Use `as_of` with
a timezone-aware cutoff so postponements and revisions are respected. Data
licensing and collection remain outside this command.

## Optional single-day KRX OPEN API capture

The following command is a dry run. Supported market values are `kospi`,
`kosdaq`, `etf`, `kospi-index` and `kosdaq-index`.

```sh
python -m app.krx_archive.openapi --market etf --date 2025-01-03 --archive "$INPUTS"
python -m app.krx_archive.history openapi --input-dir "$INPUTS" --archive "$ROOT"
```

The second command requires existing captured JSON. A live capture separately
requires a dedicated approved `KRX_OPEN_API_KEY`, `--fetch` and `--idle-confirmed`.
Verify operational work is idle before using those flags. No login or KIS
fallback exists. The CLI allows one previous weekday per invocation during
11:00–16:58 KST on weekends, only from 2010-01-04. Confirm the session first.
The per-OS-user budget is shared across archive directories. It reserves
before sending, caps attempts at 60 per KST day with at least 60 seconds
between attempts, and stops for the day on HTTP 401, 403, 429 or two
consecutive failures. Authentication failures (401 or 403) remain locked
across days. Only supply `--auth-fixed` after correcting access on a later day.
It never bypasses the daily failure or attempt limits. There is no retry loop. Do not share a key with other
consumers or reset its budget. Check the [KRX service list](https://openapi.krx.co.kr/contents/OPP/INFO/service/OPPINFO004.cmd)
and [usage terms](https://openapi.krx.co.kr/contents/OPP/INFO/OPPINFO002.jsp)
before use.
