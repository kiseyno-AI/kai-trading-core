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
python -m app.krx_archive.history membership --dump "$DUMP" --archive "$ROOT"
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
- The membership projection checks both market manifests and their source, dates,
  membership digests and exact symbol scope. It keeps the earliest proven observation.
  Conflicting same-day manifests are excluded. Never infer an effective listing or
  delisting date from a missing observation.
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

## Reuse sealed index captures

Copy existing index captures into a private input directory with the layout
`YYYY-MM-DD/KOSPI-index.json` and `YYYY-MM-DD/KOSDAQ-index.json`.
Use the source date as the folder name. The importer checks the capture window,
21-session calendar, source identity and series hash. It retains the earliest
known observation and rejects conflicting closes. It does not read stock files.

```sh
python -m app.krx_archive.history index_closes --archive "$ROOT" --input-dir "$INDEX_INPUTS"
```

## Plan and resume without triggering live work

Use a trusted local replay containing `SHA256.inputs`, `universe.csv` and
`raw-local.npz`. The panel stores uint32 differences of float32 OHLCV values,
with axes field, symbol and session. `--covered-from` is the first independently
verified broad-market session. The plan validates the session axis through
the last replay date. Specify only ETFs represented in the replay.

```sh
python -m app.krx_archive.plan --replay "$REPLAY" --covered-from 2014-01-13 \
  --etf 069500 --etf 102110 --etf 229200 --output "$PLAN"
python -m app.krx_archive.openapi --plan "$PLAN" --archive "$INPUTS"
```

The first command exclusively creates a local CSV. The second previews the
next market-day. The plan includes a common ETF reference close before the
first gap, then ETF sessions with a missing or invalid close after first observation,
then earlier trading days in reverse order for the five supported market series.
It does not establish full stock coverage within the existing replay.
A reference mismatch preserves the raw response for investigation and stops
the queue. A match does not prove an adjustment basis for an entire price series.
Do not mix original prices with adjusted returns or use the capture as trading authority.

Each opt-in invocation advances by at most one network request and shares the
single-day quota. The queue rechecks changed files and changed references.
Only the metadata of unchanged validated files is read on subsequent runs.
Keep the input directory private. A separate sealed import verifies all responses
before analysis. A complete capture plan does not prove every listed symbol traded.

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
fallback exists. The CLI allows one prior XKRX session per invocation during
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
