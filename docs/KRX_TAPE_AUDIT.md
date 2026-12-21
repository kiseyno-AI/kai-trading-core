# Post-session KRX tape coverage

Run this read-only check from `apps/api` after the session, even if Exec placed
no orders. The command uses the [existing observation schema](../RUNBOOK.md#optional-krx-research-tape)
and emits aggregate JSON. It has no subscriptions, broker calls, scheduled jobs
or production database connections.

Use a private, closed copy of `krx-YYYY-MM-DD.sqlite3`. Core may hold the
writer open until it sees a new session. A plain file copy during that interval
can omit committed WAL rows. After checking that the writer has drained in KIS
health, use SQLite's backup command if the source is still open. Never remove a
journal or stop a service to run this check. In a shell with `TAPE_DIR` and
`RESEARCH_ROOT` pointing to existing absolute directories on the research disk,
the following example takes a new snapshot from a running WAL writer.
When rotation has already closed the previous file, run the same audit on an
offline copy instead. On some platforms, SQLite in read-only mode may fail
or attempt to create sidecars when reading a WAL database missing those files.

```sh
set -eu
umask 077
day=2026-12-21
file="krx-$day.sqlite3"
test -f "$TAPE_DIR/$file-wal" && test -f "$TAPE_DIR/$file-shm" || exit 1
snapshot=$(mktemp -d "$RESEARCH_ROOT/closed.XXXXXXXX")
(cd "$snapshot" && sqlite3 -readonly "$TAPE_DIR/$file" ".backup $file")
python -m app.krx_archive.tape_audit --tape "$snapshot" --day "$day"
```

The audit requires a KRX session and a matching day file. It rejects the wrong
schema, conflicting Korean dates or minute labels, outstanding sidecars, and
file replacement during analysis. A missing file is an error. A successfully
read file can still have zero usable observations.

- `sources` counts recorded observations per feed. `prints` and `minute_bars`
  use Core's confirmed-trade view. REST samples never supply book or bar data.
- `exchange_ahead` counts archived rows by feed where the exchange timestamp
  exceeds the local receipt timestamp. An empty object means no such rows were
  saved. Older Core versions discarded these rows before storage. A backward
  clock step can explain a spike. Inspect host time adjustments and volume gaps
  together. The tape preserves both clocks and allows a lead of up to three
  seconds. Confirmed trades contribute to exchange-minute bars. Exclude ahead
  books from order matching and apply both timestamps to point-in-time analysis.
- `fresh_books` counts continuous-session quotes received within three seconds
  of the exchange timestamp with a positive spread and positive two-sided
  size. Locked, crossed and one-sided books remain in raw counts only, even
  when the timestamp is recent. `joint_symbols` counts distinct symbols with a print and such a book
  somewhere in the session. The records need not be simultaneous.
- `gapped_minutes` counts nonzero intra-minute volume discrepancies.
  `cross_minute_breaks` compares the next observed minute's opening cumulative
  volume before its first print with the previous ending volume per symbol.
  Quiet minutes alone do not count as missing volume. Zero discrepancies
  cannot prove full coverage at the edges of a subscription or across a reset.

Inspect writer drops, invalid rows, excluded trades and write errors separately.
For actual order matches use [execution evidence](KRX_EXECUTION_EVIDENCE.md)
with a sealed Exec dump and the snapshot directory. Its additional submit,
broker, acknowledgement and fill checks are required for a training sample.
A single day snapshot only supplies Core books for that day. Include all
relevant daily copies for a multi-session comparison.
