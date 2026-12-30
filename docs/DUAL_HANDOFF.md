# Read-only ETF allocation handoff

Use `app.krx_archive.dual_handoff` from an isolated `apps/api` checkout.
This command reads owner-local files, uses the KST clock and emits one
private JSON document on standard output. A failure returns a nonzero
exit without a result. No files are published by this command. Keep its
output out of shared logs. All calculations set `executable` to false.

## Inputs and trust boundary

Use absolute canonical paths, owner-only directories (0700) and regular
owner-only files (0600). Avoid symlinks. The inventory, preview, frozen
plan and quote files must each fit within 65,536 bytes. The ledger owner
provides the funding session and current inventory from a reconciled
snapshot. The bridge cannot attest to deposits, eligibility, external
positions or the origin of a caller-supplied quote.

Use an inventory document with exactly these fields.

- `session` is today's XKRX session in YYYY-MM-DD form.
- `first_session` is the funded activation session. Keep it fixed.
- `as_of` is a timezone-aware ISO timestamp no older than five seconds.
- `inventory` contains `plain` and `leveraged`, each a list of five lot
  snapshots in order. Each snapshot contains integer KRW `cash`,
  `reserved` and `available`, and maps of ETF codes to whole shares for
  `holdings` and `reserved_sales`. Never substitute simulated holdings.

## Before the session opens

After the [daily preview](DUAL_TARGETS.md) has been captured at or after
08:00 KST, use the original pinned seed digest and the same two observation
directories. `--targets` points to the private directory containing the
session's captured JSON. The CLI recalculates the preview from the saved
evidence, compares it with the capture and sizes the 50% variant.

```sh
python -B -m app.krx_archive.dual_handoff freeze \
  --root "$DUAL_ETF" --upstream "$DUAL_OBSERVATIONS" --seed-sha "$DUAL_SEED_SHA" \
  --targets "$TARGET_DIR" --inventory "$INVENTORY" --frozen "$FROZEN"
```

The owner must select one fixed plan path per session outside the source
and target directories. An existing file blocks freezing. Capture stdout
in memory without redirecting it to that path. Under a single-writer lock,
check `inventory_sha256` against the still-current input and publish the
exact stdout bytes once with atomic no-overwrite semantics. Record their
SHA-256 including the newline independently with the funding and session
identity. The path check alone cannot serialize competing writers.
If the path or pin has been lost, stop for reconciliation. Never replace
a plan, pin a modified file or run freeze again after a fill.

## During the selected window

Supply the independently retained digest. The quote file is a mapping
with `069500`, `122630` and `114260` values containing positive integer
`bid`, `ask` and timezone-aware `as_of`. Use fresh two-sided quotes from
the applicable first minute or last ten minutes of the exchange session.

```sh
python -B -m app.krx_archive.dual_handoff deltas \
  --targets "$TARGET_DIR" --inventory "$INVENTORY" --frozen "$FROZEN" \
  --frozen-sha "$PINNED_SHA" --quotes "$QUOTES" --window "$WINDOW"
```

This phase never regenerates targets. It checks the pinned plan and the
captured observation's digest. Output includes `session`, `window`,
`checked_at`, `frozen_sha256`, `inventory_sha256` and the remaining
`orders`. Each row has a strategy, lot, side, ETF symbol, quantity and
limit price. The caller must check freshness again, ensure the exact
inventory is still current, reserve each change once and reconcile
partial fills before polling again. Repeated reads can return identical
rows. A closing auction limit may remain unfilled. Never replay an
expired window or treat this output as authority to trade.
