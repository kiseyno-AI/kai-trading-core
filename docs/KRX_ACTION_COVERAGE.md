# Share change audit

This offline command compares [KIND change listings](KRX_ACTIONS.md) to
[reported outstanding share counts](KRX_HISTORICAL_PRICES.md). Run from
`apps/api` with sealed, trusted local archives. Each KIND database contributes
its `kind_issues` table only, so repeated listing and delisting tables are
irrelevant. Keep raw files and outputs private and outside Git.

```sh
umask 077
python -m app.krx_archive.action_coverage \
  --prices "$PRICES/historical_prices.sqlite3" \
  --kind "$YEAR1/actions.sqlite3" "$YEAR2/actions.sqlite3" > "$REPORT"
```

A match requires exactly one nonzero proposed change per code and day across
all supplied exports, one observation on each of the proposed day and prior
KRX session, equal nonempty observed names and markets, positive share counts,
and an exact signed delta. The report counts ambiguous proposals by source
row. Missing or nonunique observations, invalid counts, identity conflicts,
different deltas and zero changes have separate counts. Outstanding shares may
be reported even on a day without a trade. No trade or tradable price is
inferred from that field.

The output is retrospective only. The issue table has no issuer name to
cross-check against the price file. A matched delta cannot establish issuer
identity, announcement time, event effectiveness, settlement or an adjustment
factor. Never use the report as an as-of feature or adjust an existing series
with it. Treat any year with a truncated or capped exchange export as incomplete.
