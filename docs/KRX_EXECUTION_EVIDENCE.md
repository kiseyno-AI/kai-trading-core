# Offline KRX execution evidence

This research command uses a sealed Exec PostgreSQL custom-format backup and
the [Core research tape](../RUNBOOK.md#optional-krx-research-tape). Run from
`apps/api` with a compatible `pg_restore`. Supply closed copies in a private
directory. The command rejects a tape with an outstanding SQLite WAL, shared memory
file or rollback journal. Create a consistent backup before analysis and keep
the original files intact. As in Exec weekly slippage, the verified broker day
and order number identify an order. Repeated numbers within a day are ambiguous.
Reusing a number on a different session does not duplicate the submission.

```sh
umask 077
python -m app.krx_archive.execution_evidence \
  --dump "$EXEC_DUMP" --tape "$CLOSED_TAPES" --weekly "$SLIPPAGE_JSON"
```

The command reads COPY data for orders, submission events and fills. It emits
aggregate JSON to stdout. It has no database connection, trading authority,
pipeline hook or broker calls. The optional weekly argument accepts a sealed
Exec weekly slippage report. Its validated coverage has its own window and
matching rules. Its counts never supply order labels or augment the sample.

## Matching

- Require one live KIS submission acknowledgement with the original submission
  clock. Cross-check KRX venue, side, symbol, type, order identity, quantity,
  limit and broker clock. Reject amendments, auctions, unresolved and rejected
  orders. Broker timestamps have second precision. Any conflicting KIS
  remaining quantity, cancellation, rejection or reported average excludes
  the label. A zero fill requires confirmed cancellation or explicit expiry.
- Raw fill scope comes from the live KIS order foreign key. Any explicit
  mode, broker or notional must agree. Verify timezone-aware fill and
  acknowledgement times between submission and the last broker sync. The
  latest observation, sync and update dates govern label availability.
  PostgreSQL records transaction start for insert timestamps. Equal creation
  and update timestamps on a newly inserted acknowledgement may therefore
  precede submission, but can never replace its observed time.
- Scan each relevant `krx-YYYY-MM-DD.sqlite3` once. Use only same-symbol
  H0STASP0 quotes with exchange and receipt times no later than submission.
  The exchange timestamp must be within three seconds of submission and the
  broker timestamp. Use the latest exchange timestamp, breaking ties by
  receipt time. Conflicting prices or depth at identical clocks invalidate
  that observation. With no qualifying tape row, apply the same clock checks
  to the submission event's KIS book. Require positive depth and an uncrossed,
  unlocked spread. Prints, REST snapshots and closing prices cannot fill gaps.
- A full fill needs distinct, reconciled KRW fills and matching KIS cumulative
  quantity and amount. A zero fill needs cancellation or expiry with explicit
  broker zeros and no fills. Partial and ambiguous outcomes stay excluded.
  Signed basis points compare total consideration with the observed ask for
  buys or bid for sells, weighted by touch notional. Positive values indicate
  adverse execution. The estimate is null without a verified full fill.

## Conditional model

The target is a terminal full fill conditional on accepted orders with verified
full-or-zero outcomes. It cannot estimate fills on skipped signals, partial
orders or unobserved queues. It groups orders by side, market versus limit,
whether price crosses the touch, and whether displayed size covers the order.
For each group, the fitted rate is `(full fills + 4 × pooled rate) / (orders + 4)`.
Unseen groups use the training rate and are counted separately.

The first 75% of observed dates rounded down, with a minimum of ten, form the
training period. Labels first known on or after the first held-out date are
purged from training. Evaluation requires ten mature training days, 30 training
orders, five of each label and ten test orders across at least three later
dates. Otherwise the model reports `insufficient_evidence` and counts only.
These are research sample floors. Compare held-out mean squared probability
error (`brier`, lower is better) with a constant training rate
(`baseline_brier`). Selection and incomplete tape coverage can still bias
both scores. No prediction or cost adjustment is sent to live agents or Exec.
