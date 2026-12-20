# DART earnings at a KRX research cutoff

Use the sealed `filings.sqlite3` projection described in [the archive guide](KRX_RESEARCH_ARCHIVE.md).
Run from `apps/api` with a private output directory. The command opens immutable
SQLite inputs read-only. It has no broker, pipeline, agent, or order connection.

### Verify the statement version

Rebuild older projections into a **new** directory with the same numeric
dump. The raw responses remain in the backup. The importer checks every
[OpenDART statement row](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS003&apiId=2019020)
against the expected receipt number, issuer, fiscal year and report code.
It requires a successful nonempty response. A match on the reporting
period alone could attach a revision to the original filing. For legacy
bundles both statement responses must match. Only highlights attributed to
those two APIs qualify. Ratios derived from a verified statement can still
qualify. Ratios attributed to the separate index endpoint or lacking an
attribution in a bundle have no verified receipt and stay out of the replay.
The backup's COPY fields and OpenDART identifiers are text. Numeric JSON
years or decimal strings do not satisfy the four-digit string contract.
An unverified snapshot remains in coverage counts with no availability date.
`unverified_responses` includes unsuccessful responses and identity failures.
The earnings CLI refuses old archives missing the response scope.

```sh
umask 077
python -m app.krx_archive.earnings --archive "$ROOT" --as-of 2026-12-18
python -m app.krx_archive.earnings --archive "$ROOT" --as-of 2026-12-18 --rows
```

The first command counts facts and usable comparisons. The second streams one
JSON object per retained fact. Use `earnings_as_of` with the **original decision
day** for each historical screen. Filtering a later export by date would lose
superseded versions. Keep the source backup and its manifest with each result.

## Availability and revisions

- The as-of date is the start of the Seoul calendar day. Each amount becomes
  eligible only after its receipt day and all known capture and update days.
  A long fiscal history can have a short usable observation history.
- The output contains the latest eligible receipt for each symbol, corporation,
  fiscal year, period month, report code, statement scope and metric. A late
  capture of an earlier receipt cannot supersede a newer receipt.
- Revenue, operating income and net income compare annual amounts for annual
  reports and year-to-date amounts for interim reports. Use the prior-year
  comparator from the same statement. Missing values stay null. Absolute
  changes preserve losses and turnarounds. Percentage changes require a
  positive denominator. Currency conflicts and missing actuals are excluded.
- Same-day receipts with conflicting amounts are excluded. Where they agree,
  `same_day_multiple` flags ambiguous timing and the displayed receipt is
  representative. No amendment delta or surprise is inferred for such a
  current receipt. An amendment comparison also requires an unambiguous
  previous receipt, visible by the start of the amendment day in the same
  currency. `prior_receipt_no` identifies that baseline.
- A missing eligible observation does not establish that a company never
  filed. The archive does not certify complete publication history or
  intraday release times. These outputs cannot establish announcement returns.

## Optional licensed consensus

Use the existing `consensus.csv` import in the archive guide. Select a single
source explicitly. The metric field must encode the eight-digit DART corporate
code, statement scope, report code and metric key, for example
`00126380:CFS:11011:operating_income`. Provide the exact fiscal period end,
amounts in unscaled statement currency, and an offset-aware known time for
each revision. Interim estimates must be cumulative. Keep generic EPS, targets
and standalone-quarter estimates separate.

```sh
python -m app.krx_archive.earnings --archive "$ROOT" --as-of 2026-12-18 \
  --source "$LICENSED_SERIES" --supplements "$SUPPLEMENTS/supplements.sqlite3" --rows
```

The last known revision through period end in Seoul is frozen to reduce leakage
from later preliminary results. A blank revision withdraws an estimate.
`estimate_change` uses the immediately preceding eligible revision in the same
unit. Only the first unamended eligible receipt can produce a surprise. The
amount is actual less estimate, and the percentage divides by a positive
estimate and multiplies by 100. Decimal forecast fields serialize as strings.
Without matched estimates both remain null. Zero matches in the summary
measure coverage only. Source licensing, release times and period semantics
must be checked before import.

### Income statement totals

When building new highlights the DART matcher considers IS and CIS rows for
income statement facts. A cash-flow adjustment or equity movement cannot
supply a missing profit figure. Parent-only and noncontrolling interest
allocations cannot stand in for consolidated profit. Prefer an explicit
sales total to interest income. For an ambiguous sales label, require
agreement with operating expenses plus operating profit or cost of sales
plus gross profit on the same statement, currency and amount basis.
A segment row cannot establish company sales. An interest proxy in a
financial issuer's statement is still possible if no total is reported.
An absent or unknown statement type leaves income facts missing. Without
total profit, dependent metrics such as ROA and the Piotroski cash flow
comparison lack that input. A recognized sales account can still supply
comparative figures when current sales are absent. Short generic labels
need either a recognized account ID or independent confirmation.

Some statements use a positive magnitude for an operating loss. Others
keep the loss label when profit turns positive. Normalize a positive
amount to a loss only when a matching revenue and expense pair or gross
profit less selling and administrative expenses proves the exact negative
amount. Check each period separately and keep the original rows intact.

Legacy highlights retain their original account selections even after
rebuilding from an older dump. Check the statement rows and their attached
receipts before accepting such observations. Any corrections must retain
the original observation cutoff and recompute dependent margins on a
consistent basis. Keep the source dump unchanged.
