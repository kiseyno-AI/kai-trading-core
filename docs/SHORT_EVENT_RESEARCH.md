# Independent stock event research

Run the module in `apps/api` with the Core environment. Set `ROOT` to one
private, physical directory (0700) per experiment, `ARCHIVE` to the research
directory containing `daily/` and `tape/`, and `D` to the target KRX session.
Nothing installs a timer or writes trading, daily-agent or decision records.

    python -m app.analytics.short_events freeze --session "$D" --root "$ROOT" --archive "$ARCHIVE"
    python -m app.analytics.short_events inspect --session "$D" --root "$ROOT" --archive "$ARCHIVE"

* Freeze during the last 30 minutes before the exchange open. One read-only
  database transaction joins the previous session's OpenDART reports to local
  release minutes by issuer and receipt. The latest source observation, row
  update and end of the displayed minute must precede the cutoff. Rows from
  later synchronizations cannot reconstruct an earlier version.
* Stored morning amendments, missing matching records, and known withdrawals
  can exclude an issuer. Subsequent notices and uncollected news are unknown.
  Prior counts cover observed same-kind original reports for the issuer and
  stock over the previous 20 sessions. Zero verified matches gives null.
* Keep original filings with a verified document first, then remaining single
  originals and finally other observations. Break ties by session and symbol
  digest. The fixed sample of up to 30 is intentionally selective.
* Inspect returns counts. After open, a missing freeze permits retrospective
  diagnostics only. Neither command calls a broker or a model. Protect the
  private directory and trust only its original writer. Hashes detect
  accidental changes.

## Optional observations

The following two commands have separate external costs. Use the same root
for all invocations. Do not launch multiple roots against the same account.

    python -m app.analytics.short_events sample --session "$D" --root "$ROOT" --archive "$ARCHIVE"
    python -m app.analytics.short_events review --session "$D" --root "$ROOT" --archive "$ARCHIVE" --symbol "$CODE"

* Sample allows one [KIS batch](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/intstock_multprice/intstock_multprice.py)
  per session and root between open +5 and +6 minutes. It uses cached access
  and the shared limiter. The claim survives failure. A receipt-only sample
  measures open to last reported price. Quote freshness and trading status
  may be unknown. Missing day and halt fields set explicit unverified
  flags. The result retains partial tape evidence alongside this separate
  series. Use neither a snapshot nor its flags to infer trading authority.
* Review one frozen symbol during minutes +6 through +15. Prefer the first
  and last observed trades in the first five minutes, with contiguous volume
  between them and a fresh two-sided book. Missing coverage may use the
  receipt-only sample. An observed halt, invalid trade clock or volume gap
  blocks substitution. Neither source establishes a fill or a causal effect.
* Each baseline review spends at most two isolated Codex calls per strategy, symbol and root.
  Ambiguous issuers, multiple events, revisions without a resolved comparison,
  missing documents, missing reactions and short-term moves within one spread abstain
  before either call. Both use the shared Codex runner's `ANALYST_MODEL`
  and require matching session proof. An unsupported or changed model
  identity can leave a review unverified.
  The first role sees an excerpt (up to 3,000 characters)
  and must quote it. The summary is saved separately after the quotation
  check, before the second role receives it and the reaction. A failed or
  late second call leaves the summary available for separate evaluation.
  Only a single unambiguous contract-to-sales field is passed as a ratio.
  Exact quotation checks do not establish that the interpretation is correct.
* The three-session hypothesis includes the entry session and begins only
  after completion. Continuation invalidates at a half retracement, fade at
  a further half extension relative to the same initial price. These are
  research assumptions. A later material amendment requires separate review.
  Do not backdate model availability, impute a fill or mix these labels into
  measured returns. A reservation without a successful result stays consumed.

## Optional news and financial evidence

Use this mode only where the operator has permission for the intended use
of [NAVER Search](https://developers.naver.com/docs/serviceapi/search/news/news.md)
results. The short baseline uses only the scoped [DART source](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019001)
and local observations. Existing production feedback and account data stay out
of both strategies. No linked article or original news body is fetched.

    python -m app.analytics.short_events prepare-news --session "$D" --root "$ROOT" --archive "$ARCHIVE"
    python -m app.analytics.short_events freeze --context --session "$D" --root "$ROOT" --archive "$ARCHIVE"
    python -m app.analytics.short_events inspect --context --session "$D" --root "$ROOT" --archive "$ARCHIVE"

* Optional preparation runs between 45 and 10 minutes before open. It skips
  issuers with existing matches and requires one verified original document.
  One reservation per root and session covers up to 10 names in fixed sample
  order. The existing client allows at most two HTTP attempts per name.
  Queries run sequentially with one second between names. A provider failure
  ends the batch. An interrupted process may leave only its reservation.
  This still consumes the search allowance and does not block the baseline.
  A later freeze checks the exact event and observation time.
* Freeze the context more than 90 seconds after preparation. For each of the
  same 30 or fewer issuers, scan at most 256 recent stored associations.
  Retain up to three distinct titles and brief descriptions from 72 hours.
  A matching issuer name must be visible in the title. Lookups use the
  observed issuer mapping, symbol association, collection and row timestamps
  plus 90 seconds. Later edits and renamed issuers can reduce retrospective
  coverage. New searches never fill past sessions. Frozen coverage counts
  precede reaction checks and are not decision counts.
* Statement evidence uses the sealed research snapshot at
  `verify-1220/final/filings.sqlite3`. It includes like-period revenue and
  operating profit, operating cash flows and the cash to positive operating
  profit ratio. Interim income uses year-to-date values. Read period and
  availability dates because the archive is static. The optional
  `expand-1220/consensus/v2/archive/supplements.sqlite3` series is a two-broker
  sample. A revision requires comparable observations for the same issuer,
  fiscal year, consolidation, source and unit with a positive base. A missing
  estimate, unavailable amount or inapplicable ratio stays unknown.
  The nearest available forecast year can differ from the reported period.
  Never subtract quarterly or year-to-date results from the annual forecast.

## Comparing the two research roles

Use the same root, session and symbol, in the original review window. Choose
`STRATEGY=short` or `STRATEGY=signal`. Run the baseline once before its pair.

    python -m app.analytics.short_events review --strategy "$STRATEGY" --session "$D" --root "$ROOT" --archive "$ARCHIVE" --symbol "$CODE"
    python -m app.analytics.short_events review --strategy "$STRATEGY" --with-news --session "$D" --root "$ROOT" --archive "$ARCHIVE" --symbol "$CODE"

Signal requires a matching financial statement. Its summarizer considers the
filing and disclosed financials without prices. The decider assesses relative
performance versus KODEX 200 (069500) over 20 KRX sessions including the entry
session. A flat opening is admissible with a verified positive spread.
This experimental horizon does not change existing holding periods or orders.

The optional comparison revalidates the two baseline prompts and replies
locally. It reuses the exact summary and opening reaction, hides the baseline
verdict and spends at most one additional call. A citation must identify
a supplied item and quote the title or description exactly. A conflicting
excerpt requires abstention. Missing or invalid evidence never substitutes
a control verdict. Comparison outcomes begin after both reviews finish.
Keep abstentions, unpaired cases, timeouts and missing inputs visible. An
observed difference in verdicts alone does not establish incremental returns.

## Independent filing capture on a blocked evening

    python -m app.krx_archive.daily --live "$LIVE" --archive "$ARCHIVE/daily" --credentials "$CORE_ENV" --filings-only

This explicit option covers an idle terminal run with a blocked or failed
next-open plan. It shares the existing lock, receipt store, market exclusions,
retry state and request budgets. It captures the release list and up to 20
eligible material documents. It cannot recreate an earlier observation,
repair a missing Core disclosure row or mark the daily process complete.
It requires a DART key and leaves an existing completed archive untouched.
Normal collection still requires a completed plan. No command installs a job.
