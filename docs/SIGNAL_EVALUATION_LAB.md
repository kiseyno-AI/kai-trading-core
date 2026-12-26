# Signal evaluation lab

`python -m app.analytics.signal_lab` (read-only) answers one question with the same rules for every
signal: *does ranking stocks by this score earn money after costs, beyond what a plain risk exposure
would?* It scores deterministic factors, the stored factor tables and the agents' own scores and writes
`var/alpha-lab/report-<time>.{md,json}`. It never writes to the database and never places an order.

## Conventions (each is tested in `tests/test_signal_evaluation.py`)

* A signal on date `D` may only use information available at the `D` close (the pipeline runs after
  20:10 KST, so factor tables and agent feedback for `D` qualify).
* Agent rows are admitted by when Core stored them, not by their `market_date`. A summarizer row counts
  only if `received_at` is before 09:00 KST of the session after `D` (the open the return enters at); a
  decider row uses the latest of `created_at`, `feedback_received_at` and `updated_at`, so a value revised
  after the open is not scored as if it had been known. Of the admitted rows per symbol and date the latest
  stored one wins. Rows stored at or after the open, rows without a stored time and dates with no next
  session yet are dropped and counted per agent in the report. On the production sample about a fifth of
  decider rows were stored after the next open; without this rule they were scored with look-ahead.
* The judged return enters at the **next session's open** and exits at the **close of the h-th session
  after `D`** (`r1`, `r5`, `r10`, percent). Entry on a halted day, a missing bar, or a non-positive price
  gives NaN. Alignment is on the market calendar, so one missing bar never shifts a symbol's returns.
* IC = Spearman rank correlation within each date. The daily ICs are tested with a Newey-West t (lag
  `h-1`) because `h`-day windows overlap, and again on every h-th date only.
* `partial IC` removes the rank of 20-session volatility from both sides: it separates a real signal
  from "this score is just volatility", which is the single largest effect in the current sample.
* A label is `candidate_positive` / `candidate_inverse` only if `|t_hac|` clears a Bonferroni threshold for the number of
  signal x horizon pairs tested, the non-overlapping test agrees, and the IC has the same sign in both
  halves of the sample and `|IC| >= 0.02`. Otherwise `no_evidence`; fewer than 40 days is `insufficient`.
  A seeded random `placebo_random` signal is always evaluated and must come out `no_evidence`.
* The top-k simulation holds the `k` best names for `h` sessions, rebalances every `h` sessions (no overlap),
  and charges an assumed round-trip cost (default 51 bp: commission, the 18 bp sell tax, slippage). The
  report shows 0 / 30 / 51 / 80 bp so the cost sensitivity is visible. Those costs are assumptions.
* Agent decisions are compared with the same-day universe and, within the agent's own pool, `buy` and
  `reject` against `wait`.

## Agent generations

Agent scores are only comparable within one generation of personas and contracts. `AGENT_GENERATION_START_DATE` (default 2026-11-07, when the personas and decider contracts were replaced in #705/#707) is the first market date of the current generation: the lab reads summaries and decisions from that date on (`--agent-start YYYY-MM-DD` overrides it, `--agent-start all` pools every generation), while the universe signals (factors, volatility, trend) keep the whole `--start` window because they do not depend on the agents. The postmortem analyst's summary uses the same date. Move it forward whenever the agents are replaced again. Expect "no evidence" for agent rows until a few weeks of the new generation exist.

## What it does not prove

One market regime (2026-04..11, weak, defensive), at most ~140 sessions, long-only returns with no
short leg, bars that were partly provisional before the official-frame fix. A candidate is a reason to
paper-trade, not to commit money.

## Roadmap to a profitable system (not implemented here)

1. **Shadow portfolio.** Persist a daily, rule-based top-k and the agents' picks as hypothetical positions
   with entry/exit rules and costs, and compare them to the baseline every week with this lab. Nothing real
   until a rule clears the thresholds out of sample.
2. **Deterministic core.** Build the ranker from signals that survive volatility control (currently quality
   and the composite), size positions for a small account, and gate exposure by market regime instead of
   being fully invested in a falling market.
3. **Agents as discoverers and vetoes.** Require structured output (direction, horizon, expected move,
   probability, enum reasons), log it before the outcome is known, and only keep an agent behavior that the
   lab confirms. Remove the end-of-day "spread/depth" core blocker that makes ~90% of rows block.
4. **Entry timing.** The lab reports the entry session's open-to-close drift; if it is persistently
   negative, test entering later in that session (this is analysis only; execution changes need approval).

## Paired paper reviews

Both commands run from `apps/api` and print private JSON. Keep results outside Git.
They never change a plan, an agent input, a ledger or a broker account. The
primary observation is one screened-minus-reference net return per entry cohort
in basis points. Do not compound overlapping cohorts or treat them as fills.

### Earnings quality in the WAIT pool

```sh
DB_AUTO_UPGRADE=false python -B -m app.analytics.earnings_quality_review \
  --start 2026-11-09 --through 2026-12-24
```

The command reads one repeatable-read, read-only Core snapshot. For each role,
date and symbol it keeps the latest decision known strictly before the next
exchange open, breaking timestamp ties by snapshot ID. It then keeps scored
WAITs and ranks by confidence, conviction and ascending symbol. These scores
define an experimental ranking, not probabilities or executable priorities.
The output retains the selected snapshot IDs. Use one policy and agent version
per role. An absent agent version cannot establish which engine made a decision.

Each of the five slots receives 20% of starting capital. The baseline takes the
first five. For each explicit `low_earnings_quality` flag in the frozen
fundamental summary, try the next unflagged, unused WAIT in the same dated
business line. Exclude the generic `other` line from matching. Leave unfilled
slots in cash at zero return. Missing or unverified evidence preserves an
incumbent and cannot qualify a substitute. A reserve must have an explicit
`good` or `mixed` assessment and no missing cash-flow or stale financials flag.
An explicit low-quality warning always takes precedence. Report replacement and cash effects
separately. A better result driven by cash gives no evidence of better replacements.
Count changed slots only in fully scored pairs. The matched comparison scales
the entire original basket down to the screened invested fraction. This controls
for cash exposure under proportional costs. It does not match sector or beta.

Use the next open and the open one (short-term) or three (signal) sessions later.
This avoids mixing regular and evening closes in the outcome. Require a valid
stored trading bar on every session of the path. A missing selected outcome
invalidates both baskets. A window that has yet to finish is censored. Gaps
include dates without an eligible cohort. The [numeric panel](WEEKLY_NUMERIC_REVIEW.md)
uses current board membership and historical inputs may have been repaired.
Prices do not establish actual fills, corporate action proceeds or execution
eligibility. Reference costs apply once per invested slot. Stress adds 50 bp
of slippage on each side. There is no assumed cost on idle cash.

### Monthly guard strategies

```sh
python -B -m app.krx_archive.guard_review --seed "$GUARD/seed.json" \
  --seed-sha "$GUARD_SHA" --start 2023-01-02
```

Use the independently pinned seed from the [guard job](KRX_RESEARCH_ARCHIVE.md#monthly-risk-guard-paper-accounts).
Start after the pre-2023 fit. Every session reuses the paper planner with
history through the preceding close, then settles that sleeve at the prescribed
open or close. Include first-session costs and mark final holdings without
a forced sale. The three comparisons isolate the monthly guard, the additional
asymmetric band and their joint change. Prior use of the test period for strategy
design and unresolved historical data issues limit inference.

For a secondary exposure check, regress each net spread on KODEX 200 close
returns over the **previous** 60 sessions. Subtract only the estimated slope
times the current market return, assuming zero cash yield. Compare with the raw
spread over the same dates. This leaves the intercept in the series. The
adjustment is descriptive and incurs no simulated hedge trade.

### Interpreting uncertainty

Use the existing Bartlett Newey–West variance with its finite-sample correction.
The approximate 95% interval for the mean uses 1.96 standard errors. The lag
is horizon minus one for overlapping stock returns and four for the five-sleeve
guard rotation. Also inspect lag 60 on the beta-adjusted series because adjacent
estimates share observations. No interval is reported with fewer than 40 dates,
gaps, an unsupported lag or zero variance. The intervals do not account for
multiple searches and do not authorize promotion. See the
[HAC assumptions](https://www.statsmodels.org/stable/generated/statsmodels.stats.sandwich_covariance.cov_hac.html)
and [backtesting limitations](https://www.cfainstitute.org/insights/professional-learning/refresher-readings/2026/backtesting-and-simulation).

### Financial evidence and conditional scenarios

Use a private output directory. From `apps/api`, with the Core database configured, run

```sh
umask 077
DB_AUTO_UPGRADE=false python -B -m app.analytics.financial_evidence_review \
  --start 2026-11-09 --through 2026-12-24 --filings "$PRIVATE_DIR/filings" \
  > "$PRIVATE_DIR/financial-evidence.json"
```

The command uses a repeatable-read, read-only transaction. It never dispatches agents,
updates a snapshot, rewrites a flag, touches an account or promotes a strategy. Keep
the output private because it includes symbols and local snapshot IDs. The run uses
the same scored WAIT selection per role and session as the earnings study. Business
lines must exist at that session's close. A valid stored knowledge cutoff between
the close and decision creation is required for enrichment.

- `recorded` separates the original warning logic from the actual house view,
  missing-data flags and raw amounts. The original warning takes precedence in
  the historical experiment. Missing cash flow can coexist with a low-quality
  flag, so counting those flags alone does not measure poor earnings.
- `cash_flow` selects the latest dated period and receipt already available at
  the cutoff. Direct undated backfills cannot displace dated statements. Validate
  the issuer, receipt, account, currency, report, period label and publication and
  capture times. Keep CFS and OFS separate. Subsequent syncs can touch the event
  index, so use immutable receipt identity and exact snapshot and row version times.
  See [OpenDART statement fields](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS003&apiId=2019020).
  Interim IS/CIS uses cumulative group profit. CF uses reported operating cash flow.
  If the CF profit line is present it must agree. Ignore owner-only profit. A
  matched pair is evidence of comparability, never a grade. Report CFO divided
  by positive profit and the accrual gap divided by average opening and closing
  assets when available. Do not grade loss-makers, financials or preferred shares.
- `valuation` examines ordinary signal-decider candidates with positive trailing
  dividend yield and a dated 120-session beta. A low-beta factor eligibility flag
  does not determine whether a beta is observable. For illustrative annual KRW
  risk-free rate and equity premium pairs of (2%, 4%), (3%, 5%) and (4%, 6%),
  compute k = rf + beta * ERP and implied g = (k - D0/P)/(1 + D0/P) in decimal
  units. These are sensitivities. A separately supplied confirmed, stable forward
  yield in `valuation_review` uses g = k - D1/P. Do not infer dividend stability
  or a forecast from two historical payments. See [Gordon model assumptions](https://pages.stern.nyu.edu/~adamodar/New_Home_Page/lectures/ddm.html).
- `fx` checks the frozen [FRED DEXKOUS](https://fred.stlouisfed.org/series/DEXKOUS)
  observation and fetch times. Shock KRW per USD by ±10% and invert the shocked
  quote. In `fx_review`, only confirmed receipts, payments and hedge amounts for
  the same future maturity support a company cash-flow scenario. The historical
  panel leaves that impact null.
- `financing` shocks reported operating profit by minus 20% of its absolute
  amount. Use an explicit positive interest expense or a separately identified
  cash-paid proxy when unique. A conflicting CF period disqualifies the proxy.
  Add 200 annual basis points only to an unambiguous observed current borrowing
  balance pro rata for the report period. Missing debt permits the earnings-only
  scenario. This does not model the full debt schedule, contractual reset dates,
  EBIT adjustments, lease obligations or issuer-specific spreads.

Omit `--filings` to skip retrospective checks. Otherwise supply unmodified
[OpenDART document ZIPs](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019003)
named `<14-digit receipt>.zip` from the existing DART document client. The receipt
list is the unique nonempty `cash_flow.evidence.rcept_no` values. No network work
occurs during analysis. The bounded reader checks the archive and its main member.
Only explicit common-share KRW per-share rows and a strictly labeled USD sensitivity
table supply numbers. Other FX, interest and maturity excerpts are review leads.
Treat absent, oversized or ambiguous disclosures as unknown. All such evidence
is isolated in `retrospective_notes` and excluded from decision-time metrics.
