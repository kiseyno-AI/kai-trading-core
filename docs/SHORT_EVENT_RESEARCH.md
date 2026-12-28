# Short-term event research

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
* Review spends at most two isolated Codex calls per symbol and root.
  Ambiguous issuers, multiple events, revisions without a resolved comparison,
  missing documents, missing reactions and moves within one spread abstain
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

## Data boundaries

Only the scoped [DART source](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019001)
and local market observations enter these roles. No news search content,
existing agent output, account data or external links are loaded into them.
[NAVER Search terms §2.3](https://developers.naver.com/products/intro/terms/terms.md/)
restrict AI input and evaluation including derivatives. Existing pipeline
source governance needs separate review. The optional full-text archive
does not establish authorization to send news to an AI service.
