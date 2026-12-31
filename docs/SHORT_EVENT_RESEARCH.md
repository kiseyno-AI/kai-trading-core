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

## Prospective monitoring

Run the independent evening archive with its usual arguments and
`--allow-filings-fallback`. A terminal blocked or failed plan selects
the disclosures-only collector and drops broker and FSC inputs for that
invocation. A successful plan continues normal archiving. Both paths retain
the same lock, backoff, provider limits, live-run exclusion and receipts.

The morning entry point takes no date override. Use a physical, owner-only
archive and a private credential file. Run with a minimal environment and
a PATH containing the installed Codex CLI.

    python -B -m app.internal.event_models --archive "$ARCHIVE" --credentials "$CORE_ENV" --check

Remove `--check` for scheduled operation. Use the following offsets for
09:00 and 10:00 KST opens. The actual XKRX calendar selects the eligible
slot and ignores a wake-up on a holiday or outside the window.

| Minutes from open | Work |
| --- | --- |
| −42 | Check the previous session's original material reports against Core. When a receipt is missing, query one OpenDART list page for the issuer. At most 20 issuers, once per date, 90 seconds total. |
| −26 | Supplement missing NAVER evidence, subject to the earlier caps. |
| −12, −7 | Freeze the first available panel with issuer evidence and matching financial statements. |
| +5 | Reserve one shared KIS observation for the fixed sample if any original is eligible. |
| +6, +9 | Read the opening observations once, then evaluate one symbol at a time in each of two independent lanes. Repeated calls reuse the sealed output. |

A paired news check reuses the frozen summary. Invalid pairs never default
to a positive control. No new reviews start at or after minute 15.
Preserve the private `event-receipts/` and `event-monitor/` directories
including reservations across restarts. Never backfill an opening
observation or replay an incomplete model call.

Each `event-monitor/YYYY-MM-DD-watch.json` separates short (3 KRX sessions)
from signal (20 sessions). Interpret `up_watch` as an upward hypothesis and
`relative_watch` as relative to KODEX 200. A receipt-only source can only
support an observation. A negative view never sells an existing holding.
The recorded invalidation is a hypothesis condition. It supplies no
executable stop, limit, quantity or order authority. The job does not write
Core plans, contact Exec or refresh prior feedback.

The +9 wake-up only covers a missed or interrupted first run. A surviving
reservation without its verified result stays unresolved. A complete watch
file is never replaced. If one issuer times out, preserve the previously
verified receipt mappings and do not issue additional requests. A valid
two-call abstention can be compared with a timely news excerpt. Missing
summaries or unverifiable replies cannot.

## Offline stock candidates

Use `app.analytics.event_intents.load_stock_evidence(root, strategy=..., symbol=..., now=...)`
with the private `event-monitor/` directory. This verifies the original filing, frozen panel,
saved calls and watch without contacting an agent. Load the symbol once with
`load_stock_bars(symbol=..., cutoff=datetime.fromisoformat(review['cutoff']))`.
The isolated read-only query selects KOSPI or KOSDAQ equity bars visible by the cutoff.
A later repair cannot stand in for a superseded bar. Discard a failed read.

`build_stock_intent` takes these inputs in memory. A digest binds records together,
but cannot authenticate their writer. Use the verified reader for stored data.
Only the observed upward short or relative signal view in minutes [6, 15) after
the actual KRX open can qualify. Require explicit clearance of amendments and
a subsequent, unhalted, two-sided book younger than three seconds. Never chase
above the last verified opening-window print. Recheck any subsequent invalidation
before acting. A single book cannot prove a stop was never crossed.

* Require 480 consecutive prior sessions with positive OHLCV. Allow capture from
  each session close through the frozen cutoff. Reject price discontinuities
  beyond ±30.5% across bars and into the current session. This screen cannot
  identify every corporate action.
* On the older 240 sessions use disjoint blocks of 3 (short) or 20 (signal).
  Measure the median low and nearest-rank 75th percentile later high relative
  to the block open. Anchor both at the last opening-window print. Tighten the
  short stop to the half-move invalidation when closer. Round stops up and
  targets down to stock ticks. Reserve the rounded-up stressed paper round trip
  at the target plus a full current spread. Require net reward/risk ≥1.8.
* On the newer 240 sessions replay those proportional barriers using block
  opens as entry proxies. Count day-one downside, ignore day-one upside,
  prefer stops on ambiguous bars, use worse opening gaps and otherwise exit
  at the final close. Require positive mean net basis points even for a
  relative view. The 80 or 12 windows are historical absolute-return screens.
  They lack matched events and intraday fills and cannot establish a trading edge.
* Supply remaining lane cash, shared account risk, remaining symbol room
  and account equity in whole won. Quantity cannot exceed displayed asks,
  remaining budgets, 30% of equity in one name or 1.5% of equity at risk.
  The caller must reserve shared exposure across lanes. Gaps can exceed stop risk.

A candidate is always non-executable. It expires with the quote or the observation
window, whichever comes first. The hypothetical exit is 11 minutes before the
close on session 3 or 20 including entry. Existing five-session holdings are unchanged.
The pure function does not reserve funds, manage exits, or track later amendments.
For a complete synthetic input see `tests/test_event_intents.py::stock_case`.

The field `expected_net_bps` is the whole-basis-point floor of that historical
mean under an opening-price proxy. It does not estimate the actual five-minute
fill or establish statistical significance. The database key is unique per
symbol and session. Duplicate dates in supplied history block the candidate.

## Morning handoff

Consume `app.internal.stock_candidates.collect_stock_intents(root, snapshot=callback)`
as an async iterator once when the current watch is sealed. Supply an async
`callback(*, strategy, symbol)` returning fresh `book` and `limits` in the fixture
format. Consume each result immediately. A blocked row includes the reason.
This internal caller schedules no jobs, starts no models and sends no orders.
On the January 4, 2027 session the KST wakeups are 09:18, 09:34, 09:48,
09:53, 10:05, 10:06 and 10:09. The entry window ends at 10:15.

The caller verifies saved evidence and loads history before checking
[OpenDART disclosures](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019001).
Use the official service and configured Core DART key. Query at most one
complete page per eligible symbol per invocation, spaced at least one second
apart. Include amendments from the previous trading date through today with
`last_reprt_at=N`. Require the matching original, issuer, symbol and complete
remarks. Corrections, withdrawals, conflicting material notices, incomplete
responses and provider errors cannot grant clearance. Access or quota refusal
stops subsequent upstream checks in that pass. Both lanes share the response.
Expiry is also capped at three seconds from request start. This covers only
reports visible on OpenDART at that instant. Repeat invocations do not share
a cache, so the caller must deduplicate by watch digest. Later amendment
monitoring and continuous stop checks remain independent requirements.

### Local stock evidence subprocess

For a trusted local parent that already obtains its own OpenDART response,
run the following from Core `apps/api` with an isolated read-only database
and `DB_AUTO_UPGRADE=false`. Use the owner-only event-monitor directory.

```sh
python -B -m app.internal.stock_handoff --root "$ARCHIVE/event-monitor" --inspect
python -B -m app.internal.stock_handoff --root "$ARCHIVE/event-monitor" --inspect --verify-tape
python -B -m app.internal.stock_handoff --root "$ARCHIVE/event-monitor" --strategy short --symbol 005930 --ready
```

Plain inspection reads only sealed files and the local XKRX calendar. It lists
eligible identities in `items` and reports unverified long views in `held`.

Add `--verify-tape` to inspection to read the current session's
`$ARCHIVE/tape/krx-YYYY-MM-DD.sqlite3` once for both lanes. Use the same
physical, owner-only archive and tape directories as the morning monitor.
Each returned review must match the complete observed reaction recomputed
from trades and depth in the first five minutes after the actual XKRX open.
Missing or incomplete data, changed prices, counts or timestamps and
supplemental quotes cannot qualify. A mismatch holds that review individually.
Only a successful verified inspection includes top-level `tape_verified: true`.
If no review qualifies, the child returns a hold (exit 3). This check supplies
no approval, budget reservation or execution authority.

For a single `short` or `signal` identity the child first loads 480 historical
sessions with the frozen cutoff. With `--ready` it emits one `review_required`
line after that read. Use its `corp_code`, `source_day` and `session` for the
same complete disclosure check described above. No external requests, agent
runs, orders or file writes are performed by the child.

Send exactly one newline-terminated JSON object through the private stdin
pipe (maximum 320 KiB) and close stdin. A second line invalidates the
entire request. The parent must bound process lifetime, deduplicate
and enforce its own authenticated review and current hold state. Never relay
public request bodies. The keys are

- `strategy`, `symbol`, `session`, `watch_digest`, `review_digest` copied from
  the verified identity
- `mode` (`mock`, `paper` or `live`), `account_scope` (24 lowercase hex digits),
  `review_status` (`approved` required) and `hold` (must be boolean false)
- `book` and `limits` per `tests/test_event_intents.py::stock_case`
- `disclosure_started_at`, `disclosure_checked_at` (aware ISO timestamps),
  `disclosure_page` (the full official response including remarks)

The child replays the watch and review again after stdin. A hold yields
`status=hold`, a reason and exit 3. With `--ready`, the first
`review_required` line only signals readiness for input. Even after that
line the final result can be a hold. Wait for process exit, check the
exit code and use only the last line. Only accept a successful final
`status=candidate` line before `candidate.expires_at`, exit 0. It includes
the session list (entry inclusive), model levels, quantity, mode, account
scope and digests of the request, history and packet. Use
`app.agent_cli.shadow.digest` on the packet excluding `evidence_digest`.
These digests identify inputs. They provide no authentication or approval.
All results have `executable=false`. The `live` mode value binds evidence
to the environment observed by the trusted parent so mock evidence cannot
be relabeled without changing its digests. This label never selects a
broker or grants permission to trade. Exec must check its own independent
authority, holds, account binding, limits, freshness and exit ownership.
There is no schedule or execution-side activation in this command.

### Rechecking nonfinal historical stock inputs

Both local stock readers can use an operator-verified KRX reference under the
private event-monitor directory. The original 480-session requirement, spread,
holding periods and risk checks remain in force. A premature capture, carry
forward, valuation quote or fund-derived bar cannot supply final OHLCV on its
own. A trusted regular-session frame and a separately retained equity archive
must agree on all five numbers. The existing equity row must also match market,
symbol and date, have positive volume, and normally match all four prices.
Two exceptions apply only to impossible PyKRX rows. A shifted H/L/C/O row
must match O/H/L/C after reversing the rotation. A zero open with H=L=C
must match the confirmed close. Record the original price tuple and volume
with the new evidence, including any volume difference. The KRX reference
supplies the entire row, including its session volume. The evidence timestamp
is the new verification time. Earlier watch cutoffs cannot use it. The caller
retains the original source and timestamp in the history digest.

For an offline recheck prepare a headerless CSV of suspect keys only, with one
ISO trading date, KOSPI or KOSDAQ, and six-character code per line. Use local
official YYYYMMDD_MARKET.csv frames, the independently sealed historical_prices
SQLite archive, its approved SHA-256, and an empty owner-only staging directory.

```sh
python -B -m app.internal.stock_history --scope "$KEYS" --official "$FRAMES" \
  --peer "$PEER" --checksum "$PEER_SHA256" --output "$STAGING"
```

An optional --prefix and --prefix-checksum pair supplies the sealed
prefix_bars archive. Include the exact earlier dates in the scope CSV.
Only PyKRX rows with at least 30 matching overlapping sessions, a separately
matching peer OHLCV, and the current market and ISIN are eligible. This
can restore a continuous leading interval. It cannot fill an internal gap,
skip a halt, or invent the most recent bar.

Review the coverage and digest before installing verified-history.json and
verified-history.sha256 together in the private event-monitor directory.
The checksum detects a damaged or mismatched file pair. Both files belong
to the same local trust boundary. The compiler makes no network calls or
production DB changes. Missing references and conflicting prices stay blocked.

## Read-only outcome checks

Run from `apps/api` with the private physical research archive.

    python -m app.analytics.event_outcomes --archive "$ARCHIVE"
    python -m app.analytics.contract_replay --archive "$ARCHIVE"

`event_outcomes` measures the direction of sealed long watches. It revalidates
the frozen input, saved review, opening prints and first subsequent book.
It pairs the ask after watch completion with the first bid starting eleven
minutes before the close of the inclusive third or twentieth session.
Quotes need an active print and fresh depth within the three-second window.
An unfinished entry window counts separately from a verified entry awaiting
its exit. Expired windows without evidence remain missing.
With no matured observations the mean is null. The signal comparison uses
matched gross KODEX 200 changes. The stock net scenario includes assumed
slippage beyond the observed spread. These are equal-weight horizon
observations without sizing, plan gates, stops, partial fills or order claims.

`contract_replay` is a separate, delayed daily proxy on DART supply contracts.
It reads `sector-leads-1220/research.sqlite3` and
`verify-1220/prices/combined/historical_prices.sqlite3` in read-only mode.
The historical input includes a local projection of
[DartLab's DART search catalog](https://huggingface.co/datasets/eddmpython/dartlab-data/tree/22225a20cc9c2a7cc1ed7bd685066fe95f835bcd/dart/searchCatalog/allFilings)
by eddmpython (CC BY 4.0). No source records ship with this tool.
Coverage and filing dates reflect the archive. Exact original publication
times, amendments, historical constituents and depth are incomplete.

* Require a single issuer notice before the reaction session and 480
  preceding continuous usable sessions. Test the price gates alone,
  then separately require a close in the upper half of the reaction range
  above the open, one below the open, or contract sales exposure of at
  least 10% prorated for durations above 365 days. These exploratory rules
  were studied on the same archive. Calendar splits restart in cash and
  are not untouched holdouts.
* Prefer the precommitted limit control. Select and reserve before the next
  open at the reaction close. Model a fill at a strictly lower opening price,
  with no redeployment of unfilled reservations until the next session.
  An opening print exactly at the limit counts as unfilled because queue
  priority is unknown.
  The same-open diagnostic conditions on the opening price and assumes
  execution there. Compare the two before drawing conclusions.
* Use independent 4,479,386 KRW accounts, integer sizing, 30% per name,
  1.5% total modeled stop risk, idle cash and daily marked equity. Give
  stops priority, charge gaps, ignore entry-day targets and require the
  full holding window to fit. Short controls separately vary calibration
  of first-day targets and the median-low stop. A missing post-entry bar
  or unexplained price break is stressed to zero and counted. The
  [SNT Energy bonus issue](https://kind.krx.co.kr/external/2024/03/29/000263/20240329000348/11307.htm)
  uses the [KRX ex-rights reference](https://kind.krx.co.kr/external/2024/04/15/000393/20240415001130/99301.htm).
  Hold the extra shares until tradable, using the May 17 share-count change.
  Other actions, dividends and queue priority are not reconstructed.
* Reserve one tick plus the reference round-trip rate on target value.
  Compare 50 bp extra on proceeds with unchanged selection rules and a
  separate 50 bp increase in screening and sizing costs. Reinvestment can
  change later fills in both cases. The output cannot authorize a trade,
  establish an agent's contribution or certify the live strategy.

## Matched, delayed agent comparisons

For isolated research, `app.analytics.event_ablation.compare` accepts a frozen
cohort of `Verdict(symbol, reaction_day, supported, positive, positive_with_news)`
and integer whole-won OHLC arrays indexed by the same trading calendar.
Use the projection from `contract_replay.load_inputs`. Encode missing fields
as integer zeros and retain any verified opening print. Never pass nulls,
NaNs, or omit a calendar row. The reaction
index is the last fully known session. Use a positive integer initial capital,
the first permitted entry index as `start`, and an exclusive `end` covering all
exits. Supply either paired news verdicts for every row or None throughout.
Missing news must not be imputed as a negative view.

The caller must establish the availability cutoff before inference. Preserve
original filing identifiers and revision times privately. Exclude late data.
Keep quotes and financial publications available by the cutoff separate from
later historical reconstructions. Blind issuer and date, isolate each session,
keep the same summary and reaction for the two deciders and show news only
to the additional arm. No model or data provider runs inside this function.

A includes every member of the matched numerical control. B requires a
supported event summary. C and D each require that summary and their own
positive direction. D does not depend on a positive C. The four hypothetical
books start with equal cash. Compare the results to separate calls to
`contract_replay.simulate(..., rule="current", auction=True)` on the same
subsets for the price-screened proxy.

This diagnostic isolates direction by holding for 3 or 20 sessions from the
next open, without the price gate or protective exits. It sizes at 10% of
prior equity with ten slots, reserves cash through the maximum comparable
opening gap and buys integer shares in symbol order. Missing entry prints
leave the slot unused for that day. A scheduled close still occupies its
slot at the open. A positive in-limit opening print counts as a purchase
even if the rest of that bar is invalid. Using the close to reject such an
entry would leak later information. A missing or discontinuous post-entry bar
is stressed to zero. Daily marks use net liquidation value including reference
costs. `extra_bps` adds slippage on **each** side. Empty arms return null.
No fills, intraday path, distributions, corporate actions or order eligibility
can be inferred from these daily estimates. Inspect unpriced and missed counts,
selection frequency and exposure before interpreting a difference.
