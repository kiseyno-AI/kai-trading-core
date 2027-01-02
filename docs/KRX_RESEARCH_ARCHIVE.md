# Independent KRX research archive

Run these commands from `apps/api` with a private directory on a research volume.
There is no Core service registration, migration, agent request, broker session,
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
  Rebuild pre-verification filing databases in a new private directory from the
  same sealed dump. The [earnings reader](KRX_EARNINGS.md) requires response
  identity evidence, even for old files with a matching backup fingerprint.
- Validation uses two sealed files from the same backup. Exclude preliminary
  investor totals using the [full-day release floors](KRX_EVIDENCE_REPLAY.md).
  Compare the top fifth by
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
After a successful opt-in run, unchanged snapshots require only metadata checks.
Run one queue per archive at a time. Concurrent receipt writers can lose
validation hints and force another parse. Every network attempt still uses
the dedicated key's shared lock.
Keep the input directory private. A separate sealed import verifies all responses
before analysis. A complete capture plan does not prove every listed symbol traded.

## Optional single-day KRX OPEN API capture

The following command is a dry run. Supported market values are `kospi`,
`kosdaq`, `etf`, `kospi-index` and `kosdaq-index`.

```sh
python -m app.krx_archive.openapi --market etf --date 2025-01-03 --archive "$INPUTS"
python -m app.krx_archive.history openapi --input-dir "$INPUTS" --archive "$ROOT"
```

The second command requires existing captured JSON. A manual live capture separately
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

### Dedicated key and permitted services

The [application guide](https://openapi.krx.co.kr/contents/OPP/INFO/OPPINFO003.jsp)
requires approval for each requested service as well as the key. Keep that
key on one machine under one OS user. Use an owner-only regular file at
`~/.config/kai-krx-openapi/access.json` (0600). It contains no credentials.
Start with no permissions.

```json
{"approved_markets": [], "valid_until": null, "daily_limit": 60}
```

Record only confirmed market values listed above and the earliest confirmed
expiry as an inclusive ISO date. Keep this attestation in sync with the key.
Clear it on key replacement or revocation. Reduce the shared daily limit to
the lowest applicable service restriction. The collector applies the lowest
of that setting, 60, and the Article 8 aggregate ceiling of 10,000 requests
per key per day. The local date boundary uses Asia/Seoul. The interval and
weekend window are additional local safeguards. Other applications using
the same key are invisible to this meter.

`python -m app.krx_archive.openapi --status` reports the local budget,
recorded approvals and blocking conditions without a key or a remote
request. Remaining attempts do not confer permission. Previewing a missing
session is possible with no approval. Fetching or reading a KRX snapshot
requires current approval for its service.

The [KRX shutdown notice](https://openapi.krx.co.kr/contents/OPP/MAIN/main/index.cmd)
ends issuance and extensions on 2026-12-25 and allows use through 2027-01-29.
Apply that date as a conservative upper bound on both requests and reuse.
This deliberately blocks verification and import of previously saved KRX
responses after the cutoff or approval expiry. Other archive sources and
planning from local replay data remain independent.
The terms restrict use to noncommercial purposes, require attribution
(`한국거래소 통계정보`) on displays, forbid third-party provision and prohibit
use after the agreement ends. Keep even derived research outputs isolated
pending review of any further rights. These checks cover this tool only.
Separate portal credentials and terms apply to data.go.kr.

If a reference fails, preserve the isolated file and compare its session,
symbol, price basis and source with the replay. Use a newly verified plan or
a separate input root once the discrepancy is resolved. Never clear the
meter or overwrite mismatched evidence to advance the queue.


## Optional weekend timer

The independent launchd template in `scripts/launchd/com.kiseyno.kai-krx-history.plist.template`
checks Seoul time every five minutes. Its external entry point must be the pinned
research CLI with the existing private key loader. Replace the absolute path
placeholders in a private plist, use a dedicated capture directory on the research
volume, create a private log directory, and pass the preverified CSV plan.
Do not store credentials in a plist or use the operational source checkout as
the CLI. Install under the user's LaunchAgents and bootstrap with launchctl.
Boot out that label to disable the timer independently of Core.

```sh
kai-krx-openapi --status
kai-krx-openapi --archive "$INPUTS" --plan "$PLAN" --when-idle "$LIVE_FILE" --fetch
```

The second command may make one network request. `LIVE_FILE` is Core's local
`var/pipeline-live/current.json`. A recognized, terminal snapshot no older than
72 hours is required before scanning and again inside the shared quota lock.
The age bound covers the most recent Friday close through Sunday in Seoul.
Both the scheduled pipeline and explicit stage service start via
`DailyPipelineRunStateService.start_run` and its `_publish_live_run` wrapper.
A status transition forces the atomic snapshot write before the caller starts
the stages. Individual collections expose per-stage status in a separate map.
This file is a passive check. A failed writer or activity after the second check
can still race one low-priority request. The timer owns no Core locks. The timer
cannot override credentials, quotas or time windows. It skips unapproved
services, counts them as deferred, and retains the original order within each
approved service. The first ETF overlap must match before later ETF rows.
Each invocation revalidates changed files. A mismatch is left isolated, without
overwriting the reference or retrying the network. Investigate both sources
and resolve in a fresh archive. A source-specific plan can target just the
unresolved dates. A completed file is research evidence only.

## Independent research analyses

The CLI results are separate from operational feedback and entry authority.
Additional sources have separate snapshots and availability rules.

- [Original stock and index observations](KRX_HISTORICAL_PRICES.md)
- [Listing, transfer and delisting evidence](KRX_ACTIONS.md)
- [Investor and ownership evidence](KRX_INVESTOR_HISTORY.md)
- [Earnings, amendments and authorized estimates](KRX_EARNINGS.md)
- [Industrial and trade data by publication](KRX_INDUSTRY.md)
- [Pre-submit quotes and outcome validation](KRX_EXECUTION_EVIDENCE.md)
- [Forecasts and paper baskets](KRX_MODEL_REPLAY.md)

The following checks run on private offline files. Keep their outputs separate
from order decisions and from forecasts made before the data was available.

- [Share changes and prior-session checks](KRX_ACTION_COVERAGE.md)
- [Displayed disclosure minutes](KRX_DISCLOSURE_CLOCK.md)
- [Multi-broker forecast samples](KRX_ANALYST_EVIDENCE.md)
- [Korean exports and EU imports from Korea](KRX_SECTOR_TRADE.md)
- [Post-session quote and trade coverage](KRX_TAPE_AUDIT.md)
- [Matched price, order flow and earnings comparisons](KRX_EVIDENCE_REPLAY.md)

## Post-close research collection

Run the optional collector as a separate low-priority user job from a pinned
checkout of `apps/api`. Poll every 15 minutes with one private archive on the
research volume. Restrict directory permissions to the operator. Keep the
credential file owner-only. To disable, unload the job. No API restart or
database rollback is needed.

```sh
umask 077
python -m app.krx_archive.daily --live "$CORE_VAR/pipeline-live/current.json" \
  --archive "$PRIVATE_DAILY" --credentials "$CORE_ENV" --symbols "$REVIEWED_CODES"
```

The public jobs can also run without the last two arguments. The environment
file is filtered to OpenDART and KIS market access settings. Use one reviewed
KRX short code per line, up to 80 codes. A valid broker token must already be
cached. The collector never issues or refreshes tokens. It uses the shared
REST limiter and cannot call account, order or agent endpoints.

- Both scheduled and explicit Core runs publish the same live progress file.
  Require idle terminal work, a fresh snapshot (72 hours), and a completed
  next-open plan in a completed or partial run. Select the newest plan date,
  ignoring unrelated repair order. Weekdays from 06:30 until 21:00 Seoul
  time are excluded. Check again before requests. The market date groups
  observations. Availability follows actual collection time. Live work
  never reads or waits for this archive.
- Each session captures [KIND](KRX_ACTIONS.md) listings, removals and issuance
  changes over 30 days, [DART](KRX_DISCLOSURE_CLOCK.md) public display times
  and [OpenDART documents](https://opendart.fss.or.kr/guide/detail.do?apiGrpCd=DS001&apiId=2019003)
  for detected SPAC periodic reports. Only retain validated receipt IDs,
  times and table facts. Verify identity across reports and reconcile conflicts
  before recognizing an amount. Planned dates, estimates and a start date do
  not prove payment to a shareholder.
- With KIS enabled, capture 60 days of merger schedules and seven days of
  [broker opinions](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/invest_opinion/invest_opinion.py)
  separately from the latest [estimate matrices](https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/estimate_perform/estimate_perform.py).
  An observed 100-row opinion response without a continuation header
  covered only part of a requested year. Bisect such windows and retain
  only disjoint validated parts. Reject a saturated single day.
  Deduplicate overlapping windows before analysis. Columns without verified
  units have no inferred meaning. Keep explicitly empty matrices empty.
  None of these feeds establishes historical broker consensus.
- When an authorized, reviewed [annual report panel](KRX_ANALYST_EVIDENCE.md)
  arrives as `incoming/YYYY-MM-DD.csv` under the archive, a subsequent poll
  for that session computes eligible medians. Deliver a complete snapshot
  by atomic rename. No carry-forward, automated PDF search, subscription
  purchase or assumed licensing. A missing input yields no panel.
- Once per ISO week collect current vintages from e-나라지표, OECD and
  Eurostat. Less frequent annual releases are checked every fourth ISO week.
  The newest industrial activity and HD Hyundai Heavy Industries reports
  are retained as PDFs pending layout and unit review. Inspect rejected
  periods and missing cells before any use. Existing tape, KRX history queue,
  operational DART financials and daily investor flows remain independent.

The collector locks its archive and reserves requests before transport.
The daily ceilings for this job are 6 KIND exports, 90 DART list requests,
60 OpenDART documents, 20 industry requests and 170 KIS market requests.
Requests are spaced by at least 10 seconds (3 seconds for KIS). Daily budgets
persist across restarts. Only one archive and one launcher may use this budget.
These are local safeguards. Provider-wide usage can include other clients.
The ceilings take precedence over retries. The KIND budget allows at most
two complete three-export batches in one day. A 64-page DART run leaves
at most 26 further pages. Never increase calls just to exhaust retry attempts.

Read `YYYY-MM-DD/status.json` and individual `receipt.json` files. Complete
observations publish by atomic directory rename. Source failures are isolated
and retry after 30 minutes for up to three attempts in that session. Provider
refusal pauses its group for six hours. A later poll can reuse verified files
from partial industry observations. A missing or changed snapshot, active
pipeline, unavailable disk or exhausted budget can leave gaps. Do not use
historical replay, trigger a daily rerun, or forward-fill zeros to hide them.

### Optional Financial Services Commission data

Append `--fsc-credentials "$PRIVATE_FSC_ENV"` to the same post-close command.
Use an absolute, operator-owned file outside Git, mode 0600, with a single
`FSC_SERVICE_KEY` entry containing the decoded data.go.kr key. Omission disables
these requests. Keep the key out of arguments, logs and receipts.

After each eligible plan session, query the preceding KRX session by explicit
`basDt`. The [FSC FAQ](https://www.fsc.go.kr/in060501) explains publication
on the next business afternoon. A Monday plan normally captures Friday data.
The receipt records the plan session, source_day, actual observed_at, operation
and response SHA-256 values separately. Never backdate availability. A delayed
or missed session can leave a gap. Never use a later snapshot to fill it.

- [FSC/KSD rights](https://www.data.go.kr/data/15059609/openapi.do) identifies
  schedules. Keep event dates separate from the source day. No proof of payment.
- [FSC/KSD issues](https://www.data.go.kr/data/15043423/openapi.do) supplies
  issue events, lockup returns, security basics and issuer totals. Verify ISIN,
  listing interval and identity before joining. Short codes can be reused.
  These two datasets require attribution and limit use to noncommercial purposes.
- [FSC/KRX products](https://www.data.go.kr/data/15094806/openapi.do) supplies
  ETF prices and NAV. Premium in percent is 100 times (close / NAV - 1).
  Preserve full-day volume (`trqu`) and turnover (`trPrc`). Require positive
  value and check that `vs` divided by `base_price_krw = clpr - vs` agrees
  with the published percent to half a hundredth of a percentage point.
  The [sector replay](KRX_MODEL_REPLAY.md#etf-basis-and-timing) uses this
  base for returns. Never infer intraday capacity from full-day totals.
  Reuse historical snapshots with all required original fields. If one of
  trPrc, vs or fltRt is missing, recover the original observation separately
  or leave a gap. Do not rerun Core or agents for missing research inputs.
  Keep the series separate from adjusted prices and broker volumes. The
  usual session exclusions still apply during research replay.

Each operation publishes its own fsc-* directory. rows.json contains observations
that pass structural checks. review.json retains suspect records such as
negative share balances and ETFs without a valid trade. An initial empty event
list is retained under *-first-empty and recorded as pending. A later poll
at least 30 minutes after that observation rechecks only the pending or
failed operations. An independently confirmed empty event list completes
the operation. Empty ETF and master snapshots cannot complete. Check
totalCount and page identity before publication. The collector requests up
to 10,000 rows per page with a four-page ceiling per operation and a shared
24-request local daily cap for all six operations, including retries.
The public-source minimum interval is ten seconds. The daily cap takes
precedence even if retries remain. Six four-page operations would consume
the entire allowance, while the initial six-operation sample needed seven
requests. Credential and quota refusal pause this group. An operation-specific
JSON error leaves other operations eligible. Usage by other clients is
outside this budget.

## Isolated qualitative research

[Point-in-time news capture and paper replay](KRX_TEXT_PAPER.md) run under a separate timer with private local storage. No daily stage or live decider consumes the outputs.

## Monthly risk guard paper accounts

Run `python -B -m app.krx_archive.guard_job --root "$GUARD" --upstream "$FORWARD_ETF" --live "$PROGRESS" --seed-sha "$GUARD_SHA"`
from a pinned API tree in a separate low-priority job. Poll every 30 minutes at
22:00–23:59 and 02:00–06:59 Seoul time. Use a dedicated private directory.
The CLI waits for an idle daily snapshot. It reads the forward ETF ledger and
uses a read-only Core transaction for KOSPI features. A dated FSC observation
is preferred for 114260. When absent, one public quote read is allowed per
attempt, at most four per Seoul date and at least 30 minutes apart.

Pin the private seed file by SHA-256. It contains the upstream seed hash,
contiguous frozen history, four fixed regression fits, 60 common-stock close
snapshots and 20 dated capitalization maps. Never reseed a running account.
The baseline uses daily breadth, volatility, trend and prior-close timing.
The second account halves its equity target when the preceding month-end
KOSPI 200 is below its 126-session average and either annualized 20-session
log-return volatility exceeds 20% or 24 adjacent monthly return pairs have
positive correlation. The first new monthly signal applies after the first
session closes. The asymmetric account uses the same guarded target and timing
signal. After initial allocation it trades to the near edge of the five-point
band, except that a risk-flagged equity reduction goes to the full target.
All three accounts start with KRW 10 million each in five independent
sleeves, allocate between 069500 and 114260, and rotate one sleeve per
session. Freeze integer shares and open/close choice before 08:00 KST.
For intraday timing, at least 95% of the session's KOSPI common-stock
universe must have verified candles and turnover. Keep valuation closes
for capitalization and rolling breadth. If a daily close differs, use the
daily candle only when the stored KIS J candle agrees on all OHLCV fields
and its cash and quantity match the dated valuation. From 2026-09-14
the conflicting-close exception requires a J quote recorded before
16:00 KST. A later J quote can corroborate an evening print. Require post-close
evidence recorded before the next open. The guard reads local snapshots
in one read-only query per session and retries a transient database error
once. It makes no live broker requests.

After an expired cutoff, recheck missing timing inputs only for the five
observations needed by the next eligible plan. Keep previous records,
frozen allocations and the rolling window intact. A database outage is
reported as `waiting_database_YYYY-MM-DD`. Missing price or valuation
evidence remains separate from an incomplete timing window.

Apply the shared forward ETF cost assumptions and a five-percentage-point
rebalance band. Uninvested cash earns zero. Valuations exclude taxes on
personal income and separate cash distributions.

The first run upgrades the version 1 ledger under the checkpoint lock. Any
pending two-account orders settle unchanged before the new account joins.
Version 2 preserves historical rows and starts the third account in cash.
Never use the version 1 reader on a version 2 ledger.

Inspect `status.json` and `ledger.json` in the private directory. The latter
holds observations, the pending plan, and daily account returns and drawdowns.
Check waiting dates against the upstream source. A late session never creates
retroactive orders. Price marks commit before next-signal computation and
unverified turnover cannot substitute for missing timing evidence. Stop the
separate OS job to suspend the study. No production startup, trading, agent,
or daily pipeline changes are required.

## Forward ETF quote comparison

Run `python -B -m app.krx_archive.forward_trial --source "$ARCHIVE" --dest "$PRIVATE_TRIAL" --seed-sha "$DUAL_SHA" --credentials "$PRIVATE_ENV"` from the pinned release's apps/api. Use a new private 0700 directory and the existing paper dual seed digest. The only upstream files used are dual-etf and dual-observations seeds and ledgers. No account reads, new subscriptions, OAuth issuance, order submission, funding changes, or changes to the upstream paper jobs.

Schedule after the overnight paper refresh and again before the open. Invoke at the XKRX open and 11 minutes before the close (normally 15:19 KST), and again after nightly marks. A late invocation cannot create a retroactive fill. The last minute before the closing auction is a continuous-market comparison proxy. Do not treat it as the closing print. An invocation in the first 25 seconds reserves the active window once. The archive GET uses the shared limiter and existing KIS token only. Up to five three-symbol batches per active window, spaced four seconds apart, are common across arms. No timer or credentials are added to the API process.

Four independent price-return books each start at KRW 10M, split evenly between the two five-lot models with the half cap. The arms are baseline, two-session discretionary sale review, extra ordinary share in model two when funded below its original allocation, and both. There is no additional three-session restoration. Emergency and risk exits cannot wait. A missed signal clears deferred reviews. A missed window never sells or spends missing inventory.

In trial.json, current holds the frozen signal, target shares, per-lot audit and window evidence. A limit at the initial best price competes for the smaller displayed size across two fresh snapshots in order of model then plan. Depth is shared within each arm. Require confirmed leveraged sales, then other sales, then plain/bond purchases, then leveraged purchases. Unfilled remainders expire at the window. Each stage reserves funds at its own limits before any fills. No queue position, exchange fill, dividends, tax on distributions or real account P&L is inferred. Fills include displayed spread and modeled buy/sell fees of 0.3505814/0.3345972 bp, without adding historical slippage.

Read history[].marks per arm and combined model NAV, maximum drawdown and fees. Check history[].audit and windows[].results for differences, unfilled, blocked and missing observations. Ignore performance claims after cumulative_complete becomes false. Interrupted windows, absent signals and missing required quotes remain gaps. No OHLC backfills. Preserve the original trial when starting any new cohort. Stop the separate scheduler to stop observation.
