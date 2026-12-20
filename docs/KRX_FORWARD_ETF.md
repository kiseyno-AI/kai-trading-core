# Daily KODEX 200 paper comparison

Run this optional command from an isolated copy of apps/api with a low-priority external timer and a private SSD directory. No Core startup hook, route, agent, scheduler change, order, broker access or database migration is required.

```sh
DB_AUTO_UPGRADE=false DB_CONNECT_TIMEOUT_SECONDS=3 python -m app.krx_archive.forward_job \
  --root "$PRIVATE_PAPER_DIRECTORY" --archive "$DAILY_RESEARCH_ARCHIVE" \
  --live "$ABSOLUTE_PIPELINE_STATUS_FILE" --seed-sha "$SEED_SHA256"
```

Use a separate OS process every 30 minutes during 22:00–23:59 and 02:00–06:59 in Seoul. An explicit --prime is available outside those hours for first weekend setup only. An active, absent or stale Core snapshot defers work. One invocation consumes at most one outstanding XKRX session, starting with the session after the seed. Current sessions only qualify after 19:00. A reserved attempt survives a crash. At most four attempts per Korean date, 30 minutes apart, each use one read-only valuation snapshot query (4s statement and 300ms lock timeout) and at most three unauthenticated GETs. Use DB read credentials without broker credentials. Do not point this command at the live application directory.

## Initial conditions

Prepare an offline seed.json from the frozen research panel. Pin its SHA-256 externally. The current cohort starts with last = 2026-12-17. Use ordered session windows ending on last and avoid any future data.

- last is an ISO XKRX session. stocks contains 60 daily dictionaries of board-code keys such as KOSPI-005930 and positive closing prices for traded symbols. index contains 200 KOSPI 200 closes.
- returns contains 19 KODEX semiconductor (091160) daily changes divided by close minus change. history contains [year, KOSDAQ lead, semiconductor excess] per session since 2011, with null for unavailable prior values. Use the same 20-session formulas as the daily job.
- The next daily snapshot completes these windows. The job compares traded shares' close times listed shares to capitalization. Exclude and count malformed traded rows up to 1% per board. A higher share or duplicate symbol defers the entire session. It rejects sparse boards, incomplete continuous windows, flat paths and daily moves above 30.5% in magnitude when forming participation. It prefers dated FSC rows from the following session's archive. Otherwise it uses the FinanceData KOSPI 200 cache and Naver 069500 and 091160 quotes. The KODEX 200 underlying name and value must be present in the FSC path. In the initial validation, the public index matched the frozen panel on all 237 shared 2026 sessions through December 18. On 2026-12-17 the FSC underlying and FDR index both closed at 790.84. Different as-of dates are never substituted. Live cross-source verification is limited by the FSC delay. Public ETF changes must agree with a present direction code. Missing observations defer the session. Watch status.json for repeated waiting or backoff when a provider or calendar stops updating. Raw exchange prices are not a total return series.

## Comparison

The first timely plan starts all accounts on the same following open. The plan must be captured before 08:00 KST on that session. Late plans leave existing positions unchanged and mark the skip. No missing open is reconstructed from a later signal. Each account starts at 1 with independent cash, fractional ETF units and peak. Each day one of N equal initial sleeves can rebalance. No leverage or cross-account cash. Buy and sell multipliers retain the earlier study's conservative assumptions (1.0015 × 1.00003505814 and 0.9985 × 0.99796654028). They apply to changed units only. No actual commissions, investor tax profile, cash interest, distributions or terminal sale are modeled separately.

- hold buys once. hold5 and hold20 enter in five and twenty parts once per sleeve.
- trend20 is the original allocation control. trend5 matches the short cycle. Each uses 50% plus 25 points for each of the 60 and 200 session averages met or exceeded by the index, lagged one session as in the study.
- breadth20 adjusts that control by −25 or +25 points for the bottom or top 2011–22 quartile of shares above their 60-session mean, capped at 100%.
- regime5 uses the latest close trend. It cuts 100% to 75% for bottom-quartile 20-session semiconductor excess over the index. It raises 50% to 75% for top-quartile KOSDAQ minus KOSPI positive-return shares over 20 sessions. Thresholds use completed prior years.

ledger.json under a stable file lock stores all accounts and the next plan in a single atomic checkpoint. Preserve the directory for restarts. latest.md and comparison.json are rebuildable views with close-marked cumulative return and maximum peak-to-trough loss since inception. Missing first valuations are blank. Weight refers to the due sleeve. Keep this forward cohort separate from historical backtests. Stop the external timer to suspend it.
