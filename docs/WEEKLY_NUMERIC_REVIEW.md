# KRX weekly numeric review

The research command reads stored numbers in one read-only PostgreSQL snapshot. It has no API route, broker call, agent invocation, job enqueue, policy publication or order path. Daily analysis and both deciders continue independently. An unavailable weekly report must never trigger collection or a model retry.

## Run

From `apps/api`, set W to the Monday of the completed KRX week. Run on Saturday after 09:00 Asia/Seoul. Use an operator-private directory separate from other trials.

```sh
umask 077
DB_AUTO_UPGRADE=false python -B -m app.internal.weekly_numeric_review \
  --week-start "$W" --output-dir "$HOME/.codex/reports/kai-weekly-improvement-review/numeric-v1"
```

The command publishes an immutable full report at `W.json` and a restricted `W.summary.json`. Each has a canonical JSON SHA-256 excluding its own content_sha256, and the summary references the full digest. A retry checks existing evidence and can reconstruct a missing summary. A conflict stops publication. A closed week produces no report. An insufficient week saves a separate digest-named diagnostic for retry. Preserve prior files on errors. Use a new directory for a changed protocol.

Only the verified summary goes to the weekly reviewer. The reviewer checks plausibility, stability, uncertainty, validation failures and limitations. The reviewer has no authority to change weights or send orders. Never send individual selections, full trial grids, DB rows, account data or credentials to a model.

## Inputs and forecast clock

- Read up to 200 exchange sessions. Use recorded PyKRX daily prices, technical snapshots and composite v1 inputs captured before the next exchange open. The scheduled runner (`pykrx`) and explicit stage runner (`stage_orchestrator`) both use the same technical snapshot builder. Only those two snapshot sources qualify. Require valid prices, matching technical price and volume, available factors and no hard exclusion. Ignore late features. The current symbol master supplies board membership, so historical transfers may affect the sample.
- Within KOSPI and KOSDAQ separately, standardize daily percentile ranks of 5- and 20-session returns, volume ratio, ATR percentage, momentum, value, advanced value, low risk and low beta. Fit complete cases with at least 20 names per cross section. If any session in the review week falls below 20 eligible names, skip that market. The private report lists each such session and its eligible count by market in `coverage.undercovered_sessions`. Missing values stay missing. Complete-case coverage can bias results.
- Each target is gross percentage return from the next open to the close of session 1, 3 or 5, counting the entry day. Require the exact scheduled price path. A late bar can establish a label only from the first open after capture. A missing bar, suspension or incomplete exit leaves that path unresolved.
- For every forecast fit all 129 one-, two- and three-feature subsets per market and horizon. Each observation must have exited and become knowable by the forecast open. Fit weighted least squares with an intercept over up to 12 calendar weeks of mature exits. Mix the latest 5, 20 and 60 usable cross sections at 20%, 30% and 50%, with equal mass per session in each window. Short histories truncate windows. Require ten usable sessions and reject singular subsets.

## Evaluation and interpretation

Each lane is a separate paper experiment with a single first-session entry per week. A holiday-short week skips horizons that would overlap the next week. Rank before inspecting returns. The benchmark buys the stored composite top quintile. The alternative buys the same number of equal-weight slots by predicted gross return, leaving slots in cash below or at the assumed 0.51% round-trip cost. Reprice the same choices at 1.51%. Sell at the scheduled close. Any missing selected outcome invalidates the comparison. Daily bars cannot establish intraday fills, liquidity, portfolio capacity or executable P/L.

Use up to 26 earlier non-overlapping weekly baskets for selection. The report week is a separate holdout. Prioritize passing candidates, then available weeks, out-of-sample R² and simpler subsets. In-sample R² and coefficient drop statistics refer to weighted gross returns. Out-of-sample R² measures cross-sectional squared error relative to zero excess over the observed board-sample mean, with both predictions and outcomes centered for evaluation only. Rank IC is the mean Spearman correlation. Return fields are percentage points. R² fields are fractions. Coefficients refer to one standard deviation of a ranked feature.

The exploratory screen requires positive relative R², rank IC and stressed returns, mean benchmark improvement above 0.05 percentage points excluding the best week, drawdown below 3% at basket exits, deployed exposure, complete comparisons and at least eight non-tied weekly differences. A one-sided weekly sign test multiplies the tail probability by all 774 hypotheses. The 0.05 limit requires at least 14 winning weeks even without a loss. Autocorrelation, repeated weekly selection and shared inputs limit this diagnostic. It is not investment evidence by itself.

Only the selected subset faces the reserved week. Positive rank IC, positive excess and positive stressed performance with exposure are required for review. Refit that same specification for the next available paper basket. A hold still permits diagnostic shadow forecasts. No result changes a decider, risk threshold, size or order. For forward evaluation use only a verified preceding report sealed before the first open. Replay its frozen symbols and dates from price evidence even if features have since changed. Record late or absent prior reports and unresolved paths without reconstructing missed plans.

## V2 cost checks and prospective decider evidence

Use a separate private research root R. Keep v1 files immutable. Export the
completed week's aggregate with Exec's export_weekly_slippage.py to
`$R/slippage` first. Supply the existing preopen trial contract SHA-256 as
PIN and the Core watch-audit directory as WATCH. Run from apps/api.

```sh
umask 077
DB_AUTO_UPGRADE=false python -B -m app.internal.weekly_numeric_review \
  --week-start "$W" --v2 --output-dir "$R/numeric-v2" --watch-root "$WATCH" --trial-pin "$PIN"
DB_AUTO_UPGRADE=false python -B -m app.internal.decider_shadow --review-root "$R" --trial-pin "$PIN"
```

The first command runs weekly after the weekly opportunity review. The second
runs on KRX mornings after the daily preopen trial capture, beginning on
2026-12-21. It requires a verified preceding weekly report sealed before the
first session, the same contract and the same day's preopen plans. Record the
first frozen forecast, then refresh only the cross-sectional inputs to the
fixed model on later mornings. Never backfill missed snapshots or re-run
agents. The shadow and its captures have no authority in live code.

V2 keeps the 0.51% predicted gross hurdle and prices historical comparisons
with fixed audited sample commission rates, sell tax and 15 bp of assumed
slippage per side. Stress adds 50 bp per side. The benchmark invests the same
fraction of capital. A verified conservative Exec upper scenario can raise a
future simulated cost only when the regular-session cohorts have sufficient
support. A missing measurement is unknown. These scenarios are neither a
reconstruction of actual auction costs nor a forecast of profitability.

Rank on the weaker economic results across net return, excess against the
benchmark, stress and exclusions of the best week or best contributing name.
Require positive two-standard-error lower estimates and check drawdown,
concentration, rank IC, multiplicity and the reserved week. The two-error
diagnostic does not adjust for all dependence or multiple model searches.
Screen status alone cannot authorize promotion.

The role comparison is separate from the weekly baskets. Use only eligible
WAIT plans, with each decision identity kept separate. Compare the frozen
baseline with removal of reviewed out-of-basket plans, keeping unused cash.
Missing evidence leaves a plan unchanged. HOLD exclusions are exploratory
only. Both arms replay existing verified ask and bid observations and ledger
costs with the same initial 10 million KRW per role and date, plus a separate
100 bp stress run. Short-term uses one session and signal uses three. Do not
compound overlapping windows. Report right-censored windows, missing plans,
missing forecasts and unresolved fills. Gross open marks stay separate from
closed returns. The experiment estimates incremental selection value and
does not claim a decider saw the evidence.

Keep symbol evidence private. It records as-of, horizon, features, gross and
net predictions, uncertainty, board rank, relative R², rank IC and hold reasons.
No prompt, score, authority or order changes follow from this experiment.

## Historical correction boundary

After Exec confirms the one-off legacy fill correction, preview with
`DB_AUTO_UPGRADE=false python -m scripts.repair_kis_fill_readbacks --plan PRIVATE_JSON --sha256 DIGEST`.
The private Exec manifest is the before-image. Check the counts and supply
`--apply PREVIEW_DIGEST --backup NEW_PRIVATE_PATH` once to correct only matching
price fields in historical readbacks. A changed identity, linked outcome or
write guard stops the transaction. Recheck for zero pending changes. No
decision prompt, feedback, monitoring state or weekly evidence is regenerated.

A supported high cost on either order type raises the scenario for that side,
even when the other order type has sparse evidence. This is a stress floor.
Read the position count with forward and holdout performance. A cash-only
basket has no executed trades. The weekly report must bind the observed
sessions before a decider comparison is measured. Conflicting decision
fingerprints, missing known gates or drift in the paper inputs prevent a
verified comparison. If the weekly report is unavailable the numeric screen
can still publish and the decider experiment stays unavailable.

The operator backup is a minimal change list written before the first UPDATE.
A rollback can leave that file in place. Check the dry run again, preserve
the file and use a fresh backup path on the next attempt.
