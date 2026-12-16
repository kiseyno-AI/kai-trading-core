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

- Read up to 200 exchange sessions. Use recorded PyKRX daily prices, technical snapshots and composite v1 inputs captured before the next exchange open. Require valid prices, matching technical price and volume, available factors and no hard exclusion. Ignore late features. The current symbol master supplies board membership, so historical transfers may affect the sample.
- Within KOSPI and KOSDAQ separately, standardize daily percentile ranks of 5- and 20-session returns, volume ratio, ATR percentage, momentum, value, advanced value, low risk and low beta. Fit complete cases with at least 20 names per cross section. Missing values stay missing. Complete-case coverage can bias results.
- Each target is gross percentage return from the next open to the close of session 1, 3 or 5, counting the entry day. Require the exact scheduled price path. A late bar can establish a label only from the first open after capture. A missing bar, suspension or incomplete exit leaves that path unresolved.
- For every forecast fit all 129 one-, two- and three-feature subsets per market and horizon. Each observation must have exited and become knowable by the forecast open. Fit weighted least squares with an intercept over up to 12 calendar weeks of mature exits. Mix the latest 5, 20 and 60 usable cross sections at 20%, 30% and 50%, with equal mass per session in each window. Short histories truncate windows. Require ten usable sessions and reject singular subsets.

## Evaluation and interpretation

Each lane is a separate paper experiment with a single first-session entry per week. A holiday-short week skips horizons that would overlap the next week. Rank before inspecting returns. The benchmark buys the stored composite top quintile. The alternative buys the same number of equal-weight slots by predicted gross return, leaving slots in cash below or at the assumed 0.51% round-trip cost. Reprice the same choices at 1.51%. Sell at the scheduled close. Any missing selected outcome invalidates the comparison. Daily bars cannot establish intraday fills, liquidity, portfolio capacity or executable P/L.

Use up to 26 earlier non-overlapping weekly baskets for selection. The report week is a separate holdout. Prioritize passing candidates, then available weeks, out-of-sample R² and simpler subsets. In-sample R² and coefficient drop statistics refer to weighted gross returns. Out-of-sample R² measures cross-sectional squared error relative to zero excess over the observed board-sample mean, with both predictions and outcomes centered for evaluation only. Rank IC is the mean Spearman correlation. Return fields are percentage points. R² fields are fractions. Coefficients refer to one standard deviation of a ranked feature.

The exploratory screen requires positive relative R², rank IC and stressed returns, mean benchmark improvement above 0.05 percentage points excluding the best week, drawdown below 3% at basket exits, deployed exposure, complete comparisons and at least eight non-tied weekly differences. A one-sided weekly sign test multiplies the tail probability by all 774 hypotheses. The 0.05 limit requires at least 14 winning weeks even without a loss. Autocorrelation, repeated weekly selection and shared inputs limit this diagnostic. It is not investment evidence by itself.

Only the selected subset faces the reserved week. Positive rank IC, positive excess and positive stressed performance with exposure are required for review. Refit that same specification for the next available paper basket. A hold still permits diagnostic shadow forecasts. No result changes a decider, risk threshold, size or order. For forward evaluation use only a verified preceding report sealed before the first open. Replay its frozen symbols and dates from price evidence even if features have since changed. Record late or absent prior reports and unresolved paths without reconstructing missed plans.
