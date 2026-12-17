# Core-owned quantity planning

Core owns portfolio allocation and whole-share quantity decisions. Exec owns
order submission, fills, reservations, reconciliation and protective exits.
Neither quantity planning nor its two-hour refresh calls a decider or changes
the accepted trigger, chase ceiling, target or stop price.

## Quantity meaning

`target_quantity` is a cumulative BUY allowance for one immutable entry family,
including all historical BUY fills in that family. It is not an additional order
quantity or a target that authorizes selling existing inventory. Every refresh
preserves filled shares. A protective exit does not replenish the BUY allowance.
Signal-decider and short-term-decider remain independent candidates, sharing
account cash and aggregate symbol-exposure limits.

The shared deterministic calculator allocates NET available cash by confidence
and target upside less costs relative to stop/volatility risk. It caps
whole shares by loss budget, account symbol concentration and available source
liquidity ceilings. There is no fixed one-million-won allocation or minimum.
The effective risk fraction (the tighter of Core and Exec, at most 1.5%) is now
both the per-entry ceiling and a **shared account-wide downside budget**, rather
than a separate 1.5% allowance for every entry. The symbol cap remains 30%.
This is a conservative safety limit, not a calibrated optimal risk fraction.
Core also reads Exec's
active account reservation state and configured absolute cash/exposure caps
before sizing, including when no current-session plan has been accepted.
Non-spread round-trip cost
uses `SIGNAL_DECIDER_NEXT_OPEN_NON_SPREAD_ROUND_TRIP_COST_BPS` (default 50 bps).
Missing optional volatility/liquidity information is audited; an explicit zero
liquidity ceiling permits no new BUY. Missing account evidence or mandatory
price geometry yields an observation-only quantity instead of inventing cash.

## Portfolio risk and residual allocation

Exec's private runtime account response adds `portfolio_risk` with schema
`core_quantity_portfolio_risk_v1`. This DB-only evidence covers net remaining
inventory by entry family, unique linked stop prices, and all live pending and
conditional BUY commitments, including prior sessions. Core compares its account
binding, freshness and exact symbol/family quantities with the complete, fresh
broker positions it already reads. Lifetime BUY fills are never used as current
holdings. Missing, ambiguous or mismatched evidence permits no new BUY allowance;
the normal plan/monitoring handoff, daily pipeline and protective SELL flow remain
independent. Failed account evidence is retried after the event debounce below.

One sizing pass derives both the account summary and positions from one
paginated domestic balance. Both readings use the start time of that query.
Sizing uses the balance total directly and only needs a supplementary asset
inquiry when that total is missing. Buying power is still checked separately.
On renewal, an existing watch may reuse the same account's complete, flat
portfolio balance from this session for up to 90 seconds. A KIS EGW00215,
timeout or transport error permits the same proof up to 240 seconds old.
The proof requires zero securities value and zero daily buys and sells.
Exec must independently report no holdings, fills, open orders, uncertain
submissions or unacknowledged capital. A later balance read invalidates the
proof. Core rechecks the Exec ledger after the buying-power inquiry. The error
fallback cannot raise any existing target and schedules a fresh check at the
next event interval. Sizing records the source and original timestamp, and the 300-second
freshness limit still applies after collection. No cash is inferred from
local fills. An unresolved read failure permits quote observation only.

Only verified historical pre-dispatch rejections are omitted from the
execution-event fingerprint. Fills, open exposure and active order changes
still trigger recalculation. Automated order reconciliation skips legacy
test orders only when the fixture source and synthetic order ID agree.
Manual reconciliation remains available.

Core and Exec jointly enforce a 1.1-second floor on domestic trading GETs
under `/uapi/domestic-stock/v1/trading/` to reduce KIS ledger rejections
(`EGW00215`). The extra 100ms cushions variation in transport delay.
If all three durable write windows expire before dispatch, a waiter can
re-enter admission once under its original deadline and persisted interval.
Invalid state, storage errors and deadline exhaustion still prevent dispatch.
This internal floor is checked together with the general
REST budget. The checksummed `ledger_valid_until_ns` timestamp survives
intervening quote reads and order POSTs, which use only general pacing.
Setting `KIS_LEDGER_READ_MIN_INTERVAL_SECONDS` to zero disables only the
additional per-client pacing. Both services need the same private cache,
environment and application key. Update both writers together because
legacy state can only identify the last general grant, which newer writers
conservatively treat as a possible ledger read.

An outside Core row with missing dispatch acceptance proof can still describe
the same allowance already reported by Exec. Accounting matches exactly one
commitment by its expected external plan, canonical Core entry key, symbol,
unchanged source/price binding, sizing ceiling, stop and risk distance. Exec's
allowance remains fully reserved; the local fallback reserves only any excess
above the remote cumulative filled, pending and conditional quantity. Ambiguous
or conflicting bindings retain the separate local reserve. This accounting
match never accepts a dispatch ACK, makes a row dispatchable or authorizes a
quantity revision. Complete, fresh account and inventory evidence is still
required before any resulting headroom can be used.

Existing holdings reserve `quantity * (max(current_mark - stop, 0) + current_mark
* cost_rate)`. New and pending BUYs reserve `max(entry - stop, ATR_distance) +
entry * cost_rate` per share. `cost_rate` is the configured full round-trip cost,
used conservatively without guessing a buy/sell commission split. Additional
cash reserves are `entry * (1 + cost_rate)` per share. The same costs cannot be
spent again during residual allocation. Historical entry costs are not charged
again to held inventory. These are modeled stop/ATR and cost reserves, not a
guarantee against market gaps or a peak-to-trough drawdown bound.
Broker-acknowledged pending principal is already absent from orderable cash;
its modeled cost reserve is retained separately, including during projected
cancellations. Both pending principal and future rights also consume the shared
symbol limit, including entries from earlier sessions.

All simultaneously executable conditional orders reserve capital and downside;
estimated touch probabilities never discount obligations. Pending orders still
consume both resources until cancellation is acknowledged. The calculator keeps
the original relative weights, then makes one stable, bounded residual pass
over candidates with remaining capacity. It cannot exceed account cash, shared
risk, aggregate symbol/liquidity or configured absolute total limits, or sell
filled shares. It leaves residual cash where no whole share fits. Probability
adjustments below never discount simultaneous commitments or change scores,
price contracts, or order admission.

## Stored-outcome expectancy adjustment

`CORE_QUANTITY_EXPECTANCY_ENABLED` defaults to false. When enabled, original
canonical KRX trigger-WAIT plans can tilt their existing allocation weight by
`entry_expectancy.allocation_multiplier` in `[0.5, 1.5]`. Immediate BUY and other
unsupported contracts retain the existing allocation. This is a bounded model
adjustment rather than a new BUY signal or an optimal/Kelly sizing claim.

The adapter reads stored original decision snapshots and stored daily bars only.
It uses the configured agent-generation cutoff, original next-session admission,
KRX-calendar holding windows, and source/receipt timestamps available at the
calculation cutoff. Plans first published after their original next-session open
are excluded before replay; their entry window is never shifted. It retains
non-entry, timeout, immature and missing-path records, instead of training only
on completed winners and losers. Incomplete paths cannot become zero returns.
An isolated read-only DB transaction has a bounded statement timeout; no new
provider, agent or order call is introduced. Both initial and renewed quantities
overlap the shared replay with mandatory account reads. Initial preparation
also overlaps the replay with optional strength collection.
The calculator uses the original evidence cutoff and waits at most two more
seconds for the replay before validating account freshness. A slow replay
continues filling the cache without blocking handoff or starting duplicate
loads for another cohort. The stored daily
evidence cache keeps its original load cutoff and is reused only forward in time
for at least fifteen minutes, or the configured event debounce plus five minutes
when larger. This lets the first debounced retry consume a completed slow replay
instead of expiring it and starting another timeout. A transient stored-read
failure is never cached, so the normal debounced retry reads the store again.
The account/risk evidence
still uses its existing short freshness limits. Evidence failures preserve the old allocation
and are eligible for the existing debounced retry; daily handoff is independent.

The pure estimator separates decider role and explicit holding horizon, selects
fixed reward/risk and stop-distance cells, and discounts overlapping windows
with one source-day weight divided by the horizon. It requires at least ten
entered source dates and three horizon-adjusted dates, and refuses a matching
mature cohort with missing outcomes. A neutral-gross ten-effective-date prior
shrinks target/stop/timeout probabilities; a two-standard-deviation uncertainty
adjustment shrinks estimated edge before the multiplier is bounded. These are
fixed conservative evidence gates, not out-of-sample calibration guarantees.

Net expected return is `p_target * target_return - p_stop * stop_distance +
p_timeout * timeout_return - configured_round_trip_cost`. Historical net timeout
labels are first converted back to gross using their own cost basis, so current
costs are deducted exactly once. The replay conservatively orders ambiguous
daily-bar touches and recognizes gap stops. The estimator still values stops at
the planned stop distance: it does not estimate gap-loss severity, orderbook
liquidity, actual fills, or entry probability (`p_entry` remains null).

For equal baseline weights, multipliers 1.5 and 0.5 split cash 75/25. If all
weights decrease, the calculator scales both allocatable cash and allocation-risk
budget by `min(sum(adjusted_weights) / sum(baseline_weights), 1)`. The bounded
residual pass cannot spend that deliberately retained cash. Actual account risk
headroom remains separately reported and fully reserves existing commitments.

Private `sizing_inputs.entry_expectancy` includes status, role/horizon, model
version, cutoff, probabilities, costed expected return, uncertainty, sample
counts, exclusion reasons and price-contract binding. Invalid binding, horizon,
probabilities, costs or multiplier leaves the adjustment neutral.
`net_expected_return_basis=probability_weighted_outcomes` distinguishes an
available forecast from the legacy `target_upside_less_cost` proxy. Insufficient
evidence is an explicit unavailable status, with multiplier 1; it cannot be
interpreted as an estimated profitable edge. A stored-data audit on 2026-12-09
left all 104 recent candidates neutral under these gates, so the deployment
alone does not promise different quantities or improved realized profits.

## Optional certified KRX stock-strength history

`CORE_QUANTITY_STOCK_STRENGTH_ENABLED` defaults to false. It adds optional
`sizing_inputs.krx_stock_strength` evidence for Exec's independently enabled
intraday caution-sizing rule. Core does not multiply its quantity by this
evidence. Price contracts, scores, candidate age, holding horizon, target/stop
prices and decider decisions keep their existing authority.

Before the target session opens, `StockStrengthEvidence` reads authoritative
real-domain KIS original stock history (`J`, `FID_ORG_ADJ_PRC=1`) and the matching
KOSPI (`0001`) or KOSDAQ (`1001`) daily index history. The official index endpoint
is `inquire-daily-indexchartprice`, TR `FHKUP03500100`, market division `U` and
period `D`; `bstp_nmix_prpr` is already in index points and is never divided by
100. Both requests use one bounded date range with no automatic pagination.
Only the exact 21 KRX sessions immediately before the target session are paired;
current/future bars, gaps, duplicates, invalid OHLC or nonpositive/nonfinite
closes leave the evidence unavailable.

The packet uses schema `krx_stock_strength_history_v1`, source
`kis_original_daily_history`, `price_basis=original`, canonical symbol/market,
target and source dates, string decision snapshot ID, decision role and an aware
`collected_at`. Required aware ISO metadata `session_open_at`, `session_close_at`
and `source_session_close_at` carries the target open/close and previous-session
close from Core's exact KRX calendar. Exec uses these authenticated policy fields
for capture bounds, session length and special opens without another calendar
GET. For example, 2026-01-02 opens at 10:00 KST and closes at 15:30; a 09:30
capture remains preopen. These fields stay outside the historical data hash.
Its `history` contains ascending `dates`, `stock_closes` and
`index_closes` as decimal strings. `history_sha256` hashes UTF-8 compact JSON with
sorted keys. Raw closes support 20 historical returns; Exec owns the descriptive
strength/volatility calculations. This is a heuristic, with no profitability or
calibration claim.

Collection is shared across roles and accounts, with at most four concurrent
provider requests and 256 tracked series. The complete handoff/refresh call has
one two-second optional wait budget across all accounts. Slow work continues in
the background; missing, failed or late evidence cannot block the existing
quantity or dispatch handoff. A failed series retries at most three times per
process/source date, at least 300 seconds apart and only before the open.
Malformed, oversized and hash-invalid cache reads also consume that bounded
load-attempt budget, preventing repeated reads on every scheduler tick; their
immutable files remain untouched.
Completed stock series and per-market index series are reused independently,
including when the other series fails. No daily stage or decider is rerun.
No collection is introduced at an Exec trigger or final order check.
All accounts' persisted pending quantity ACKs replay before any optional
collection begins. Their exact requests retain priority over another account's
two-second evidence wait, and replayed cohorts are not recalculated in that call.

Positive series are written atomically without replacement under
`default_marker_dir()/stock-strength/<source-date>/`, outside Git; the existing
`SIGNAL_DECIDER_EVALUATION_REFRESH_DIR` override also controls this root. Retain
this directory across restarts. An existing conflicting or corrupt file stays
unavailable; it is never silently replaced. Cache reads after the open require
receipt after the previous close and strictly before the target open. Requests
queued behind broker pacing also check that cutoff at actual HTTP dispatch, and
responses arriving at or after the open cannot become positive evidence.

Each publication binds the cached history to the exact immutable snapshot,
role, symbol, market and source/target dates. Existing accepted policies receive
the evidence-version upgrade through the quantity refresh; a slow background
capture becoming ready admits a revision after the existing 300-second event
debounce. The original `initial_policy` and price-contract digest remain frozen.
Unavailable evidence does not itself cause repeated account revisions.

The original frozen decision close may differ from authoritative KIS history;
it is never rewritten or treated as a certified fallback. When this new flag is
enabled, new/revised policies omit `stock_relative_baseline` even when no new
packet is available. Corporate-action flags or an adjacent original-close jump
above 35% reject optional evidence. These checks catch obvious basis ambiguity;
they are not complete split/corporate-action detection.

With the new flag disabled, legacy `sizing_inputs.stock_relative_baseline`
describes a frozen decision source close for the earlier optional KRX recovery
check. It is not an authoritative KIS history certificate. It binds the symbol, KOSPI or
KOSDAQ, decision snapshot, target session, immediately previous KRX session,
positive close and aware source capture time. Core requires capture after that
session's close and before snapshot creation, with creation before the target
open. Stale or unverifiable closes are omitted. This optional evidence cannot
raise the immutable Core quantity or authorize an order.

## Shared lifecycle

Both scheduled PyKRX and explicit/recovery daily paths converge on the existing
next-open planner and dispatch service. Quantity preparation happens at this
shared handoff, not in a second independently implemented daily pipeline.

Initial quantities are prepared for dispatch. Same-session preopen and opening
refreshes finalize current account evidence; during the regular session the
background runner checks the persisted last successful refresh and renews
quantities every 7,200 seconds. Confirmed fill, exit and order-state changes in
the existing stored Exec readback also trigger a full-account refresh, coalesced
by `CORE_QUANTITY_EVENT_REFRESH_SECONDS` (default 300; minimum 60). Change
detection uses stored readback and a bounded DB-only Exec account probe, at most
once per debounce interval, to notice prior-session inventory/pending changes
and grants, withdrawals, quantity or risk-price changes in another cohort's
conditional BUY authority. Those rights reserve cash and risk even before an
order is submitted.
It makes no quote/provider call. A mere
price tick, readback timestamp or own quantity revision cannot trigger a loop.
Only an admitted recomputation performs the existing bounded account reads.
The persisted `portfolio_accounting_version` and `allocation_policy_version`
also admit one refresh on the
next eligible scheduler tick after an accounting upgrade. Its acknowledged
replacement policy records the current version, so restarts do not repeat the
upgrade or leave old quantities waiting for the two-hour interval. Enabling the
expectancy flag changes the allocation version to
`krx_entry_expectancy_allocation_v1`; its acknowledged revision carries that
marker and the optional stock baseline without rerunning decisions. Missing
allocation markers are treated as legacy when the flag is disabled.
Retries admitted only by the version change share the existing account-probe
interval (default 300 seconds). Pending ACK replay, fills and periodic renewal
retain their existing priority.
Closed, holiday, disabled and dry-run execution
states do not submit quantity revisions. EOD recovery admission and active
recovery work do not gate quantity refresh or plan handoff. Existing per-plan
source, account, session and buy-authority checks remain effective.

Dynamic sizing state lives in
`SignalDeciderExecutionPlanItem.submission_payload.core_quantity_sizing`.
It is deliberately separate from decision/price authority fingerprints. The
original `initial_policy` remains immutable for intake replay, while `policy`
tracks the last acknowledged revision. Pending requests are written before
network delivery and replayed exactly after an uncertain response or restart.
Diagnostic payload slimming preserves this evidence.

## Core to Exec interface

New BUY entries carry a `quantity_policy` with `type=core_sized`, integer
`target_quantity`, integer `revision`, aware `calculated_at`/`valid_until`, and
`sizing_inputs.price_contract_digest` plus bounded calculation evidence.
Legacy accepted `exec_agent_sized` plans keep their original contract during
rollout. Deploy the compatible Exec version before enabling Core-owned plans.

`POST /v4/execution-plans/quantities` accepts only quantity evidence, exact plan,
entry and snapshot identities, and expected/new revisions. It accepts no price
fields. Compare-and-swap, idempotent replay, per-item results and unchanged
price binding prevent stale or duplicate updates from becoming new orders.
The immutable `sizing_inputs.sizing_price` is the worst entry price used for
quantity calculations. It is also an execution ceiling when an immediate BUY
has no separate chase price; quantity revisions cannot raise this ceiling.
Exec subtracts lifetime fills and outstanding BUY reservations again at its
final order boundary. Unknown broker submission outcomes prohibit increases.
Existing pause, kill switch, current scoped Core market authority, cash,
exposure, cost and broker limits remain execution checks. Core-managed v4 KRX
buys use the [single market-admission policy](KRX_BUY_MARKET_AUTHORITY.md);
allocation posture and the legacy hourly latch do not add a second veto.

Inspect the existing Core plan response's `submission.core_quantity_sizing` for
calculation inputs, current policy, pending delivery, last ACK and errors. Exec's
existing v4 plan readback adds `item_states[].core_quantity_state` for target,
revision, filled, open and remaining quantities. The live readback is separate
from a local quantity proposal or an accepted HTTP request. For Core-sized rows,
`planned_quantity` is labeled `quantity_basis=cumulative_buy_allowance`, and
`core_allocation_budget_krw`/`estimated_notional_krw` use that policy's entry
ceiling. The stored route configuration's legacy `allocation_budget_krw` is not
the quantity authority.

New sizing evidence includes `available_portfolio_risk_krw`,
`portfolio_risk_budget_krw`, `portfolio_held_risk_krw`,
`portfolio_outside_commitment_risk_krw`, `portfolio_local_commitment_risk_krw`,
`execution_event_fingerprint` and the admitted `refresh_reason`. These private
diagnostics are not public account totals. Deploy the compatible Exec evidence
reader first, verify its complete account evidence, then deploy Core. Refresh
quantities through the existing lifecycle; never rerun summaries or deciders to
apply a sizing change. Existing acknowledged prices and SELL protection remain
the same.
