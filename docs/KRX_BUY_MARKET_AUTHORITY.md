# KRX buy market authority

Core owns the market-admission decision for Core-managed v4 KIS/KRX/KRW buys.
Exec enforces the accepted decision against the exact runtime/account scope,
current source evidence, durable projection and final broker controls. Allocation
and individual stock strength affect quantity separately.

## Numerical policy

Core evaluates KOSPI and KOSDAQ separately. Each market's denominator is the
sum of advancing, declining and unchanged issues reported by KIS. Upper and
lower limit issues are already included in their direction counts. Any of these
readings blocks new buys on that market.

- Advancing issues / observed issues **<= 0.30**
- Declining issues / observed issues **>= 0.60**
- Advancing issues / declining issues **<= 0.50** when declines exist

The same-day completed KIS master supplies an upper bound. Unobserved issues
contribute to neither direction counts nor the denominator. Core tracks the
expected, observed and unobserved counts and coverage for audit. For example,
600 advances, 93 unchanged and 307 declines out of a master count of 1,838 give
a sample of 1,000 and a decline share of 30.7%. The remaining 838 are unknown.
Proof still requires a fresh index, valid raw buckets, at least 20 observations
and a consistent master for the trading date. Missing or invalid proof blocks
that market. A shared source failure can block both. Optional daily FX fallback
does not invalidate verified index evidence.

The implementation is shared with Core's regime context in
`app/agent_context/read_service.py`. Route aggregation lives in
`app/orders/next_open_execution.py`.

## Market authority and dispatch

The `core_exec_buy_authority_observation_v1` contract retains one KRX envelope
per runtime and account. New observations bind
`market_policy: observed_only_per_market_v1` into the material fingerprint.
Each market supplies its own action, observation time, reason and, when
available, a `breadth_fingerprint` binding that market, UTC observation time and
the four observed counts. Exec verifies the same counts from the Core snapshot.
The aggregate action is `allow` only when both markets allow. A block lists only
the affected reasons. The aggregate source time is the older market time, or
null if either is unavailable.

The matching `core_exec_buy_authority_ack_v1` lists `allowed_markets` under the
new policy. A mixed result keeps the aggregate fence active. For instance, with
KOSPI blocked and KOSDAQ permitted, `allowed_markets` is `["KOSDAQ"]`.
An empty list permits neither market. Core uses only the intersection of the
latest acknowledged evidence and the markets Exec permits. Missing ACK proof,
superseded observations, mismatched scope or identity, delivery errors and a
pending projection grant no new dispatch authority.

Core filters new ordinary BUY rows by the listing market in their decision
snapshots. Missing or conflicting market claims fail closed. Retries and
activations of an existing plan ID require all ordinary KRX buys in that plan
to remain permitted. Monitor-only WAIT rows can still be delivered. Exec checks
the listed market again before entry. A stock's strength cannot override a
block on its own market. Allocation can still reduce quantity to zero.

## Data-driven release

Each market's latest trusted source time survives missing samples. A regressed
market becomes unavailable while its fresh peer can still advance. Core binds
that change into a new observation ID. A newer cached observation or corrected
count fingerprint supersedes older authority for the affected market. A later
evaluation can release a block at the same provider time when validated counts
change. A fresher peer alone cannot release that block. An aggregate block
supersedes older unsent observations so an obsolete allow cannot be replayed.

Release follows validated evidence, durable projection and the matching ACK.
The 360-second quote proof limit checks freshness. There is no recovery timer,
two-sample streak or daily agent rerun. The ACK retains
`healthy_observation_count` for compatibility and diagnostics. The legacy hourly
risk latch and allocation-only 35%/0.70 thresholds do not decide Core admission.
Account risk, runtime pause/kill, current prices, full costs, order ownership,
quantity commitments and protective exits retain their own controls.

Deploy the compatible Exec receiver before the Core emitter. Legacy packets
omit the new policy and ACK field and retain their original material identity.
They cannot authorize a partial release. Core normalizes legacy raw KIS proof
to `risk_count_basis: observed_only` on snapshot read and discards incompatible
trend history. Exec requires the new basis for bounded coverage. Wait for a
matching fresh observation and snapshot when switching policies. No database
migration is required.

## Collection and delivery

An independent task on the application event loop collects only the required
KOSPI/KOSDAQ index proof every 15 seconds during the existing 08:50–15:31 KST
collection window. It calls `synchronize_current_buy_authority()` during OPEN
immediately after the shared index refresh finishes. Plan/master collection,
quantity refresh and daily work retain their own cadence and do not sit in this
path. The two publishers serialize sampling through outbox ACK on the same
service lock, so a delayed ordinary dispatch cannot publish an older sample
after the fast task. Existing provider/source, same-session master and durable
scope checks remain authoritative.

Fast, startup and planning callers share one index flight and a durable bucket
claim. A normal collection costs six KIS GETs for both markets, at most ten when
the existing correlation recheck is necessary; 15-second polling averages
0.4 GET/s (0.67 GET/s at that bounded maximum). Investor flow keeps its separate
300-second cadence and FX its existing 3600-second cadence. An optional refresh
publishes only optional fields under the cache lock, preserving newer index
observations and index failure state. Failed index collection cannot authorize
recovery from an older cached allow. During an unfinished collection, Core
suppresses cached all-allow observations and converts a mixed observation to a
block while retaining the blocked market's original reason. Transport failure
retains the pending durable outbox and fence.
The independent task retries next cycle without the main runner's 600-second
failure cooldown. Stop cancels this publisher before stopping other runtime work.

Core and Exec share an app-key/environment REST admission file in their existing
private token-cache directory on this host, separate from the OAuth issuance
lock. Default aggregate minimum spacing is 100ms for real calls and 1000ms for
demo calls. Existing per-client and ledger pacing remains. Admission rechecks
the actual send slot after each wait; a delayed waiter cannot reuse an expired
reservation and burst with others. Admission waits use one bounded deadline
(default10 seconds; Exec uses its request timeout). Lock contention and storage
time consume that budget, and an expired result cannot send HTTP. Corrupt state
also blocks cancellation/reconciliation; it is repaired only after both services
are quiesced, without bypassing the budget or rewriting order state. This conservative application budget is not
presented as the provider's official maximum. The
[official KIS sample](https://github.com/koreainvestment/open-trading-api/blob/main/examples_user/kis_auth.py)
contains example pacing, while the provider's current quota notice was not
readable during verification. A lower app-specific allowance must be configured
with a longer shared interval in both services.

`GET /eod/status` exposes `background_runner.market_authority` with task liveness,
configured interval, source observation, last action, ACK presence and measured
collection/delivery durations. Fifteen seconds is a collection target, not a
guaranteed end-to-end deadline: provider response time, shared-budget contention
and the durable ACK still take time. Completed valid proof is delivered even when
collection crosses its next polling slot; individual broker waits remain bounded.
Threshold recovery has no additional timer.

## Why the policies differed

Core's severe thresholds began as advisory regime context in `e685464e` and
became live route authority in `7c3c532a`. Exec's independently tightened sizing
posture (`f01c0fd`) was later also made a hard entry veto (`cfc1254`), while its
hourly recovery settings were reused for Core observations. Their composition
could therefore reject a fresh Core allow for unrelated thresholds and timers.

The standard breadth formulas do not establish universal buy-veto thresholds:
[Schwab's indicator definition](https://toslc.thinkorswim.com/center/reference/Tech-Indicators/studies-library/A-B/AdvanceDecline.html)
and [Fidelity's interpretation](https://www.fidelity.com/learning-center/trading-investing/advance-decline)
describe breadth and context, not a validated KRX profit policy. Keeping the
existing severe policy removes inconsistency without claiming a new strategy.
