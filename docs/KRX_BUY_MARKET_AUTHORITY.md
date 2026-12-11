# KRX buy market authority

Core owns the market-admission decision for Core-managed v4 KIS/KRX/KRW buys.
Exec enforces the accepted decision against the exact runtime/account scope,
current source evidence, durable projection and final broker controls. Exec's
allocation posture is not a second market-admission policy.

## Numerical policy

Both KOSPI and KOSDAQ require independently validated regular-session index
evidence. Core blocks when either market has any of:

- advancing issues / universe **<= 0.30**;
- conservative declining issues / universe **>= 0.60**;
- advancing issues / conservative declining issues **<= 0.50**.

These are the existing Core severe-breadth thresholds, not newly calibrated
profit estimates. The implementation remains shared with Core's regime context
in `app/agent_context/read_service.py`; route aggregation lives in
`app/orders/next_open_execution.py`.

For bounded coverage, unknown universe members remain explicitly recorded and
are assigned to declines for this conservative risk calculation. They are not
reported as observed declining issues. Missing or invalid provider/master proof
remains `unavailable`; optional daily FX fallback does not invalidate independently
verified index evidence.

## Data-driven release

The existing `core_exec_buy_authority_observation_v1` contract carries both
markets' decision, source time and reason, exact scope and canonical material
fingerprint. Each market also carries `breadth_fingerprint`, binding its market,
UTC observation time and exact conservative advancing/declining/unchanged/universe
counts. Exec computes the same digest from verified cached counts. Changed
numbers supersede an older allow even when provider timestamps are identical.
A fresh advancing allow releases the scoped fence through its
existing persisted state, item projection and matching ACK. No 15-minute recovery
cooldown or two-observation streak applies to Core-managed market admission.
The ACK retains `healthy_observation_count` for compatibility and diagnostics;
it is not a recovery waiting condition.

Exec must not use the legacy hourly risk-flag latch or the allocation-only
35%/0.70 thresholds to overrule this market decision. Allocation can still reduce
quantity, including to zero when whole-share or capital limits require it.

If either cached index observation is newer than its corresponding accepted
Core evidence, admission waits for the new Core observation. Compare each
market's source watermark independently; the route's oldest timestamp alone
cannot detect a newer observation in the other market. A changed valid count
fingerprint with later trusted Core evaluation also permits same-time correction
of a block. Old, replayed, conflicting
or incomplete evidence cannot release a newer block.

Source times continue to establish freshness, same-session membership and
ordering. The current quote proof limit remains 360 seconds; this is not a
recovery waiting period. Existing collection cadence and broker request budgets
are unchanged. Release occurs when the next validated current observation and
its ACK are processed, not when a wall-clock timer expires.

Account risk, runtime pause/kill, current prices, full costs, order ownership,
quantity commitments and protective exits retain their own controls. No daily
agent rerun is necessary for market recovery.

Deploy the compatible Exec receiver before the Core emitter. The new digest is
an optional v1 field so old packets still parse with their original identity;
they cannot authorize a proven Core entry against fresh cached numerical
evidence until a matching new Core observation supplies the digest. No database
migration is required.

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
